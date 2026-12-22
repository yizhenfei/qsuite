import argparse
import json
import math
import os
import re
import subprocess
from datetime import date
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile

import numpy as np

from factor_core import (
    Factor, MarketPanel, METRICS, VARIANTS, panel_window, ranks, required_bars,
    settings, simulate, snapshot_dates, sort_key,
)
from parquet_io import InMemorySnapshot, ParquetSnapshot


ROOT = Path(__file__).resolve().parent
CUTOVER = '2021-12-13'
TOLERANCE = 1e-9
AMOUNT_RTOL = 1e-12
AMOUNT_PATH = re.compile(
    r'/(?:constraints/(?:intended_buy_amt|blocked_buy_amt)|portfolio/excess_pnl|'
    r'yearly_breakdown/[0-9]+/excess_pnl|daily/[0-9]+/(?:raw_pnl|excess_pnl|cum_excess_pnl))'
)


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n', encoding='utf-8')


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def scaled_float(value, scale):
    if isinstance(value, Decimal):
        return float(int(value.scaleb(scale))) / (10 ** scale)
    return float(value)


def validate_id(run_id):
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]*', run_id):
        raise ValueError('Invalid run ID ' + run_id)
    return run_id


class LocalMarket:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.calendar = np.asarray(snapshot.trading_calendar())
        self.securities = {r['security_id']: r for r in snapshot.security_info()
                           if r['security_type'] in ('Stock', 'Etf')}
        self.memberships = [r for r in snapshot.index_constituent() if r['index_id'] == '000300.SH']
        self.industries = snapshot.security_industry()
        self.actions = sorted(snapshot.corporate_action(), key=lambda r: r['ex_date'])
        self.shares = None
        self.index = [r for r in snapshot.index_daily_bar() if r['index_id'] == '000300.SH']

    def load(self, config, factor):
        index = config['universe'] == '000300.SH'
        kind = 'Etf' if config['universe'] == 'all-etf' else 'Stock'
        window, obs, first = panel_window(self.calendar, config, factor.warmup_days)
        dates = self.calendar[window]
        if index:
            codes = self.securities.keys() & {r['security_id'] for r in self.memberships
                                              if r['in_date'] <= dates[-1]
                                              and (r['out_date'] is None or r['out_date'] > dates[0])}
        else:
            codes = {k for k, r in self.securities.items() if r['security_type'] == kind
                     and r['list_date'] <= dates[-1] and (r['delist_date'] is None or r['delist_date'] > dates[0])}
        codes = sorted(codes, key=sort_key)
        if not codes:
            raise ValueError('Empty local universe ' + config['universe'])
        positions = {code: i for i, code in enumerate(codes)}
        shape = len(dates), len(codes)

        def interval(start, end=None):
            return slice(np.searchsorted(dates, start), None if end is None else np.searchsorted(dates, end))

        member = np.full(shape, not index, dtype=bool)
        if index:
            for record in self.memberships:
                code = record['security_id']
                if code in positions:
                    member[interval(record['in_date'], record['out_date']), positions[code]] = True
        mode = config['neutralize']
        groups = {}
        for level in factor.group_levels | ({mode} & {'sector', 'industry'}):
            group = np.full(shape, -1, dtype=np.int16)
            labels = {}
            for record in self.industries:
                code = record['security_id']
                if code in positions:
                    col = group[interval(record['in_date'], record['out_date']), positions[code]]
                    label = record.get('subindustry', record.get('industry')) if level == 'subindustry' else record[level]
                    if label is not None:
                        col[col == -1] = labels.setdefault(label, len(labels))
            groups[level] = group
        bar_factor = np.ones(shape)
        for record in self.actions:
            code = record['security_id']
            if code in positions:
                bar_factor[interval(record['ex_date']), positions[code]] = scaled_float(record['cum_adj_factor'], 10)
        fields = required_bars(factor.fields, [config['exec_price']])
        bars = self.daily_bars(dates, codes, fields, 'is_st' in factor.fields)
        bars['factor'] = bar_factor
        capital = {'cap': 'total_shares', 'circ_cap': 'circulating_shares'}
        requested = factor.fields & capital.keys()
        if requested:
            if self.shares is None:
                self.shares = {}
                for record in self.snapshot.share_capital():
                    self.shares.setdefault(record['security_id'], []).append(record)
                for history in self.shares.values():
                    history.sort(key=lambda r: r['change_date'])
            for name in requested:
                bars[name] = np.full(shape, np.nan)
            for code, col in positions.items():
                history = self.shares.get(code)
                if not history or self.securities[code]['security_type'] != 'Stock':
                    continue
                changes = [record['change_date'] for record in history]
                current = np.searchsorted(changes, dates, side='right')
                for name in requested:
                    shares = np.array([np.nan] + [r[capital[name]] for r in history])
                    shares[shares <= 0] = np.nan
                    bars[name][:, col] = shares[current]
            for name in requested:
                bars[name] *= bars['close']
        for name, column in (('bench_open', 'open'), ('bench_close', 'close'), ('bench_amount', 'amount')):
            if name in factor.fields:
                values = dict((r['trade_date'], scaled_float(r[column], 4)) for r in self.index)
                bars[name] = np.asarray([values.get(day, np.nan) for day in dates])
        panel = MarketPanel(dates, codes, [self.securities[k]['list_date'] for k in codes],
                            [self.securities[k]['delist_date'] for k in codes],
                            bars, factor.fields, config['exec_price'])
        panel.groups = groups
        panel.calendar_offset = window.start
        return panel, panel.universe(config, member), groups.get(mode), obs, first

    def daily_bars(self, dates, codes, fields, need_st):
        snapshot = self.snapshot
        days = dates.astype('datetime64[D]')
        shape = len(dates), len(codes)
        bars = {name: np.full(shape, np.nan) for name in fields}
        bars.update(status=np.zeros(shape, dtype=np.uint8), has_limit=np.zeros(shape, dtype=bool),
                    normal=np.zeros(shape, dtype=bool))
        if need_st:
            bars['is_st'] = np.zeros(shape, dtype=bool)
        if isinstance(snapshot, InMemorySnapshot):
            positions = {code: i for i, code in enumerate(codes)}
            for record in snapshot.daily_bars(set(codes), dates[0], dates[-1]):
                idx = np.searchsorted(dates, record['trade_date']), positions[record['security_id']]
                for name in fields:
                    bars[name][idx] = record[name]
                bars['status'][idx] = 1 if record['trade_status'] == 'Trading' else 2
                bars['has_limit'][idx] = record['has_price_limit']
                bars['normal'][idx] = record['risk_status'] == 'Normal'
                if need_st:
                    bars['is_st'][idx] = record['risk_status'] == 'ST'
            return bars

        import pyarrow as pa
        start, end = map(date.fromisoformat, dates[[0, -1]])
        pc = snapshot.pc
        date_field = pc.field('trade_date')
        filters = pc.field('security_id').isin(codes) & (date_field >= start) & (date_field <= end)
        columns = sorted(fields) + ['trade_date', 'security_id', 'trade_status', 'has_price_limit', 'risk_status']
        codes_arrow = pa.array(codes)
        for part in snapshot.manifest['tables']['daily_bar']['partitions']:
            if not start.year <= part['year'] <= end.year:
                continue
            data = snapshot.pq.read_table(snapshot.root / part['path'], columns=columns, filters=filters)
            t = np.searchsorted(days, data['trade_date'].to_numpy())
            i = pc.index_in(data['security_id'], value_set=codes_arrow).to_numpy()
            for name in fields:
                col = data[name].combine_chunks()
                if name == 'volume':
                    values = col.to_numpy()
                elif col.type.bit_width == 64:
                    values = col.view(pa.int64()).to_numpy() / 10000.0
                else:
                    values = np.fromiter((scaled_float(v, 4) for v in col.to_pylist()), dtype=float)
                bars[name][t, i] = values
            bars['status'][t, i] = np.where(pc.equal(data['trade_status'], 'Trading').to_numpy(), 1, 2)
            bars['has_limit'][t, i] = data['has_price_limit'].to_numpy()
            bars['normal'][t, i] = pc.equal(data['risk_status'], 'Normal').to_numpy()
            if need_st:
                bars['is_st'][t, i] = pc.equal(data['risk_status'], 'ST').to_numpy()
        return bars


def differences(actual, expected, path=''):
    if isinstance(actual, dict) and isinstance(expected, dict):
        for key in sorted(actual.keys() | expected.keys()):
            field = path + '/' + key
            if key not in actual or key not in expected:
                yield field, None
            else:
                yield from differences(actual[key], expected[key], field)
    elif isinstance(actual, list) and isinstance(expected, list) and len(actual) == len(expected):
        for i, (left, right) in enumerate(zip(actual, expected)):
            yield from differences(left, right, path + '/' + str(i))
    elif isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        if actual != expected or not math.isfinite(actual):
            yield path, (actual, expected)
    elif actual != expected:
        yield path, None


def finite_json(value):
    return value if math.isfinite(value) else str(value)


def check_fields(actual, expected):
    errors, mismatches, violations = {}, [], {}
    max_strict = 0.
    for path, pair in differences(actual, expected):
        if pair is None:
            mismatches.append(path)
            continue
        left, right = pair
        diff = abs(left - right)
        scale = max(abs(left), abs(right))
        amount = AMOUNT_PATH.fullmatch(path) is not None
        limit = TOLERANCE + AMOUNT_RTOL * scale if amount else TOLERANCE
        if math.isfinite(diff):
            errors[path] = diff
            if not amount:
                max_strict = max(max_strict, diff)
            within_limit = diff <= limit if amount else diff < limit
            if within_limit:
                continue
        violations[path] = dict(actual=finite_json(left), expected=finite_json(right),
                                abs_error=finite_json(diff), limit=finite_json(limit),
                                relative_error=diff / scale if scale and math.isfinite(diff) else None)
    largest = sorted(errors.items(), key=lambda item: -item[1])[:5]
    return dict(max_abs_diff=max(errors.values(), default=0.), max_strict_abs_diff=max_strict,
                non_numeric_mismatches=mismatches, largest_differences=dict(largest),
                violations=violations)


def verification_for(actual, expected, warmup):
    checks = {}
    for name, keys in [('metrics', METRICS), ('daily', ('daily',)), ('ic_series', ('ic_series',))]:
        checks[name] = check_fields({k: actual[k] for k in keys if k in actual},
                                    {k: expected[k] for k in keys if k in expected})
        checks[name]['non_numeric_mismatches'].extend(
            '/' + k for k in keys if k not in actual and k not in expected)
    rust_warmup = expected['config']['warmup_days']
    passed = warmup == rust_warmup and all(
        not check['non_numeric_mismatches'] and not check['violations'] for check in checks.values())
    return dict(max_abs_diff=max(v['max_abs_diff'] for v in checks.values()),
                max_strict_abs_diff=max(v['max_strict_abs_diff'] for v in checks.values()),
                warmup_days=warmup, qsuite_warmup_days=rust_warmup, passed=passed, checks=checks)


def qsuite_eval(args, config, report_path):
    cli = [str(args.qsuite_bin.resolve())]
    for key in ('profile', 'url', 'study'):
        value = getattr(args, key)
        if value is not None:
            cli.extend(('--' + key, value))
    env = os.environ.copy()
    if args.token is not None:
        env['QSUITE_TOKEN'] = args.token
    try:
        created = subprocess.run([*cli, 'factor', 'create', '-', '--json'],
                                 input=config['factor_toml'], text=True, check=True,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        factor_id = json.loads(created.stdout)['id']
    except subprocess.CalledProcessError as error:
        duplicate = None
        if error.stdout:
            try:
                err_obj = json.loads(error.stdout).get('error')
            except json.JSONDecodeError:
                err_obj = None
            if isinstance(err_obj, dict) and err_obj.get('status') == 409:
                duplicate = re.search(
                    r'^factor #(\d+) (?:already exists \([^)]+ match\)|already has expression hash [0-9a-f]{64})$',
                    err_obj.get('message') or '',
                )
        if not duplicate:
            duplicate = re.search(
                r'^HTTP 409 conflict: factor #(\d+) (?:already exists \([^)]+ match\)|already has expression hash [0-9a-f]{64})$',
                error.stderr or '', re.MULTILINE,
            )
        if not duplicate:
            raise RuntimeError(error.stderr or error.stdout or str(error)) from error
        factor_id = int(duplicate[1])
    if args.study is not None:
        try:
            subprocess.run([*cli, 'factor', 'attach', str(factor_id), '--json'],
                           text=True, check=True, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, env=env)
        except subprocess.CalledProcessError as error:
            already_attached = False
            if error.stdout:
                try:
                    err_obj = json.loads(error.stdout).get('error')
                except json.JSONDecodeError:
                    err_obj = None
                if (isinstance(err_obj, dict) and err_obj.get('status') == 409
                        and 'already attached' in (err_obj.get('message') or '')):
                    already_attached = True
            if not already_attached:
                already_attached = bool(re.search(
                    r'^HTTP 409 conflict: factor #\d+ is already attached to study ',
                    error.stderr or '', re.MULTILINE,
                ))
            if not already_attached:
                raise RuntimeError(error.stderr or error.stdout or str(error)) from error
    prefix = config['run_id']
    command = [*cli, 'factor', 'eval', str(factor_id), '--wait', '--poll-ms', '100', '--out', str(report_path),
               '--daily-csv', str(report_path.with_name(prefix + '_daily.csv')),
               '--ic-csv', str(report_path.with_name(prefix + '_ic.csv'))]
    for key in ('min_list_days', 'neutralize', 'exec_price', 'truncation', 'decay',
                'booksize', 'ic_horizon'):
        command.extend(('--' + key.replace('_', '-'), str(config[key])))
    if not config['quantiles']:
        command.append('--no-quantiles')
    for value in config['params']:
        command.extend(('--param', value))
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, env=env)
    report = load(report_path)['report']
    dump(report_path, report)
    return report


def plan(args):
    snapshot = ParquetSnapshot(args.data_root)
    common = settings(dict(start_date=args.start, end_date=args.end or snapshot.latest_trade_date(),
                           universe=args.universe, min_list_days=args.min_list_days,
                           neutralize=args.neutralize, exec_price=args.exec_price,
                           truncation=args.truncation, decay=args.decay, booksize=args.booksize,
                           ic_horizon=args.ic_horizon, quantiles=not args.no_quantiles,
                           snapshot_dates=args.snapshot_date, params=args.param))
    runs = {}
    for value in args.factor:
        run_id, sep, filename = value.partition('=')
        path = Path(filename if sep else value)
        run_id = validate_id(run_id if sep else path.stem)
        if run_id in runs:
            raise ValueError('Duplicate run ID ' + run_id)
        config = dict(common, run_id=run_id, factor_toml=path.read_text(encoding='utf-8'))
        runs[run_id] = config, Factor(config['factor_toml'], args.param)
    folder = args.out / 'qsuite'
    folder.mkdir(parents=True, exist_ok=True)
    market = LocalMarket(snapshot)
    verified = {}
    for run_id, (config, factor) in runs.items():
        report_path = folder / (run_id + '_report.json')
        expected = qsuite_eval(args, config, report_path)
        dates = market.calendar
        selected = dates[(dates >= config['start_date']) & (dates <= config['end_date'])]
        if not len(selected):
            raise ValueError('No local trading dates in the requested range')
        scope = dict(universe=config['universe'], benchmark='000300.SH',
                     start_date=selected[0], end_date=selected[-1])
        for key, value in scope.items():
            actual = expected['config'][key]
            if actual != value:
                raise ValueError(f'{run_id}: study {key} is {actual}, local plan requires {value}')
        panel, mask, group, obs, first = market.load(config, factor)
        config['snapshot_dates'] = snapshot_dates(panel.dates, obs, config)
        signals = factor.evaluate(panel.fields, mask, panel.adj_factor, panel.groups,
                                  start=obs, calendar_offset=panel.calendar_offset)
        panel.fields.clear()
        report = simulate(panel, signals, mask, panel.normal, group, obs, first, config)
        dump(folder / (run_id + '_alpha.json'), report['snapshots'])
        verified[run_id] = verification_for(report, expected, factor.warmup_days)
        del panel, signals, mask, group, report
    result = dict(threshold_exclusive=TOLERANCE, amount_atol=TOLERANCE, amount_rtol=AMOUNT_RTOL,
                  runs=verified, max_strict_abs_diff=max(v['max_strict_abs_diff'] for v in verified.values()),
                  max_abs_diff=max(v['max_abs_diff'] for v in verified.values()),
                  passed=all(v['passed'] for v in verified.values()))
    dump(args.out / 'local_core_verification.json', result)
    if not result['passed']:
        raise ValueError('QSuite verification failed. See ' + str(args.out / 'local_core_verification.json'))
    output = args.out / 'factor_eval_plan.json'
    dump(output, dict(core_source=(ROOT / 'factor_core.py').read_text(encoding='utf-8'),
                      runs=[config for config, _ in runs.values()],
                      include_attribution=not args.no_attribution))
    return output


def metric_delta(a, b):
    if a is None or b is None:
        return None
    if isinstance(a, dict):
        return {k: metric_delta(v, b[k]) for k, v in a.items() if k not in ('label', 'year') and k in b}
    if isinstance(a, list):
        if a and 'year' in a[0]:
            by_year = {row['year']: row for row in b}
            return {row['year']: metric_delta(row, by_year[row['year']])
                    for row in a if row['year'] in by_year}
        return [metric_delta(x, y) for x, y in zip(a, b)]
    if a is None or b is None:
        return None
    return a - b


def fraction_of_gap(correction, gap):
    if gap is None:
        return None
    if isinstance(correction, dict):
        return {k: fraction_of_gap(v, gap.get(k)) for k, v in correction.items()}
    if isinstance(correction, list):
        return [fraction_of_gap(a, b) for a, b in zip(correction, gap)]
    return correction / gap if correction is not None and gap else None


def correlation(x, y):
    if len(x) < 2 or np.ptp(x) == 0 or np.ptp(y) == 0:
        return {'pearson': None, 'spearman': None}
    return dict(pearson=float(np.corrcoef(x, y)[0, 1]),
                spearman=float(np.corrcoef(ranks(x), ranks(y))[0, 1]))


def by_date(rows, column):
    out = {row[column]: row for row in rows}
    if len(out) != len(rows):
        raise ValueError('Duplicate ' + column)
    return out


def align(left, right, field, dates, scale=1.0):
    dates = [d for d in dates if left[d].get(field) not in ('', None) and right[d].get(field) not in ('', None)]
    x = np.array([float(left[d][field]) for d in dates])
    y = np.array([float(right[d][field]) for d in dates])
    stats = dict(correlation(x, y), observations=len(dates))
    error = (y - x) / scale
    stats.update(mae=float(np.mean(np.abs(error))) if len(error) else None,
                 rmse=float(np.sqrt(np.mean(error ** 2))) if len(error) else None)
    return stats


def series_stats(left, right, booksize):
    daily_a, daily_b = (by_date(s['daily'], 'date') for s in (left, right))
    ic_a, ic_b = (by_date(s['ic_series'], 'obs_date') for s in (left, right))
    dates = sorted(daily_a.keys() & daily_b.keys())
    ic_dates = sorted(ic_a.keys() & ic_b.keys())
    pool = {}
    for period, selected in (('before_2021_12_13', [d for d in dates if d < CUTOVER]),
                             ('from_2021_12_13', [d for d in dates if d >= CUTOVER])):
        a, b = (float(np.mean([int(s[d]['pool_count']) for d in selected])) if selected else None
                for s in (daily_a, daily_b))
        pool[period] = dict(observations=len(selected), qsuite=a, joinquant=b,
                            joinquant_minus_qsuite=b - a if selected else None)
    return dict(
        aligned_daily_dates=len(dates), aligned_ic_dates=len(ic_dates),
        qsuite_only_daily_dates=sorted(daily_a.keys() - daily_b.keys()),
        joinquant_only_daily_dates=sorted(daily_b.keys() - daily_a.keys()),
        qsuite_only_ic_dates=sorted(ic_a.keys() - ic_b.keys()),
        joinquant_only_ic_dates=sorted(ic_b.keys() - ic_a.keys()),
        corr_daily_ic=align(ic_a, ic_b, 'ic', ic_dates),
        corr_daily_rank_ic=align(ic_a, ic_b, 'rank_ic', ic_dates),
        corr_daily_excess_pnl=align(daily_a, daily_b, 'excess_pnl', dates, scale=booksize),
        corr_daily_raw_pnl=align(daily_a, daily_b, 'raw_pnl', dates, scale=booksize),
        avg_pool_count=pool,
    )


def normalize_codes(values):
    return {code.replace('.XSHG', '.SH').replace('.XSHE', '.SZ'): float(value) for code, value in values.items()}


def cross_section(left, right):
    out = {}
    for day in sorted(left.keys() | right.keys()):
        a, b = (normalize_codes(s.get(day, {})) for s in (left, right))
        overlap = sorted(a.keys() & b.keys())
        union = len(a.keys() | b.keys())
        x = np.array([a[k] for k in overlap])
        y = np.array([b[k] for k in overlap])
        out[day] = dict(correlation(x, y), available=day in left and day in right,
                        qsuite_available=day in left, joinquant_available=day in right,
                        qsuite_pool=len(a), joinquant_pool=len(b),
                        qsuite_only=sorted(a.keys() - b.keys()), joinquant_only=sorted(b.keys() - a.keys()),
                        overlap=len(overlap), pool_jaccard=len(overlap) / union if union else None)
        largest = sorted(overlap, key=lambda k: (-abs(b[k] - a[k]), k))
        out[day]['top_5_alpha_discrepancies'] = [
            dict(security=k, qsuite=a[k], joinquant=b[k], joinquant_minus_qsuite=b[k] - a[k])
            for k in largest if a[k] != b[k]
        ][:5]
    return out


def compare(out, plan_path, zip_path):
    spec = load(plan_path)
    verification = out / 'local_core_verification.json'
    result = dict(local_core_verification=load(verification) if verification.exists() else None,
                  pool_count_cutover=CUTOVER, daily_pnl_error_unit='return_on_booksize', runs={})
    with ZipFile(zip_path) as bundle:
        result['joinquant_bundle_metadata'] = json.loads(bundle.read('metadata.json'))
        for config in spec['runs']:
            run_id = validate_id(config['run_id'])
            folder = out / 'qsuite'
            local = load(folder / (run_id + '_report.json'))
            alpha = load(folder / (run_id + '_alpha.json'))
            metrics = {'qsuite': {k: local[k] for k in METRICS}}
            report = dict(qsuite_config=local.get('config'), metrics=metrics, time_series={},
                          alpha_snapshots={}, deltas={}, fraction_of_native_gap_closed={})
            result['runs'][run_id] = report
            variants = VARIANTS if spec['include_attribution'] and config['neutralize'] in ('sector', 'industry') else VARIANTS[:1]
            for variant in variants:
                remote = json.loads(bundle.read(variant + '/' + run_id + '.json'))
                metrics[variant] = {k: remote[k] for k in METRICS}
                report['time_series'][variant] = series_stats(local, remote, config.get('booksize', 10000000.0))
                report['alpha_snapshots'][variant] = cross_section(alpha, remote['snapshots'])
                report['deltas'][variant + '_minus_qsuite'] = metric_delta(metrics[variant], metrics['qsuite'])
            gap = report['deltas']['jq_native_minus_qsuite']
            for variant in variants[1:]:
                report['deltas'][variant + '_minus_jq_native'] = metric_delta(metrics[variant], metrics['jq_native'])
                report['fraction_of_native_gap_closed'][variant] = fraction_of_gap(
                    metric_delta(metrics['jq_native'], metrics[variant]), gap)
    output = out / 'factor_reconcile_report.json'
    dump(output, result)
    return output


def cli():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    for name in ('plan', 'run'):
        command = sub.add_parser(name)
        command.add_argument('--data-root', type=Path, required=True)
        command.add_argument('--out', type=Path, required=True)
        command.add_argument('--factor', action='append', required=True)
        command.add_argument('--start', required=True)
        command.add_argument('--end')
        command.add_argument('--universe', choices=('000300.SH', 'all-stock', 'all-etf'), default='000300.SH')
        command.add_argument('--min-list-days', type=int, default=60)
        command.add_argument('--neutralize', choices=('sector', 'industry', 'market', 'none'))
        command.add_argument('--exec-price', choices=('open', 'vwap'), default='open')
        command.add_argument('--truncation', type=float, default=0.08)
        command.add_argument('--decay', type=int, default=1)
        command.add_argument('--booksize', type=float, default=10000000.0)
        command.add_argument('--ic-horizon', type=int, default=1)
        command.add_argument('--no-quantiles', action='store_true')
        command.add_argument('--snapshot-date', action='append')
        command.add_argument('--param', action='append', default=[])
        command.add_argument('--qsuite-bin', type=Path, default=Path('./target/release/qsuite'))
        for key in ('profile', 'url', 'token', 'study'):
            command.add_argument('--' + key)
        command.add_argument('--no-attribution', action='store_true')
        if name == 'run':
            command.add_argument('--storage-state', type=Path)
            command.add_argument('--chrome', type=Path)
            command.add_argument('--timeout', type=float)
    command = sub.add_parser('compare')
    command.add_argument('--out', type=Path, required=True)
    command.add_argument('--plan', type=Path)
    command.add_argument('--jq-zip', type=Path)
    args = parser.parse_args()
    try:
        if args.command == 'compare':
            print(compare(args.out, args.plan or args.out / 'factor_eval_plan.json',
                          args.jq_zip or args.out / 'jq_factor_bundle.zip'))
            return 0
        plan_path = plan(args)
        if args.command == 'plan':
            print(plan_path)
            return 0
        zip_path = args.out / 'jq_factor_bundle.zip'
        command = ['node', str(ROOT / 'jq_research_exec.mjs'), str(ROOT / 'jq_factor_eval.py'),
                   str(zip_path), '--upload', str(plan_path)]
        for option in ('storage_state', 'chrome', 'timeout'):
            value = getattr(args, option)
            if value is not None:
                command.extend(('--' + option.replace('_', '-'), str(value)))
        subprocess.run(command, check=True)
        print(compare(args.out, plan_path, zip_path))
        return 0
    except subprocess.CalledProcessError as error:
        return error.returncode if error.returncode > 0 else 1
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, str(error) + '\n')


if __name__ == '__main__':
    raise SystemExit(cli())
