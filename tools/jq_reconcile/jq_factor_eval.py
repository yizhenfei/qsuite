import argparse
import json
import os
import re
import sys
from types import SimpleNamespace
from zipfile import ZIP_DEFLATED, ZipFile

import numpy as np
import pandas as pd


INDEX = '000300.XSHG'
GROUP_LEVELS = {'sector': 'sw_l1', 'industry': 'sw_l2', 'subindustry': 'sw_l3'}
PRICE_FIELDS = {'amount': 'money', 'limit_up': 'high_limit', 'limit_down': 'low_limit'}


def batches(values, size):
    for i in range(0, len(values), size):
        yield values[i:i + size]


def progress(stage, **values):
    print(json.dumps(dict(stage=stage, **values)), flush=True)


def matrix(raw, field, dates, codes):
    panel_type = getattr(pd, 'Panel', None)
    if panel_type is not None and isinstance(raw, panel_type):
        frame = raw[field]
    elif 'code' in raw.columns:
        frame = raw.pivot(index='time', columns='code', values=field)
    elif len(codes) == 1:
        frame = raw[[field]].rename(columns={field: codes[0]})
    else:
        raise ValueError('Unexpected get_price data layout: ' + str(raw.columns))
    return frame.reindex(index=pd.DatetimeIndex(dates), columns=codes).values


def delisting_names(finance, query, codes, dates):
    st_table = finance.STK_NAME_HISTORY
    result = np.zeros((len(dates), len(codes)), dtype=bool)
    lookup = {code: i for i, code in enumerate(codes)}
    ids = finance.run_query(query(st_table.code).filter(st_table.new_name.like('%退%')).distinct())
    if len(ids) >= 3000:
        raise ValueError('Possible truncation of delisting-name security query')
    selected = sorted(lookup.keys() & set(ids['code']))
    for subset in batches(selected, 100):
        names = finance.run_query(query(st_table.id, st_table.code, st_table.new_name, st_table.start_date)
                                  .filter(st_table.code.in_(subset)))
        if len(names) >= 3000:
            raise ValueError('Possible truncation of name history')
        names = names.dropna(subset=['start_date']).sort_values(['code', 'start_date', 'id'])
        for code, rows in names.groupby('code'):
            j = lookup[code]
            for row in rows.itertuples(index=False):
                start = np.searchsorted(dates, pd.Timestamp(row.start_date).strftime('%Y-%m-%d'))
                result[start:, j] = '退' in str(row.new_name)
    return result


def industry_groups(api, mode, codes, dates):
    groups = np.full((len(dates), len(codes)), -1, dtype=np.int16)
    if not codes:
        return groups
    labels = {}
    positions = {code: i for i, code in enumerate(codes)}
    level = GROUP_LEVELS[mode]
    history = api.get_history_industry(level, securities=codes)
    history = history.dropna(subset=['start_date']).sort_values(['start_date', 'stock', 'code'])
    for record in history.itertuples(index=False):
        if record.stock not in positions:
            continue
        begin = np.searchsorted(dates, str(record.start_date)[:10])
        end = len(dates) if pd.isnull(record.end_date) else np.searchsorted(
            dates, str(record.end_date)[:10], side='right')
        groups[begin:end, positions[record.stock]] = labels.setdefault(record.code, len(labels))
    return groups


def latest_groups(groups, panel):
    known = (groups >= 0) & panel.listed
    rows = np.where(known, np.arange(len(groups))[:, None], -1).max(axis=0)
    values = np.where(rows >= 0, groups[rows, np.arange(groups.shape[1])], -1)
    return np.broadcast_to(values, groups.shape)


def pricing(api, dates, codes, stock, columns, need_st):
    shape = (len(dates), len(codes))
    bars = {name: np.empty(shape) for name in columns | {'factor'}}
    bars.update(status=np.empty(shape, dtype=np.uint8), has_limit=np.empty(shape, dtype=bool))
    st = np.zeros(shape, dtype=bool)
    dates = pd.DatetimeIndex(dates)
    kwargs = dict(start_date=dates[0].strftime('%Y-%m-%d'), end_date=dates[-1].strftime('%Y-%m-%d'))
    names = {k: PRICE_FIELDS.get(k, k) for k in sorted(columns)}
    for batch in batches(list(range(len(codes))), 180):
        symbols = [codes[j] for j in batch]
        cols = slice(batch[0], batch[-1] + 1)
        raw = api.get_price(symbols, fq=None, fields=list(names.values()) + ['paused'], panel=False,
                            skip_paused=False, **kwargs)
        for name, field in names.items():
            bars[name][:, cols] = matrix(raw, field, dates, symbols)
        paused = matrix(raw, 'paused', dates, symbols)
        del raw
        status = np.where(np.isfinite(bars['open'][:, cols]) & np.isfinite(bars['close'][:, cols]),
                          np.where(paused == 0, 1, 2), 0)
        bars['status'][:, cols] = status
        adj = api.get_price(symbols, fq='post', fields=['factor'], panel=False, skip_paused=False, **kwargs)
        factor = matrix(adj, 'factor', dates, symbols)
        with np.errstate(invalid='ignore'):
            if np.any((status == 1) & (~np.isfinite(factor) | (factor <= 0))):
                raise ValueError('Missing or nonpositive adjustment factor on trading bars')
        bars['factor'][:, cols] = factor
        del adj, factor
        up, down = bars['limit_up'][:, cols], bars['limit_down'][:, cols]
        with np.errstate(invalid='ignore'):
            bars['has_limit'][:, cols] = (np.isfinite(up) & np.isfinite(down) & (up > 0) & (down > 0)
                                           & ~((np.abs(up - 10000.0) < 1e-6) & (np.abs(down - 0.01) < 1e-6)))
        stock_columns = [j for j in batch if stock[j]]
        if stock_columns:
            stock_codes = [codes[j] for j in stock_columns]
            risk = api.get_extras('is_st', stock_codes, **kwargs)
            st[:, stock_columns] = risk.reindex(index=dates, columns=stock_codes).fillna(False).values
    if need_st:
        bars['is_st'] = st
    return bars, st


def capitalization(jqdata, api, fields, dates, codes, stock):
    columns = {'cap': 'market_cap', 'circ_cap': 'circulating_market_cap'}
    requested = sorted(fields.intersection(columns))
    if not requested:
        return {}
    result = {name: np.full((len(dates), len(codes)), np.nan) for name in requested}
    try:
        valuation = jqdata.valuation
        fundamentals = getattr(api, 'get_fundamentals', None) or jqdata.get_fundamentals
        for batch in batches(list(np.flatnonzero(stock)), 1000):
            symbols = [codes[j] for j in batch]
            query = jqdata.query(valuation.code, *[getattr(valuation, columns[k]) for k in requested])
            query = query.filter(valuation.code.in_(symbols))
            for t, day in enumerate(dates):
                frame = fundamentals(query, date=str(day)).set_index('code').reindex(symbols)
                for name in requested:
                    values = np.asarray(frame[columns[name]], dtype=float) * 1e8
                    result[name][t, batch] = np.where(values > 0, values, np.nan)
    except (AttributeError, KeyError, TypeError) as error:
        raise ValueError('JoinQuant valuation data unavailable for ' + ', '.join(requested)) from error
    return result


def run_plan(plan, output, jqdata, api):
    namespace = {}
    exec(compile(plan['core_source'], 'factor_core.py', 'exec'), namespace)
    core = SimpleNamespace(**{key: value for key, value in namespace.items() if not key.startswith('__')})
    if not plan['runs']:
        raise ValueError('Plan has no runs')
    runs = []
    for run in plan['runs']:
        if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]*', run['run_id']):
            raise ValueError('Invalid run ID ' + run['run_id'])
        runs.append((core.settings(run), core.Factor(run['factor_toml'], run.get('params', []))))
    if len({config['run_id'] for config, _ in runs}) != len(runs):
        raise ValueError('Duplicate run IDs')
    end = max(config['end_date'] for config, _ in runs)
    calendar = np.asarray([str(d)[:10] for d in jqdata.get_trade_days(start_date='2005-01-04', end_date=end)])
    windows = [core.panel_window(calendar, config, factor.warmup_days) for config, factor in runs]
    union_start = min(window.start for window, _, _ in windows)
    dates = calendar[union_start:max(window.stop for window, _, _ in windows)]
    universes = {config['universe'] for config, _ in runs}
    membership = {}
    for (config, _), (window, _, _) in zip(runs, windows):
        if config['universe'] == '000300.SH':
            for day in calendar[window]:
                if day not in membership:
                    membership[day] = set(api.get_index_stocks(INDEX, date=str(day)))
    index_codes = set().union(*membership.values())
    types = (['stock'] if universes & {'000300.SH', 'all-stock'} else [])
    if 'all-etf' in universes:
        types.append('etf')
    if not index_codes and universes == {'000300.SH'}:
        raise ValueError('Missing CSI 300 membership')
    info = api.get_all_securities(types=types)
    listing = pd.to_datetime(info.start_date)
    delisted = pd.to_datetime(info.end_date)
    info = info[(listing <= pd.Timestamp(end)) & (delisted.isnull() | (delisted >= pd.Timestamp(dates[0])))]
    valid = set(index_codes)
    for universe, kind in (('all-stock', 'stock'), ('all-etf', 'etf')):
        if universe in universes:
            valid.update(info.index[info.type == kind])
    codes = sorted(valid.intersection(info.index), key=core.sort_key)
    if not codes:
        raise ValueError('Empty JoinQuant universe')
    info = info.loc[codes]
    stock = (info.type == 'stock').values
    stock_codes = [code for code, is_stock in zip(codes, stock) if is_stock]
    listing = np.asarray(info.start_date, dtype='datetime64[D]')
    delisting = np.asarray(info.end_date, dtype='datetime64[D]') + np.timedelta64(1, 'D')
    pos = {code: i for i, code in enumerate(codes)}
    index_member = np.zeros((len(dates), len(codes)), dtype=bool) if membership else None
    for row, day in enumerate(dates):
        if day in membership:
            index_member[row, [pos[code] for code in membership[day] if code in pos]] = True
    del membership
    modes = {config['neutralize'] for config, _ in runs}
    for _, factor in runs:
        modes.update(factor.group_levels)
    industries = {}
    for mode in sorted(modes.intersection(GROUP_LEVELS)):
        groups = industry_groups(api, mode, stock_codes, dates)
        if np.all(stock):
            industries[mode] = groups
        else:
            expanded = np.full((len(dates), len(codes)), -1, dtype=np.int16)
            expanded[:, stock] = groups
            industries[mode] = expanded
        del groups
    fields = set().union(*(factor.fields for _, factor in runs))
    columns = core.required_bars(fields, {config['exec_price'] for config, _ in runs})
    bars, st = pricing(api, dates, codes, stock, columns, 'is_st' in fields)
    bars.update(capitalization(jqdata, api, fields, dates, codes, stock))
    names = delisting_names(jqdata.finance, jqdata.query, stock_codes, dates) if stock_codes else None
    normal_st = ~st
    bars['normal'] = normal_st.copy() if names is not None else normal_st
    if names is not None:
        bars['normal'][:, stock] &= ~names
    del st, names
    bench_fields = sorted(fields.intersection({'bench_open', 'bench_close', 'bench_amount'}))
    if bench_fields:
        source_fields = ['money' if name == 'bench_amount' else name[6:] for name in bench_fields]
        frame = api.get_price(INDEX, fq=None, fields=source_fields,
                              start_date=str(dates[0]), end_date=str(dates[-1]))
        for name, column in zip(bench_fields, source_fields):
            bars[name] = matrix(frame, column, dates, [INDEX]).ravel()
    metadata = dict(python=sys.version.split()[0], numpy=np.__version__, pandas=pd.__version__,
                    calendar_start=str(dates[0]), calendar_end=str(dates[-1]), securities=len(codes),
                    factor_source='post_factor', industry_sources={k: GROUP_LEVELS[k] for k in industries})
    progress('market_data_ready', **metadata)
    with ZipFile(output, 'w', ZIP_DEFLATED) as bundle:
        bundle.writestr('metadata.json', json.dumps(metadata))
        for (config, factor), (window, obs, first) in zip(runs, windows):
            rows = slice(window.start - union_start, window.stop - union_start)
            if config['universe'] == '000300.SH':
                member = index_member[rows]
                keep = member.any(axis=0)
            else:
                member = None
                keep = ~stock if config['universe'] == 'all-etf' else stock
            if not np.any(keep):
                raise ValueError('Empty universe for ' + config['run_id'])
            cols = slice(None) if np.all(keep) else keep
            needed = core.required_bars(factor.fields, [config['exec_price']])
            needed.update(factor.fields, ('factor', 'status', 'has_limit', 'normal'))
            run_bars = {name: values[rows] if values.ndim == 1 else values[rows, cols]
                        for name, values in bars.items() if name in needed}
            panel = core.MarketPanel(dates[rows], [c for c, included in zip(codes, keep) if included],
                                     listing[cols], delisting[cols], run_bars, factor.fields, config['exec_price'])
            del run_bars
            mask = panel.universe(config, True if member is None else member[:, cols])
            levels = {k: industries[k][rows, cols] for k in factor.group_levels}
            signal = factor.evaluate(panel.fields, mask, panel.adj_factor, levels,
                                     start=obs, calendar_offset=union_start + rows.start)
            del levels
            panel.fields.clear()
            mode = config['neutralize']
            groups = industries[mode][rows, cols] if mode in industries else None
            variants = [('jq_native', panel.normal, groups)]
            if plan.get('include_attribution') and groups is not None:
                variants.extend([('jq_sw2021_backfill', panel.normal, latest_groups(groups, panel)),
                                 ('jq_is_st_only', normal_st[rows, cols], groups)])
            for variant, normal, group in variants:
                report = core.simulate(panel, signal, mask, normal, group, obs, first, config)
                bundle.writestr(variant + '/' + config['run_id'] + '.json',
                                json.dumps(report, allow_nan=False, separators=(',', ':')))
                progress('evaluation', run=config['run_id'], variant=variant, daily_rows=len(report['daily']))
                del report
            del panel, signal, mask, groups, variants


def main():
    default = globals().get('WORK_DIR', '.')
    parser = argparse.ArgumentParser()
    parser.add_argument('--plan', default=os.path.join(default, 'input.dat'))
    parser.add_argument('--out', default=os.path.join(default, 'output.dat'))
    args = parser.parse_args([] if 'WORK_DIR' in globals() else None)
    with open(args.plan, encoding='utf-8') as stream:
        plan = json.load(stream)
    import jqdata
    from jqdata import apis

    run_plan(plan, args.out, jqdata, apis)


if __name__ == '__main__':
    main()
