import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from argparse import Namespace
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import numpy as np

from factor_core import (
    Factor, MarketPanel, METRICS, MISSING, VARIANTS, cross, evaluate_op, portfolio,
    rolling, settings, simulate,
)
from factor_reconcile import plan


class FactorTest(unittest.TestCase):
    def test_parser_warmup_and_operators(self):
        spec = """
# Window and one step with a multiline basic string
[params]
window = 5 # trading days
coefficient = 2.0
[steps]
changes = 'ts_ret(adj_close, 1)'
avg = "ts_mean(changes, window)"
unused = "ts_delay(raw_close, 252)"
output = """
        spec += '"""\n where(!is_st && (avg >= 0 || avg < 0), +avg * coefficient, 0)\n"""'
        factor = Factor(spec, ['window=3', 'coefficient=3.0'])
        self.assertEqual(factor.warmup_days, 4)
        self.assertEqual(factor.fields, {'adj_close', 'is_st'})
        mask = np.ones((6, 2), dtype=bool)
        close = np.tile(np.array([1., 2., 4., 8., 16., 32.])[:, None], (1, 2))
        status = np.zeros(mask.shape, dtype=np.uint8)
        status[-1] = [1, MISSING]
        expected = [[np.nan, np.nan]] * 2 + [[3, 3]] * 3 + [[0, np.nan]]
        np.testing.assert_allclose(factor.evaluate({'adj_close': close, 'is_st': status}, mask), expected)
        self.assertEqual(Factor(spec).warmup_days, 6)
        for invalid in ('window=3.0', 'window=0', 'unknown=3'):
            with self.assertRaises(ValueError):
                Factor(spec, [invalid])
        with self.assertRaises(ValueError):
            Factor('[steps]\noutput = "adj_close + 1"')
        with self.assertRaises(ValueError):
            Factor('[steps]\noutput = "ts_rank(adj_close, 1 + 2)"')

        cases = [
            ('+', (2, 3), 5), ('-', (2, 3), -1), ('neg', (2,), -2),
            ('*', (2, 3), 6), ('/', (6, 3), 2), ('/', (1, 1e-12), np.nan),
            ('>', (2, 2), 0), ('>=', (2, 2), 1), ('<', (2, 3), 1),
            ('<=', (np.nan, 3), 2), ('&&', (0, MISSING), 2),
            ('||', (1, MISSING), 2), ('!', (1,), 0), ('!', (MISSING,), 2),
            ('where', (MISSING, 2, 3), np.nan), ('abs', (-3,), 3), ('max', (-2, 1), 1),
            ('min', (2, np.nan), np.nan), ('clip', (10, -2, 3), 3),
            ('clip', (10, 3, -2), np.nan), ('sign', (-0.,), 0),
            ('log1p', (0,), 0), ('log1p', (-1,), np.nan), ('sqrt', (4,), 2),
            ('power', (-2, 2), -4), ('power', (0, 0), np.nan), ('power', (np.nan, 0), np.nan),
        ]
        with np.errstate(divide='ignore', invalid='ignore'):
            for op, args, value in cases:
                with self.subTest(operator=op, args=args):
                    np.testing.assert_allclose(evaluate_op(op, args, None), value)
        precedence = Factor('[steps]\noutput = "list_days + -2 * (8 / 4)"')
        self.assertEqual(precedence.evaluate({'list_days': np.array([[14.]])}, [[True]])[0, 0], 10)

        data = np.array([[1.], [np.nan], [3.], [np.nan], [5.], [6.]])
        for op, days, expected in (
                ('ts_delay', 2, 3), ('ts_delta', 2, 2), ('ts_ret', 2, 5 / 3 - 1),
                ('ts_mean', 5, 3), ('ts_std', 5, 2), ('ts_max', 5, 5), ('ts_min', 5, 1),
                ('ts_decay_linear', 5, 35 / 9), ('ts_rank', 5, 1), ('ts_corr', 5, 1)):
            with self.subTest(operator=op):
                result = rolling(data, days, op, 2 * data if op == 'ts_corr' else None)
                self.assertAlmostEqual(result[4, 0], expected)
                self.assertTrue(np.isnan(result[3, 0]))
        constant = np.full((5, 1), 0.1)
        self.assertEqual(rolling(constant, 5, 'ts_std')[-1, 0], 0)
        self.assertEqual(rolling(constant, 5, 'ts_rank')[-1, 0], .5)
        self.assertTrue(np.isnan(rolling(constant, 5, 'ts_corr', constant)[-1, 0]))

        x = np.array([[1., 2., 2., 4., 1000., -99., np.nan]])
        universe = np.array([[True] * 5 + [False, True]])
        np.testing.assert_allclose(cross(x, universe, 'cs_rank'),
                                   [[0., .375, .375, .75, 1., np.nan, np.nan]])
        clipped = np.array([1, 2, 2, 4, 2 + 3 * 1.4826])
        expected = (clipped - clipped.mean()) / clipped.std(ddof=1)
        np.testing.assert_allclose(cross(x, universe, 'cs_zscore')[0, :5], expected)
        self.assertAlmostEqual(cross(x, universe, 'cs_scale')[0, 4], 1000 / 1009)

    def test_market_panel_simulation(self):
        dates = np.array(['2024-01-0{}'.format(i) for i in range(1, 9)])
        codes = ['60000{}.SH'.format(i) for i in range(6)]
        shape = (len(dates), len(codes))
        opens = 10 + np.arange(len(dates))[:, None] * np.arange(1, 7)[None, :] / 10
        bars = dict(open=opens, close=opens + .1, low=opens - .2, high=opens + .2,
                    amount=(opens + .15) * 100, volume=np.full(shape, 100.),
                    limit_up=opens + 1, limit_down=opens - 1, factor=np.ones(shape),
                    status=np.ones(shape, dtype=np.uint8), has_limit=np.ones(shape, dtype=bool),
                    normal=np.ones(shape, dtype=bool))
        bars['limit_up'][1, 2] = opens[1, 2]
        bars['limit_down'][2, 5] = opens[2, 5]
        bars['status'][2, 0] = 2
        groups = np.tile([0, 0, 0, 1, 1, 1], (len(dates), 1))
        signal = np.tile([1., 2., 3., 100., 101., 102.], (len(dates), 1))
        signal[1] *= -1
        config = settings(dict(start_date=dates[1], end_date=dates[-1], decay=3,
                               snapshot_dates=[dates[0]], booksize=1000.))
        listing = ['2020-01-01'] * 6
        delisting = [None] * 5 + [dates[3]]

        def evaluate(mode, **overrides):
            cfg = dict(config, exec_price=mode, **overrides)
            panel = MarketPanel(dates, codes, listing, delisting, bars, {'adj_vwap'}, mode)
            report = simulate(panel, signal, panel.trading, panel.normal, groups, 0, 0, cfg)
            return panel, report

        panel, result = evaluate('open')
        self.assertTrue(panel.up[1, 2] and panel.down[2, 5] and panel.suspended[2, 0] and panel.delisted[3, 5])
        self.assertEqual(panel.prices[2, 0], bars['close'][1, 0])
        self.assertEqual(panel.prices[3, 5], bars['close'][2, 5])
        self.assertEqual(list(result['snapshots'][dates[0]].values()), [-1, 0, 1, -1, 0, 1])
        self.assertEqual(result['daily'][0]['two_sided_turnover'], .16)
        for field in ('limit_up_blocked_count', 'limit_down_blocked_count', 'suspended_blocked_count'):
            self.assertGreater(result['constraints'][field], 0)
        self.assertEqual([q['label'] for q in result['quantiles']['buckets']], ['Q1', 'Q2', 'Q3', 'Q4', 'Q5'])
        rows = result['daily']
        metrics = result['portfolio']
        self.assertAlmostEqual(metrics['two_sided_turnover'],
                               sum(r['two_sided_turnover'] for r in rows[1:]) / (len(rows) - 1))
        self.assertAlmostEqual(metrics['margin_bps'], sum(r['excess_pnl'] for r in rows[1:]) /
                               sum(r['two_sided_turnover'] * 1000 for r in rows[1:]) * 10000)
        self.assertAlmostEqual(metrics['fitness'], metrics['ir'] * np.sqrt(
            abs(metrics['ann_excess_return']) / max(metrics['two_sided_turnover'], .125)))
        build = dict(rows[0], two_sided_turnover=.75)
        self.assertEqual(portfolio([build] + rows[1:], 1000, True), metrics)
        self.assertNotEqual(metrics['two_sided_turnover'],
                            portfolio([build] + rows[1:], 1000, False)['two_sided_turnover'])
        vwap, other = evaluate('vwap', quantiles=False)
        self.assertFalse(vwap.up[1, 2] or vwap.down[2, 5])
        self.assertAlmostEqual(vwap.prices[1, 2], opens[1, 2] + .15)
        self.assertNotEqual(other['daily'][0]['raw_pnl'], rows[0]['raw_pnl'])
        self.assertIsNone(other['quantiles'])


class PlanTest(unittest.TestCase):
    def test_qfactor_receives_a_temporary_read_only_market_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            market = root / '行情 "snapshot"'
            market.mkdir()
            factor = root / 'example.toml'
            spec = '[steps]\noutput = "raw_close / pre_close"\n'
            factor.write_text(spec, encoding='utf-8')
            args = Namespace(
                data_root=market, out=root / 'out', start='2024-01-02', end='2024-01-03',
                universe='000300.SH', min_list_days=60, neutralize='none', exec_price='open',
                truncation=.08, decay=1, booksize=1000., ic_horizon=1, no_quantiles=True,
                snapshot_date=None, param=[], factor=[str(factor)], qfactor_bin=root / 'qfactor',
            )
            config_paths = []

            def run_qfactor(command, **kwargs):
                self.assertEqual(command[1:5], ['eval', '-', '--no-save', '--config'])
                config_path = Path(command[5])
                config_paths.append(config_path)
                with config_path.open('rb') as file:
                    self.assertEqual(tomllib.load(file), {'paths': {
                        'home_dir': 'home', 'market_dir': str(market.resolve()),
                        'market_read_only': True,
                    }})
                self.assertTrue(config_path.is_absolute())
                self.assertFalse((config_path.parent / 'home').exists())
                self.assertEqual(kwargs['input'], spec)
                raise subprocess.CalledProcessError(1, command)

            with (patch('factor_reconcile.ParquetSnapshot'),
                  patch('factor_reconcile.LocalMarket'),
                  patch('factor_reconcile.subprocess.run', side_effect=run_qfactor)):
                with self.assertRaises(subprocess.CalledProcessError):
                    plan(args)

            self.assertEqual(len(config_paths), 1)
            self.assertFalse(config_paths[0].parent.exists())
            self.assertEqual(list(market.iterdir()), [])

    def test_plan_runs_real_qfactor_without_default_study(self):
        repo_root = Path(__file__).resolve().parents[2]
        candidates = [os.environ.get('QFACTOR_BIN')]
        target_dir = os.environ.get('CARGO_TARGET_DIR')
        if target_dir:
            candidates.append(str(Path(target_dir) / 'debug' / 'qfactor'))
            candidates.append(str(Path(target_dir) / 'release' / 'qfactor'))
        candidates.extend([
            str(repo_root / 'target' / 'debug' / 'qfactor'),
            str(repo_root / 'target' / 'release' / 'qfactor'),
            shutil.which('qfactor'),
        ])
        qfactor_bin = next((Path(p) for p in candidates if p and Path(p).is_file()), None)
        if qfactor_bin is None:
            self.skipTest('qfactor binary not found')

        import pyarrow as pa
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            market = root / 'market'
            (market / 'data' / 'daily_bar').mkdir(parents=True)
            days = [date(1990, 12, 19)] + [date(2024, 1, d) for d in (2, 3, 4, 5, 8, 9)]
            codes = [f'6000{i:02d}.SH' for i in range(12)]
            dec4 = pa.decimal64(18, 4)
            dec8 = pa.decimal64(18, 8)
            dec10 = pa.decimal64(18, 10)

            def write_table(rel, cols, nullable=()):
                schema = pa.schema([
                    pa.field(name, arr.type, nullable=(name in nullable))
                    for name, arr in cols.items()
                ])
                table = pa.Table.from_arrays(list(cols.values()), schema=schema)
                target = market / rel
                pq.write_table(table, target, compression='zstd')
                raw = target.read_bytes()
                return dict(
                    path=rel,
                    row_count=table.num_rows,
                    byte_size=len(raw),
                    sha256=hashlib.sha256(raw).hexdigest(),
                )

            cal_entry = write_table(
                'data/trading_calendar.parquet',
                {'trade_date': pa.array(days, type=pa.date32())},
            )
            sec_ids = ['000300.SH'] + codes
            sec_entry = write_table(
                'data/security_info.parquet',
                {
                    'security_id': pa.array(sec_ids, type=pa.string()),
                    'security_type': pa.array(['Index'] + ['Stock'] * len(codes), type=pa.string()),
                    'exchange': pa.array(['SSE'] * len(sec_ids), type=pa.string()),
                    'board': pa.array(['Index'] + ['Main'] * len(codes), type=pa.string()),
                    'display_name': pa.array(sec_ids, type=pa.string()),
                    'list_date': pa.array([days[0]] + [date(2020, 1, 2)] * len(codes), type=pa.date32()),
                    'delist_date': pa.array([None] * len(sec_ids), type=pa.date32()),
                    'tick_size': pa.array([None] + [Decimal('0.0100')] * len(codes), type=dec4),
                    'min_order_qty': pa.array([None] + [100] * len(codes), type=pa.int32()),
                    'order_qty_step': pa.array([None] + [100] * len(codes), type=pa.int32()),
                    'settlement_cycle': pa.array([''] + ['T+1'] * len(codes), type=pa.string()),
                    'fee_type': pa.array([''] + ['Stock'] * len(codes), type=pa.string()),
                },
                nullable=('delist_date', 'tick_size', 'min_order_qty', 'order_qty_step'),
            )
            ind_entry = write_table(
                'data/security_industry.parquet',
                {
                    'security_id': pa.array(codes, type=pa.string()),
                    'in_date': pa.array([date(2020, 1, 2)] * len(codes), type=pa.date32()),
                    'out_date': pa.array([None] * len(codes), type=pa.date32()),
                    'sector': pa.array(['银行' if i % 2 == 0 else '电子' for i in range(len(codes))], type=pa.string()),
                    'industry': pa.array(['股份制银行' if i % 2 == 0 else '半导体' for i in range(len(codes))], type=pa.string()),
                },
                nullable=('out_date',),
            )
            ca_entry = write_table(
                'data/corporate_action.parquet',
                {
                    'security_id': pa.array([], type=pa.string()),
                    'ex_date': pa.array([], type=pa.date32()),
                    'action_kind': pa.array([], type=pa.string()),
                    'cash_dividend_per_unit': pa.array([], type=dec8),
                    'share_multiplier': pa.array([], type=dec8),
                    'rights_ratio': pa.array([], type=dec8),
                    'rights_price': pa.array([], type=dec4),
                    'cum_adj_factor': pa.array([], type=dec10),
                },
            )
            trade_days = days[1:]
            idx_entry = write_table(
                'data/index_daily_bar.parquet',
                {
                    'index_id': pa.array(['000300.SH'] * len(trade_days), type=pa.string()),
                    'trade_date': pa.array(trade_days, type=pa.date32()),
                    'pre_close': pa.array([Decimal('3000.0000')] * len(trade_days), type=dec4),
                    'open': pa.array([Decimal('3000.0000')] * len(trade_days), type=dec4),
                    'high': pa.array([Decimal('3010.0000')] * len(trade_days), type=dec4),
                    'low': pa.array([Decimal('2990.0000')] * len(trade_days), type=dec4),
                    'close': pa.array([Decimal('3005.0000')] * len(trade_days), type=dec4),
                    'volume': pa.array([100000] * len(trade_days), type=pa.int64()),
                    'amount': pa.array([Decimal('300000000.0000')] * len(trade_days), type=dec4),
                },
            )
            cons_entry = write_table(
                'data/index_constituent.parquet',
                {
                    'index_id': pa.array(['000300.SH'] * len(codes), type=pa.string()),
                    'security_id': pa.array(codes, type=pa.string()),
                    'in_date': pa.array([trade_days[0]] * len(codes), type=pa.date32()),
                    'out_date': pa.array([None] * len(codes), type=pa.date32()),
                },
                nullable=('out_date',),
            )
            bar_rows = []
            for s_idx, code in enumerate(codes):
                for d_idx, d in enumerate(trade_days):
                    pre = Decimal(f'{10 + s_idx}.{10 + d_idx * (s_idx + 1) % 70:02d}00')
                    px = Decimal(f'{10 + s_idx}.{12 + (d_idx + 1) * (s_idx + 2) % 70:02d}00')
                    bar_rows.append((code, d, pre, px))
            part_meta = write_table(
                'data/daily_bar/2024.parquet',
                {
                    'security_id': pa.array([r[0] for r in bar_rows], type=pa.string()),
                    'trade_date': pa.array([r[1] for r in bar_rows], type=pa.date32()),
                    'pre_close': pa.array([r[2] for r in bar_rows], type=dec4),
                    'open': pa.array([r[3] for r in bar_rows], type=dec4),
                    'high': pa.array([r[3] + Decimal('0.2000') for r in bar_rows], type=dec4),
                    'low': pa.array([r[3] - Decimal('0.2000') for r in bar_rows], type=dec4),
                    'close': pa.array([r[3] for r in bar_rows], type=dec4),
                    'volume': pa.array([10000] * len(bar_rows), type=pa.int64()),
                    'amount': pa.array([r[3] * 10000 for r in bar_rows], type=dec4),
                    'trade_status': pa.array(['Trading'] * len(bar_rows), type=pa.string()),
                    'risk_status': pa.array(['Normal'] * len(bar_rows), type=pa.string()),
                    'has_price_limit': pa.array([True] * len(bar_rows), type=pa.bool_()),
                    'limit_up': pa.array([r[2] + Decimal('1.0000') for r in bar_rows], type=dec4),
                    'limit_down': pa.array([r[2] - Decimal('1.0000') for r in bar_rows], type=dec4),
                },
            )
            manifest = {
                'schema_version': 1,
                'generated_at': '2024-01-10T00:00:00Z',
                'calendar_start_date': '1990-12-19',
                'latest_trade_date': trade_days[-1].isoformat(),
                'tables': {
                    'trading_calendar': cal_entry,
                    'security_info': sec_entry,
                    'security_industry': ind_entry,
                    'corporate_action': ca_entry,
                    'index_daily_bar': idx_entry,
                    'index_constituent': cons_entry,
                    'daily_bar': {
                        'row_count': part_meta['row_count'],
                        'partitions': [dict(year=2024, **part_meta)],
                    },
                },
            }
            (market / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
            factor = root / 'common.toml'
            factor.write_text("[steps]\noutput = 'raw_close / pre_close'\n", encoding='utf-8')
            out = root / 'out'
            cli = Path(__file__).with_name('factor_reconcile.py')
            subprocess.run(
                [
                    sys.executable, str(cli), 'plan',
                    '--data-root', str(market),
                    '--out', str(out),
                    '--factor', str(factor),
                    '--qfactor-bin', str(qfactor_bin),
                    '--start', '2024-01-03',
                    '--end', '2024-01-09',
                    '--universe', '000300.SH',
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            verification = json.loads((out / 'local_core_verification.json').read_text(encoding='utf-8'))
            self.assertTrue(verification['passed'])
            self.assertLess(verification['max_abs_diff'], 1e-9)
            self.assertTrue((out / 'factor_eval_plan.json').is_file())


class CompareTest(unittest.TestCase):
    def test_compare_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            local = root / 'qsuite'
            local.mkdir()
            config = dict(run_id='sample', neutralize='sector', booksize=100.)
            plan = dict(runs=[config], include_attribution=True)
            verification = dict(passed=True, max_abs_diff=0)
            (root / 'factor_eval_plan.json').write_text(json.dumps(plan))
            (root / 'local_core_verification.json').write_text(json.dumps(verification))
            days = ('2021-12-10', '2021-12-13', '2021-12-14')

            def report(gap):
                daily = [dict(date=d, excess_pnl=i + gap, raw_pnl=i + gap, pool_count=10 + gap)
                         for i, d in enumerate(days)]
                result = {key: None for key in METRICS}
                return dict(result, config=config, daily=daily,
                            ic_series=[dict(obs_date=d, ic=i / 10, rank_ic=i / 10) for i, d in enumerate(days)],
                            portfolio={'excess_pnl': gap})

            a = {'600001.SH': 1, '600002.SH': 2, '600003.SH': 3, '600005.SH': 4}
            b = {'600001.XSHG': 1, '600002.XSHG': 3, '600003.XSHG': 5, '600006.XSHG': 7}
            (local / 'sample_report.json').write_text(json.dumps(report(0)))
            (local / 'sample_alpha.json').write_text(json.dumps({days[0]: a}))
            with ZipFile(root / 'jq_factor_bundle.zip', 'w') as bundle:
                bundle.writestr('metadata.json', '{}')
                for variant, gap in zip(VARIANTS, (4, 2, 3)):
                    bundle.writestr(variant + '/sample.json',
                                    json.dumps(dict(report(gap), snapshots={days[0]: b})))
            cli = Path(__file__).with_name('factor_reconcile.py')
            subprocess.run([sys.executable, str(cli), 'compare', '--out', str(root)],
                           check=True, capture_output=True)
            result = json.loads((root / 'factor_reconcile_report.json').read_text())
            self.assertEqual(result['local_core_verification'], verification)
            run = result['runs']['sample']
            self.assertEqual(run['deltas']['jq_native_minus_qsuite']['portfolio']['excess_pnl'], 4)
            self.assertEqual(run['fraction_of_native_gap_closed']['jq_sw2021_backfill']['portfolio']['excess_pnl'], .5)
            time_series = run['time_series']['jq_native']
            stats = time_series['corr_daily_excess_pnl']
            self.assertEqual(stats, dict(pearson=1., spearman=1., observations=3, mae=.04, rmse=.04))
            self.assertEqual(time_series['avg_pool_count']['from_2021_12_13']['joinquant_minus_qsuite'], 4)
            alpha = run['alpha_snapshots']['jq_native'][days[0]]
            self.assertEqual(alpha['pearson'], 1.)
            self.assertEqual(alpha['spearman'], 1.)
            self.assertEqual(alpha['qsuite_only'], ['600005.SH'])
            self.assertEqual(alpha['joinquant_only'], ['600006.SH'])
            self.assertEqual(alpha['top_5_alpha_discrepancies'][0],
                             dict(security='600003.SH', qsuite=3, joinquant=5, joinquant_minus_qsuite=2))


if __name__ == '__main__':
    unittest.main()
