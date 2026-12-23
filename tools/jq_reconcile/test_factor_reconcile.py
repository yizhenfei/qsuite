import ast
import hashlib
import json
import math
import os
import re
import time
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch
from zipfile import ZipFile

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))

from factor_core import (
    Factor, MarketPanel, METRICS, MISSING, VARIANTS, cross, evaluate_op, portfolio,
    rolling, settings, simulate,
)
from factor_reconcile import LocalMarket, plan, qsuite_eval, verification_for
from parquet_io import InMemorySnapshot


REPO = Path(__file__).resolve().parents[2]
FACTORS = sorted((REPO / 'factors').rglob('*.toml'))


def find_binary(name):
    target = Path(os.environ.get('CARGO_TARGET_DIR', REPO / 'target'))
    for profile in ('debug', 'release'):
        path = target / profile / name
        if path.is_file():
            return path.resolve()
    raise unittest.SkipTest(f'{name} binary not found')


class FactorTest(unittest.TestCase):
    def test_scalar_log_and_signed_power_exact_on_broadcast_panel(self):
        x = np.linspace(-.9999, 2., 262144).reshape(512, -1)
        expected = np.fromiter(map(math.log1p, x.flat), float, count=x.size).reshape(x.shape)
        np.testing.assert_array_equal(evaluate_op('log1p', (x,), None), expected)
        y = np.linspace(-1.3, 2., x.shape[1])
        expected = np.fromiter(
            (math.copysign(math.pow(abs(v), p), v) for v, p in np.broadcast(x, y)),
            float, count=x.size).reshape(x.shape)
        np.testing.assert_array_equal(evaluate_op('power', (x, y), None), expected)
        np.testing.assert_array_equal(evaluate_op('power', (x[::-1], y), None), expected[::-1])
        empty = np.empty((0, 5))
        self.assertEqual(evaluate_op('log1p', (empty,), None).shape, empty.shape)
        self.assertEqual(evaluate_op('power', (empty, 2.), None).shape, empty.shape)
        with np.errstate(all='ignore'):
            for base, exponent, expected in [
                (0., -1., np.nan), (-0., 1., 0.), (0., 0., np.nan), (-2., 2., -4.),
                (-4., .5, -2.), (np.nan, 0., np.nan), (1., np.nan, np.nan),
                (1e308, 2., math.inf), (-1e308, 2., -math.inf), (1e-300, 2., 0.),
            ]:
                np.testing.assert_equal(evaluate_op('power', (base, exponent), None), expected)
            np.testing.assert_equal(evaluate_op('log1p', (np.array([-2., -1., np.nan, 0., math.inf]),), None),
                                    [np.nan, np.nan, np.nan, 0., math.inf])

    def test_parser_warmup_and_operators(self):
        spec = """
# Window and one step with a multiline basic string
[params]
window = 5 # trading days
coefficient = 2.0
[steps]
changes = 'ts_ret(close, 1)'
avg = "ts_mean(changes, window)"
unused = "ts_delay(raw_close, 252)"
output = """
        spec += '"""\n where(!is_st && (avg >= 0 || avg < 0), +avg * coefficient, 0)\n"""'
        factor = Factor(spec, ['window=3', 'coefficient=3.0'])
        self.assertEqual(factor.warmup_days, 4)
        self.assertEqual(factor.fields, {'close', 'is_st'})
        mask = np.ones((6, 2), dtype=bool)
        close = np.tile(np.array([1., 2., 4., 8., 16., 32.])[:, None], (1, 2))
        status = np.zeros(mask.shape, dtype=np.uint8)
        status[-1] = [1, MISSING]
        expected = [[np.nan, np.nan]] * 2 + [[3, 3]] * 3 + [[0, np.nan]]
        np.testing.assert_allclose(factor.evaluate({'close': close, 'is_st': status}, mask), expected)
        self.assertEqual(Factor(spec).warmup_days, 6)
        for invalid in ('window=3.0', 'window=0', 'unknown=3'):
            with self.assertRaises(ValueError):
                Factor(spec, [invalid])
        with self.assertRaises(ValueError):
            Factor('[steps]\noutput = "close + 1"')
        with self.assertRaises(ValueError):
            Factor('[steps]\noutput = "ts_rank(close, 1 + 2)"')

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
        expected = (clipped - clipped.mean()) / clipped.std(ddof=0)
        np.testing.assert_allclose(cross(x, universe, 'cs_zscore')[0, :5], expected)
        np.testing.assert_allclose(
            cross(np.array([[1., 1., 1., 10.]]), np.array([[True] * 4]), 'cs_zscore')[0, 3],
            math.sqrt(3.0),
        )
        np.testing.assert_array_equal(
            cross(np.array([[5., 5.]]), np.array([[True, True]]), 'cs_zscore'),
            [[0., 0.]],
        )
        np.testing.assert_array_equal(
            cross(np.array([[3.]]), np.array([[True]]), 'cs_zscore'),
            [[0.]],
        )
        np.testing.assert_allclose(
            cross(np.array([[1e200, 2e200]]), np.array([[True, True]]), 'cs_zscore'),
            [[-1., 1.]],
        )
        self.assertAlmostEqual(cross(x, universe, 'cs_scale')[0, 4], 1000 / 1009)

    def test_repository_factors(self):
        self.assertGreaterEqual(len(FACTORS), 297)
        for path in FACTORS:
            with self.subTest(factor=path.stem):
                factor = Factor(path.read_text(encoding='utf-8'))
                self.assertEqual(factor.nodes[factor.output][2], 2)

    def test_remote_syntax(self):
        for name in ('factor_core.py', 'jq_factor_eval.py'):
            source = Path(__file__).with_name(name).read_text(encoding='utf-8')
            ast.parse(source, filename=name, feature_version=(3, 6))

    def test_types_and_windows(self):
        for expr in ('adj_close', 'adj_volume', 'pos(close)', 'bench_open', 'is_st', 'close + 0',
                     'ts_sma(close, 3, 4)', 'ts_sma(close, 3, 0)', 'ts_sma(close, 3.0, 1)',
                     'ts_regbeta_if(close, raw_close, is_st, 2)', 'ts_regbeta_if(close, open, is_st, 1)',
                     'ts_regbeta_if(close, open, 1 > 0, 2)', 'ts_product(volume, 3)', 'ts_wma(1, 2)',
                     'fill_nan(1, list_days)', 'fill_nan(close, 1)', 'to_raw_number(1) + list_days',
                     'cs_rank(bench_open)', 'cs_scale(is_st)', 'cs_rank(etf_share) + cs_rank(cap)'):
            with self.subTest(expr=expr), self.assertRaises(ValueError):
                Factor('[steps]\noutput = "' + expr + '"')
        for expr, expected in [('ts_sma(close, 3, 3)', 0), ('ts_sma(close, 252, 1)', 252),
                               ('ts_sma(ts_mean(volume, 4), 7, 2)', 22),
                               ('ts_regbeta_if(close, bench_open, is_st, 5)', 5)]:
            self.assertEqual(Factor('[steps]\noutput = "' + expr + '"').warmup_days, expected)
        self.assertEqual(settings(dict(start_date='2024-01-01', end_date='2024-01-03',
                                       universe='all-etf'))['neutralize'], 'market')

    def test_conversion_and_groups(self):
        mask = np.array([[True, True, True, True, False]])
        fields = dict(close=[[12., 8., 9., 10., 1.]], volume=[[3., 4., 5., 6., 7.]],
                      bench_open=[20.], bench_close=[np.nan], open=[[np.nan] * 5])
        adj = np.array([[3., 1., 1., 2., 1.]])
        levels = {k: [[1, 1, 2, -1, 1]] for k in ('sector', 'industry', 'subindustry')}

        def run(expr):
            return Factor('[steps]\noutput = "' + expr + '"').evaluate(fields, mask, adj, levels)

        for expr in ('close', 'to_raw_number(close)'):
            np.testing.assert_allclose(run(expr), [[4, 8, 9, 5, 1]])
        for expr in ('volume', 'to_raw_number(volume)'):
            np.testing.assert_allclose(run(expr), [[9, 4, 5, 12, 7]])
        np.testing.assert_allclose(run('cs_rank(close)'), [[0, 2/3, 1, 1/3, np.nan]])
        np.testing.assert_allclose(run('cs_scale(volume)'), np.array([[9, 4, 5, 12, np.nan]]) / 30)
        np.testing.assert_allclose(run('fill_nan(open, close)'), [[4, 8, 9, 5, np.nan]])
        np.testing.assert_allclose(run('to_raw_number(fill_nan(bench_close, bench_open)) + to_raw_number(close)'),
                                   [[24, 28, 29, 25, 21]])
        for level in levels:
            np.testing.assert_allclose(run('cs_ind_neutralize_' + level + '(close)'),
                                       [[-2, 2, 0, np.nan, np.nan]])
        result = run('where(and(gt(close, 0), or(lt(close, 0), not(le(close, 0)))), '
                     'safe_div(mul(add(close, close), 2), sub(close, neg(close))), where(ge(close, 0), 1, 0))')
        np.testing.assert_allclose(result, np.full(mask.shape, 2.))

    def test_extra_history_preserves_signal_bits(self):
        rng = np.random.RandomState(21)
        values = rng.uniform(.1, 1.2, (94, 4))
        values[::13, 1] = np.nan
        mask = np.ones(values.shape, dtype=bool)
        for expr in ('ts_mean', 'ts_std', 'ts_decay_linear', 'ts_product', 'ts_wma',
                     'ts_sumac_max', 'ts_sumac_min', 'ts_corr'):
            args = 'list_days, bench_close' if expr == 'ts_corr' else 'list_days'
            factor = Factor("[steps]\noutput = '{}({}, 7)'".format(expr, args))
            for extra in range(14):
                start = extra + 6
                fields = {'list_days': values, 'bench_close': values[:, 2]}
                full = factor.evaluate(fields, mask, start=start, calendar_offset=3)
                short = factor.evaluate({k: v[extra:] for k, v in fields.items()}, mask[extra:],
                                        start=6, calendar_offset=3 + extra)
                self.assertTrue(np.isnan(short[:6]).all())
                np.testing.assert_array_equal(full[start:].view('u8'), short[6:].view('u8'))

        factor = Factor("[steps]\na = 'ts_sma(ts_mean(close, 5), 7, 2)'\n"
                        "output = 'ts_delta(a, 3) + a + ts_sma(bench_close, 5, 1)'")
        fields = {'close': values, 'bench_close': values[:, 2]}
        for extra in (1, 9, 23):
            start = extra + factor.warmup_days
            full = factor.evaluate(fields, mask, start=start, calendar_offset=4)
            short = factor.evaluate({k: v[extra:] for k, v in fields.items()}, mask[extra:],
                                    start=factor.warmup_days, calendar_offset=4 + extra)
            self.assertTrue(np.isfinite(full[start:]).any())
            np.testing.assert_array_equal(full[start:].view('u8'), short[factor.warmup_days:].view('u8'))

    def test_rolling_gaps_ties_and_regression(self):
        values = np.array([2., np.nan, -3., 2., -3.])[:, None]
        mask = np.ones_like(values, dtype=bool)
        for op, expected in [('ts_argmax', 1), ('ts_argmin', 3), ('ts_product', 36), ('ts_sumac_max', 2),
                             ('ts_sumac_min', -2), ('ts_wma', (2*.9**4 - 3*.9**2 + 2*.9 - 3) /
                                                    (.9**4 + .9**2 + .9 + 1))]:
            factor = Factor('[steps]\noutput = "' + op + '(list_days, 5)"')
            result = factor.evaluate({'list_days': values}, mask)
            self.assertTrue(np.isnan(result[:-1]).all())
            self.assertAlmostEqual(result[-1, 0], expected)
        sma = Factor('[steps]\noutput = "ts_sma(close, 2, 1)"')
        np.testing.assert_allclose(sma.evaluate({'close': values}, mask).ravel(), [2, np.nan, -.5, .75, -1.125])
        beta = Factor('[steps]\noutput = "ts_regbeta_if(close, bench_open, is_st, 4)"')
        fields = dict(close=[[7], [999], [13], [100], [np.nan]], bench_open=[2, 3, 4, np.nan, 9],
                      is_st=[[1], [MISSING], [1], [0], [1]])
        np.testing.assert_allclose(beta.evaluate(fields, mask).ravel(), [np.nan]*3 + [3, np.nan])
        for op, expected in [('ts_std', np.sqrt(2)), ('ts_corr', 1)]:
            data = np.array([[1.], [3.]])
            self.assertAlmostEqual(rolling(data, 2, op, data if op == 'ts_corr' else None)[1, 0], expected)

    def test_joinquant_capitalization(self):
        with patch.dict(sys.modules, {'pandas': MagicMock()}):
            from jq_factor_eval import GROUP_LEVELS, capitalization
        self.assertEqual(GROUP_LEVELS['subindustry'], 'sw_l3')
        api, jqdata = MagicMock(), MagicMock()
        frame = api.get_fundamentals.return_value.set_index.return_value
        frame.reindex.return_value = {'market_cap': [1.5, 2.5], 'circulating_market_cap': [0., 1.25]}
        stock = np.array([True, False, True])
        result = capitalization(jqdata, api, {'cap', 'circ_cap'}, ['2024-01-03'], ['a', 'b', 'c'], stock)
        jqdata.valuation.code.in_.assert_called_once_with(['a', 'c'])
        self.assertEqual(api.get_fundamentals.call_args.kwargs['date'], '2024-01-03')
        np.testing.assert_allclose(result['cap'], [[1.5e8, np.nan, 2.5e8]])
        np.testing.assert_allclose(result['circ_cap'], [[np.nan, np.nan, 1.25e8]])
        with self.assertRaisesRegex(ValueError, 'valuation'):
            capitalization(None, None, {'cap'}, ['2024-01-03'], ['a', 'b', 'c'], stock)

    def test_capital_history(self):
        code = '600001.SH'
        dates = ['2024-01-0' + str(i) for i in range(1, 6)]
        snapshot = InMemorySnapshot(
            dates[-1], trading_calendar=[dict(trade_date=d) for d in dates],
            security_info=[dict(security_id=code, security_type='Stock', list_date='2020-01-01', delist_date=None)],
            security_industry=[dict(security_id=code, industry='I', in_date=dates[0], out_date=None)],
            share_capital=[dict(security_id=code, change_date=dates[i], total_shares=n, circulating_shares=m)
                           for i, n, m in [(1, 100, 0), (3, 200, 80)]],
            daily_bar=[dict(security_id=code, trade_date=d, risk_status='Normal', open=5, close=6,
                            limit_up=7, limit_down=4, has_price_limit=True, volume=100,
                            trade_status='Suspended' if d == dates[2] else 'Trading') for d in dates])
        config = settings(dict(universe='all-stock', start_date=dates[1], end_date=dates[-1], neutralize='none'))
        factor = Factor('[steps]\noutput = "cs_ind_neutralize_subindustry(circ_cap / cap)"')
        panel, mask, group, _, _ = LocalMarket(snapshot).load(config, factor)
        self.assertIsNone(group)
        np.testing.assert_allclose(panel.fields['cap'].ravel(), [np.nan, 600, np.nan, 1200, 1200])
        np.testing.assert_allclose(panel.fields['circ_cap'].ravel(), [np.nan]*3 + [480, 480])
        np.testing.assert_allclose(factor.evaluate(panel.fields, mask, panel.adj_factor, panel.groups).ravel(),
                                   [np.nan]*3 + [0, 0])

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
            panel = MarketPanel(dates, codes, listing, delisting, bars, {'vwap'}, mode)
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


class VerificationTest(unittest.TestCase):
    def verify(self, group, left, right, warmup=2):
        actual = dict.fromkeys((*METRICS, 'daily', 'ic_series'))
        expected = dict(actual, config={'warmup_days': 2})
        actual[group], expected[group] = left, right
        return verification_for(actual, expected, warmup)

    def test_scaled_money_only_accepts_roundoff(self):
        amt = 122804234.26
        for group, fields in {
            'constraints': ['intended_buy_amt', 'blocked_buy_amt'],
            'portfolio': ['excess_pnl'],
            'yearly_breakdown': ['excess_pnl'],
            'daily': ['excess_pnl', 'raw_pnl', 'cum_excess_pnl'],
        }.items():
            for field in fields:
                with self.subTest(group=group, field=field):
                    def sample(value):
                        row = {field: value}
                        return [row] if group in ('daily', 'yearly_breakdown') else row
                    result = self.verify(group, sample(math.nextafter(amt, math.inf)), sample(amt))
                    self.assertTrue(result['passed'])
                    self.assertGreater(result['max_abs_diff'], 1e-9)
                    self.assertTrue(self.verify(group, sample(-amt), sample(-amt + 2e-6))['passed'])
                    self.assertFalse(self.verify(group, sample(amt), sample(amt + .01))['passed'])
                    self.assertFalse(self.verify(group, sample(0.), sample(1e-8))['passed'])

    def test_strict_fields_and_diagnostics(self):
        for group, key in [('ic','mean'), ('rank_ic','std'), ('portfolio','fitness'),
                           ('portfolio','one_sided_turnover'), ('quantiles','top_bottom_spread_ann'),
                           ('constraints','limit_up_blocked_ratio'), ('ic','excess_pnl')]:
            self.assertFalse(self.verify(group, {key: 0.}, {key: 1e-9})['passed'])
            self.assertFalse(self.verify(group, {key: 1e8}, {key: 1e8 + 1e-6})['passed'])
        for group, left, right in [
            ('daily', [{'one_sided_turnover': 0.}], [{'one_sided_turnover': 1e-9}]),
            ('ic_series', [{'rank_ic': 1e-9}], [{'rank_ic': 0.}]),
            ('yearly_breakdown', [{'ir': 0.}], [{'ir': 1e-9}]),
            ('quantiles', {'buckets': [{'ann_excess_return': 0.}]},
                          {'buckets': [{'ann_excess_return': 1e-9}]}),
        ]:
            self.assertFalse(self.verify(group, left, right)['passed'])
        self.assertFalse(self.verify('constraints', {}, {'blocked_buy_amt': None})['passed'])
        result = self.verify('daily', [{'raw_pnl': 100.}], [{'raw_pnl': 99.}])
        info = result['checks']['daily']['violations']['/daily/0/raw_pnl']
        self.assertEqual((info['actual'], info['expected'], info['abs_error']), (100., 99., 1.))
        self.assertAlmostEqual(info['relative_error'], .01)
        self.assertFalse(self.verify('ic', {}, {}, warmup=3)['passed'])
        self.assertFalse(self.verify('daily', [], [{}])['passed'])
        for invalid in [math.nan, math.inf, -math.inf]:
            report = self.verify('portfolio', {'excess_pnl': invalid}, {'excess_pnl': 1.})
            self.assertFalse(report['passed'])
            json.dumps(report, allow_nan=False)


class PlanTest(unittest.TestCase):
    def test_qsuite_registers_before_evaluation(self):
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
                snapshot_date=None, param=[], factor=[str(factor)], qsuite_bin=root / 'qsuite',
                profile='prod', url='http://localhost', token='secret', study='signals',
            )
            cli = [str(args.qsuite_bin.resolve()), '--profile', 'prod', '--url', args.url,
                   '--study', 'signals', 'factor']
            folder = args.out / 'qsuite'
            report_path = folder / 'example_report.json'

            report = dict(config=dict(universe='all-stock'), daily=[])

            def run_cli(command, **kwargs):
                self.assertTrue(kwargs['check'])
                self.assertEqual(kwargs['env']['QSUITE_TOKEN'], 'secret')
                self.assertNotIn('secret', command)
                if command == [*cli, 'create', '-', '--json']:
                    self.assertEqual(kwargs['input'], spec)
                    return subprocess.CompletedProcess(command, 0, stdout='{"id":42}')
                if command == [*cli, 'attach', '42', '--json']:
                    return subprocess.CompletedProcess(command, 0, stdout='{"id":42}')
                self.assertEqual(command, [
                    *cli, 'eval', '42', '--wait', '--poll-ms', '100', '--out', str(report_path),
                    '--daily-csv', str(folder / 'example_daily.csv'),
                    '--ic-csv', str(folder / 'example_ic.csv'), '--min-list-days', '60',
                    '--neutralize', 'none', '--exec-price', 'open', '--truncation', '0.08',
                    '--decay', '1', '--booksize', '1000.0', '--ic-horizon', '1', '--no-quantiles',
                ])
                report_path.write_text(json.dumps(dict(status='succeeded', report=report)))

            with (patch('factor_reconcile.ParquetSnapshot'),
                  patch('factor_reconcile.LocalMarket') as market_class,
                  patch('factor_reconcile.subprocess.run', side_effect=run_cli) as run):
                market_class.return_value.calendar = np.array([args.start, args.end])
                with self.assertRaisesRegex(ValueError, 'study universe is all-stock'):
                    plan(args)
                self.assertEqual(run.call_count, 3)
            self.assertEqual(json.loads(report_path.read_text()), report)
            self.assertEqual(list(market.iterdir()), [])

    def test_qsuite_reuses_duplicate_and_already_attached_factor(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report_path = root / 'example_report.json'
            args = Namespace(
                qsuite_bin=root / 'qsuite', profile='prod', url='http://localhost',
                token='secret', study='signals',
            )
            config = dict(
                run_id='example', factor_toml='[steps]\noutput = "raw_close / pre_close"\n',
                min_list_days=60, neutralize='none', exec_price='open', truncation=.08,
                decay=1, booksize=1000., ic_horizon=1, quantiles=False, params=[],
            )
            cli = [str(args.qsuite_bin.resolve()), '--profile', 'prod', '--url', args.url,
                   '--study', 'signals', 'factor']
            report = dict(config=dict(universe='000300.SH'), daily=[])

            def run_cli(command, **kwargs):
                self.assertTrue(kwargs['check'])
                self.assertEqual(kwargs['env']['QSUITE_TOKEN'], 'secret')
                if command == [*cli, 'create', '-', '--json']:
                    raise subprocess.CalledProcessError(
                        1, command,
                        output=json.dumps({'error': {
                            'status': 409,
                            'code': 'conflict',
                            'message': 'factor #42 already exists (oriented algebraic match)',
                        }}),
                        stderr='',
                    )
                if command == [*cli, 'attach', '42', '--json']:
                    raise subprocess.CalledProcessError(
                        1, command,
                        output=json.dumps({'error': {
                            'status': 409,
                            'code': 'conflict',
                            'message': 'factor #42 is already attached to study signals',
                        }}),
                        stderr='',
                    )
                self.assertEqual(command, [
                    *cli, 'eval', '42', '--wait', '--poll-ms', '100', '--out', str(report_path),
                    '--daily-csv', str(root / 'example_daily.csv'),
                    '--ic-csv', str(root / 'example_ic.csv'), '--min-list-days', '60',
                    '--neutralize', 'none', '--exec-price', 'open', '--truncation', '0.08',
                    '--decay', '1', '--booksize', '1000.0', '--ic-horizon', '1', '--no-quantiles',
                ])
                report_path.write_text(json.dumps(dict(status='succeeded', report=report)))
                return subprocess.CompletedProcess(command, 0)

            with patch('factor_reconcile.subprocess.run', side_effect=run_cli) as run:
                actual = qsuite_eval(args, config, report_path)
                self.assertEqual(run.call_count, 3)
            self.assertEqual(actual, report)

    def test_plan_runs_real_qsuite_with_isolated_study(self):
        qsuite = find_binary('qsuite')
        import pyarrow as pa
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            market = root / 'market'
            (market / 'data' / 'daily_bar').mkdir(parents=True)
            days = [date(1990, 12, 19)] + [date(2024, 1, 2) + timedelta(days=i) for i in range(330)]
            codes = [f'6000{i:02d}.SH' for i in range(24)]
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
                    'industry': pa.array([f'I{i % 4}' for i in range(len(codes))]),
                    'subindustry': pa.array([f'S{i % 8}' for i in range(len(codes))]),
                },
                nullable=('out_date',),
            )
            trade_days = days[1:]
            ca_entry = write_table(
                'data/corporate_action.parquet',
                {
                    'security_id': pa.array(codes[:2]),
                    'ex_date': pa.array([trade_days[201], trade_days[-12]], type=pa.date32()),
                    'action_kind': pa.array(['Ordinary'] * 2),
                    'cash_dividend_per_unit': pa.array([0, 0], type=dec8),
                    'share_multiplier': pa.array([Decimal('1.3'), Decimal('1.1')], type=dec8),
                    'rights_ratio': pa.array([0, 0], type=dec8),
                    'rights_price': pa.array([0, 0], type=dec4),
                    'cum_adj_factor': pa.array([Decimal('1.3'), Decimal('1.1')], type=dec10),
                },
            )
            shares = write_table(
                'data/share_capital.parquet',
                {
                    'security_id': pa.array([c for c in codes for _ in range(2)]),
                    'change_date': pa.array([trade_days[0], trade_days[-8]] * len(codes), type=pa.date32()),
                    'total_shares': pa.array([10000000 + i * 55555 for i in range(2 * len(codes))]),
                    'circulating_shares': pa.array([i * 233333 for i in range(2 * len(codes))]),
                },
            )
            idx_entry = write_table(
                'data/index_daily_bar.parquet',
                {
                    'index_id': pa.array(['000300.SH'] * len(trade_days), type=pa.string()),
                    'trade_date': pa.array(trade_days, type=pa.date32()),
                    'pre_close': pa.array([Decimal('3000.0000')] * len(trade_days), type=dec4),
                    'open': pa.array([Decimal('3000.0000')] * len(trade_days), type=dec4),
                    'high': pa.array([Decimal('3010.0000')] * len(trade_days), type=dec4),
                    'low': pa.array([Decimal('2990.0000')] * len(trade_days), type=dec4),
                    'close': pa.array([2991 + i * 7 % 19 for i in range(len(trade_days))], type=dec4),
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
                pre = Decimal(10) + Decimal(s_idx % 3) / 10
                for t, d in enumerate(trade_days):
                    paused = (s_idx, t) in ((2, 315), (5, 320), (3, 325))
                    px = Decimal(10) + Decimal((s_idx % 3) * 10 + (t * (s_idx + 7) + t * t) % 61) / 100
                    close = px + Decimal((t * 31 + s_idx * 17) % 27 - 13) / 100
                    volume = 10000 + (t * 157 + s_idx * 347 + t * t * (s_idx + 2)) % 7901
                    if paused:
                        px, close, volume = pre, pre, 0
                    risk = 'ST' if s_idx == 8 and 317 <= t <= 323 else 'Normal'
                    bar_rows.append((code, d, pre, px, close, volume, risk))
                    pre = close
            part_meta = write_table(
                'data/daily_bar/2024.parquet',
                {
                    'security_id': pa.array([r[0] for r in bar_rows], type=pa.string()),
                    'trade_date': pa.array([r[1] for r in bar_rows], type=pa.date32()),
                    'pre_close': pa.array([r[2] for r in bar_rows], type=dec4),
                    'open': pa.array([r[3] for r in bar_rows], type=dec4),
                    'high': pa.array([r[3] + Decimal('0.1800') if r[5] else r[3] for r in bar_rows], type=dec4),
                    'low': pa.array([r[3] - Decimal('0.2000') if r[5] else r[3] for r in bar_rows], type=dec4),
                    'close': pa.array([r[4] for r in bar_rows], type=dec4),
                    'volume': pa.array([r[5] for r in bar_rows], type=pa.int64()),
                    'amount': pa.array([(r[3] + r[4]) * r[5] / 2 for r in bar_rows], type=dec4),
                    'trade_status': pa.array(['Trading' if r[5] else 'Suspended' for r in bar_rows], type=pa.string()),
                    'risk_status': pa.array([r[6] for r in bar_rows], type=pa.string()),
                    'has_price_limit': pa.array([True] * len(bar_rows), type=pa.bool_()),
                    'limit_up': pa.array([r[2] + Decimal('1.0000') for r in bar_rows], type=dec4),
                    'limit_down': pa.array([r[2] - Decimal('1.0000') for r in bar_rows], type=dec4),
                },
            )
            manifest = {
                'schema_version': 1,
                'generated_at': '2024-12-01T00:00:00Z',
                'calendar_start_date': '1990-12-19',
                'latest_trade_date': trade_days[-1].isoformat(),
                'tables': {
                    'trading_calendar': cal_entry,
                    'security_info': sec_entry,
                    'security_industry': ind_entry,
                    'corporate_action': ca_entry,
                    'share_capital': shares,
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
            factor.write_text(
                "[steps]\nratio = 'fill_nan(circ_cap / cap, 0) + raw_close / pre_close'\n"
                "output = 'where(not(is_st), clip(cs_zscore(close), -2, 2) + ratio, 0)'\n"
            )
            inputs = [factor] + FACTORS
            out = root / 'out'
            cli = Path(__file__).with_name('factor_reconcile.py')
            config = root / 'qsuited.toml'
            config.touch(mode=0o600)
            config.write_text(
                '[paths]\nhome_dir = "home"\nmarket_dir = "market"\nmarket_read_only = true\n'
                f'[binaries]\nqworker = {json.dumps(str(find_binary("qworker")))}\n'
            )
            env = {k: v for k, v in os.environ.items() if not k.startswith('QSUITE_')}
            env['QSUITE_CLIENT_CONFIG'] = str(root / 'client.toml')
            log = root / 'daemon.log'
            with log.open('w') as stderr, subprocess.Popen(
                [find_binary('qsuited'), '--config', config, '--bind', '127.0.0.1:0'],
                cwd=root, env=env, stderr=stderr,
            ) as server:
                try:
                    for _ in range(300):
                        match = re.search(r'qsuited listening on (127\.0\.0\.1:\d+)', log.read_text())
                        if match or server.poll() is not None:
                            break
                        time.sleep(.1)
                    self.assertIsNotNone(match, log.read_text())
                    url = 'http://' + match[1]
                    start, end = trade_days[-21], trade_days[-2]
                    subprocess.run([
                        qsuite, '--url', url, 'study', 'create', '--name', 'signals',
                        '--template', 'standard_2seg', '--universe', '000300.SH',
                        '--segment', f'{start}:{end}', '--segment', f'{trade_days[-1]}:',
                    ], cwd=root, env=env, check=True, stdout=subprocess.DEVNULL)
                    subprocess.run([
                        sys.executable, str(cli), 'plan', '--data-root', str(market),
                        '--out', str(out), '--qsuite-bin', str(qsuite), '--url', url,
                        '--study', 'signals', '--start', str(start), '--end', str(end),
                        '--universe', '000300.SH',
                        *(arg for path in inputs for arg in ('--factor', str(path))),
                    ], cwd=root, env=env, check=True, stdout=subprocess.DEVNULL)
                except subprocess.CalledProcessError:
                    path = out / 'local_core_verification.json'
                    if not path.exists():
                        raise
                    runs = json.loads(path.read_text(encoding='utf-8'))['runs']
                    failed = {key: {group: check.get('violations', check['largest_differences'])
                                    for group, check in run['checks'].items()}
                              for key, run in runs.items() if not run['passed']}
                    self.fail(f'{len(failed)} failed runs: {dict(list(failed.items())[:5])}')
                finally:
                    server.terminate()
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
            verification = json.loads((out / 'local_core_verification.json').read_text(encoding='utf-8'))
            self.assertEqual(set(verification['runs']), {p.stem for p in inputs})
            for name, run in verification['runs'].items():
                with self.subTest(factor=name):
                    self.assertEqual(run['warmup_days'], run['qsuite_warmup_days'])
                    self.assertTrue(run['passed'], run['checks'])
                    report = json.loads((out / 'qsuite' / (name + '_report.json')).read_text())
                    self.assertGreater(report['portfolio']['avg_pool_count'], 0)
            self.assertTrue(verification['passed'])
            self.assertLess(verification['max_strict_abs_diff'], 1e-9)
            self.assertEqual(verification['amount_atol'], 1e-9)
            self.assertEqual(verification['amount_rtol'], 1e-12)
            for run in verification['runs'].values():
                for check in run['checks'].values():
                    self.assertEqual(check['violations'], {})
                    self.assertEqual(check['non_numeric_mismatches'], [])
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

    def test_sequential_lexical_scoping_matches_renamed_steps_and_params(self):
        close = np.array([[10., 20.], [11., 21.], [12., 22.], [13., 23.]])
        vwap = np.array([[10.1, 20.1], [11.1, 21.1], [12.1, 22.1], [13.1, 23.1]])
        ps = np.array([[1.5, 2.5], [1.6, 2.6], [1.7, 2.7], [1.8, 2.8]])
        fields = {'close': close, 'vwap': vwap, 'ps': ps}
        mask = np.ones_like(close, dtype=bool)

        f_step = Factor("[steps]\nps = 'ts_decay_linear(vwap, 2)'\noutput = 'ps'")
        f_step_renamed = Factor("[steps]\n__tmp__ = 'ts_decay_linear(vwap, 2)'\noutput = '__tmp__'")
        self.assertNotIn('ps', f_step.fields)
        self.assertEqual(f_step.fields, f_step_renamed.fields)
        np.testing.assert_array_equal(f_step.evaluate(fields, mask), f_step_renamed.evaluate(fields, mask))

        f_param = Factor("[params]\nps = 2\n[steps]\noutput = 'ts_mean(close, ps)'")
        f_param_renamed = Factor("[params]\n__tmp__ = 2\n[steps]\noutput = 'ts_mean(close, __tmp__)'")
        self.assertNotIn('ps', f_param.fields)
        self.assertEqual(f_param.warmup_days, 2)
        np.testing.assert_array_equal(f_param.evaluate(fields, mask), f_param_renamed.evaluate(fields, mask))

        f_pre = Factor("[steps]\nbase = 'ps'\nps = 'base * 2.0'\noutput = 'ps'")
        self.assertIn('ps', f_pre.fields)
        np.testing.assert_allclose(f_pre.evaluate(fields, mask), ps * 2.0)

        with self.assertRaises(ValueError):
            Factor("[params]\na = 1\n[steps]\na = 'close'\noutput = 'a'")


if __name__ == '__main__':
    unittest.main()
