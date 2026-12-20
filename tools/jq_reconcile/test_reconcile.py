from __future__ import annotations

import contextlib
import copy
import io
import tempfile
import unittest
from datetime import date, timedelta
from decimal import Decimal as D
from pathlib import Path
from zipfile import ZipFile
import json

from compare import Group, adjustments, daily_prices, limits, reconcile, security_checks
from jq_export import export_from_plan
from make_plan import build_plan
from parquet_io import InMemorySnapshot, jq_to_qsuite, qsuite_to_jq

INDEX = "000300.SH"
CASH = "600519.SH"
SPLIT = "300001.SZ"
STAR = "688001.SH"
ETF = "510300.SH"
DEAD = "000022.SZ"


def fixture():
    dates = set()
    for start in ("2013-05-01","2018-05-01","2020-05-01","2020-08-17","2021-12-01","2023-05-01"):
        for i in range(17):
            d = date.fromisoformat(start)+timedelta(days=i)
            if d.weekday()<5:
                dates.add(d.isoformat())
    days = sorted(dates)
    dividend,split = "2021-12-09","2021-12-10"
    info,bars,industry,members = [],[],[],[]
    for c,board,listing,stop in [
        (CASH,"Main",days[0],None),(SPLIT,"ChiNext",days[0],None),
        (STAR,"STAR","2023-05-01",None),(ETF,"ETF",days[0],None),
        (DEAD,"Main",days[0],"2021-12-16")]:
        asset = "ETF" if board=="ETF" else "Stock"
        info.append(dict(security_id=c,security_type=asset,exchange=c[-2:],board=board,
                         display_name=c,list_date=listing,delist_date=stop,
                         tick_size=D(".001") if c==ETF else D(".01")))
        if c in (CASH,SPLIT):
            members.append(dict(index_id=INDEX,security_id=c,in_date=listing,out_date=None))
            industry.extend([dict(security_id=c,in_date=listing,out_date="2021-12-13",sector="A",industry="A1"),
                             dict(security_id=c,in_date="2021-12-13",out_date=None,sector="B",industry="B1")])
        born = [d for d in days if listing<=d<(stop or "9999")]
        for n,d in enumerate(born):
            price = D(10 if c==CASH and d>=dividend else 5 if c==SPLIT and d>=split else 11 if c==CASH else 10)
            limited = (c!=STAR or n>=5) and not (c==DEAD and d=="2021-12-01")
            paused = c==CASH and d in ("2020-08-19","2020-08-20","2021-12-09")
            bars.append(dict(security_id=c,trade_date=d,open=price,high=price,low=price,
                             close=price,pre_close=price,volume=0 if paused else 100,
                             amount=0 if paused else price*100,trade_status="Suspended" if paused else "Trading",
                             risk_status="ST" if c==SPLIT and "2020-08-20"<=d<"2020-08-26" else
                             "Delisting" if c==DEAD and d>="2021-12-01" else "Normal",
                             has_price_limit=limited,limit_up=(price if n==8 else price+1) if limited else None,
                             limit_down=price-1 if limited else None))
    actions = [dict(security_id=c,ex_date=d,action_kind="Ordinary",cash_dividend_per_unit=cash,
                    share_multiplier=m,cum_adj_factor=D(f)) for c,d,cash,m,f in
               [(CASH,dividend,1,1,"1.1"),(SPLIT,split,0,2,"2")]]
    index = [dict(index_id=INDEX,trade_date=d,open=100,high=101,low=99,close=100,
                  pre_close=100,volume=100,amount=10000) for d in days]
    return InMemorySnapshot(days[-1],trading_calendar=[dict(trade_date=d) for d in days],
                            security_info=info,security_industry=industry,index_daily_bar=index,
                            index_constituent=members,corporate_action=actions,daily_bar=bars)


class MockAPI:
    def __init__(self,snapshot):
        self.snapshot = copy.deepcopy(snapshot)
        self.problem = ""

    def get_trade_days(self,start_date,end_date):
        days = self.snapshot.trading_calendar()
        return days[1:] if self.problem=="calendar" else days

    def get_all_securities(self,types):
        return {qsuite_to_jq(r["security_id"]):dict(type=r["security_type"].lower(),
                display_name=r["display_name"],start_date=r["list_date"],
                end_date="2021-12-15" if r["delist_date"] else "2200-01-01")
                for r in self.snapshot.security_info()}

    def get_index_stocks(self,code,date):
        return [qsuite_to_jq(c) for c in ([CASH] if self.problem=="member" else [CASH,SPLIT])]

    def get_industry(self,codes,date):
        level = "B" if date>="2021-12-13" else "A"
        return {c:dict(sw_l1=dict(industry_name=level,industry_code="01"),
                       sw_l2=dict(industry_name="bad" if self.problem=="industry" or
                                  (self.problem=="old_names" and level=="A") else level+"1",
                                  industry_code="0101")) for c in codes}

    def get_price(self,code,start_date,end_date,frequency,fields,skip_paused,fq):
        c = jq_to_qsuite(code)
        if self.problem=="unavailable" and c==DEAD:
            raise ValueError("unavailable synthetic security")
        rows = (self.snapshot.index_daily_bar() if c==INDEX else
                self.snapshot.daily_bars({c},start_date,end_date))
        result = {}
        for r in rows:
            d = r["trade_date"]
            if not start_date<=d<=end_date:
                continue
            row = dict(r,money=r["amount"],high_limit=r.get("limit_up") or 999999,
                       low_limit=r.get("limit_down") or 0,paused=int(r.get("trade_status")=="Suspended"))
            if fq=="post":
                factor = D("1.1") if c==CASH and d>="2021-12-09" else 2 if c==SPLIT and d>="2021-12-10" else 1
                row["close"] *= factor*7
                if self.problem=="drift" and c==CASH and d==self.snapshot.latest_trade_date():
                    row["close"] *= D("1.0001")
            if self.problem=="volume" and c==CASH:
                row["volume"] *= 100
            if self.problem=="paused" and c==CASH and d=="2020-08-19":
                row["paused"] = 0
            result[d] = {k:row[k] for k in fields}
        return result

    def get_extras(self,name,codes,start_date,end_date):
        c = jq_to_qsuite(codes[0])
        return {r["trade_date"]:{codes[0]: (r["risk_status"]=="ST") ^
                                 (self.problem=="st" and c==SPLIT and r["trade_date"]=="2020-08-20")}
                for r in self.snapshot.daily_bars({c},start_date,end_date)}


class ReconciliationTest(unittest.TestCase):
    def setUp(self):
        self.snap = fixture()
        self.api = MockAPI(self.snap)
        self.plan = build_plan(self.snap)
        tmp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"jq_export.zip"

    def run_comparison(self,problem=""):
        self.api.problem = problem
        with contextlib.redirect_stdout(io.StringIO()):
            export_from_plan(self.plan,self.api,self.path)
        report = reconcile(self.snap,self.plan,self.path)
        return {g["case_group"]:g for g in report["case_groups"]}

    def test_happy(self):
        self.assertEqual(self.plan,build_plan(self.snap))
        groups = self.run_comparison()
        self.assertEqual(list(groups),[f"C{i}" for i in range(1,9)])
        for g in groups.values():
            self.assertGreater(g["rows_compared"],0)
            self.assertEqual(g["status"],"PASS",g)
        for era in ("pre","post"):
            self.assertEqual(groups["C8"]["match_rates"][era]["industry"]["rate"],"1")

    def test_catalog_coverage_and_mmf_scope(self):
        template = self.snap.tables["security_info"][0]
        extra = (
            ("000001.SZ", "Stock", "2005-01-04"),
            ("000002.SZ", "Stock", "2005-01-05"),
            ("511600.SH", "ETF", None),
            ("511700.SH", "ETF", None),
        )
        for c,kind,stop in extra:
            self.snap.tables["security_info"].append(
                dict(template, security_id=c, security_type=kind,
                     list_date="2000-01-01", delist_date=stop)
            )
        catalog = self.api.get_all_securities(["stock","etf"])
        catalog["511600.XSHG"] = dict(
            type="mmf", display_name="MMF", start_date="2013-01-01", end_date="2200-01-01"
        )
        catalog["510999.XSHG"] = dict(
            type="etf", display_name="ETF", start_date="2013-01-01", end_date="2018-05-01"
        )
        self.plan["catalog_samples"].append("510999.SH")
        self.api.get_all_securities = lambda types: catalog
        group = self.run_comparison()["C2"]
        diffs = {r["security_id"]:r for r in group["top_diffs"]}
        self.assertEqual(group["status"], "FAIL")
        self.assertEqual(set(diffs), {"000002.SZ", "511600.SH", "511700.SH", "510999.SH"})
        for c in ("511600.SH", "511700.SH"):
            self.assertEqual(diffs[c]["reason"], "JoinQuant money-market fund scope")

    def test_delisting_date_tolerance(self):
        catalog = self.api.get_all_securities(["stock","etf"])
        self.api.get_all_securities = lambda types: catalog
        dead = catalog[qsuite_to_jq(DEAD)]
        dead["end_date"] = "2021-12-16"
        self.assertEqual(self.run_comparison()["C2"]["status"], "PASS")
        dead["end_date"] = "2021-12-10"
        self.assertEqual(self.run_comparison()["C2"]["top_diffs"][0]["field"], "last_trade_date")

    def test_export_fetches_st_only_for_stocks(self):
        request = next(r for r in self.plan["securities"] if r["security_id"] == ETF)
        fallback = dict(request, security_id="511600.SH", jq_code="511600.XSHG")
        self.plan["securities"].append(fallback)
        explicit = dict(request, security_id="510999.SH", jq_code="510999.XSHG", security_type="ETF")
        self.plan["securities"].append(explicit)
        get_extras = self.api.get_extras
        called = []

        def record(name,codes,start_date,end_date):
            called.extend(codes)
            return get_extras(name,codes,start_date,end_date)

        self.api.get_extras = record
        with contextlib.redirect_stdout(io.StringIO()):
            export_from_plan(self.plan,self.api,self.path)
        self.assertIn(qsuite_to_jq(CASH), called)
        for c in (request["jq_code"], fallback["jq_code"], explicit["jq_code"]):
            self.assertNotIn(c, called)

    def test_mutual_suspension_keeps_st_and_volume_checks(self):
        d = "2021-12-09"
        a = self.snap.daily_bars({CASH},d,d)[0]
        b = dict(a, paused="1", money=0, open=11, high=11, low=11, close=11,
                 pre_close=11, high_limit="", low_limit="", is_st="")
        prices = Group("C3")
        daily_prices(prices,CASH,d,a,b,".01")
        self.assertEqual(prices.count, 0)
        daily_prices(prices,CASH,d,a,dict(b, volume=100),".01")
        self.assertEqual(prices.top[0][2]["field"], "volume")
        daily_prices(prices,CASH,d,a,dict(b, paused="0"),".01")
        self.assertEqual(prices.result()["status"], "FAIL")

        group = Group("C5")
        limits(group,CASH,d,a,b,".01",set(),0,"Stock")
        limits(group,ETF,d,a,dict(b, is_st="1"),".001",set(),0,"ETF")
        self.assertEqual(group.count, 0)
        limits(group,CASH,d,a,dict(b, is_st="1"),".01",set(),0,"Stock")
        self.assertEqual(group.top[0][2]["field"], "is_st")
        limits(group,CASH,d,a,dict(b, paused="0", is_st="0"),".01",set(),0,"Stock")
        self.assertEqual(group.top[1][2]["field"], "has_price_limit")

    def test_c6_checks_suspension_invariants_and_resumption_prices(self):
        d, resume = "2021-12-09", "2021-12-10"
        a, resumed = self.snap.daily_bars({CASH},d,resume)
        b = dict(a, paused="1", open=11, high=11, low=11, close=11, pre_close=11, post_close=11)
        ref = dict(resumed, paused="0", pre_close="9.1234", post_close=11)
        info = next(r for r in self.snap.security_info() if r["security_id"] == CASH)
        req = dict(security_id=CASH, start_date=d, end_date=resume, windows={"C6.2": [[d,resume]]})

        def check(first, second):
            group = Group("C6")
            security_checks(self.snap,req,{d:first,resume:second},info,
                            self.snap.trading_calendar(),[],{"C6":group},resume)
            return group.result()

        result = check(b,ref)
        self.assertEqual(result["status"], "WARN", result)
        self.assertEqual([r["field"] for r in result["top_diffs"]], ["pre_close"])
        self.assertEqual(check(b,dict(ref, pre_close="9.12"))["status"], "FAIL")
        self.assertEqual(check(b,dict(ref, close=9))["status"], "FAIL")
        self.assertEqual(check(dict(b, paused="0"),ref)["status"], "FAIL")
        local = next(r for r in self.snap.tables["daily_bar"]
                     if r["security_id"] == CASH and r["trade_date"] == d)
        local.update(open=11, volume=1)
        result = check(b,ref)
        self.assertEqual(result["status"], "FAIL")
        self.assertTrue({"suspended_open", "suspended_volume"} <= {r["field"] for r in result["top_diffs"]})

    def test_c5_delisting_first_day_keeps_limits_before_2021(self):
        prior, first = "2017-05-23", "2017-05-24"
        sample = self.snap.daily_bars({CASH}, "2021-12-10", "2021-12-10")[0]
        local = [dict(sample, trade_date=prior, risk_status="Normal"),
                 dict(sample, trade_date=first, risk_status="Delisting")]
        snapshot = InMemorySnapshot(first, daily_bar=local)
        remote = {r["trade_date"]: dict(r, paused="0", is_st="0", high_limit=r["limit_up"],
                                       low_limit=r["limit_down"]) for r in local}
        info = next(r for r in self.snap.security_info() if r["security_id"] == CASH)
        req = dict(security_id=CASH, start_date=prior, end_date=first, windows={"C5.4": [[prior, first]]})
        group = Group("C5")
        security_checks(snapshot, req, remote, info, [prior, first], [], {"C5": group}, first)
        self.assertEqual(group.count, 0)

    def test_joinquant_unrestricted_price_sentinels(self):
        day = "2021-12-10"
        a = self.snap.daily_bars({CASH}, day, day)[0]
        b = dict(a, paused="0", high_limit="10000.0", low_limit="0.01", is_st="0")
        group = Group("C5")
        limits(group, CASH, day, dict(a, has_price_limit=False), b, ".01", set(), 0, "Stock")
        self.assertEqual(group.count, 0)

    def test_c4_compares_suspended_dividend_at_next_trade(self):
        prior, ex, resume = days = ["2016-07-06", "2016-07-07", "2016-09-02"]
        prices = {
            prior: (dict(close="20"), dict(close="20", post_close="20", paused="0")),
            ex: (dict(close="19", trade_status="Suspended"), dict(close="20", post_close="20", paused="1")),
            resume: (dict(close="19"), dict(close="19", post_close="20", paused="0")),
        }
        events = [dict(ex_date=ex, cum_adj_factor="1.0526315789", share_multiplier="1",
                       cash_dividend_per_unit="1", action_kind="Ordinary")]
        group = Group("C4")
        adjustments(group, CASH, days, prices, events, {"C4.1": [[prior, resume]]})
        self.assertEqual(group.count, 0)

    def test_c4_does_not_infer_action_at_post_close_rounding_boundary(self):
        prior, day = "2019-07-23", "2019-07-24"
        prices = {prior: (dict(close="3.72"), dict(close="3.72", post_close="25.58")),
                  day: (dict(close="3.80"), dict(close="3.80", post_close="26.12"))}
        group = Group("C4")
        adjustments(group, CASH, [prior, day], prices, [], {"C4.1": [[prior, day]]})
        self.assertEqual(group.count, 0)

    def test_c4_missing_quotes_reset_previous_and_warn_once(self):
        days = ["2005-01-04", "2005-01-05", "2005-01-06", "2005-01-07"]
        prices = {
            days[0]: ({"close": "10"}, {"close": "10", "post_close": "10"}),
            days[1]: ({"close": "10"}, {"close": "10", "post_close": ""}),
            days[2]: ({"close": "10"}, {"post_close": "10"}),
            days[3]: ({"close": "10"}, {"close": "10", "post_close": "20"}),
        }
        group = Group("C4")
        group.row(CASH)
        adjustments(group,CASH,days,prices,[],{"C4.1": [[days[0],days[-1]]]})
        self.assertEqual(group.result()["status"], "WARN")
        self.assertEqual(group.count, 1)

    def test_c4_quote_rounding_keeps_missing_events_as_failures(self):
        first, second = "2005-01-04", "2005-01-05"
        for quote, expected in (("0.61", "PASS"), ("0.72", "FAIL")):
            with self.subTest(quote=quote):
                prices = {
                    first: ({"close": "0.604"}, {"close": "0.604", "post_close": "0.60"}),
                    second: ({"close": "0.606"}, {"close": "0.606", "post_close": quote}),
                }
                group = Group("C4")
                group.row(CASH)
                adjustments(group,CASH,[first,second],prices,[],{"C4.3": [[first,second]]})
                self.assertEqual(group.result()["status"], expected)
                if expected == "FAIL":
                    self.assertIn("ex_date", [r["field"] for r in group.result()["top_diffs"]])

    def test_industry_aliases_in_both_eras(self):
        for row in self.snap.tables["security_industry"]:
            row.update(sector="基础化工", industry="IT服务")

        def old_labels(codes,date):
            l1_suffix, l2_suffix = (" I", "Ⅱ") if date < "2021-12-13" else ("Ⅰ", " II")
            return {c:dict(sw_l1=dict(industry_name="化工"+l1_suffix, industry_code="01"),
                           sw_l2=dict(industry_name="计算机应用"+l2_suffix, industry_code="0101"))
                    for c in codes}

        self.api.get_industry = old_labels
        group = self.run_comparison()["C8"]
        self.assertEqual(group["status"], "PASS")
        for era in ("pre", "post"):
            for level in ("sector", "industry"):
                self.assertEqual(group["match_rates"][era][level]["rate"], "1")

    def test_missing_day(self):
        self.assertEqual(self.run_comparison("calendar")["C1"]["status"],"FAIL")

    def test_star_and_etf_sampling(self):
        cases = {r["security_id"]: set(r["cases"]) for r in self.plan["securities"]}
        self.assertTrue({"C3.1", "C5.1"} <= cases[STAR])
        self.assertIn("C3.3", cases[ETF])

    def test_special_action_sampling_and_tolerance(self):
        dividend, split = self.snap.tables["corporate_action"]
        ex_date = dividend["ex_date"]
        prev_date = "2021-12-08"
        windows = {"C4.3": [[prev_date, ex_date]]}
        for kind in ("RightsIssue", "ShareReform", "Restructuring"):
            with self.subTest(action_kind=kind):
                dividend["action_kind"] = split["action_kind"] = kind
                cases = {r["security_id"]: r["cases"] for r in build_plan(self.snap)["securities"]}
                self.assertIn("C4.3", cases[CASH])
                self.assertIn("C4.3", cases[SPLIT])
                self.assertNotIn("C4.1", cases[CASH])
                self.assertNotIn("C4.2", cases[SPLIT])

                for post_close, expected in (("110.5", "PASS"), ("110.6", "WARN")):
                    with self.subTest(post_close=post_close):
                        prices = {
                            prev_date: ({"close": "100"}, {"close": "100", "post_close": "100"}),
                            ex_date: ({"close": "100"}, {"close": "100", "post_close": post_close}),
                        }
                        group = Group("C4")
                        group.row(CASH)
                        adjustments(group, CASH, [prev_date, ex_date], prices, [dividend], windows)
                        result = group.result()
                        self.assertEqual(result["status"], expected, result)
                        if expected == "WARN":
                            self.assertEqual([r["field"] for r in result["top_diffs"]], ["post_return"])

    def test_volume_units(self):
        g = self.run_comparison("volume")["C3"]
        self.assertEqual(g["status"],"FAIL")
        self.assertIn("100x unit mismatch",[r["reason"] for r in g["top_diffs"]])

    def test_missing_dividend(self):
        self.snap.tables["corporate_action"].pop(0)
        g = self.run_comparison()["C4"]
        self.assertEqual(g["status"],"FAIL")
        self.assertIn("ex_date",[r["field"] for r in g["top_diffs"]])

    def test_st_shift(self):
        self.assertEqual(self.run_comparison("st")["C5"]["status"],"FAIL")

    def test_cumulative_horizons(self):
        g = self.run_comparison("drift")["C4"]
        self.assertEqual(g["status"],"FAIL")
        fields = {r["field"] for r in g["top_diffs"]}
        self.assertTrue({"post_return_3y","post_return_5y","post_return_10y"} <= fields,fields)

    def test_paused(self):
        self.assertEqual(self.run_comparison("paused")["C6"]["status"],"FAIL")

    def test_missing_member(self):
        self.assertEqual(self.run_comparison("member")["C7"]["status"],"FAIL")

    def test_wrong_industry(self):
        self.assertEqual(self.run_comparison("industry")["C8"]["status"],"FAIL")

    def test_historical_industry_names(self):
        group = self.run_comparison("old_names")["C8"]
        self.assertEqual(group["status"],"WARN")
        self.assertEqual(group["match_rates"]["post"]["industry"]["rate"],"1")

    def test_unavailable_delisted_security(self):
        groups = self.run_comparison("unavailable")
        self.assertEqual(groups["C6"]["status"],"FAIL")
        with ZipFile(self.path) as archive:
            warnings = json.loads(archive.read("meta.json"))["warnings"]
        self.assertTrue(any(w["jq_code"]==qsuite_to_jq(DEAD) for w in warnings))
        self.assertEqual(groups["C7"]["status"],"PASS")


class BacktestCompareTest(unittest.TestCase):
    def test_direct_archived_and_remote_exports_reconcile_identically(self):
        from tempfile import TemporaryDirectory
        import backtest_compare

        with TemporaryDirectory() as root_str:
            root = Path(root_str)
            jq_dir = root / "jq"
            direct = root / "direct"
            archived = root / "archived"
            remote = root / "remote"
            for d in (jq_dir, direct, archived, remote):
                d.mkdir()

            (jq_dir / "summary_metrics.json").write_text(
                json.dumps(
                    {
                        "metrics": {
                            "algorithm_return": "0.01",
                            "annual_algo_return": "0.12",
                            "benchmark_return": "0.005",
                            "max_drawdown": "0.02",
                            "sharpe": "1.5",
                        }
                    }
                ),
                encoding="utf-8",
            )
            (jq_dir / "daily_returns.csv").write_text(
                "date,nav\n2024-01-02,1.0000\n2024-01-03,1.0100\n",
                encoding="utf-8",
            )
            (jq_dir / "transactions.csv").write_text(
                "datetime,security_code,security_name,side,shares,price,commission\n"
                "2024-01-03 09:30:00,510300.XSHG,沪深300ETF,买,100股,10.0000,5.0000\n",
                encoding="utf-8",
            )

            metrics = {
                "total_return": 0.01,
                "annualized_return": 0.12,
                "benchmark_total_return": 0.005,
                "max_drawdown": 0.02,
                "sharpe_ratio": 1.5,
                "total_commission": "5.0000",
            }
            equity_csv = (
                "trade_date,cash,market_value,total_equity,daily_return,benchmark_close,"
                "benchmark_nav,drawdown,position_count,turnover_amount\n"
                "2024-01-02,1000000.0000,0,1000000.0000,0,1000,1.0,0,0,0\n"
                "2024-01-03,998995.0000,11005.0000,1010000.0000,0.01,1005,1.005,0,1,1000.0000\n"
            )
            trades_csv = (
                "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost\n"
                "42,2024-01-03,510300.SH,Buy,100,10.0000,1000.0000,5.0000,0,0.0100,0\n"
            )

            (direct / "summary.json").write_text(
                json.dumps(
                    {
                        "strategy_meta": {"name": "etf_momentum"},
                        "config": {"initial_cash": "1000000"},
                        "metrics": metrics,
                    }
                ),
                encoding="utf-8",
            )
            (direct / "equity.csv").write_text(equity_csv, encoding="utf-8")
            (direct / "trades.csv").write_text(trades_csv, encoding="utf-8")

            archived_summary = {
                "strategy_name": "etf_momentum",
                "initial_cash": "1000000",
                "config": {"initial_cash": "1000000"},
                "metrics": metrics,
            }
            (archived / "summary.json").write_text(json.dumps(archived_summary), encoding="utf-8")
            (archived / "equity.csv").write_text(equity_csv, encoding="utf-8")
            (archived / "trades.csv").write_text(trades_csv, encoding="utf-8")

            (remote / "export.json").write_text(
                json.dumps(
                    {
                        "summary": archived_summary,
                        "equity_curve": [
                            {"trade_date": "2024-01-02", "total_equity": "1000000.0000"},
                            {"trade_date": "2024-01-03", "total_equity": "1010000.0000"},
                        ],
                        "trades": [
                            {
                                "order_id": 42,
                                "trade_date": "2024-01-03",
                                "security_id": "510300.SH",
                                "side": "Buy",
                                "qty": 100,
                                "price": "10.0000",
                                "commission": "5.0000",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            expected = backtest_compare.compare(jq_dir, direct)
            self.assertEqual(expected["name"], "etf_momentum")
            self.assertEqual(expected["trade_comparison"]["exact_match_count"], 1)
            self.assertEqual(backtest_compare.compare(jq_dir, archived), expected)
            self.assertEqual(backtest_compare.compare(jq_dir, remote), expected)

            # Archived trades.csv using security_id header instead of symbol
            archived_sec_id = root / "archived_security_id"
            archived_sec_id.mkdir()
            (archived_sec_id / "summary.json").write_text(json.dumps(archived_summary), encoding="utf-8")
            (archived_sec_id / "equity.csv").write_text(equity_csv, encoding="utf-8")
            (archived_sec_id / "trades.csv").write_text(
                trades_csv.replace(",symbol,", ",security_id,", 1), encoding="utf-8"
            )
            self.assertEqual(backtest_compare.qbt_trades(archived_sec_id), backtest_compare.qbt_trades(archived))
            self.assertEqual(backtest_compare.compare(jq_dir, archived_sec_id), expected)

            # symbol takes precedence over security_id when both exist
            both_cols = root / "both_cols"
            both_cols.mkdir()
            (both_cols / "trades.csv").write_text(
                "order_id,trade_date,symbol,security_id,side,qty,price,commission\n"
                "42,2024-01-03,510300.SH,159915.SZ,Buy,100,10.0000,5.0000\n",
                encoding="utf-8",
            )
            self.assertEqual(backtest_compare.qbt_trades(both_cols)[0].symbol, "510300.SH")

            # Missing both symbol and security_id raises ValueError
            missing_sym = root / "missing_sym"
            missing_sym.mkdir()
            (missing_sym / "trades.csv").write_text(
                "order_id,trade_date,side,qty,price,commission\n"
                "42,2024-01-03,Buy,100,10.0000,5.0000\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                backtest_compare.qbt_trades(missing_sym)

            # Reject mixed directories containing export.json alongside any legacy report file
            for legacy_name in ("summary.json", "equity.csv", "trades.csv", "orders.csv"):
                mixed = root / f"mixed_{legacy_name}"
                mixed.mkdir()
                (mixed / "export.json").write_text(
                    (remote / "export.json").read_text(encoding="utf-8"), encoding="utf-8"
                )
                (mixed / legacy_name).write_text("stale", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "mixed backtest report directory"):
                    backtest_compare.compare(jq_dir, mixed)

            # export.json paired with positions.csv and logs.txt (--include-positions / --include-logs) is valid
            remote_with_extras = root / "remote_with_extras"
            remote_with_extras.mkdir()
            (remote_with_extras / "export.json").write_text(
                (remote / "export.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            (remote_with_extras / "positions.csv").write_text("trade_date,security_id\n", encoding="utf-8")
            (remote_with_extras / "logs.txt").write_text("ok\n", encoding="utf-8")
            self.assertEqual(backtest_compare.compare(jq_dir, remote_with_extras), expected)

            # Pure legacy CSV directory including orders.csv and positions.csv continues to work
            pure_legacy = root / "pure_legacy"
            pure_legacy.mkdir()
            (pure_legacy / "summary.json").write_text(json.dumps(archived_summary), encoding="utf-8")
            (pure_legacy / "equity.csv").write_text(equity_csv, encoding="utf-8")
            (pure_legacy / "trades.csv").write_text(trades_csv, encoding="utf-8")
            (pure_legacy / "orders.csv").write_text("order_id\n42\n", encoding="utf-8")
            (pure_legacy / "positions.csv").write_text("trade_date,security_id\n", encoding="utf-8")
            self.assertEqual(backtest_compare.compare(jq_dir, pure_legacy), expected)


if __name__=="__main__":
    unittest.main()
