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

from compare import reconcile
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
        (STAR,"Star","2023-05-01",None),(ETF,"Etf",days[0],None),
        (DEAD,"Main",days[0],"2021-12-16")]:
        asset = "Etf" if board=="Etf" else "Stock"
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
    actions = [dict(security_id=c,ex_date=d,cash_dividend_per_unit=cash,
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

    def test_missing_day(self):
        self.assertEqual(self.run_comparison("calendar")["C1"]["status"],"FAIL")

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


if __name__=="__main__":
    unittest.main()
