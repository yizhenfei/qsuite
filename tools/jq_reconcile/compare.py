from __future__ import annotations

import argparse
import csv
import io
import json
import os
from bisect import bisect_left, bisect_right
from collections import defaultdict
from contextlib import ExitStack
from decimal import Decimal, InvalidOperation
from itertools import groupby
from pathlib import Path
from zipfile import ZipFile

if __package__:
    from .make_plan import INDEX, CUT, SPECIAL_ACTION_KINDS, active, eligible, years_back
    from .parquet_io import LocalSnapshot, ParquetSnapshot, jq_to_qsuite
else:
    from make_plan import INDEX, CUT, SPECIAL_ACTION_KINDS, active, eligible, years_back
    from parquet_io import LocalSnapshot, ParquetSnapshot, jq_to_qsuite

D = Decimal
OHLC = ("open","high","low","close")
JQ_COVERAGE_START = "2005-01-04"
INDUSTRY_ALIASES = {
    "sw_l1": {
        "化工": "基础化工", "电气设备": "电力设备", "纺织服装": "纺织服饰",
        "商业贸易": "商贸零售", "休闲服务": "社会服务", "采掘": "煤炭",
    },
    "sw_l2": {
        "黄金": "贵金属", "稀有金属": "小金属", "电子制造": "消费电子",
        "畜禽养殖": "养殖业", "其他建材": "装修建材", "计算机应用": "IT服务",
        "电源设备": "其他电源设备", "高低压设备": "电网设备", "通信运营": "通信服务",
        "船舶制造": "航海装备", "玻璃制造": "玻璃玻纤", "水泥制造": "水泥",
        "运输设备": "轨交设备", "家用轻工": "家居用品", "饮料制造": "白酒",
        "汽车整车": "乘用车",
    },
}


def money_market_etf(code):
    return code.endswith(".SH") and code.startswith(("5116", "5117", "5118", "5119"))


def both_suspended(a,b):
    return a["trade_status"] == "Suspended" and flag(b.get("paused")) is True


def industry_name(name,level):
    if not name:
        return name
    name = name.strip()
    for suffix in ("II", "I", "Ⅱ", "Ⅰ"):
        if name.endswith(suffix):
            name = name[:-len(suffix)].rstrip()
            break
    return INDUSTRY_ALIASES[level].get(name,name)


def number(value):
    try:
        n = D(str(value))
        return n if n.is_finite() else None
    except InvalidOperation:
        return None


def flag(value):
    s = str(value).lower()
    if s in ("1","1.0","true"):
        return True
    if s in ("0","0.0","false"):
        return False
    return None


def scalar(value):
    return str(value) if isinstance(value, Decimal) else value


class Group:
    def __init__(self, name, diff_stream=None):
        self.name = name
        self.samples = set()
        self.rows = 0
        self.count = 0
        self.max_abs = self.max_rel = D(0)
        self.top = []
        self.severity = 0
        self.soft_rows = set()
        self.extra = {}
        self.diff_stream = diff_stream

    def row(self, c):
        self.samples.add(c)
        self.rows += 1

    def issue(self,c,d,f,a,b,reason,grade="FAIL",diff=None):
        rank = {"FAIL":3,"WARN":2,"rare":1}[grade]
        self.count += 1
        self.severity = max(self.severity,rank)
        if grade == "rare":
            self.soft_rows.add((c,d))
        item = dict(security_id=c,date=d,field=f,qsuite=scalar(a),jq=scalar(b),
                    diff=scalar(diff),reason=reason)
        if self.diff_stream is not None:
            print(json.dumps(dict(item, grade=grade), ensure_ascii=False), file=self.diff_stream)
        self.top.append((rank,abs(diff or 0),item))
        self.top.sort(key=lambda t: t[:2],reverse=True)
        del self.top[10:]

    def equal(self,c,d,f,a,b,grade="FAIL"):
        if a is None or b is None or a != b:
            self.issue(c,d,f,a,b,"missing or unequal",grade)

    def numeric(self,c,d,f,a,b,absolute=None,relative=None,grade="rare",units=False):
        x,y = number(a),number(b)
        if x is None or y is None:
            self.issue(c,d,f,a,b,"missing numeric value")
            return
        delta = abs(x-y)
        rel = delta / abs(y) if y else (D(0) if not x else None)
        self.max_abs = max(self.max_abs,delta)
        if rel is not None:
            self.max_rel = max(self.max_rel,rel)
        if units and x and y and D(95) <= max(abs(x/y),abs(y/x)) <= D(105):
            self.issue(c,d,f,a,b,"100x unit mismatch","FAIL",delta)
        elif ((absolute is not None and delta > D(absolute))
              or (relative is not None and (rel is None or rel > D(relative)))):
            self.issue(c,d,f,a,b,"outside tolerance",grade,delta)

    def result(self):
        rank = self.severity
        if rank and self.soft_rows and len(self.soft_rows)*1000 >= self.rows:
            rank = 3
        return dict(case_group=self.name,status="FAIL" if rank==3 else "WARN" if rank or not self.rows else "PASS",
                    samples=len(self.samples),rows_compared=self.rows,mismatch_count=self.count,
                    max_abs_diff=str(self.max_abs),max_rel_diff=str(self.max_rel),
                    top_diffs=[t[2] for t in self.top], **self.extra)


def rows(z,name):
    with z.open(name+".csv") as f, io.TextIOWrapper(f,encoding="utf-8-sig",newline="") as stream:
        yield from csv.DictReader(stream)


def compare_sets(g,d,field,local,remote,grade="FAIL"):
    for c in sorted(local | remote):
        g.row(c)
        g.equal(c,d,field,c in local,c in remote,grade)


def daily_prices(g,c,d,a,b,tick):
    if not both_suspended(a,b):
        for f in (*OHLC,"pre_close"):
            g.numeric(c,d,f,a[f],b[f],absolute=tick,
                      relative="0.001" if f=="close" else None,grade="FAIL" if f=="close" else "rare")
    for f,j,tol in [("volume","volume","0.001"),("amount","money","0.005")]:
        g.numeric(c,d,f,a[f],b[j],relative=tol,units=True,
                  grade="WARN" if f=="amount" and d<"2010" and
                  abs((number(a[f]) or 0)-(number(b[j]) or 0)) <= 1 else "rare")


def limits(g,c,d,a,b,tick,cases,ipo_age,security_type):
    suspended = both_suspended(a,b)
    st = b.get("is_st")
    if security_type.lower() != "etf" and a["risk_status"] != "Delisting":
        if not suspended or st not in (None,""):
            g.equal(c,d,"is_st",a["risk_status"]=="ST",flag(st))
    if suspended:
        return
    upper, lower = number(b["high_limit"]), number(b["low_limit"])
    if upper is None and lower is None:
        g.issue(c,d,"has_price_limit",a["has_price_limit"],None,"missing JQ limits")
        return
    limited = (lower is not None and lower > 0 and upper is not None and upper > 0
               and (upper, lower) != (D("10000"), D("0.01")))
    g.equal(c,d,"has_price_limit",a["has_price_limit"],limited)
    if "C5.1" in cases:
        g.equal(c,d,"IPO price limit",a["has_price_limit"],ipo_age >= 5)
    if a["has_price_limit"] and limited:
        for f,j,keys in [("limit_up","high_limit",("open","low")),("limit_down","low_limit",("open","high"))]:
            g.numeric(c,d,f,a[f],b[j],absolute=tick)
            for k in keys:
                x,y,u,v = map(number,(a[k],b[k],a[f],b[j]))
                if None in (x,y,u,v):
                    g.issue(c,d,k+"_"+f,a[k],b[k],"missing limit comparison input")
                else:
                    g.equal(c,d,k+"_"+f,x>=u if f=="limit_up" else x<=u,
                            y>=v if f=="limit_up" else y<=v)


def ratio(a,b):
    return a/b if a is not None and b else None


def adjustments(g,c,days,prices,events,windows):
    factor = D(1)
    adj = {}
    missing_jq_quotes = set()
    ex = defaultdict(list)
    for r in sorted(events,key=lambda r:r["ex_date"]):
        ex[r["ex_date"]].append(r)
    event_days = sorted(ex)
    trading_days = set(days)
    for d in event_days:
        if days and days[0] <= d <= days[-1] and d not in trading_days:
            g.issue(c,d,"ex_date",True,False,"local event outside trading calendar")
    i = 0
    prev = None
    for d in days:
        while i < len(event_days) and event_days[i] <= d:
            factor = number(ex[event_days[i]][-1]["cum_adj_factor"])
            i += 1
        if d not in prices:
            prev = None
            continue
        a,b = prices[d]
        close,raw,post = map(number,(a["close"],b.get("close"),b.get("post_close")))
        if raw is None or post is None:
            if not missing_jq_quotes:
                g.issue(c,d,"post_return",None,None,"missing JQ close or post_close","WARN")
            missing_jq_quotes.add(d)
            prev = None
            continue
        adj[d] = (close*factor if close is not None and factor is not None else None,post)
        if a.get("trade_status") == "Suspended" and flag(b.get("paused")) is True:
            continue
        cases = {k for k,ws in windows.items() if k.startswith("C4") and any(lo<=d<=hi for lo,hi in ws)}
        if cases and prev:
            prev_d, prev_raw = prev
            x,y = ratio(adj[d][0],adj[prev_d][0]),ratio(post,adj[prev_d][1])
            unadjusted = ratio(raw,prev_raw)
            event_slice = event_days[bisect_right(event_days,prev_d):bisect_right(event_days,d)]
            window_events = [r for event_day in event_slice for r in ex[event_day]]
            rights = (len(window_events)>1 or any(r.get("action_kind") in SPECIAL_ACTION_KINDS or
                      number(r["share_multiplier"]) < 1 or
                      (number(r["share_multiplier"]) != 1 and number(r["cash_dividend_per_unit"]) > 0)
                      for r in window_events))
            tol = D("0.001" if "C4.4" in cases else "0.005" if rights else "0.0005")
            if y is None or unadjusted is None or x is None:
                g.issue(c,d,"post_return",x,y,"missing adjusted return input")
            else:
                prior_post = adj[prev_d][1]
                rounding_error = D("0.005") * (abs(raw) + abs(prev_raw))
                rounding = rounding_error / abs(prev_raw * prior_post)
                changed = abs(post * prev_raw - prior_post * raw) > rounding_error
                if changed and not window_events:
                    g.issue(c,d,"ex_date",False,True,"JQ adjustment without local event")
                if window_events and not changed:
                    # Quotes alone cannot resolve a very small distribution.
                    grade = "FAIL" if abs(x-unadjusted)>rounding else "WARN"
                    g.issue(c,d,"ex_date",True,False,"no observable JQ adjustment",grade)
                eff_tol = tol if window_events or changed else max(tol,rounding)
                g.numeric(c,d,"post_return",x-1,y-1,absolute=eff_tol,
                          grade="WARN" if rights else "FAIL" if abs(x-y)>D(".005") else "rare")
        prev = d,raw
    if "C4.5" in windows and days:
        for n in (3,5,10):
            anchor = years_back(days[-1],n)
            if days[0] > anchor and date_gap(days[0],anchor)>10:
                continue
            i = bisect_left(days,anchor)
            if i >= len(days) or days[i] >= days[-1]:
                continue
            start,end = days[i],days[-1]
            if start in missing_jq_quotes or end in missing_jq_quotes:
                continue
            x0,y0 = adj.get(start,(None,None))
            x1,y1 = adj.get(end,(None,None))
            x,y = ratio(x1,x0),ratio(y1,y0)
            g.numeric(c,end,f"post_return_{n}y",x-1 if x is not None else None,
                      y-1 if y is not None else None,relative="0.01" if "C4.3" in windows else "0.002")


def date_gap(a,b):
    from datetime import date
    return (date.fromisoformat(a)-date.fromisoformat(b)).days


def security_checks(snapshot, req, remote, info, cal, events, groups, latest):
    c,start,end = (req[k] for k in ("security_id","start_date","end_date"))
    windows = req["windows"]
    local = {r["trade_date"]:r for r in snapshot.daily_bars({c},start,end)}
    days = cal[bisect_left(cal,start):bisect_right(cal,end)]
    prices = {}
    tick = str(info["tick_size"])
    previous = None
    for d in sorted(set(days) | local.keys() | remote.keys()):
        cases = {k for k,ws in windows.items() if any(lo<=d<=hi for lo,hi in ws)}
        a,b = local.get(d),remote.get(d)
        for group in sorted({k.split(".")[0] for k in cases}):
            g = groups[group]
            g.row(c)
            if a is None or b is None:
                g.issue(c,d,"daily_bar",a is not None,b is not None,"missing expected bar")
            elif all(b.get(field) in (None, "") for field in ("close", "volume", "paused")):
                g.issue(c,d,"daily_bar",True,False,"JoinQuant quote unavailable","WARN")
            elif group=="C3":
                daily_prices(g,c,d,a,b,tick)
            elif group=="C5":
                ipo_age = bisect_left(cal,d)-bisect_left(cal,info["list_date"])
                limits(g,c,d,a,b,tick,cases,ipo_age,info["security_type"])
                if ("C5.4" in cases and previous and a["risk_status"]=="Delisting"
                        and not both_suspended(a,b)):
                    continuation = previous[0]["risk_status"]=="Delisting"
                    g.equal(c,d,"delisting price limit",a["has_price_limit"],
                            d < "2021-01-01" or continuation)
            elif group=="C6":
                paused = a["trade_status"]=="Suspended"
                g.equal(c,d,"paused",paused,flag(b["paused"]))
                if not both_suspended(a,b):
                    close, jq_close, jq_pre_close = map(number,(a["close"],b.get("close"),b.get("pre_close")))
                    synthetic_pre_close = (
                        not paused and flag(b["paused"]) is False and close is not None
                        and jq_close is not None and abs(close-jq_close) <= D(tick)
                        and jq_pre_close is not None
                        and (jq_pre_close.normalize().as_tuple().exponent < -2 or a["has_price_limit"] is False)
                    )
                    for f in (*OHLC,"pre_close"):
                        grade = "WARN" if f == "pre_close" and synthetic_pre_close else "FAIL"
                        g.numeric(c,d,f,a[f],b.get(f),absolute=tick,grade=grade)
                if paused:
                    for f in OHLC:
                        g.numeric(c,d,"suspended_"+f,a[f],a["pre_close"],absolute="0",grade="FAIL")
                    g.numeric(c,d,"suspended_volume",a["volume"],0,absolute="0",grade="FAIL")
                elif "C6.2" in cases and previous and previous[0]["trade_status"]=="Suspended":
                    prior,ref = previous
                    def adjusted(row):
                        applicable = [e for e in events if e["ex_date"]<=row["trade_date"]]
                        factor = applicable[-1]["cum_adj_factor"] if applicable else 1
                        return number(row["close"]) * number(factor)
                    x = ratio(adjusted(a),adjusted(prior))
                    y = ratio(number(b["post_close"]),number(ref["post_close"]))
                    g.numeric(c,d,"resumption_return",x,y,absolute="0.0005",grade="FAIL")
        if a and b:
            prices[d] = a,b
        previous = (a,b) if a and b else None
    if any(k.startswith("C4") for k in windows):
        adjustments(groups["C4"],c,days,prices,events,windows)
    if "C6.3" in windows or "C6.4" in windows:
        stop = info.get("delist_date")
        if stop and stop <= latest:
            for r in snapshot.daily_bars({c},stop,latest):
                groups["C6"].issue(c,r["trade_date"],"daily_bar",True,False,"bar after delisting")
        if "C6.3" in windows and cal[0] < info["list_date"]:
            for r in snapshot.daily_bars({c},cal[0],info["list_date"]):
                if r["trade_date"] < info["list_date"]:
                    groups["C6"].issue(c,r["trade_date"],"daily_bar",True,False,"bar before listing")


def industry_checks(snapshot,plan,z,g,members):
    histories = defaultdict(list)
    for r in snapshot.security_industry():
        histories[r["security_id"]].append(r)
    remote = {(r["snapshot_date"],jq_to_qsuite(r["jq_code"])):r for r in rows(z,"industries")}
    keys = {(d,c) for d,cs in plan["industry_codes"].items() for c in cs}
    rates = {era:{k:[0,0] for k in ("sector","industry")} for era in ("pre","post")}
    gaps = []
    mismatches = []
    constituents = {(d,r["security_id"]) for d in plan["industry_dates"] for r in members if active(r,d)}
    for d,c in sorted(keys | remote.keys()):
        g.row(c)
        local = next((r for r in histories[c] if active(r,d)),{})
        ref = remote.get((d,c),{})
        era = "pre" if d<CUT else "post"
        for f,level in [("sector","sw_l1"),("industry","sw_l2")]:
            a = local.get(f)
            values = (ref.get(level+"_name"),ref.get(level+"_code"))
            b = values[0] or values[1]
            match = bool(a and (str(a) == values[1] or
                                industry_name(str(a),level) == industry_name(values[0],level)))
            if (d,c) in constituents:
                tally = rates[era][f]
                tally[0] += int(match)
                tally[1] += 1
            if not a or not b:
                gaps.append(dict(date=d,security_id=c,field=f,qsuite=a,jq=b))
            if not match:
                mismatches.append(dict(date=d,security_id=c,field=f,qsuite=a,jq=b))
                g.issue(c,d,f,a,b,"industry gap or classification difference","WARN")
    g.extra.update(match_rates={},industry_gaps=gaps,industry_mismatches=mismatches)
    for era,levels in rates.items():
        g.extra["match_rates"][era] = {}
        for level,(matched,total) in levels.items():
            rate = D(matched)/total if total else None
            g.extra["match_rates"][era][level] = dict(matched=matched,total=total,rate=scalar(rate))
            if era=="post" and rate is not None and rate<D("0.99" if level=="sector" else "0.98"):
                g.severity = 3


def reconcile(snapshot: LocalSnapshot, plan: dict, jq_zip_path: Path, diff_streams=None) -> dict:
    groups = {name: Group(name, (diff_streams or {}).get(name))
              for name in (f"C{i}" for i in range(1, 9))}
    cal = snapshot.trading_calendar()
    start,latest = plan["calendar_range"]
    if snapshot.latest_trade_date() != latest:
        raise ValueError("Local snapshot date differs from plan")
    infos = {r["security_id"]:r for r in snapshot.security_info() if
             eligible(r["security_id"],r["security_type"]) and r["list_date"]<=latest}
    with ZipFile(jq_zip_path) as z:
        meta = json.loads(z.read("meta.json"))
        if (meta["plan_id"],meta["latest_trade_date"]) != (plan["plan_id"],latest):
            raise ValueError("Export and plan identifiers or dates differ")
        local_days = {d for d in cal if start<=d<=latest}
        remote_days = {r["trade_date"] for r in rows(z,"trade_days")}
        g = groups["C1"]
        for d in sorted(local_days | remote_days | {d for d in plan["special_dates"] if start<=d<=latest}):
            g.row(d)
            g.equal("",d,"trade_date",d in local_days,d in remote_days)
        catalog = {}
        for r in rows(z,"securities"):
            if not r["jq_code"].endswith((".XSHG",".XSHE")):
                continue
            c = jq_to_qsuite(r["jq_code"])
            kind = r["type"].lower()
            if (eligible(c,kind) or (kind == "mmf" and money_market_etf(c))) and r["start_date"][:10]<=latest:
                catalog[c] = r
        g = groups["C2"]
        catalog_infos = {
            c:r for c,r in infos.items()
            if not (r["security_type"].lower() == "stock" and r.get("delist_date")
                    and r["delist_date"] <= JQ_COVERAGE_START)
        }
        catalog_codes = (catalog_infos.keys() | catalog.keys()) - (infos.keys() - catalog_infos.keys())
        terminal_trades = {}

        def expected_catalog_end(code, stop, remote_end):
            first_day = bisect_left(cal, stop) - 1
            if code not in terminal_trades:
                recent_start = cal[max(0, first_day - 30)]
                listed = infos[code]["list_date"]
                for start, end in ((recent_start, stop), (listed, recent_start)):
                    observed = snapshot.daily_bars({code}, start, end)
                    terminal_trades[code] = max(
                        (r["trade_date"] for r in observed if r["trade_date"] < stop and r["volume"] > 0),
                        default=None,
                    )
                    if terminal_trades[code]:
                        break
            last_trade = terminal_trades[code]
            earliest = bisect_left(cal, last_trade) if last_trade else first_day
            remote_index = bisect_right(cal, remote_end) - 1
            return earliest - 1 <= remote_index <= first_day + 1 and remote_end <= latest

        for c in sorted(catalog_codes):
            g.row(c)
            a,b = catalog_infos.get(c),catalog.get(c)
            if money_market_etf(c) and (b and b["type"].lower() == "mmf"
                                      or b is None and a["security_type"].lower() == "etf"):
                g.issue(c,latest,"catalog",a["security_type"] if a else None,
                        b["type"] if b else None,"JoinQuant money-market fund scope","WARN")
            else:
                g.equal(c,latest,"catalog",a is not None,b is not None)
        for c in plan["catalog_samples"]:
            if c not in catalog_infos or c not in catalog:
                continue
            a,b = catalog_infos[c],catalog[c]
            g.row(c)
            if not (money_market_etf(c) and a["security_type"].lower() == "etf" and b["type"].lower() == "mmf"):
                g.equal(c,latest,"type",a["security_type"].lower(),b["type"].lower())
            g.equal(c,latest,"list_date",a["list_date"],b["start_date"][:10])
            end = b["end_date"][:10]
            stop = a.get("delist_date")
            if stop and stop<=latest:
                if not expected_catalog_end(c, stop, end):
                    g.issue(c,stop,"last_trade_date",terminal_trades[c],end,
                            "JoinQuant end_date outside last-trade or delisting tolerance")
            else:
                g.equal(c,latest,"active",True,end>=latest)
        reqs = {r["security_id"]:r for r in plan["securities"]}
        for c,req in reqs.items():
            if {"C6.3","C6.4"}.intersection(req["cases"]) and c in catalog:
                stop = infos[c].get("delist_date")
                end = catalog[c]["end_date"][:10]
                if stop and stop <= latest and not expected_catalog_end(c, stop, end):
                    groups["C6"].equal(c,stop,"tail_end",req["end_date"],end)
        events = defaultdict(list)
        for event in snapshot.corporate_action():
            events[event["security_id"]].append(event)
        for history in events.values():
            history.sort(key=lambda e:e["ex_date"])
        seen = set()
        for code,records in groupby(rows(z,"daily_bars"),key=lambda r:r["jq_code"]):
            c = jq_to_qsuite(code)
            if c in seen or c not in reqs:
                raise ValueError(f"Unexpected or repeated security block {code}")
            remote = {}
            for r in records:
                if r["trade_date"] in remote:
                    raise ValueError(f"Duplicate daily bar {code} {r['trade_date']}")
                remote[r["trade_date"]] = r
            security_checks(snapshot,reqs[c],remote,infos[c],cal,events[c],groups,latest)
            seen.add(c)
        for c in sorted(reqs.keys()-seen):
            security_checks(snapshot,reqs[c],{},infos[c],cal,events[c],groups,latest)
        g = groups["C7"]
        lo,hi = plan["index_range"]
        local = {r["trade_date"]:r for r in snapshot.index_daily_bar()
                 if r["index_id"]==INDEX and lo<=r["trade_date"]<=hi}
        remote = {r["trade_date"]:r for r in rows(z,"index_daily_bar") if jq_to_qsuite(r["jq_code"])==INDEX}
        for d in sorted(local.keys() | remote.keys() | {d for d in cal if lo<=d<=hi}):
            g.row(INDEX)
            if d not in local or d not in remote:
                g.issue(INDEX,d,"index_bar",d in local,d in remote,"missing index bar")
                continue
            for f in OHLC:
                g.numeric(INDEX,d,f,local[d][f],remote[d][f],absolute="0.01",relative="0.0001")
            g.numeric(INDEX,d,"amount",local[d]["amount"],remote[d]["money"],relative="0.005",units=True)
        members = [r for r in snapshot.index_constituent() if r["index_id"]==INDEX]
        sets = defaultdict(set)
        for r in rows(z,"index_constituents"):
            sets[r["snapshot_date"]].add(jq_to_qsuite(r["jq_code"]))
        for d in plan["constituent_dates"]:
            expected = {r["security_id"] for r in members if active(r,d)}
            grade = "WARN" if d<"2010" and len(expected ^ sets[d])<=2 else "FAIL"
            compare_sets(g,d,"constituent",expected,sets[d],grade)
        industry_checks(snapshot,plan,z,groups["C8"],members)
        export_warnings = []
        for warning in meta["warnings"]:
            scope,c = warning["scope"],warning["jq_code"]
            if scope == "is_st" and infos.get(jq_to_qsuite(c),{}).get("security_type","").lower() == "etf":
                continue
            export_warnings.append(warning)
            affected = {"index":{"C7"},"constituents":{"C7"},"industry":{"C8"}}.get(scope)
            if affected is None:
                affected = {k.split(".")[0] for k in reqs[jq_to_qsuite(c)]["cases"]}
                if scope=="post":
                    affected &= {"C4","C6"}
                if scope=="is_st":
                    affected &= {"C5"}
            for name in affected:
                groups[name].issue(c,warning["start_date"],scope,None,None,warning["message"],"WARN")
    return dict(plan_id=plan["plan_id"],latest_trade_date=latest,
                case_groups=[g.result() for g in groups.values()],export_warnings=export_warnings)


def render(report):
    fields = ["case_group","status","samples","rows_compared","mismatch_count","max_abs_diff","max_rel_diff"]
    lines = ["| "+" | ".join(fields)+" |","|"+"---|"*len(fields)]
    for g in report["case_groups"]:
        lines.append("| "+" | ".join(str(g[k]) for k in fields)+" |")
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data-root",default=os.environ.get("QSUITE_DATA_ROOT","./data"),type=Path)
    p.add_argument("--plan",required=True,type=Path)
    p.add_argument("--jq-zip",required=True,type=Path)
    p.add_argument("--out",default=Path("./jq_reconcile_out"),type=Path)
    p.add_argument("--json-only", action="store_true")
    args = p.parse_args()
    if args.json_only:
        diffs = args.out / "diffs"
        diffs.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            streams = {name: stack.enter_context((diffs / f"{name}.jsonl").open("w", encoding="utf-8"))
                       for name in (f"C{i}" for i in range(1, 9))}
            report = reconcile(ParquetSnapshot(args.data_root), json.loads(args.plan.read_text()),
                               args.jq_zip, streams)
        output = json.dumps(report, ensure_ascii=False, indent=2)
        (args.out / "summary.json").write_text(output)
        print(output)
        return
    report = reconcile(ParquetSnapshot(args.data_root),json.loads(args.plan.read_text()),args.jq_zip)
    args.out.mkdir(parents=True,exist_ok=True)
    (args.out/"reconcile_report.json").write_text(json.dumps(report,ensure_ascii=False,indent=2))
    table = render(report)
    print(table)
    sections = [table]
    for g in report["case_groups"]:
        details = {k:g[k] for k in ("top_diffs","match_rates","industry_gaps") if g.get(k)}
        if details:
            sections.extend(["## "+g["case_group"],"```json\n"+json.dumps(details,ensure_ascii=False,indent=2)+"\n```"])
    (args.out/"reconcile_report.md").write_text("\n\n".join(sections)+"\n")


if __name__=="__main__":
    main()
