from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

if __package__:
    from .parquet_io import JQ_START_DATE, LocalSnapshot, ParquetSnapshot, qsuite_to_jq
else:
    from parquet_io import JQ_START_DATE, LocalSnapshot, ParquetSnapshot, qsuite_to_jq

INDEX = "000300.SH"
CUT = "2021-12-13"
SPECIAL_ACTION_KINDS = ("RightsIssue", "Restructuring", "ShareReform")


def years_back(day, years):
    d = date.fromisoformat(day)
    try:
        return d.replace(year=d.year - years).isoformat()
    except ValueError:
        return d.replace(year=d.year - years, day=28).isoformat()


def eligible(code, kind):
    return (code.endswith((".SH", ".SZ")) and kind.lower() in {"stock", "etf"}
            and not (kind.lower() == "stock" and code.startswith(("900", "200"))))


def active(row, day):
    return row["in_date"] <= day < (row.get("out_date") or "9999")


def build_plan(snapshot: LocalSnapshot, seed: int = 42) -> dict:
    latest = snapshot.latest_trade_date()
    cal = [d for d in snapshot.trading_calendar() if JQ_START_DATE <= d <= latest]
    if not cal:
        raise ValueError("Empty trading calendar in JoinQuant coverage")
    first = cal[0]
    infos = {r["security_id"]: r for r in snapshot.security_info()
             if eligible(r["security_id"], r["security_type"]) and r["list_date"] <= latest}
    stocks = sorted(c for c in infos if infos[c]["security_type"] == "Stock")
    stock_ids = set(stocks)
    etfs = sorted(set(infos) - stock_ids)
    dead = [c for c in stocks if (infos[c].get("delist_date") or "9999") <= latest]
    rng = random.Random(seed)
    windows = defaultdict(lambda: defaultdict(list))

    def sample(pool, n, prefer=()):
        pool = sorted(set(pool))
        preferred = [c for c in prefer if c in pool][:n]
        rest = sorted(set(pool) - set(preferred))
        return preferred + rng.sample(rest, min(n - len(preferred), len(rest)))

    def window(code, case, start, end):
        r = infos[code]
        start = max(first, r["list_date"], start)
        stop = r.get("delist_date")
        end = min(end, latest)
        if stop and stop <= end:
            i = bisect_left(cal, stop)
            if not i:
                return
            end = cal[i - 1]
        if bisect_left(cal, start) < bisect_right(cal, end):
            pair = [start, end]
            if pair not in windows[code][case]:
                windows[code][case].append(pair)

    recent = years_back(latest, 5)
    def prices(code, case):
        window(code, case, "2010-01-01", "2015-12-31")
        window(code, case, recent, latest)

    boards = defaultdict(list)
    for c in stocks:
        boards[infos[c]["board"]].append(c)
    current = snapshot.daily_bars(stock_ids, latest, latest)
    turnover = {r["security_id"]: r["amount"] or 0 for r in current}
    for pool in ([c for c in boards["Main"] if c.endswith(".SH")],
                 [c for c in boards["Main"] if c.endswith(".SZ")], boards["ChiNext"], boards["STAR"]):
        liquid = sorted(pool,key=lambda c: (-turnover.get(c,0),c))[:32]
        for c in sample(liquid, 8):
            prices(c, "C3.1")
    ranked = sorted((Decimal(str(r["close"])), r["security_id"]) for r in current
                    if r.get("close") and r["trade_status"] == "Trading")
    for c in sorted({c for _, c in ranked[:2] + ranked[-2:]} | ({"600519.SH"} & set(stocks))):
        prices(c, "C3.2")
    for c in sample(etfs, 10, ("510300.SH","510500.SH","159915.SZ","511010.SH","518880.SH")):
        prices(c, "C3.3")

    events = defaultdict(list)
    for row in snapshot.corporate_action():
        if row["security_id"] in infos and first <= row["ex_date"] <= latest:
            events[row["security_id"]].append(row)
    pools = defaultdict(set)
    special_action_stocks = defaultdict(set)
    for c, rows in events.items():
        dates = [r["ex_date"] for r in rows]
        for r in rows:
            cash, mult = (Decimal(str(r[k])) for k in ("cash_dividend_per_unit", "share_multiplier"))
            if c in etfs:
                pools["C4.4"].add(c)
                continue
            kind = r.get("action_kind", "Ordinary")
            if kind in SPECIAL_ACTION_KINDS:
                special_action_stocks[kind].add(c)
            if kind == "Ordinary" and cash > 0 and mult == 1:
                pools["C4.1"].add(c)
            if kind == "Ordinary" and mult >= Decimal("1.5"):
                pools["C4.2"].add(c)
            if (kind in SPECIAL_ACTION_KINDS or (cash > 0 and mult != 1)
                    or mult < 1 or dates.count(r["ex_date"]) > 1):
                pools["C4.3"].add(c)
    special_prefer = tuple(dict.fromkeys(
        c for kind in SPECIAL_ACTION_KINDS for c in sorted(special_action_stocks[kind])[:2]
    ))
    for case in sorted(pools):
        prefer = special_prefer if case == "C4.3" else ("600519.SH","600036.SH","601088.SH","000651.SZ")
        for c in sample(pools[case], 5 if case == "C4.4" else 10, prefer):
            window(c, case, first, latest)
            i = bisect_left(cal, infos[c].get("delist_date") or "9999")
            if i:
                end = cal[i-1]
                window(c, "C4.5", years_back(end, 10), end)

    for board, since in [("STAR","2019-01-01"),("ChiNext","2020-08-24"),("Main","2023-04-10")]:
        for c in sample([c for c in boards[board] if infos[c]["list_date"] >= since], 5):
            i = bisect_left(cal, infos[c]["list_date"])
            window(c, "C5.1", infos[c]["list_date"], cal[min(i+9, len(cal)-1)])
    for c in sample([c for c in boards["ChiNext"] if infos[c]["list_date"] <= "2020-08-17"], 5):
        window(c, "C5.2", "2020-08-17", "2020-08-31")
    for case, n, length in [("C5.4",5,40), ("C6.4",10,30)]:
        for c in sample(dead, n):
            i = bisect_left(cal, infos[c]["delist_date"])
            window(c, case, cal[max(0, i-length)], latest)
    for c in ("000022.SZ","001872.SZ","601299.SH","601766.SH"):
        if c in infos:
            window(c, "C6.3", first, latest)

    catalog = sorted(set(sample(set(stocks)-set(dead), 50) + sample(dead, 200) + sample(etfs, 20)))
    probes = set(stocks) & (set(windows) | set(catalog))
    previous = {}
    selected = defaultdict(set)
    ex_days = {c: {r["ex_date"] for r in rows} for c, rows in events.items()}
    positions = {d: i for i, d in enumerate(cal)}
    suspended_since = {}
    def discover(c, case, limit, start, end, key=None):
        key = key or c
        if key not in selected[case] and len(selected[case]) < limit:
            window(c, case, start, end)
            selected[case].add(key)

    for year in range(int(first[:4]), int(latest[:4])+1):
        rows = snapshot.daily_bars(probes, max(first, f"{year}-01-01"), min(latest, f"{year}-12-31"))
        for r in sorted(rows, key=lambda r: (r["trade_date"], r["security_id"])):
            c, day = r["security_id"], r["trade_date"]
            if day not in positions:
                continue
            i = positions[day]
            left, right = cal[max(0,i-5)], cal[min(len(cal)-1,i+5)]
            old = previous.get(c)
            if "ST" in (r["risk_status"], old) and r["risk_status"] != old:
                if c in selected["C5.3"] or len(selected["C5.3"]) < 15:
                    window(c, "C5.3", left, right)
                    selected["C5.3"].add(c)
            if r["risk_status"] == "Delisting":
                discover(c, "C5.4", 5, left, infos[c].get("delist_date") or right)
            if r["trade_status"] == "Suspended":
                suspended_since.setdefault(c, i)
            elif c in suspended_since:
                begin = suspended_since.pop(c)
                start = cal[max(0, begin-1)]
                discover(c, "C6.1", 10, start, day)
                if any(cal[begin] <= ex <= day for ex in ex_days.get(c, ())):
                    discover(c, "C6.2", 5, start, day)
            if r["has_price_limit"] and (r["low"] >= r["limit_up"] or r["high"] <= r["limit_down"]):
                discover(c, "C5.5", 20, day, day, (c, day))
            previous[c] = r["risk_status"]
    for c, i in sorted(suspended_since.items()):
        discover(c, "C6.1", 10, cal[max(0,i-1)], latest)

    members = [r for r in snapshot.index_constituent() if r["index_id"] == INDEX]
    index_days = [d for d in cal if d >= "2005-04-08"]
    index_dates = {ds[-1] for year in (2006,2010,2015,2018,2020,2022,2024)
                   if (ds := [d for d in index_days if d.startswith(str(year))])}
    transitions = sorted({r[k] for r in members for k in ("in_date","out_date")
                          if r.get(k) and r[k] in positions and r[k] >= "2005-04-08"})
    transitions.sort(key=lambda d: d[5:7] not in ("06","12"))
    for d in transitions:
        i = bisect_left(index_days, d)
        if i and len(index_dates | {index_days[i-1], d}) <= 12:
            index_dates.update((index_days[i-1], d))
    if index_days and len(index_dates) < 12:
        index_dates.add(index_days[-1])
    pre = [d for d in index_days if d < CUT]
    post = [d for d in index_days if d >= CUT]
    def anchors(days):
        if not days:
            return []
        return [days[max(0,len(days)-252)], days[-1]] if len(days)>252 else [days[0], days[-1]]
    snapshots = sorted(set(anchors(pre) + anchors(post)))
    industry_codes = {d: {r["security_id"] for r in members if active(r,d)} for d in snapshots}
    histories = defaultdict(list)
    for r in snapshot.security_industry():
        if r["security_id"] in stock_ids:
            histories[r["security_id"]].append(r["in_date"])
    for c in sample([c for c, ds in histories.items() if len(set(ds)) > 1], 10):
        for d in sorted(set(histories[c]))[1:]:
            if first <= d <= latest:
                center = date.fromisoformat(d)
                for day in cal[bisect_left(cal,(center-timedelta(days=30)).isoformat()):
                               bisect_right(cal,(center+timedelta(days=30)).isoformat())]:
                    if infos[c]["list_date"] <= day < (infos[c].get("delist_date") or "9999"):
                        industry_codes.setdefault(day,set()).add(c)
    securities = []
    for c, cases in sorted(windows.items()):
        intervals = [p for pairs in cases.values() for p in pairs]
        securities.append(dict(security_id=c, jq_code=qsuite_to_jq(c), cases=sorted(cases),
                               windows=dict(cases), start_date=min(p[0] for p in intervals),
                               end_date=max(p[1] for p in intervals)))
    plan = dict(seed=seed, latest_trade_date=latest, calendar_range=[first,latest],
                special_dates=[d for d in ("2016-01-04","2016-01-07","2020-02-03") if d <= latest],
                full_catalog=True, catalog_samples=catalog, securities=securities,
                index_range=["2005-04-08",latest], constituent_dates=sorted(index_dates),
                industry_dates=snapshots, industry_codes={d: sorted(cs) for d,cs in industry_codes.items()})
    plan["plan_id"] = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
    return plan


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data-root", default=os.environ.get("QSUITE_DATA_ROOT","./data"), type=Path)
    p.add_argument("--out", default=Path("./jq_reconcile_out"), type=Path)
    p.add_argument("--seed", default=42, type=int)
    args = p.parse_args()
    plan = build_plan(ParquetSnapshot(args.data_root), args.seed)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "reconcile_plan.json").write_text(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
