import argparse
import csv
import io
import json
import os
import types
from datetime import datetime, timezone
from importlib import import_module
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

INDEX = "000300.XSHG"
PRICE = ["open", "high", "low", "close", "pre_close", "volume", "money"]
LIMIT = ["high_limit", "low_limit", "paused"]
INDUSTRY = ["sw_l1_code", "sw_l1_name", "sw_l2_code", "sw_l2_name"]


def day(value):
    return str(value)[:10]


def frame_rows(frame):
    if isinstance(frame, dict):
        return frame.items()
    return frame.iterrows()


def csv_rows(archive, name, fields, rows):
    with archive.open(name + ".csv", "w") as stream:
        with io.TextIOWrapper(stream, encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fields)
            writer.writeheader()
            for row in rows:
                writer.writerow({k: "" if str(v).lower() in {"nan", "nat", "<na>"} else v
                                 for k, v in row.items()})


def export_from_plan(plan: dict, jq_api, out_zip: Path):
    warnings = []

    def fetch(scope, code, start, end, func, fallback):
        try:
            return func()
        except Exception as exc:
            warnings.append(dict(scope=scope, jq_code=code, start_date=start, end_date=end,
                                 message=str(exc)))
            return fallback

    def prices(code, start, end, fields, fq):
        frame = jq_api.get_price(code, start_date=start, end_date=end, frequency="daily",
                                 fields=fields, skip_paused=False, fq=fq)
        return {day(k): {f: r[f] for f in fields} for k, r in frame_rows(frame)}

    def constituents(d):
        return fetch("constituents", INDEX, d, d, lambda: list(jq_api.get_index_stocks(INDEX,date=d)), [])

    member_sets = {}
    def industries():
        for d, codes in sorted(plan["industry_codes"].items()):
            requested = {c.replace(".SH", ".XSHG").replace(".SZ", ".XSHE") for c in codes}
            if d in plan["industry_dates"]:
                if d not in member_sets:
                    member_sets[d] = constituents(d)
                requested.update(member_sets[d])
            ordered = sorted(requested)
            for i in range(0, len(ordered), 100):
                batch = ordered[i:i+100]
                try:
                    result = jq_api.get_industry(batch, date=d) or {}
                except Exception:
                    result = {}
                    for c in batch:
                        result.update(fetch("industry", c, d, d,
                                            lambda: jq_api.get_industry([c],date=d) or {}, {}))
                for c in batch:
                    entry = result.get(c) or {}
                    row = dict(snapshot_date=d, jq_code=c)
                    for level in ("sw_l1","sw_l2"):
                        value = entry.get(level) or {}
                        row[level+"_code"] = value.get("industry_code")
                        row[level+"_name"] = value.get("industry_name")
                    yield row

    def bars():
        total = len(plan["securities"])
        for i, request in enumerate(plan["securities"], 1):
            c, start, end = (request[k] for k in ("jq_code","start_date","end_date"))
            print(f"[{i}/{total}] {c} {start} .. {end}", flush=True)
            raw = fetch("prices", c,start,end, lambda: prices(c,start,end,PRICE+LIMIT,None), {})
            post = fetch("post", c,start,end, lambda: prices(c,start,end,["close"],"post"), {})
            def flags():
                data = jq_api.get_extras("is_st", [c], start_date=start,end_date=end)
                return {day(k): r[c] for k,r in frame_rows(data)}
            kind = request.get("security_type") or sec_types.get(c)
            if not kind and c.startswith("511") and c.endswith(".XSHG"):
                kind = "etf"
            st = fetch("is_st", c,start,end, flags, {}) if (kind or "").lower() == "stock" else {}
            for d,r in sorted(raw.items()):
                yield dict(r, jq_code=c, trade_date=d, post_close=post.get(d,{}).get("close"),
                           is_st=st.get(d))

    if isinstance(out_zip, os.PathLike):
        out_zip = os.fspath(out_zip)
    with ZipFile(out_zip,"w",compression=ZIP_DEFLATED) as archive:
        start,end = plan["calendar_range"]
        days = jq_api.get_trade_days(start_date=start,end_date=end)
        csv_rows(archive,"trade_days",["trade_date"], (dict(trade_date=day(d)) for d in days))
        securities = jq_api.get_all_securities(["stock","etf"])
        fields = ["type","display_name","start_date","end_date"]
        sec_types = {}

        def security_rows():
            for c,r in frame_rows(securities):
                sec_types[c] = r["type"]
                yield dict(jq_code=c, **{k: r[k] for k in fields})

        csv_rows(archive,"securities",["jq_code"]+fields,security_rows())
        start,end = plan["index_range"]
        index = fetch("index",INDEX,start,end,lambda: prices(INDEX,start,end,PRICE,None), {}) if start <= end else {}
        csv_rows(archive,"index_daily_bar",["jq_code","trade_date"]+PRICE,
                 (dict(r,jq_code=INDEX,trade_date=d) for d,r in index.items()))
        member_sets.update({d: constituents(d) for d in plan["constituent_dates"]})
        csv_rows(archive,"index_constituents",["snapshot_date","jq_code"],
                 (dict(snapshot_date=d,jq_code=c) for d,cs in member_sets.items() for c in cs))
        csv_rows(archive,"industries",["snapshot_date","jq_code"]+INDUSTRY, industries())
        csv_rows(archive,"daily_bars",["jq_code","trade_date"]+PRICE+LIMIT+["post_close","is_st"],bars())
        meta = dict(generated_at=datetime.now(timezone.utc).isoformat(), plan_id=plan["plan_id"],
                    latest_trade_date=plan["latest_trade_date"], security_count=len(plan["securities"]),
                    warnings=warnings)
        archive.writestr("meta.json",json.dumps(meta,ensure_ascii=False))


def load_jq_api():
    names = (
        "get_all_securities", "get_extras", "get_index_stocks",
        "get_industry", "get_price", "get_trade_days",
    )
    bindings = {}
    for module_name in ("jqdata.apis", "jqresearch.api", "jqdata"):
        try:
            module = import_module(module_name)
        except ImportError:
            continue
        for name in names:
            if name not in bindings:
                binding = getattr(module, name, None)
                if callable(binding):
                    bindings[name] = binding
        if len(bindings) == len(names):
            return types.SimpleNamespace(**bindings)
    missing = ", ".join(name for name in names if name not in bindings)
    raise ImportError("JoinQuant Research APIs unavailable: " + missing)


def main():
    api = load_jq_api()
    p = argparse.ArgumentParser()
    p.add_argument("--plan",default="reconcile_plan.json",type=Path)
    p.add_argument("--out",default="jq_export.zip",type=Path)
    args = p.parse_args()
    export_from_plan(json.loads(args.plan.read_text()),api,args.out)


if __name__ == "__main__":
    main()
