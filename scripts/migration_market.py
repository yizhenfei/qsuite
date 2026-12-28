"""Manifest contracts used by the baseline market readers, including pinned history."""

import re
from datetime import date, datetime, timezone
from pathlib import Path

SINGLE = {
    "trading_calendar", "security_info", "security_industry", "security_ownership", "share_capital",
    "etf_nav", "corporate_action", "index_info", "index_daily_bar", "index_constituent", "financial_report",
    "forecast", "express", "index_weight", "share_float", "holder_trade", "repurchase", "holder_number",
    "future_contract", "future_dominant",
}
PARTITIONED = {
    "daily_bar", "daily_basic", "margin_trading", "money_flow", "pledge_stat", "fund_share",
    "future_daily_bar", "minute_bar", "intraday_agg_daily",
}
KLINE = {"1m", "15m", "1h", "4h", "1d"}
CRYPTO_INTERVALS = {
    "crypto_kline": KLINE, "crypto_mark_index": KLINE, "crypto_oi_metrics": (KLINE - {"1m"}) | {"5m"},
}


def _valid(ok):
    if not ok:
        raise ValueError("invalid or incomplete market manifest")


def _count(row):
    count = row["row_count"]
    _valid(type(count) is int and 0 <= count < 2**64)
    return count


def _file(row):
    _count(row)
    _valid(type(row["byte_size"]) is int and 0 < row["byte_size"] < 2**64
           and re.fullmatch("[a-f0-9]{64}", row["sha256"]))
    path = Path(row["path"])
    _valid(path.parts[:1] == ("data",) and ".." not in path.parts and str(path) == row["path"]
           and path.suffix == ".parquet")
    return row


def _partitions(table, *, monthly=False):
    total = 0
    previous = (0, 0)
    _valid(isinstance(table["partitions"], list))
    if table.get("latest_trade_date") is not None:
        date.fromisoformat(table["latest_trade_date"])
    for part in table["partitions"]:
        year = part["year"]
        month = part["month"] if monthly else 1
        _valid(type(year) is int and type(month) is int and 1 <= month <= 12 and previous < (year, month))
        previous = (year, month)
        total += _count(part)
        yield _file(part)
    _valid(total == _count(table))


def market_entries(doc, *, crypto, research=False):
    _valid(type(doc["schema_version"]) is int and doc["schema_version"] == 1
           and isinstance(doc["generated_at"], str) and isinstance(doc["tables"], dict))
    tables = doc["tables"]
    if not crypto:
        _valid("market" not in doc and doc["calendar_start_date"] == "1990-12-19"
               and date.fromisoformat(doc["latest_trade_date"]) >= date(1990, 12, 19)
               and tables.keys() <= SINGLE | PARTITIONED)
        # B publishes the calendar first. An older snapshot can legitimately
        # pin that publication alone. A research universe also needs bars.
        _valid(_count(tables["trading_calendar"]) > 0)
        if research or tables.get("daily_bar") is not None:
            _valid(_count(tables["security_info"]) > 0)
            _valid(_count(tables["daily_bar"]) > 0)
        for name, table in tables.items():
            if table is None:
                continue
            if name in SINGLE:
                yield _file(table)
            else:
                yield from _partitions(table, monthly=name == "minute_bar")
        return

    cutoff = doc["cutoff_time_ms"]
    _valid(doc["market"] == "crypto" and type(cutoff) is int and cutoff % 60000 == 0
           and doc["cutoff_time_utc"] == datetime.fromtimestamp(cutoff // 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
           and isinstance(doc["symbols"], list) and doc["symbols"]
           and all(isinstance(s, str) and s for s in doc["symbols"])
           and tables.keys() <= {"crypto_instrument", "crypto_funding_rate"} | CRYPTO_INTERVALS.keys())
    intervals = doc["intervals"]
    _valid(isinstance(intervals, list) and intervals and len(set(intervals)) == len(intervals)
           and "1m" in intervals and set(intervals) == set(tables["crypto_kline"])
           and _count(tables["crypto_instrument"]) > 0)
    yield _file(tables["crypto_instrument"])
    if tables.get("crypto_funding_rate") is not None:
        yield _file(tables["crypto_funding_rate"])
    for name, supported in CRYPTO_INTERVALS.items():
        group = tables.get(name, {})
        _valid(isinstance(group, dict) and group.keys() <= supported)
        for table in group.values():
            _valid(_count(table) > 0)
            yield from _partitions(table)
