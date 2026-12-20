#!/usr/bin/env python3

import argparse
import csv
import json
import re
from collections import defaultdict, deque
from dataclasses import asdict, dataclass
from decimal import Decimal
from math import fsum, sqrt
from pathlib import Path

PRICE_TOLERANCE = Decimal("0.002")
NAV_TOLERANCE = Decimal("0.001")
SYMBOL = re.compile(r"\b(\d{6})\.(XSHG|XSHE|SH|SZ)\b", re.IGNORECASE)
EXCHANGE = {"XSHG": "SH", "XSHE": "SZ", "SH": "SH", "SZ": "SZ"}
SIDE = {"买": "buy", "卖": "sell", "buy": "buy", "sell": "sell"}


@dataclass(frozen=True)
class Trade:
    date: str
    symbol: str
    side: str
    qty: int
    price: Decimal
    commission: Decimal

    @property
    def key(self):
        return self.date, self.symbol, self.side

    def detail(self):
        return {**asdict(self), "price": float(self.price), "commission": float(self.commission)}


def read_csv(directory, name):
    with (directory / name).open(encoding="utf-8-sig", newline="") as file:
        yield from csv.DictReader(file)


def read_json(directory, name):
    with (directory / name).open(encoding="utf-8-sig") as file:
        return json.load(file, parse_float=Decimal)


def normalize_symbol(*fields):
    for field in fields:
        if match := SYMBOL.search(field or ""):
            code, exchange = match.groups()
            return f"{code}.{EXCHANGE[exchange.upper()]}"
    raise ValueError(f"missing security symbol in {fields!r}")


def number(value):
    return Decimal(str(value).strip().replace(",", ""))


def jq_trades(directory):
    trades = []
    unfilled = 0
    for row in read_csv(directory, "transactions.csv"):
        qty = abs(int(number(row["shares"].strip().removesuffix("股"))))
        if qty == 0:
            unfilled += 1
            continue
        trades.append(Trade(
            row["datetime"][:10],
            normalize_symbol(row.get("security_code"), row.get("security_name")),
            SIDE[row["side"].strip().lower()],
            qty,
            number(row["price"]),
            number(row["commission"]),
        ))
    return trades, unfilled


def _parse_qbt_trade(row):
    return Trade(
        row["trade_date"],
        normalize_symbol(row.get("symbol"), row.get("security_id")),
        SIDE[row["side"].strip().lower()],
        abs(int(number(row["qty"]))),
        number(row["price"]),
        number(row["commission"]),
    )


def qbt_trades(directory):
    return [_parse_qbt_trade(row) for row in read_csv(directory, "trades.csv")]


def date_values(rows, date_column, value_column):
    result = {}
    for row in rows:
        date = row[date_column]
        if date in result:
            raise ValueError(f"duplicate date {date} in {value_column} series")
        result[date] = number(row[value_column])
    return result


def returns_from_nav(nav):
    previous = Decimal(1)
    returns = {}
    for date, current in sorted(nav.items()):
        returns[date] = current / previous - 1 if previous else None
        previous = current
    return returns


def pearson(pairs):
    if len(pairs) < 2:
        return None
    left, right = zip(*pairs)
    if min(left) == max(left) or min(right) == max(right):
        return None
    left_mean = fsum(left) / len(left)
    right_mean = fsum(right) / len(right)
    left_centered = [float(value) - left_mean for value in left]
    right_centered = [float(value) - right_mean for value in right]
    covariance = fsum(a * b for a, b in zip(left_centered, right_centered))
    scale = sqrt(fsum(a * a for a in left_centered) * fsum(b * b for b in right_centered))
    return max(-1.0, min(1.0, covariance / scale)) if scale else None


def nav_comparison(jq_nav, qbt_nav):
    jq_returns = returns_from_nav(jq_nav)
    qbt_returns = returns_from_nav(qbt_nav)
    dates = sorted(jq_nav.keys() & qbt_nav.keys())
    nav_pairs = [(jq_nav[date], qbt_nav[date]) for date in dates]
    ret_pairs = [
        (jq_returns[date], qbt_returns[date])
        for date in dates
        if jq_returns[date] is not None and qbt_returns[date] is not None
    ]
    first_date = next((date for date in dates if abs(qbt_nav[date] - jq_nav[date]) > NAV_TOLERANCE), None)
    detail = None
    if first_date is not None:
        detail = {
            "date": first_date,
            "jq_nav": float(jq_nav[first_date]),
            "qbt_nav": float(qbt_nav[first_date]),
            "nav_diff": float(qbt_nav[first_date] - jq_nav[first_date]),
            "jq_daily_ret": as_number(jq_returns[first_date]),
            "qbt_daily_ret": as_number(qbt_returns[first_date]),
        }
    return {
        "nav_corr": pearson(nav_pairs),
        "daily_ret_corr": pearson(ret_pairs),
        "max_abs_nav_diff": as_number(max((abs(b - a) for a, b in nav_pairs), default=None)),
        "max_abs_daily_ret_diff": as_number(max((abs(b - a) for a, b in ret_pairs), default=None)),
        "first_nav_diff_date": first_date,
        "first_nav_diff_detail": detail,
    }


def group_trades(trades, key):
    groups = defaultdict(list)
    for index, trade in enumerate(trades):
        groups[key(trade)].append(index)
    return groups


def exact_matches(jq, qbt):
    key = lambda trade: (*trade.key, trade.qty)
    jq_groups = group_trades(jq, key)
    qbt_groups = group_trades(qbt, key)
    matches = {}
    for group in jq_groups.keys() & qbt_groups.keys():
        left = deque(sorted(jq_groups[group], key=lambda i: jq[i].price))
        right = deque(sorted(qbt_groups[group], key=lambda i: qbt[i].price))
        while left and right:
            i, j = left[0], right[0]
            difference = qbt[j].price - jq[i].price
            if abs(difference) <= PRICE_TOLERANCE:
                matches[left.popleft()] = right.popleft()
            elif difference > 0:
                left.popleft()
            else:
                right.popleft()
    return matches


def pair_remaining(jq, qbt, jq_indices, qbt_indices, key):
    candidates = defaultdict(deque)
    for i in sorted(qbt_indices):
        candidates[key(qbt[i])].append(i)
    pairs = []
    for i in sorted(jq_indices):
        group = candidates[key(jq[i])]
        if group:
            j = group.popleft()
            pairs.append((i, j))
            jq_indices.remove(i)
            qbt_indices.remove(j)
    return pairs


def trade_comparison(jq, qbt, unfilled):
    matches = exact_matches(jq, qbt)
    jq_indices = set(range(len(jq))) - matches.keys()
    qbt_indices = set(range(len(qbt))) - set(matches.values())
    same_qty = pair_remaining(jq, qbt, jq_indices, qbt_indices, lambda trade: (*trade.key, trade.qty))
    same_key = pair_remaining(jq, qbt, jq_indices, qbt_indices, lambda trade: trade.key)
    same_date = pair_remaining(jq, qbt, jq_indices, qbt_indices, lambda trade: trade.date)
    pairs = same_qty + same_key + same_date
    pairs.extend((i, None) for i in jq_indices)
    pairs.extend((None, j) for j in qbt_indices)
    pairs.sort(key=lambda pair: (
        jq[pair[0]].date if pair[0] is not None else qbt[pair[1]].date,
        pair[0] if pair[0] is not None else len(jq),
        pair[1] if pair[1] is not None else len(qbt),
    ))
    return {
        "jq_tx_count": len(jq),
        "qbt_tx_count": len(qbt),
        "jq_unfilled_transaction_rows": unfilled,
        "exact_match_count": len(matches),
        "date_sym_side_match_count": len(matches) + len(same_qty) + len(same_key),
        "first_trade_mismatches": [
            {
                "jq": jq[i].detail() if i is not None else None,
                "qbt": qbt[j].detail() if j is not None else None,
            }
            for i, j in pairs[:5]
        ],
    }


def as_number(value):
    if value is None or isinstance(value, int):
        return value
    return float(value)


def metric_pair(jq, qbt):
    jq, qbt = [number(value) if isinstance(value, str) else value for value in (jq, qbt)]
    difference = qbt - jq if jq is not None and qbt is not None else None
    return {"jq": as_number(jq), "qbt": as_number(qbt), "diff": as_number(difference)}


LEGACY_REPORT_FILES = ("summary.json", "equity.csv", "trades.csv", "orders.csv")


def qbt_bundle(directory):
    has_export = (directory / "export.json").is_file()
    legacy_present = [name for name in LEGACY_REPORT_FILES if (directory / name).is_file()]
    if has_export and legacy_present:
        raise ValueError(
            f"mixed backtest report directory {directory}: "
            f"export.json conflicts with {', '.join(legacy_present)}"
        )
    if (directory / "summary.json").is_file():
        summary = read_json(directory, "summary.json")
        equity = date_values(read_csv(directory, "equity.csv"), "trade_date", "total_equity")
        fills = qbt_trades(directory)
        return summary, equity, fills
    if has_export:
        bundle = read_json(directory, "export.json")
        summary = bundle["summary"]
        equity = date_values(bundle["equity_curve"], "trade_date", "total_equity")
        fills = [_parse_qbt_trade(row) for row in bundle["trades"]]
        return summary, equity, fills
    raise FileNotFoundError(f"expected summary.json or export.json in {directory}")


def compare(jq_dir, qbt_dir):
    jq_summary = read_json(jq_dir, "summary_metrics.json")
    qbt_summary, qbt_equity, qbt_fills = qbt_bundle(qbt_dir)
    jq_metrics = jq_summary["metrics"]
    qbt_metrics = qbt_summary["metrics"]
    jq_nav = date_values(read_csv(jq_dir, "daily_returns.csv"), "date", "nav")
    raw_cash = (qbt_summary.get("config") or {}).get("initial_cash") or qbt_summary.get("initial_cash")
    initial_cash = number(raw_cash)
    if initial_cash <= 0:
        raise ValueError("qsuite initial cash must be positive")
    qbt_nav = {date: equity / initial_cash for date, equity in qbt_equity.items()}

    jq_fills, unfilled = jq_trades(jq_dir)
    metrics = {
        field: metric_pair(jq_metrics[jq_field], qbt_metrics[qbt_field])
        for field, jq_field, qbt_field in [
            ("total_return", "algorithm_return", "total_return"),
            ("annualized_return", "annual_algo_return", "annualized_return"),
            ("benchmark_return", "benchmark_return", "benchmark_total_return"),
            ("max_drawdown", "max_drawdown", "max_drawdown"),
            ("sharpe", "sharpe", "sharpe_ratio"),
        ]
    }
    metrics["tx_count"] = metric_pair(len(jq_fills), len(qbt_fills))
    metrics["total_commission"] = metric_pair(
        sum(trade.commission for trade in jq_fills), qbt_metrics["total_commission"],
    )
    strategy_name = (
        jq_summary.get("strategy")
        or (qbt_summary.get("strategy_meta") or {}).get("name")
        or qbt_summary.get("strategy_name")
    )
    return {
        "slug": jq_dir.resolve().name,
        "name": strategy_name,
        "start_date": (jq_summary.get("configured_start_date") or min(jq_nav))[:10],
        "end_date": (jq_summary.get("configured_end_date") or max(jq_nav))[:10],
        "jq_days": len(jq_nav),
        "qbt_days": len(qbt_nav),
        "common_days": len(jq_nav.keys() & qbt_nav.keys()),
        "metrics": metrics,
        "nav_comparison": nav_comparison(jq_nav, qbt_nav),
        "trade_comparison": trade_comparison(jq_fills, qbt_fills, unfilled),
    }


def main():
    parser = argparse.ArgumentParser(description="Compare JoinQuant and qsuite exports")
    parser.add_argument("--jq-dir", type=Path, required=True)
    parser.add_argument("--qbt-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = compare(args.jq_dir, args.qbt_dir)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(result, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
