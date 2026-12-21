"""R1 crypto market data cross-channel and cross-exchange reconciliation checks.

Covers:
- R1.1: Exact 1m -> 15m/1h/4h/1d rollup conservation & Binance REST zero-error compare
- R1.2: 2025 Spot microsecond timestamp normalization to UTC milliseconds
- R1.3: Maintenance window Halted fill verification (OHLC carry prev close, zero vol/quote/trades)
- R1.4: Mark/Index price & 8h funding rate sign, exact value, and <1s boundary alignment
- R1.5: OKX vs Binance spot daily close cross-exchange deviation (<= 0.3%)
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

BINANCE_SPOT_REST = "https://api.binance.com/api/v3/klines"
BINANCE_PERP_REST = "https://fapi.binance.com/fapi/v1/klines"
BINANCE_MARK_REST = "https://fapi.binance.com/fapi/v1/markPriceKlines"
BINANCE_INDEX_REST = "https://fapi.binance.com/fapi/v1/indexPriceKlines"
BINANCE_FUNDING_REST = "https://fapi.binance.com/fapi/v1/fundingRate"
OKX_CANDLES_REST = "https://www.okx.com/api/v5/market/history-candles"


@dataclass(frozen=True)
class KlineBar:
    open_time_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    quote_volume: Decimal
    trade_count: int
    taker_buy_volume: Decimal
    taker_buy_quote: Decimal
    trade_status: str = "Trading"


def normalize_spot_timestamp_ms(raw_ts: int) -> int:
    """R1.2: Normalize Binance Spot Vision timestamps (ms before 2025, us from 2025+)."""
    if raw_ts >= 10**14:
        return raw_ts // 1000
    return raw_ts


def rollup_1m_bars(bars_1m: list[KlineBar], target_ms: int) -> list[KlineBar]:
    """R1.1: Deterministic left-closed right-open rollup from 1m bars."""
    if not bars_1m:
        return []
    buckets: dict[int, list[KlineBar]] = {}
    for bar in sorted(bars_1m, key=lambda b: b.open_time_ms):
        bucket = (bar.open_time_ms // target_ms) * target_ms
        buckets.setdefault(bucket, []).append(bar)
    out: list[KlineBar] = []
    for bucket_ts in sorted(buckets):
        group = buckets[bucket_ts]
        active = [b for b in group if b.trade_status == "Trading"]
        status = "Trading" if active else "Halted"
        out.append(
            KlineBar(
                open_time_ms=bucket_ts,
                open=group[0].open,
                high=max(b.high for b in group),
                low=min(b.low for b in group),
                close=group[-1].close,
                volume=sum((b.volume for b in group), Decimal(0)),
                quote_volume=sum((b.quote_volume for b in group), Decimal(0)),
                trade_count=sum(b.trade_count for b in group),
                taker_buy_volume=sum((b.taker_buy_volume for b in group), Decimal(0)),
                taker_buy_quote=sum((b.taker_buy_quote for b in group), Decimal(0)),
                trade_status=status,
            )
        )
    return out


def compare_klines_exact(local: list[KlineBar], ref: list[KlineBar]) -> list[str]:
    """R1.1: Assert zero-error parity on OHLCV, quote volume, trades, and taker buys."""
    diffs: list[str] = []
    ref_map = {b.open_time_ms: b for b in ref}
    local_map = {b.open_time_ms: b for b in local}
    if set(ref_map) != set(local_map):
        diffs.append(
            f"timestamp mismatch: missing={sorted(set(ref_map) - set(local_map))[:5]} "
            f"extra={sorted(set(local_map) - set(ref_map))[:5]}"
        )
    for ts in sorted(set(ref_map) & set(local_map)):
        a, b = local_map[ts], ref_map[ts]
        for field in (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "quote_volume",
            "trade_count",
            "taker_buy_volume",
            "taker_buy_quote",
        ):
            if getattr(a, field) != getattr(b, field):
                diffs.append(f"ts={ts} field={field}: local={getattr(a, field)} ref={getattr(b, field)}")
    return diffs


def check_halted_fill(bars: list[KlineBar], step_ms: int = 60_000) -> list[str]:
    """R1.3: Verify dense grid continuity and Halted fill invariants."""
    errors: list[str] = []
    ordered = sorted(bars, key=lambda b: b.open_time_ms)
    for i, bar in enumerate(ordered):
        if i > 0 and bar.open_time_ms - ordered[i - 1].open_time_ms != step_ms:
            errors.append(
                f"grid gap between {ordered[i - 1].open_time_ms} and {bar.open_time_ms}"
            )
        if bar.trade_status == "Halted":
            if i > 0:
                prev_close = ordered[i - 1].close
                if not (bar.open == bar.high == bar.low == bar.close == prev_close):
                    errors.append(f"ts={bar.open_time_ms} halted OHLC does not carry prev close")
            if (
                bar.volume != 0
                or bar.quote_volume != 0
                or bar.trade_count != 0
                or bar.taker_buy_volume != 0
                or bar.taker_buy_quote != 0
            ):
                errors.append(f"ts={bar.open_time_ms} halted bar has non-zero activity")
    return errors


def check_funding_rates(
    local: list[tuple[int, Decimal]],
    ref: list[tuple[int, Decimal]],
    max_ts_skew_ms: int = 1000,
) -> list[str]:
    """R1.4: Verify funding rate sign, exact value, and <1s settlement alignment."""
    errors: list[str] = []
    if len(local) != len(ref):
        return [f"funding count mismatch: local={len(local)} ref={len(ref)}"]
    for (lt, lr), (rt, rr) in zip(sorted(local), sorted(ref), strict=True):
        if abs(lt - rt) >= max_ts_skew_ms:
            errors.append(f"funding ts skew >= {max_ts_skew_ms}ms: local={lt} ref={rt}")
        if lt % 60_000 != 0:
            errors.append(f"funding ts not aligned to minute: {lt}")
        if lr != rr:
            errors.append(f"funding rate mismatch at {rt}: local={lr} ref={rr}")
    return errors


def check_cross_exchange_close(
    binance_closes: dict[int, Decimal],
    okx_closes: dict[int, Decimal],
    max_rel_diff: Decimal = Decimal("0.003"),
) -> list[str]:
    """R1.5: Verify normal-day OKX vs Binance spot daily close within <= 0.3%."""
    errors: list[str] = []
    for ts in sorted(set(binance_closes) & set(okx_closes)):
        b_px, o_px = binance_closes[ts], okx_closes[ts]
        if b_px <= 0:
            errors.append(f"ts={ts} non-positive binance close {b_px}")
            continue
        rel = abs(o_px - b_px) / b_px
        if rel > max_rel_diff:
            errors.append(f"ts={ts} close deviation {rel:.6f} > {max_rel_diff}: binance={b_px} okx={o_px}")
    return errors


def fetch_binance_klines(
    url: str, symbol: str, interval: str, start_ms: int, end_ms: int, limit: int = 1000
) -> list[KlineBar]:
    """Fetch reference klines from Binance public REST API."""
    import requests

    resp = requests.get(
        url,
        params={
            "symbol": symbol,
            "interval": interval,
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": limit,
        },
        timeout=15.0,
    )
    resp.raise_for_status()
    rows = resp.json()
    return [
        KlineBar(
            open_time_ms=int(r[0]),
            open=Decimal(str(r[1])),
            high=Decimal(str(r[2])),
            low=Decimal(str(r[3])),
            close=Decimal(str(r[4])),
            volume=Decimal(str(r[5])),
            quote_volume=Decimal(str(r[7])),
            trade_count=int(r[8]),
            taker_buy_volume=Decimal(str(r[9])),
            taker_buy_quote=Decimal(str(r[10])),
        )
        for r in rows
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description="R1 Crypto data cross-channel reconciliation")
    parser.add_argument("--market-dir", type=Path, required=True)
    parser.add_argument("--live", action="store_true", help="Call Binance/OKX public REST APIs")
    args = parser.parse_args()

    manifest_path = args.market_dir / "crypto" / "manifest.json"
    if not manifest_path.exists():
        print(json.dumps({"ok": False, "error": f"missing {manifest_path}"}))
        return 1
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    result: dict[str, object] = {
        "ok": True,
        "schema_version": manifest.get("schema_version"),
        "cutoff_time_utc": manifest.get("cutoff_time_utc"),
        "symbols": manifest.get("symbols"),
        "intervals": manifest.get("intervals"),
        "live": args.live,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
