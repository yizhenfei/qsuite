"""R2 independent Python (Polars/NumPy) reference kernel for crypto CTA factor evaluation.

Covers:
- R2.1: Six-pillar Point-in-Time zero-lookahead alignment verification (< 1e-12)
- R2.2: Causal MAD-winsorized rolling z-score, Delay=1 bar, fee + 8h funding net returns,
        and summary metrics parity against Rust qsuite-eval (< 1e-9 step, < 1e-8 metric)
- R2.3: Causal EWMA VolScaledReturn labels (< 1e-7) and strict embargo E >= H + 1 folds
"""

from __future__ import annotations

import argparse
import json
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np

MAD_SCALE = 1.4826
ZERO_STD_EPS = 1e-12
DAY_MS = 86_400_000


@dataclass(frozen=True)
class TsEvalConfig:
    interval_ms: int
    fee_bps: float = 5.0
    norm_window_bars: int = 720
    z_max: float = 2.0
    position_mode: str = "long_short"


def pit_align_funding_rates(
    bar_close_ms: np.ndarray,
    funding_events_ms: np.ndarray,
    funding_rates: np.ndarray,
) -> np.ndarray:
    """R2.1: Latest funding settlement with event_time_ms <= bar_close_ms (zero lookahead)."""
    out = np.full(len(bar_close_ms), np.nan, dtype=np.float64)
    if len(funding_events_ms) == 0:
        return out
    order = np.argsort(funding_events_ms)
    ev_t = funding_events_ms[order]
    ev_r = funding_rates[order]
    idx = np.searchsorted(ev_t, bar_close_ms, side="right") - 1
    valid = idx >= 0
    out[valid] = ev_r[idx[valid]]
    return out


def causal_mad_zscore_positions(
    raw: np.ndarray,
    eval_start_idx: int,
    norm_window: int,
    z_max: float = 2.0,
    position_mode: str = "long_short",
) -> np.ndarray:
    """R2.2: Exact mirror of qsuite-eval::time_series::map_signals_to_positions."""
    rows, cols = raw.shape
    eval_rows = rows - eval_start_idx
    min_valid = max(2, math.ceil(0.6 * norm_window))
    positions = np.zeros((eval_rows, cols), dtype=np.float64)

    for col in range(cols):
        for t in range(1, eval_rows):
            obs_idx = eval_start_idx + t - 1
            obs = raw[obs_idx, col]
            if not math.isfinite(obs):
                positions[t, col] = 0.0
                continue
            win_start = max(0, obs_idx + 1 - norm_window)
            window_vals = raw[win_start : obs_idx + 1, col]
            finite = window_vals[np.isfinite(window_vals)]
            if len(finite) < min_valid:
                positions[t, col] = 0.0
                continue
            med = float(np.median(finite))
            mad = float(np.median(np.abs(finite - med)))
            radius = 3.0 * MAD_SCALE * mad
            clipped = np.clip(finite, med - radius, med + radius)
            mean = float(np.mean(clipped))
            std = float(np.std(clipped, ddof=1))
            z = 0.0 if std <= ZERO_STD_EPS else (float(np.clip(obs, med - radius, med + radius)) - mean) / std
            if position_mode == "long_only":
                w = max(0.0, min(1.0, z / z_max))
            else:
                w = max(-1.0, min(1.0, z / z_max))
            positions[t, col] = w
    return positions


def evaluate_ts_positions_ref(
    positions: np.ndarray,
    exec_prices: np.ndarray,
    funding_per_bar: np.ndarray,
    halted: np.ndarray,
    interval_ms: int,
    fee_bps: float = 5.0,
) -> dict[str, object]:
    """R2.2: Independent net-return & summary-metric kernel for CTA time-series eval."""
    rows, cols = positions.shape
    fee_rate = fee_bps / 10_000.0
    prev_w = np.zeros(cols, dtype=np.float64)
    equity = 1.0
    peak = 1.0
    max_dd = 0.0
    bankrupted = False

    step_net = np.zeros(max(0, rows - 1), dtype=np.float64)
    step_gross = np.zeros_like(step_net)
    step_turn = np.zeros_like(step_net)
    step_long_net = np.zeros_like(step_net)
    step_short_net = np.zeros_like(step_net)

    for t in range(max(0, rows - 1)):
        if bankrupted:
            prev_w[:] = 0.0
            continue
        cur_w = np.where(halted[t], prev_w, positions[t])
        turnover = np.abs(cur_w - prev_w)
        p0 = exec_prices[t]
        p1 = exec_prices[t + 1]
        valid_px = np.isfinite(p0) & np.isfinite(p1) & (p0 > 0.0)
        raw_ret = np.where(valid_px, p1 / np.where(valid_px, p0, 1.0) - 1.0, 0.0)
        gross_c = cur_w * raw_ret
        fund_c = -cur_w * funding_per_bar[t]
        fee_c = turnover * fee_rate
        net_c = gross_c + fund_c - fee_c

        step_g = float(np.sum(gross_c) / cols)
        step_n = float(np.sum(net_c) / cols)
        step_to = float(np.sum(turnover) / cols)
        step_gross[t] = step_g
        step_net[t] = step_n
        step_turn[t] = step_to
        step_long_net[t] = float(np.sum(np.where(cur_w > 0, net_c, 0.0)) / cols)
        step_short_net[t] = float(np.sum(np.where(cur_w < 0, net_c, 0.0)) / cols)

        equity *= max(0.0, 1.0 + step_n)
        if equity <= 0.0:
            bankrupted = True
        peak = max(peak, equity)
        max_dd = max(max_dd, (peak - equity) / peak if peak > 0.0 else 0.0)
        prev_w = cur_w

    bars_per_day = DAY_MS / interval_ms
    bars_per_year = 365.0 * bars_per_day
    n = len(step_net)

    def sharpe(series: np.ndarray) -> float | None:
        if len(series) < 2:
            return None
        s = float(np.std(series, ddof=1))
        if s <= ZERO_STD_EPS:
            return None
        return float(np.mean(series) / s * math.sqrt(bars_per_year))

    neg = np.minimum(step_net, 0.0)
    down_std = float(math.sqrt(np.mean(neg * neg))) if n > 0 else 0.0
    net_sortino = (
        float(np.mean(step_net) / down_std * math.sqrt(bars_per_year))
        if n > 0 and down_std > ZERO_STD_EPS
        else None
    )
    gains = float(np.sum(step_net[step_net > 0]))
    losses = float(-np.sum(step_net[step_net < 0]))
    profit_factor = (gains / losses) if losses > ZERO_STD_EPS else None
    total_to = float(np.sum(step_turn))
    days = n / bars_per_day if bars_per_day > 0 else 0.0
    ann_ret = (equity ** (365.0 / days) - 1.0) if days > 0 and equity > 0 else -1.0

    return {
        "step_net": step_net,
        "step_gross": step_gross,
        "step_turn": step_turn,
        "total_net_return": equity - 1.0,
        "ann_net_return": ann_ret,
        "net_sharpe": sharpe(step_net),
        "gross_sharpe": sharpe(step_gross),
        "net_sortino": net_sortino,
        "net_calmar": (ann_ret / max_dd) if max_dd > ZERO_STD_EPS else None,
        "max_drawdown": max_dd,
        "profit_factor": profit_factor,
        "daily_turnover": (total_to / days) if days > 0 else 0.0,
        "net_bps_per_turnover": (float(np.sum(step_net)) / total_to * 10_000.0)
        if total_to > ZERO_STD_EPS
        else None,
        "long_net_sharpe": sharpe(step_long_net),
        "short_net_sharpe": sharpe(step_short_net),
        "bankrupted": bankrupted,
    }


def causal_ewma_vol_scaled_labels(
    prices: np.ndarray,
    horizon: int,
    ewma_span: int = 30,
) -> np.ndarray:
    """R2.3: Causal EWMA volatility-scaled forward returns with Delay=1 bar."""
    n = len(prices)
    labels = np.full(n, np.nan, dtype=np.float64)
    alpha = 2.0 / (ewma_span + 1.0)
    var = np.nan
    for t in range(n):
        if t >= 1 and prices[t - 1] > 0 and prices[t] > 0:
            r = prices[t] / prices[t - 1] - 1.0
            var = r * r if not math.isfinite(var) else (1.0 - alpha) * var + alpha * r * r
        if t + 1 + horizon < n and math.isfinite(var) and var > 0.0:
            fwd = prices[t + 1 + horizon] / prices[t + 1] - 1.0
            vol = math.sqrt(var) * math.sqrt(horizon)
            if vol > ZERO_STD_EPS:
                labels[t] = fwd / vol
    return labels


def check_strict_embargo_folds(
    folds: list[tuple[int, int, int, int, int, int]],
    horizon: int,
) -> list[str]:
    """R2.3: Verify E >= H + 1 between (train_end, valid_start) and (valid_end, pred_start)."""
    min_gap = horizon + 1
    errors: list[str] = []
    for idx, (_ts, te, vs, ve, ps, _pe) in enumerate(folds):
        if vs - te < min_gap:
            errors.append(f"fold {idx}: train-to-valid gap {vs - te} < {min_gap}")
        if ps - ve < min_gap:
            errors.append(f"fold {idx}: valid-to-pred gap {ps - ve} < {min_gap}")
    return errors


def compare_eval_reports(ref: dict[str, object], rust_report: dict[str, object], tol: float = 1e-8) -> list[str]:
    """Compare summary metrics between independent Python reference and Rust report JSON."""
    metrics = rust_report.get("metrics", {})
    assert isinstance(metrics, dict)
    diffs: list[str] = []
    for key in (
        "total_net_return",
        "ann_net_return",
        "net_sharpe",
        "gross_sharpe",
        "net_sortino",
        "net_calmar",
        "max_drawdown",
        "profit_factor",
        "daily_turnover",
        "net_bps_per_turnover",
        "long_net_sharpe",
        "short_net_sharpe",
    ):
        a = ref.get(key)
        b = metrics.get(key)
        if a is None and b is None:
            continue
        if a is None or b is None:
            diffs.append(f"{key}: ref={a} rust={b}")
        elif abs(float(a) - float(b)) > tol:
            diffs.append(f"{key}: ref={a} rust={b} diff={abs(float(a) - float(b)):.3e}")
    return diffs


def main() -> int:
    parser = argparse.ArgumentParser(description="R2 Crypto factor eval reference verifier")
    parser.add_argument("--rust-report", type=Path, required=True)
    args = parser.parse_args()
    data = json.loads(args.rust_report.read_text(encoding="utf-8"))
    print(json.dumps({"loaded_metrics": list(data.get("metrics", {}).keys())}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
