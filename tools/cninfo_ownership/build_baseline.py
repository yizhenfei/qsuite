"""Double-date causal merge state machine producing frozen PIT ownership baseline."""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import hashlib
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from extract_ownership import (
    LlmExtractor,
    OwnershipObservation,
    extract_l1_annual_report,
    extract_l1_notice,
    is_garbled_pdf_text,
    locate_controller_excerpt,
)
from schema import (
    EVIDENCE_AUDIT_SCHEMA,
    OWNERSHIP_TYPES,
    SECURITY_OWNERSHIP_SCHEMA,
    SECURITY_OWNERSHIP_START_DATE,
    normalize_tushare_ent_type,
)

LOW_CONFIDENCE_THRESHOLD = 0.85
MIN_APPLY_CONFIDENCE = 0.70
IPO_ANCHOR_MAX_LAG_DAYS = 365
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
GENERIC_CONTROLLER_NAMES = frozenset(
    {
        "自然人",
        "境内自然人",
        "境外自然人",
        "中央国资管理机构",
        "地方国资管理机构",
        "地方国有企业",
        "中央国有企业",
        "国有企业",
        "未披露",
        "其他",
        "法人",
        "境外法人",
    }
)


@dataclass
class Interval:
    security_id: str
    in_date: str
    out_date: str | None
    ownership_type: str
    controller_name: str


@dataclass(frozen=True)
class _LlmCandidate:
    security_id: str
    kind: str  # "annual_report" | "notice"
    title: str
    ann_date: str
    default_eff_date: str
    cninfo_url: str
    excerpt: str


def _parse_date(s: str) -> date:
    return date.fromisoformat(s)


def _resolve_security_info_path(market_dir: Path) -> Path:
    manifest = json.loads((market_dir / "manifest.json").read_text(encoding="utf-8"))
    return market_dir / manifest["tables"]["security_info"]["path"]


def _iter_corpus_rows(
    base_dir: Path, *, allow_shards: bool = False
) -> Iterator[dict[str, object]]:
    if not base_dir.is_dir():
        return
    compacted_years: set[str] = set()
    seen_ids: set[str] = set()
    for path in sorted(base_dir.glob("*.parquet")):
        if path.name.endswith(".tmp.parquet"):
            continue
        compacted_years.add(path.stem)
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(batch_size=128):
            for row in batch.to_pylist():
                ann_id = str(row["announcement_id"])
                if ann_id in seen_ids:
                    continue
                seen_ids.add(ann_id)
                yield row
    if not allow_shards:
        return
    shards_root = base_dir / "shards"
    if not shards_root.is_dir():
        return
    for year_dir in sorted(shards_root.iterdir()):
        if not year_dir.is_dir() or year_dir.name in compacted_years:
            continue
        for shard in sorted(year_dir.glob("part_*.parquet")):
            if shard.name.endswith(".tmp.parquet"):
                continue
            pf = pq.ParquetFile(shard)
            for batch in pf.iter_batches(batch_size=128):
                for row in batch.to_pylist():
                    ann_id = str(row["announcement_id"])
                    if ann_id in seen_ids:
                        continue
                    seen_ids.add(ann_id)
                    yield row


def merge_security_observations(
    security_id: str,
    list_date: str,
    observations: list[OwnershipObservation],
    *,
    start_floor: str = SECURITY_OWNERSHIP_START_DATE,
) -> tuple[list[Interval], list[dict[str, object]], list[dict[str, str]]]:
    """Applies the Double-Date Causal Merge state machine for one security.

    Rules:
      1. Process strictly in `(ann_date, effective_as_of)` ascending order (zero look-ahead).
      2. Ignore `non_transitioning` control notices.
      3. Anti-revert: if `obs.effective_as_of < current_effective_as_of`, record as
         `ignored_stale_effective_date` and NEVER roll back the current state.
      4. Initial-unchanged back-anchoring: if the earliest qualifying annual report explicitly
         has `changed_in_period is False`, anchor its `in_date` to `max(start_floor, list_date)`.
    """
    ordered = sorted(observations, key=lambda o: (o.ann_date, o.effective_as_of, o.source))
    intervals: list[Interval] = []
    audit: list[dict[str, object]] = []
    review: list[dict[str, str]] = []
    current_eff: str | None = None
    has_seen_notice = False

    for obs in ordered:
        if obs.event_status == "non_transitioning":
            audit.append(_audit_row(obs, "ignored_non_transitioning"))
            continue
        if obs.confidence < LOW_CONFIDENCE_THRESHOLD:
            review.append(
                {
                    "security_id": security_id,
                    "reason": "low_confidence",
                    "ann_date": obs.ann_date,
                    "detail": (
                        f"source={obs.source} conf={obs.confidence:.2f} "
                        f"type={obs.ownership_type}"
                    ),
                    "cninfo_url": obs.cninfo_url,
                }
            )
        if obs.confidence < MIN_APPLY_CONFIDENCE or (
            obs.source.endswith("_l2")
            and obs.ownership_type == "other"
            and obs.confidence < LOW_CONFIDENCE_THRESHOLD
        ):
            audit.append(_audit_row(obs, "ignored_low_confidence"))
            continue
        if obs.event_status == "completed":
            has_seen_notice = True
        if current_eff is not None and obs.effective_as_of < current_eff:
            audit.append(_audit_row(obs, "ignored_stale_effective_date"))
            continue

        ctrl = "" if obs.ownership_type == "no_controller" else obs.controller_name.strip()
        if obs.ownership_type != "no_controller" and not ctrl:
            ctrl = "未披露"

        if not intervals:
            in_date = obs.ann_date
            if (
                obs.event_status == "snapshot"
                and obs.changed_in_period is False
                and not has_seen_notice
            ):
                in_date = max(start_floor, list_date)
            intervals.append(Interval(security_id, in_date, None, obs.ownership_type, ctrl))
            current_eff = obs.effective_as_of
            audit.append(_audit_row(obs, "applied_initial"))
            continue

        last = intervals[-1]
        if last.ownership_type == obs.ownership_type:
            if last.controller_name == ctrl:
                current_eff = obs.effective_as_of
                audit.append(_audit_row(obs, "confirmed_unchanged"))
                continue
            if (
                ctrl in GENERIC_CONTROLLER_NAMES
                and last.controller_name not in GENERIC_CONTROLLER_NAMES
            ):
                current_eff = obs.effective_as_of
                audit.append(_audit_row(obs, "confirmed_unchanged"))
                continue
            if (
                last.controller_name in GENERIC_CONTROLLER_NAMES
                and ctrl not in GENERIC_CONTROLLER_NAMES
                and obs.changed_in_period is not True
            ):
                last.controller_name = ctrl
                current_eff = obs.effective_as_of
                audit.append(_audit_row(obs, "confirmed_unchanged"))
                continue
            if obs.changed_in_period is False:
                if len(ctrl) > len(last.controller_name):
                    last.controller_name = ctrl
                current_eff = obs.effective_as_of
                audit.append(_audit_row(obs, "confirmed_unchanged"))
                continue

        if obs.ann_date <= last.in_date:
            # Same-day announcement refines the state without creating a zero-width interval.
            last.ownership_type = obs.ownership_type
            last.controller_name = ctrl
            current_eff = obs.effective_as_of
            audit.append(_audit_row(obs, "refined_same_day"))
            continue

        last.out_date = obs.ann_date
        intervals.append(Interval(security_id, obs.ann_date, None, obs.ownership_type, ctrl))
        current_eff = obs.effective_as_of
        audit.append(_audit_row(obs, "applied_transition"))

    # Flag suspicious rapid flip-flop (A -> B -> A within 365 days).
    for i in range(len(intervals) - 2):
        a, b, c = intervals[i], intervals[i + 1], intervals[i + 2]
        if a.ownership_type == c.ownership_type and a.ownership_type != b.ownership_type:
            gap = (_parse_date(c.in_date) - _parse_date(b.in_date)).days
            if gap <= 365:
                review.append(
                    {
                        "security_id": security_id,
                        "reason": "rapid_flip_flop",
                        "ann_date": c.in_date,
                        "detail": (
                            f"{a.ownership_type}->{b.ownership_type}"
                            f"->{c.ownership_type} within {gap}d"
                        ),
                        "cninfo_url": "",
                    }
                )

    return intervals, audit, review


def _audit_row(obs: OwnershipObservation, disposition: str) -> dict[str, object]:
    return {
        "security_id": obs.security_id,
        "in_date": _parse_date(obs.ann_date),
        "effective_as_of": _parse_date(obs.effective_as_of),
        "ownership_type": obs.ownership_type,
        "controller_name": "" if obs.ownership_type == "no_controller" else obs.controller_name,
        "source": obs.source,
        "confidence": obs.confidence,
        "cninfo_url": obs.cninfo_url,
        "evidence_excerpt": obs.evidence_excerpt[:2000],
        "disposition": disposition,
    }


def apply_overrides_csv(
    by_stock: dict[str, list[Interval]],
    overrides_path: Path,
) -> dict[str, list[Interval]]:
    if not overrides_path.is_file():
        return by_stock
    grouped: dict[str, list[Interval]] = {}
    with overrides_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sec_id = row["security_id"].strip()
            own_type = row["ownership_type"].strip()
            if own_type not in OWNERSHIP_TYPES:
                raise ValueError(f"invalid override ownership_type {own_type!r}")
            out_d = row["out_date"].strip() or None
            ctrl = "" if own_type == "no_controller" else row["controller_name"].strip()
            grouped.setdefault(sec_id, []).append(
                Interval(sec_id, row["in_date"].strip(), out_d, own_type, ctrl)
            )
    for sec_id, rows in grouped.items():
        rows.sort(key=lambda r: r.in_date)
        by_stock[sec_id] = rows
    return by_stock


def _iter_tushare_items(tushare_snapshot_path: Path) -> Iterator[tuple[str, str | None, str]]:
    if tushare_snapshot_path.is_dir():
        files = sorted(tushare_snapshot_path.glob("status=*.json"))
    elif tushare_snapshot_path.is_file():
        files = [tushare_snapshot_path]
    else:
        return
    for path in files:
        raw = json.loads(path.read_text(encoding="utf-8"))
        data = raw.get("data", raw)
        fields = data["fields"]
        ts_idx = fields.index("ts_code")
        type_idx = fields.index("act_ent_type")
        name_idx = fields.index("act_name") if "act_name" in fields else None
        for item in data["items"]:
            sec_id = str(item[ts_idx])
            ts_type = normalize_tushare_ent_type(item[type_idx])
            ts_name = str(item[name_idx] or "") if name_idx is not None else ""
            yield sec_id, ts_type, ts_name


def _infer_snapshot_date(tushare_snapshot_path: Path, explicit: str | None = None) -> date:
    if explicit:
        return date.fromisoformat(explicit)
    if ISO_DATE_RE.match(tushare_snapshot_path.name):
        return date.fromisoformat(tushare_snapshot_path.name)
    return date.today()


def backfill_recent_ipos(
    by_stock: dict[str, list[Interval]],
    list_dates: dict[str, str],
    tushare_snapshot_path: Path,
    snapshot_date: date,
) -> tuple[int, list[dict[str, object]]]:
    """Anchors recent IPOs absent from the annual-report corpus to max(start_floor, list_date)."""
    backfilled = 0
    audit_rows: list[dict[str, object]] = []
    seen: set[str] = set()
    for sec_id, ts_type, ts_name in _iter_tushare_items(tushare_snapshot_path):
        if sec_id in by_stock or sec_id in seen or ts_type is None:
            continue
        ld = list_dates.get(sec_id)
        if not ld:
            continue
        seen.add(sec_id)
        lag_days = (snapshot_date - _parse_date(ld)).days
        if not (0 <= lag_days <= IPO_ANCHOR_MAX_LAG_DAYS):
            continue
        in_date = max(SECURITY_OWNERSHIP_START_DATE, ld)
        ctrl = "" if ts_type == "no_controller" else (ts_name or "未披露")
        by_stock[sec_id] = [Interval(sec_id, in_date, None, ts_type, ctrl)]
        backfilled += 1
        audit_rows.append(
            {
                "security_id": sec_id,
                "in_date": snapshot_date,
                "effective_as_of": _parse_date(in_date),
                "ownership_type": ts_type,
                "controller_name": ctrl,
                "source": "tushare_ipo_backfill",
                "confidence": 0.95,
                "cninfo_url": "",
                "evidence_excerpt": f"tushare_ipo_backfill list_date={ld} lag={lag_days}d",
                "disposition": "applied_ipo_backfill",
            }
        )
    return backfilled, audit_rows


def reconcile_with_tushare(
    by_stock: dict[str, list[Interval]],
    tushare_snapshot_path: Path,
) -> list[dict[str, str]]:
    mismatches: list[dict[str, str]] = []
    seen: set[str] = set()
    for sec_id, ts_type, ts_name in _iter_tushare_items(tushare_snapshot_path):
        if sec_id not in by_stock or sec_id in seen or ts_type is None:
            continue
        seen.add(sec_id)
        last = by_stock[sec_id][-1]
        if last.ownership_type != ts_type:
            mismatches.append(
                {
                    "security_id": sec_id,
                    "reason": "tushare_endpoint_mismatch",
                    "ann_date": last.in_date,
                    "detail": (
                        f"baseline={last.ownership_type}({last.controller_name}) "
                        f"vs tushare={ts_type}({ts_name})"
                    ),
                    "cninfo_url": "",
                }
            )
    return mismatches


def build_baseline_from_corpus(
    *,
    corpus_dir: Path,
    list_dates: dict[str, str],
    out_dir: Path,
    overrides_path: Path | None = None,
    tushare_snapshot_path: Path | None = None,
    tushare_snapshot_date: str | None = None,
    llm: LlmExtractor | None = None,
    allow_shards: bool = False,
    llm_workers: int = 8,
) -> dict[str, object]:
    """Extracts observations from persisted corpus Parquet files and writes baseline artifacts."""
    obs_by_stock: dict[str, list[OwnershipObservation]] = {}
    review: list[dict[str, str]] = []
    llm_candidates: list[_LlmCandidate] = []
    counters: Counter[str] = Counter()
    by_type: Counter[str] = Counter()

    for row in _iter_corpus_rows(corpus_dir / "annual_reports", allow_shards=allow_shards):
        sec_id = str(row["security_id"])
        ann_date = row["ann_date"].isoformat()
        status = str(row["extract_status"])
        title = str(row["title"])
        cninfo_url = str(row["cninfo_url"])
        rep_year = int(row["report_year"])
        if status != "ok":
            counters[status] += 1
            review.append(
                {
                    "security_id": sec_id,
                    "reason": status,
                    "ann_date": ann_date,
                    "detail": f"annual_report {rep_year} {title}",
                    "cninfo_url": cninfo_url,
                }
            )
            continue
        pages_text = row["pages_text"]
        if is_garbled_pdf_text(pages_text):
            counters["garbled"] += 1
            review.append(
                {
                    "security_id": sec_id,
                    "reason": "garbled_encoding",
                    "ann_date": ann_date,
                    "detail": f"annual_report {rep_year} {title}",
                    "cninfo_url": cninfo_url,
                }
            )
            continue
        excerpt = locate_controller_excerpt(pages_text)
        obs = extract_l1_annual_report(
            security_id=sec_id,
            report_year=rep_year,
            ann_date=ann_date,
            cninfo_url=cninfo_url,
            excerpt=excerpt,
        )
        if obs is not None:
            counters["l1_matched"] += 1
            obs_by_stock.setdefault(sec_id, []).append(obs)
        elif llm is not None:
            llm_candidates.append(
                _LlmCandidate(
                    security_id=sec_id,
                    kind="annual_report",
                    title=title,
                    ann_date=ann_date,
                    default_eff_date=f"{rep_year}-12-31",
                    cninfo_url=cninfo_url,
                    excerpt=excerpt[:2400],
                )
            )
        else:
            counters["unmatched"] += 1
            review.append(
                {
                    "security_id": sec_id,
                    "reason": "l1_unmatched_no_llm",
                    "ann_date": ann_date,
                    "detail": f"annual_report {rep_year} {title}",
                    "cninfo_url": cninfo_url,
                }
            )

    for row in _iter_corpus_rows(corpus_dir / "control_notices", allow_shards=allow_shards):
        sec_id = str(row["security_id"])
        ann_date = row["ann_date"].isoformat()
        status = str(row["extract_status"])
        title = str(row["title"])
        cninfo_url = str(row["cninfo_url"])
        if status != "ok":
            counters[status] += 1
            review.append(
                {
                    "security_id": sec_id,
                    "reason": status,
                    "ann_date": ann_date,
                    "detail": f"notice {title}",
                    "cninfo_url": cninfo_url,
                }
            )
            continue
        pages_text = row["pages_text"]
        if is_garbled_pdf_text(pages_text):
            counters["garbled"] += 1
            review.append(
                {
                    "security_id": sec_id,
                    "reason": "garbled_encoding",
                    "ann_date": ann_date,
                    "detail": f"notice {title}",
                    "cninfo_url": cninfo_url,
                }
            )
            continue
        excerpt = locate_controller_excerpt(pages_text)
        obs = extract_l1_notice(
            security_id=sec_id,
            title=title,
            ann_date=ann_date,
            cninfo_url=cninfo_url,
            excerpt=excerpt,
        )
        if obs is not None:
            counters["l1_matched"] += 1
            obs_by_stock.setdefault(sec_id, []).append(obs)
        elif llm is not None:
            llm_candidates.append(
                _LlmCandidate(
                    security_id=sec_id,
                    kind="notice",
                    title=title,
                    ann_date=ann_date,
                    default_eff_date=ann_date,
                    cninfo_url=cninfo_url,
                    excerpt=excerpt[:2400],
                )
            )

    if llm is not None and llm_candidates:
        def _run_llm(cand: _LlmCandidate) -> OwnershipObservation:
            return llm.extract(
                security_id=cand.security_id,
                kind=cand.kind,
                title=cand.title,
                ann_date=cand.ann_date,
                default_eff_date=cand.default_eff_date,
                cninfo_url=cand.cninfo_url,
                excerpt=cand.excerpt,
            )

        total_llm = len(llm_candidates)
        llm_done = 0
        llm_ok = 0
        llm_err = 0
        llm_started = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, llm_workers)) as pool:
            futs = {pool.submit(_run_llm, c): c for c in llm_candidates}
            for fut in concurrent.futures.as_completed(futs):
                cand = futs[fut]
                llm_done += 1
                try:
                    obs = fut.result()
                except Exception as exc:
                    llm_err += 1
                    counters["unmatched"] += 1
                    review.append(
                        {
                            "security_id": cand.security_id,
                            "reason": "llm_error",
                            "ann_date": cand.ann_date,
                            "detail": f"{cand.kind} {cand.title}: {str(exc)[:200]}",
                            "cninfo_url": cand.cninfo_url,
                        }
                    )
                else:
                    llm_ok += 1
                    counters["l2_matched"] += 1
                    obs_by_stock.setdefault(cand.security_id, []).append(obs)
                if llm_done % 200 == 0 or llm_done == total_llm:
                    elapsed = time.monotonic() - llm_started
                    print(
                        f"[llm] done={llm_done}/{total_llm} ok={llm_ok} "
                        f"err={llm_err} elapsed={elapsed:.0f}s",
                        file=sys.stderr,
                        flush=True,
                    )

    by_stock: dict[str, list[Interval]] = {}
    audit_rows: list[dict[str, object]] = []
    max_ann_date = SECURITY_OWNERSHIP_START_DATE

    for sec_id in sorted(obs_by_stock):
        obs_list = obs_by_stock[sec_id]
        for o in obs_list:
            if o.ann_date > max_ann_date:
                max_ann_date = o.ann_date
        ld = list_dates.get(sec_id, SECURITY_OWNERSHIP_START_DATE)
        intervals, audit, rev = merge_security_observations(sec_id, ld, obs_list)
        if intervals:
            by_stock[sec_id] = intervals
        audit_rows.extend(audit)
        review.extend(rev)

    ipo_backfilled = 0
    if tushare_snapshot_path is not None:
        snap_date = _infer_snapshot_date(tushare_snapshot_path, tushare_snapshot_date)
        ipo_backfilled, bf_audit = backfill_recent_ipos(
            by_stock, list_dates, tushare_snapshot_path, snap_date
        )
        audit_rows.extend(bf_audit)
    if overrides_path is not None:
        apply_overrides_csv(by_stock, overrides_path)
    if tushare_snapshot_path is not None:
        review.extend(reconcile_with_tushare(by_stock, tushare_snapshot_path))
    for intervals in by_stock.values():
        if intervals:
            by_type[intervals[-1].ownership_type] += 1

    out_dir.mkdir(parents=True, exist_ok=True)
    flat_rows = [
        {
            "security_id": iv.security_id,
            "in_date": _parse_date(iv.in_date),
            "out_date": _parse_date(iv.out_date) if iv.out_date else None,
            "ownership_type": iv.ownership_type,
            "controller_name": iv.controller_name,
        }
        for sec_id in sorted(by_stock)
        for iv in by_stock[sec_id]
    ]
    base_path = out_dir / "baseline.parquet"
    pq.write_table(
        pa.Table.from_pylist(flat_rows, schema=SECURITY_OWNERSHIP_SCHEMA),
        base_path,
        compression="zstd",
        compression_level=9,
    )
    pq.write_table(
        pa.Table.from_pylist(audit_rows, schema=EVIDENCE_AUDIT_SCHEMA),
        out_dir / "evidence_audit.parquet",
        compression="zstd",
        compression_level=9,
    )
    with (out_dir / "review_queue.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["security_id", "reason", "ann_date", "detail", "cninfo_url"]
        )
        writer.writeheader()
        writer.writerows(review)

    sha = hashlib.sha256(base_path.read_bytes()).hexdigest()
    meta: dict[str, object] = {
        "baseline_cutoff_date": max_ann_date,
        "securities": len(by_stock),
        "rows": len(flat_rows),
        "review_items": len(review),
        "l1_matched": counters["l1_matched"],
        "l2_matched": counters["l2_matched"],
        "ipo_backfilled": ipo_backfilled,
        "unmatched": counters["unmatched"],
        "garbled": counters["garbled"],
        "needs_ocr": counters["needs_ocr"],
        "parse_error": counters["parse_error"],
        "by_type": dict(sorted(by_type.items())),
        "sha256": sha,
    }
    (out_dir / "baseline.meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return meta


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build PIT ownership baseline from corpus")
    parser.add_argument("--corpus-dir", type=Path, default=Path("/data/datasets/cninfo_filings"))
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--security-info", type=Path, help="Path to QSuite security_info Parquet")
    src.add_argument("--market-dir", type=Path, help="Path to QSuite market dir with manifest.json")
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--overrides", type=Path, default=None)
    parser.add_argument("--tushare-snapshot", type=Path, default=None)
    parser.add_argument("--tushare-snapshot-date", type=str, default=None)
    parser.add_argument("--enable-llm", action="store_true")
    parser.add_argument("--allow-shards", action="store_true")
    parser.add_argument("--llm-workers", type=int, default=8)
    args = parser.parse_args(argv)

    sec_path = args.security_info or _resolve_security_info_path(args.market_dir)
    sec_table = pq.read_table(sec_path, columns=["security_id", "list_date"])
    list_dates = {
        r["security_id"]: r["list_date"].isoformat() for r in sec_table.to_pylist()
    }
    out_dir = args.out_dir or (args.corpus_dir / "ownership_baseline")
    llm = (
        LlmExtractor.from_env(args.corpus_dir / "state" / "llm_cache.sqlite")
        if args.enable_llm
        else None
    )
    try:
        meta = build_baseline_from_corpus(
            corpus_dir=args.corpus_dir,
            list_dates=list_dates,
            out_dir=out_dir,
            overrides_path=args.overrides,
            tushare_snapshot_path=args.tushare_snapshot,
            tushare_snapshot_date=args.tushare_snapshot_date,
            llm=llm,
            allow_shards=args.allow_shards,
            llm_workers=args.llm_workers,
        )
    finally:
        if llm is not None:
            llm.close()
    print(json.dumps(meta, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
