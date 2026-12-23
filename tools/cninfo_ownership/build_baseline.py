"""Double-date causal merge state machine producing frozen PIT ownership baseline."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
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


@dataclass
class Interval:
    security_id: str
    in_date: str
    out_date: str | None
    ownership_type: str
    controller_name: str


def _parse_date(s: str) -> date:
    return date.fromisoformat(s)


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
        if obs.event_status == "completed":
            has_seen_notice = True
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
        if last.ownership_type == obs.ownership_type and last.controller_name == ctrl:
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


def reconcile_with_tushare(
    by_stock: dict[str, list[Interval]],
    tushare_snapshot_path: Path,
) -> list[dict[str, str]]:
    if not tushare_snapshot_path.is_file():
        return []
    raw = json.loads(tushare_snapshot_path.read_text(encoding="utf-8"))
    data = raw.get("data", raw)
    fields = data["fields"]
    ts_idx = fields.index("ts_code")
    type_idx = fields.index("act_ent_type")
    name_idx = fields.index("act_name") if "act_name" in fields else None
    mismatches: list[dict[str, str]] = []
    for item in data["items"]:
        sec_id = str(item[ts_idx])
        if sec_id not in by_stock:
            continue
        ts_type = normalize_tushare_ent_type(item[type_idx])
        if ts_type is None:
            continue
        last = by_stock[sec_id][-1]
        if last.ownership_type != ts_type:
            ts_name = str(item[name_idx] or "") if name_idx is not None else ""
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
    llm: LlmExtractor | None = None,
) -> dict[str, object]:
    """Extracts observations from persisted corpus Parquet files and writes baseline artifacts."""
    obs_by_stock: dict[str, list[OwnershipObservation]] = {}
    review: list[dict[str, str]] = []

    for ar_file in sorted((corpus_dir / "annual_reports").glob("*.parquet")):
        for row in pq.read_table(ar_file).to_pylist():
            sec_id = row["security_id"]
            ann_date = row["ann_date"].isoformat()
            if row["extract_status"] != "ok":
                review.append(
                    {
                        "security_id": sec_id,
                        "reason": row["extract_status"],
                        "ann_date": ann_date,
                        "detail": f"annual_report {row['report_year']} {row['title']}",
                        "cninfo_url": row["cninfo_url"],
                    }
                )
                continue
            excerpt = locate_controller_excerpt(row["pages_text"])
            obs = extract_l1_annual_report(
                security_id=sec_id,
                report_year=int(row["report_year"]),
                ann_date=ann_date,
                cninfo_url=row["cninfo_url"],
                excerpt=excerpt,
            )
            if obs is None and llm is not None:
                obs = llm.extract(
                    security_id=sec_id,
                    kind="annual_report",
                    title=row["title"],
                    ann_date=ann_date,
                    default_eff_date=f"{row['report_year']}-12-31",
                    cninfo_url=row["cninfo_url"],
                    excerpt=excerpt,
                )
            if obs is not None:
                obs_by_stock.setdefault(sec_id, []).append(obs)
            else:
                review.append(
                    {
                        "security_id": sec_id,
                        "reason": "l1_unmatched_no_llm",
                        "ann_date": ann_date,
                        "detail": f"annual_report {row['report_year']} {row['title']}",
                        "cninfo_url": row["cninfo_url"],
                    }
                )

    notices_dir = corpus_dir / "control_notices"
    if notices_dir.is_dir():
        for nf in sorted(notices_dir.glob("*.parquet")):
            for row in pq.read_table(nf).to_pylist():
                sec_id = row["security_id"]
                ann_date = row["ann_date"].isoformat()
                if row["extract_status"] != "ok":
                    review.append(
                        {
                            "security_id": sec_id,
                            "reason": row["extract_status"],
                            "ann_date": ann_date,
                            "detail": f"notice {row['title']}",
                            "cninfo_url": row["cninfo_url"],
                        }
                    )
                    continue
                excerpt = locate_controller_excerpt(row["pages_text"])
                obs = extract_l1_notice(
                    security_id=sec_id,
                    title=row["title"],
                    ann_date=ann_date,
                    cninfo_url=row["cninfo_url"],
                    excerpt=excerpt,
                )
                if obs is None and llm is not None:
                    obs = llm.extract(
                        security_id=sec_id,
                        kind="notice",
                        title=row["title"],
                        ann_date=ann_date,
                        default_eff_date=ann_date,
                        cninfo_url=row["cninfo_url"],
                        excerpt=excerpt,
                    )
                if obs is not None:
                    obs_by_stock.setdefault(sec_id, []).append(obs)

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

    if overrides_path is not None:
        apply_overrides_csv(by_stock, overrides_path)
    if tushare_snapshot_path is not None:
        review.extend(reconcile_with_tushare(by_stock, tushare_snapshot_path))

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
    meta = {
        "baseline_cutoff_date": max_ann_date,
        "securities": len(by_stock),
        "rows": len(flat_rows),
        "review_items": len(review),
        "sha256": sha,
    }
    (out_dir / "baseline.meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return meta


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build PIT ownership baseline from corpus")
    parser.add_argument("--corpus-dir", type=Path, default=Path("/data/datasets/cninfo_filings"))
    parser.add_argument("--security-info", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--overrides", type=Path, default=None)
    parser.add_argument("--tushare-snapshot", type=Path, default=None)
    parser.add_argument("--enable-llm", action="store_true")
    args = parser.parse_args(argv)

    sec_table = pq.read_table(args.security_info, columns=["security_id", "list_date"])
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
            llm=llm,
        )
    finally:
        if llm is not None:
            llm.close()
    print(json.dumps(meta, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
