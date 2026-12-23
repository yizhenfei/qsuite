"""Resumable Cninfo annual-report & control-change notice text corpus downloader.

Persists per-page UTF-8 full text into ZSTD-9 Parquet partitions under
`/data/datasets/cninfo_filings/` (~6-8 GB total for 2010-2025 vs 200+ GB raw PDFs).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import multiprocessing
import re
import sqlite3
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cninfo_client import (
    AnnouncementMeta,
    CninfoClient,
    extract_pdf_pages,
    extract_pdf_pages_pypdf,
)
from schema import ANNUAL_REPORT_SCHEMA, CONTROL_NOTICE_SCHEMA

_DEFAULT_EXTRACT_PDF_PAGES = extract_pdf_pages
_MODULE_DIR = str(Path(__file__).resolve().parent)

DEFAULT_CORPUS_DIR = Path("/data/datasets/cninfo_filings")
REPORT_YEAR_RE = re.compile(r"(20\d{2})\s*年\s*(?:年度报告|度报告|年报)")
EXCLUDED_TITLE_TOKENS = ("摘要", "英文", "已取消", "更正公告", "补充公告", "说明公告", "回复公告")
REVISION_TOKENS = ("更新后", "修订版", "修订稿", "更正后")
CONTROL_NOTICE_KEYWORDS = (
    "实际控制人变更",
    "实际控制人发生变更",
    "控制权变更",
    "无实际控制人",
    "国有股权无偿划转",
)


@dataclass(frozen=True)
class SecurityRow:
    security_id: str
    code: str
    exchange: str
    list_date: str
    delist_date: str | None


def load_securities_from_parquet(path: Path, symbols: set[str] | None = None) -> list[SecurityRow]:
    table = pq.read_table(
        path,
        columns=["security_id", "security_type", "exchange", "list_date", "delist_date"],
    )
    rows: list[SecurityRow] = []
    for rec in table.to_pylist():
        if rec["security_type"] != "Stock":
            continue
        sec_id = rec["security_id"]
        if symbols and sec_id not in symbols:
            continue
        list_d = rec["list_date"]
        delist_d = rec["delist_date"]
        rows.append(
            SecurityRow(
                security_id=sec_id,
                code=sec_id.split(".")[0],
                exchange=rec["exchange"],
                list_date=list_d.isoformat() if isinstance(list_d, date) else str(list_d),
                delist_date=(
                    delist_d.isoformat()
                    if isinstance(delist_d, date)
                    else (str(delist_d) if delist_d else None)
                ),
            )
        )
    rows.sort(key=lambda r: r.security_id)
    return rows


def resolve_security_info_path(market_dir: Path) -> Path:
    manifest = json.loads((market_dir / "manifest.json").read_text(encoding="utf-8"))
    rel = manifest["tables"]["security_info"]["path"]
    return market_dir / rel


def is_full_annual_report_title(title: str) -> tuple[int, bool] | None:
    """Returns `(report_year, is_revision)` if title is a full Chinese annual report."""
    if any(tok in title for tok in EXCLUDED_TITLE_TOKENS):
        return None
    if "年度报告" not in title and "年报" not in title:
        return None
    match = REPORT_YEAR_RE.search(title)
    if not match:
        return None
    year = int(match.group(1))
    is_revision = any(tok in title for tok in REVISION_TOKENS)
    return year, is_revision


def clip_search_window(sec: SecurityRow, start_year: int, end_year: int) -> tuple[str, str]:
    """Clips query range to `[list_date - 30d, delist_date + 180d]` to prevent code reuse bleed."""
    win_start = date(start_year + 1, 1, 1)
    win_end = date(end_year + 1, 12, 31)
    listed = date.fromisoformat(sec.list_date) - timedelta(days=30)
    lo = max(win_start, listed)
    if sec.delist_date:
        delisted = date.fromisoformat(sec.delist_date) + timedelta(days=180)
        hi = min(win_end, delisted)
    else:
        hi = win_end
    return lo.isoformat(), hi.isoformat()


class FetchLedger:
    """SQLite ledger providing resumable orgId cache and announcement_id idempotency."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS org_ids (security_id TEXT PRIMARY KEY, org_id TEXT)"
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS fetched (
                announcement_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                year INTEGER NOT NULL,
                security_id TEXT NOT NULL,
                extract_status TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS fetch_errors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                security_id TEXT NOT NULL,
                announcement_id TEXT NOT NULL,
                detail TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def get_org_id(self, security_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT org_id FROM org_ids WHERE security_id = ?", (security_id,)
            ).fetchone()
            return row[0] if row else None

    def set_org_id(self, security_id: str, org_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO org_ids (security_id, org_id) VALUES (?, ?)",
                (security_id, org_id),
            )
            self._conn.commit()

    def has_fetched(self, announcement_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM fetched WHERE announcement_id = ?", (announcement_id,)
            ).fetchone()
            return row is not None

    def mark_fetched_batch(
        self,
        records: list[tuple[str, str, int, str, str]],
    ) -> None:
        if not records:
            return
        with self._lock:
            with self._conn:
                self._conn.executemany(
                    "INSERT OR REPLACE INTO fetched VALUES (?, ?, ?, ?, ?)",
                    records,
                )

    def record_error(
        self,
        kind: str,
        security_id: str,
        announcement_id: str,
        detail: str,
    ) -> None:
        ts = datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "INSERT INTO fetch_errors (kind, security_id, announcement_id, detail, "
                    "created_at) VALUES (?, ?, ?, ?, ?)",
                    (kind, security_id, announcement_id, detail[:500], ts),
                )


def _write_shard_and_mark(
    shard_dir: Path,
    seq: int,
    rows: list[dict[str, object]],
    schema: pa.Schema,
    kind: str,
    year: int,
    ledger: FetchLedger,
) -> Path:
    shard_dir.mkdir(parents=True, exist_ok=True)
    shard_path = shard_dir / f"part_{seq:05d}.parquet"
    tmp = shard_dir / f"part_{seq:05d}.tmp.parquet"
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, tmp, compression="zstd", compression_level=9)
    tmp.replace(shard_path)
    ledger.mark_fetched_batch(
        [
            (
                str(row["announcement_id"]),
                kind,
                year,
                str(row["security_id"]),
                str(row["extract_status"]),
            )
            for row in rows
        ]
    )
    return shard_path


def compact_year_shards(
    corpus_dir: Path,
    subdir: str,
    year: int,
    schema: pa.Schema,
    dedupe_key: str = "announcement_id",
) -> Path | None:
    """Compacts immutable shards for `year` into `{subdir}/{year}.parquet` and removes shards."""
    shard_dir = corpus_dir / subdir / "shards" / str(year)
    if not shard_dir.is_dir():
        return None
    shards = sorted(
        p for p in shard_dir.glob("part_*.parquet") if not p.name.endswith(".tmp.parquet")
    )
    if not shards:
        return None
    target = corpus_dir / subdir / f"{year}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    combined: dict[str, dict[str, object]] = {}
    if target.is_file():
        for row in pq.read_table(target).to_pylist():
            combined[str(row[dedupe_key])] = row
    for shard in shards:
        for row in pq.read_table(shard).to_pylist():
            combined[str(row[dedupe_key])] = row
    ordered = sorted(
        combined.values(),
        key=lambda r: (str(r["security_id"]), str(r["ann_date"]), str(r[dedupe_key])),
    )
    tmp = target.with_suffix(".tmp.parquet")
    pq.write_table(
        pa.Table.from_pylist(ordered, schema=schema),
        tmp,
        compression="zstd",
        compression_level=9,
    )
    tmp.replace(target)
    for shard in shards:
        shard.unlink(missing_ok=True)
    return target


def _init_pdf_worker(script_dir: str) -> None:
    if script_dir not in sys.path:
        sys.path.insert(0, script_dir)


def _extract_pdf_in_worker(pdf_bytes: bytes) -> tuple[list[str], str]:
    from cninfo_client import extract_pdf_pages as worker_extract

    return worker_extract(pdf_bytes)


class _PdfExtractorPool:
    """Spawn-based multi-process PDF extractor with crash isolation and pypdf fallback."""

    def __init__(self, max_workers: int) -> None:
        self._max_workers = max(1, max_workers)
        self._lock = threading.Lock()
        self._pool: concurrent.futures.ProcessPoolExecutor | None = None

    def _get_or_create_pool_locked(self) -> concurrent.futures.ProcessPoolExecutor:
        if self._pool is None:
            ctx = multiprocessing.get_context("spawn")
            self._pool = concurrent.futures.ProcessPoolExecutor(
                max_workers=self._max_workers,
                mp_context=ctx,
                initializer=_init_pdf_worker,
                initargs=(_MODULE_DIR,),
            )
        return self._pool

    def extract(self, pdf_bytes: bytes) -> tuple[list[str], str]:
        with self._lock:
            pool = self._get_or_create_pool_locked()
            fut = pool.submit(_extract_pdf_in_worker, pdf_bytes)
        try:
            return fut.result()
        except BrokenProcessPool:
            with self._lock:
                if self._pool is pool:
                    pool.shutdown(wait=False, cancel_futures=True)
                    self._pool = None
            return extract_pdf_pages_pypdf(pdf_bytes)

    def close(self) -> None:
        with self._lock:
            pool = self._pool
            self._pool = None
        if pool is not None:
            pool.shutdown(wait=True)


def _flush_batch_isolated(
    shard_dir: Path,
    seq: int,
    rows: list[dict[str, object]],
    schema: pa.Schema,
    kind: str,
    year: int,
    ledger: FetchLedger,
) -> tuple[int, int]:
    """Writes a detached batch to a shard; isolates bad rows so healthy rows still persist."""
    if not rows:
        return 0, 0
    try:
        _write_shard_and_mark(shard_dir, seq, rows, schema, kind, year, ledger)
        return 0, 0
    except Exception:
        healthy: list[dict[str, object]] = []
        failed = 0
        failed_ocr = 0
        for row in rows:
            try:
                pa.Table.from_pylist([row], schema=schema)
            except Exception as exc:
                ledger.record_error(
                    f"{kind}_flush",
                    str(row.get("security_id") or ""),
                    str(row.get("announcement_id") or ""),
                    str(exc),
                )
                failed += 1
                if row.get("extract_status") == "needs_ocr":
                    failed_ocr += 1
                continue
            healthy.append(row)
        if healthy:
            _write_shard_and_mark(shard_dir, seq, healthy, schema, kind, year, ledger)
        return failed, failed_ocr


def _discover_shard_years(corpus_dir: Path, subdir: str) -> set[int]:
    root = corpus_dir / subdir / "shards"
    if not root.is_dir():
        return set()
    years: set[int] = set()
    for child in root.iterdir():
        if not child.is_dir() or not child.name.isdigit():
            continue
        if any(p for p in child.glob("part_*.parquet") if not p.name.endswith(".tmp.parquet")):
            years.add(int(child.name))
    return years


def _format_eta(remaining_secs: float) -> str:
    if remaining_secs >= 3600:
        return f"{remaining_secs / 3600:.1f}h"
    if remaining_secs >= 60:
        return f"{remaining_secs / 60:.1f}m"
    return f"{remaining_secs:.0f}s"


def _next_shard_seq(shard_dir: Path) -> int:
    if not shard_dir.is_dir():
        return 0
    existing = [
        int(p.stem.split("_")[1])
        for p in shard_dir.glob("part_*.parquet")
        if not p.name.endswith(".tmp.parquet")
    ]
    return max(existing) + 1 if existing else 0


def _persist_pdf(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.is_file():
        tmp = path.with_suffix(".tmp.pdf")
        tmp.write_bytes(data)
        tmp.replace(path)


def _process_one_pdf(
    client: CninfoClient,
    corpus_dir: Path,
    keep_pdfs_dir: Path | None,
    sec_id: str,
    sec_code: str,
    year: int,
    ann: AnnouncementMeta,
    extra: dict[str, object],
    extract_fn: Callable[[bytes], tuple[list[str], str]] = extract_pdf_pages,
) -> dict[str, object]:
    pdf_bytes, sha = client.download_pdf(ann.adjunct_url)
    pages, status = extract_fn(pdf_bytes)
    if keep_pdfs_dir is not None:
        _persist_pdf(keep_pdfs_dir / str(year) / f"{sec_code}_{ann.announcement_id}.pdf", pdf_bytes)
    if status == "needs_ocr":
        _persist_pdf(
            corpus_dir / "scanned_pdfs" / str(year) / f"{sec_code}_{ann.announcement_id}.pdf",
            pdf_bytes,
        )
    return {
        "security_id": sec_id,
        "ann_date": date.fromisoformat(ann.ann_date),
        "announcement_id": ann.announcement_id,
        "title": ann.title,
        "cninfo_url": ann.adjunct_url,
        "pdf_sha256": sha,
        "page_count": len(pages),
        "extract_status": status,
        "pages_text": pages,
        **extra,
    }


def fetch_corpus(
    *,
    securities: list[SecurityRow],
    corpus_dir: Path,
    start_year: int,
    end_year: int,
    workers: int,
    min_interval_secs: float,
    keep_pdfs_dir: Path | None = None,
    include_notices: bool = True,
    ar_batch_size: int = 50,
    notice_batch_size: int = 200,
    pdf_workers: int = 1,
    client_factory=CninfoClient,
) -> dict[str, int]:
    """Downloads annual reports & control notices with bounded memory and shard flushing."""
    ledger = FetchLedger(corpus_dir / "state" / "fetch_ledger.sqlite")
    stats = {"annual_reports": 0, "control_notices": 0, "needs_ocr": 0, "skipped": 0, "errors": 0}
    ar_buffers: dict[int, list[dict[str, object]]] = {}
    ar_seqs: dict[int, int] = {}
    touched_ar_years: set[int] = set()
    notice_buffers: dict[int, list[dict[str, object]]] = {}
    notice_seqs: dict[int, int] = {}
    touched_notice_years: set[int] = set()
    lock = threading.Lock()
    code_to_sec = {s.code: s for s in securities}
    total_stocks = len(securities)
    done_stocks = 0
    started = time.monotonic()
    last_log_ts = started
    pdf_pool: _PdfExtractorPool | None = None
    if pdf_workers > 1 and extract_pdf_pages is _DEFAULT_EXTRACT_PDF_PAGES:
        pdf_pool = _PdfExtractorPool(pdf_workers)
    extract_fn: Callable[[bytes], tuple[list[str], str]] = (
        pdf_pool.extract if pdf_pool is not None else extract_pdf_pages
    )

    def drain_ar_buffer_locked(year: int) -> tuple[Path, int, list[dict[str, object]]] | None:
        buf = ar_buffers.get(year)
        if not buf:
            return None
        batch = list(buf)
        buf.clear()
        shard_dir = corpus_dir / "annual_reports" / "shards" / str(year)
        seq = ar_seqs.get(year)
        if seq is None:
            seq = _next_shard_seq(shard_dir)
        ar_seqs[year] = seq + 1
        touched_ar_years.add(year)
        return shard_dir, seq, batch

    def flush_ar_detached(
        pending: tuple[Path, int, list[dict[str, object]]] | None, year: int
    ) -> None:
        if pending is None:
            return
        shard_dir, seq, batch = pending
        failed, failed_ocr = _flush_batch_isolated(
            shard_dir, seq, batch, ANNUAL_REPORT_SCHEMA, "annual_report", year, ledger
        )
        if failed:
            with lock:
                stats["errors"] += failed
                stats["annual_reports"] -= failed
                stats["needs_ocr"] -= failed_ocr

    def flush_notice(year: int) -> None:
        buf = notice_buffers.get(year)
        if not buf:
            return
        batch = list(buf)
        buf.clear()
        shard_dir = corpus_dir / "control_notices" / "shards" / str(year)
        seq = notice_seqs.get(year)
        if seq is None:
            seq = _next_shard_seq(shard_dir)
        notice_seqs[year] = seq + 1
        touched_notice_years.add(year)
        failed, failed_ocr = _flush_batch_isolated(
            shard_dir, seq, batch, CONTROL_NOTICE_SCHEMA, "control_notice", year, ledger
        )
        if failed:
            stats["errors"] += failed
            stats["control_notices"] -= failed
            stats["needs_ocr"] -= failed_ocr

    def fetch_stock(sec: SecurityRow) -> None:
        client = client_factory(min_interval_secs=min_interval_secs)
        try:
            org_id = ledger.get_org_id(sec.security_id)
            if not org_id:
                org_id = client.lookup_org_id(sec.code)
                if not org_id:
                    return
                ledger.set_org_id(sec.security_id, org_id)
            lo, hi = clip_search_window(sec, start_year, end_year)
            if lo > hi:
                return
            column = "sse" if sec.exchange == "SSE" else "szse"
            anns = client.query_announcements(
                column=column,
                stock=f"{sec.code},{org_id}",
                category="category_ndbg_szsh",
                se_date=f"{lo}~{hi}",
                page_size=50,
            )
            # Keep at most one primary and one revision per report_year (latest announcement wins).
            chosen: dict[tuple[int, bool], AnnouncementMeta] = {}
            for ann in anns:
                parsed = is_full_annual_report_title(ann.title)
                if parsed is None:
                    continue
                rep_year, is_rev = parsed
                if not (start_year <= rep_year <= end_year):
                    continue
                prev = chosen.get((rep_year, is_rev))
                if prev is None or ann.ann_date >= prev.ann_date:
                    chosen[(rep_year, is_rev)] = ann
            for (rep_year, is_rev), ann in sorted(chosen.items()):
                if ledger.has_fetched(ann.announcement_id):
                    with lock:
                        stats["skipped"] += 1
                    continue
                try:
                    row = _process_one_pdf(
                        client,
                        corpus_dir,
                        keep_pdfs_dir,
                        sec.security_id,
                        sec.code,
                        rep_year,
                        ann,
                        {"report_year": rep_year, "is_revision": is_rev},
                        extract_fn=extract_fn,
                    )
                except Exception as exc:
                    ledger.record_error(
                        "annual_report_pdf", sec.security_id, ann.announcement_id, str(exc)
                    )
                    with lock:
                        stats["errors"] += 1
                    continue
                pending: tuple[Path, int, list[dict[str, object]]] | None = None
                with lock:
                    buf = ar_buffers.setdefault(rep_year, [])
                    buf.append(row)
                    stats["annual_reports"] += 1
                    if row["extract_status"] == "needs_ocr":
                        stats["needs_ocr"] += 1
                    if len(buf) >= max(1, ar_batch_size):
                        pending = drain_ar_buffer_locked(rep_year)
                flush_ar_detached(pending, rep_year)
        except Exception as exc:
            ledger.record_error("stock_lookup", sec.security_id, "", str(exc))
            with lock:
                stats["errors"] += 1
        finally:
            client.close()
            with lock:
                nonlocal done_stocks, last_log_ts
                done_stocks += 1
                now = time.monotonic()
                if (
                    done_stocks % 25 == 0
                    or done_stocks == total_stocks
                    or (now - last_log_ts) >= 60.0
                ):
                    elapsed = max(now - started, 1e-6)
                    last_log_ts = now
                    rate = stats["annual_reports"] / elapsed
                    eta_secs = (
                        (total_stocks - done_stocks) * (elapsed / done_stocks)
                        if done_stocks > 0
                        else 0.0
                    )
                    print(
                        f"[fetch] stocks={done_stocks}/{total_stocks} "
                        f"ar={stats['annual_reports']} ocr={stats['needs_ocr']} "
                        f"skipped={stats['skipped']} errors={stats['errors']} "
                        f"rate={rate:.2f}ar/s eta={_format_eta(eta_secs)} "
                        f"elapsed={elapsed:.0f}s",
                        file=sys.stderr,
                        flush=True,
                    )

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futs = [pool.submit(fetch_stock, sec) for sec in securities]
            for fut in concurrent.futures.as_completed(futs):
                fut.result()

        remaining_ar: list[tuple[int, tuple[Path, int, list[dict[str, object]]] | None]] = []
        with lock:
            for year in sorted(ar_buffers):
                remaining_ar.append((year, drain_ar_buffer_locked(year)))
        for year, pending in remaining_ar:
            flush_ar_detached(pending, year)

        ar_years = sorted(touched_ar_years | _discover_shard_years(corpus_dir, "annual_reports"))
        for year in ar_years:
            compact_year_shards(corpus_dir, "annual_reports", year, ANNUAL_REPORT_SCHEMA)

        if include_notices:
            client = client_factory(min_interval_secs=min_interval_secs)
            try:
                for notice_year in range(start_year, end_year + 2):
                    se_date = f"{notice_year}-01-01~{notice_year}-12-31"
                    for kw in CONTROL_NOTICE_KEYWORDS:
                        try:
                            anns = client.query_announcements(
                                column="szse",
                                plate="sz;sh",
                                searchkey=kw,
                                se_date=se_date,
                                page_size=50,
                            )
                        except Exception as exc:
                            ledger.record_error(
                                "control_notice_query", "", f"{notice_year}:{kw}", str(exc)
                            )
                            stats["errors"] += 1
                            continue
                        for ann in anns:
                            sec = code_to_sec.get(ann.sec_code)
                            if sec is None:
                                continue
                            if ledger.has_fetched(ann.announcement_id):
                                stats["skipped"] += 1
                                continue
                            try:
                                row = _process_one_pdf(
                                    client,
                                    corpus_dir,
                                    keep_pdfs_dir,
                                    sec.security_id,
                                    sec.code,
                                    notice_year,
                                    ann,
                                    {"notice_year": notice_year},
                                    extract_fn=extract_fn,
                                )
                            except Exception as exc:
                                ledger.record_error(
                                    "control_notice_pdf",
                                    sec.security_id,
                                    ann.announcement_id,
                                    str(exc),
                                )
                                stats["errors"] += 1
                                continue
                            buf = notice_buffers.setdefault(notice_year, [])
                            buf.append(row)
                            stats["control_notices"] += 1
                            if row["extract_status"] == "needs_ocr":
                                stats["needs_ocr"] += 1
                            if len(buf) >= max(1, notice_batch_size):
                                flush_notice(notice_year)
                    flush_notice(notice_year)
                    elapsed = time.monotonic() - started
                    print(
                        f"[fetch] notice_year={notice_year} notices={stats['control_notices']} "
                        f"errors={stats['errors']} elapsed={elapsed:.0f}s",
                        file=sys.stderr,
                        flush=True,
                    )
            finally:
                client.close()

            for year in sorted(notice_buffers):
                flush_notice(year)
            notice_years = sorted(
                touched_notice_years | _discover_shard_years(corpus_dir, "control_notices")
            )
            for year in notice_years:
                compact_year_shards(corpus_dir, "control_notices", year, CONTROL_NOTICE_SCHEMA)
    finally:
        if pdf_pool is not None:
            pdf_pool.close()
        ledger.close()
    return stats


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download Cninfo annual report text corpus")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--security-info", type=Path, help="Path to QSuite security_info Parquet")
    src.add_argument("--market-dir", type=Path, help="Path to QSuite market dir with manifest.json")
    parser.add_argument("--corpus-dir", type=Path, default=DEFAULT_CORPUS_DIR)
    parser.add_argument("--start-year", type=int, default=2010)
    parser.add_argument("--end-year", type=int, default=2025)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--pdf-workers",
        type=int,
        default=0,
        help="Spawned PDF extractor processes (0 matches --workers when >1)",
    )
    parser.add_argument("--min-interval-secs", type=float, default=0.2)
    parser.add_argument("--keep-pdfs", type=Path, default=None)
    parser.add_argument("--symbols", type=str, default=None, help="Comma-separated security_ids")
    parser.add_argument("--skip-notices", action="store_true")
    args = parser.parse_args(argv)

    sec_path = args.security_info or resolve_security_info_path(args.market_dir)
    symbols = (
        {s.strip() for s in args.symbols.split(",") if s.strip()} if args.symbols else None
    )
    securities = load_securities_from_parquet(sec_path, symbols)
    pdf_workers = (
        args.pdf_workers if args.pdf_workers > 0 else (args.workers if args.workers > 1 else 1)
    )
    stats = fetch_corpus(
        securities=securities,
        corpus_dir=args.corpus_dir,
        start_year=args.start_year,
        end_year=args.end_year,
        workers=args.workers,
        min_interval_secs=args.min_interval_secs,
        keep_pdfs_dir=args.keep_pdfs,
        include_notices=not args.skip_notices,
        pdf_workers=pdf_workers,
    )
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
