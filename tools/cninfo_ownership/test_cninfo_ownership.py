"""Offline unit tests for Cninfo ownership corpus and PIT baseline builder."""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_baseline import (
    apply_overrides_csv,
    build_baseline_from_corpus,
    merge_security_observations,
    reconcile_with_tushare,
)
from cninfo_client import extract_pdf_pages, extract_pdf_pages_pypdf, sanitize_utf8
from extract_ownership import (
    LlmExtractor,
    OwnershipObservation,
    extract_l1_annual_report,
    extract_l1_notice,
)
from fetch_corpus import (
    SecurityRow,
    clip_search_window,
    fetch_corpus,
    is_full_annual_report_title,
)
from schema import (
    ANNUAL_REPORT_SCHEMA,
    CONTROL_NOTICE_SCHEMA,
    SECURITY_OWNERSHIP_SCHEMA,
    normalize_tushare_ent_type,
)


def test_gree_double_date_anti_revert() -> None:
    obs = [
        OwnershipObservation(
            security_id="000651.SZ",
            ann_date="2019-04-29",
            effective_as_of="2018-12-31",
            ownership_type="local_soe",
            controller_name="珠海市国资委",
            source="annual_report_l1",
            event_status="snapshot",
            changed_in_period=False,
            confidence=0.95,
            cninfo_url="u1",
            evidence_excerpt="ex1",
        ),
        OwnershipObservation(
            security_id="000651.SZ",
            ann_date="2020-02-04",
            effective_as_of="2020-01-23",
            ownership_type="no_controller",
            controller_name="",
            source="notice_l1",
            event_status="completed",
            changed_in_period=True,
            confidence=0.94,
            cninfo_url="u2",
            evidence_excerpt="ex2",
        ),
        # Late 2019 annual report reflecting pre-transfer state (2019-12-31 < 2020-01-23).
        OwnershipObservation(
            security_id="000651.SZ",
            ann_date="2020-04-30",
            effective_as_of="2019-12-31",
            ownership_type="local_soe",
            controller_name="珠海市国资委",
            source="annual_report_l1",
            event_status="snapshot",
            changed_in_period=False,
            confidence=0.95,
            cninfo_url="u3",
            evidence_excerpt="ex3",
        ),
    ]
    intervals, audit, _ = merge_security_observations("000651.SZ", "1996-11-18", obs)
    assert len(intervals) == 2
    assert intervals[0].in_date == "2010-01-04"
    assert intervals[0].out_date == "2020-02-04"
    assert intervals[0].ownership_type == "local_soe"
    assert intervals[1].in_date == "2020-02-04"
    assert intervals[1].out_date is None
    assert intervals[1].ownership_type == "no_controller"
    assert audit[2]["disposition"] == "ignored_stale_effective_date"


def test_changed_in_first_year_does_not_back_anchor() -> None:
    obs = [
        OwnershipObservation(
            security_id="601313.SH",
            ann_date="2019-04-20",
            effective_as_of="2018-12-31",
            ownership_type="private",
            controller_name="周鸿祎",
            source="annual_report_l1",
            event_status="snapshot",
            changed_in_period=True,
            confidence=0.93,
            cninfo_url="u",
            evidence_excerpt="e",
        )
    ]
    intervals, _, _ = merge_security_observations("601313.SH", "2012-01-16", obs)
    assert intervals[0].in_date == "2019-04-20"


def test_l1_extraction_szse_delisted_and_notice_filtering() -> None:
    excerpt = (
        "3、公司实际控制人及其一致行动人\n"
        "实际控制人性质：境内自然人\n"
        "实际控制人类型：自然人\n"
        "是否取得其他国家或地区居留权 陈略 本人 中国 否\n"
        "公司报告期实际控制人未发生变更。"
    )
    res = extract_l1_annual_report(
        security_id="000018.SZ",
        report_year=2018,
        ann_date="2019-07-04",
        cninfo_url="finalpage/2019-07-04/1206425377.PDF",
        excerpt=excerpt,
    )
    assert res is not None
    assert res.ownership_type == "private"
    assert res.changed_in_period is False

    proposed = extract_l1_notice(
        security_id="002783.SZ",
        title="关于实际控制人签署《股权转让框架协议》暨控制权拟发生变更的提示性公告",
        ann_date="2024-12-30",
        cninfo_url="u",
        excerpt="拟变更",
    )
    assert proposed is not None and proposed.event_status == "non_transitioning"

    completed = extract_l1_notice(
        security_id="000651.SZ",
        title="关于控股股东协议转让股份完成过户登记暨公司控股股东、实际控制人变更的公告",
        ann_date="2020-02-04",
        cninfo_url="u",
        excerpt="过户日期为 2020 年 1 月 23 日。完成后，公司将无控股股东和实际控制人。",
    )
    assert completed is not None
    assert completed.event_status == "completed"
    assert completed.ownership_type == "no_controller"
    assert completed.effective_as_of == "2020-01-23"


def test_title_filter_window_clip_and_ent_type_errors() -> None:
    assert is_full_annual_report_title("2018年年度报告") == (2018, False)
    assert is_full_annual_report_title("2018年年度报告（更新后）") == (2018, True)
    assert is_full_annual_report_title("2018年年度报告摘要") is None
    assert is_full_annual_report_title("2019年年度报告（英文版）") is None
    assert is_full_annual_report_title("2018年年度报告（已取消）") is None

    delisted = SecurityRow("000024.SZ", "000024", "SZSE", "1993-06-07", "2015-12-30")
    lo, hi = clip_search_window(delisted, 2010, 2025)
    assert lo == "2011-01-01"
    assert hi == "2016-06-27"

    assert normalize_tushare_ent_type("") is None
    assert normalize_tushare_ent_type("地方国有企业") == "local_soe"
    with pytest.raises(ValueError, match="unrecognized"):
        normalize_tushare_ent_type("不存在的新类型")


def test_llm_cache_idempotency_and_invalid_pdf_status(tmp_path: Path) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        body = {
            "choices": [
                {
                    "message": {
                        "content": json.dumps(
                            {
                                "ownership_type": "central_soe",
                                "controller_name": "国务院国资委",
                                "event_status": "snapshot",
                                "effective_as_of": "2020-12-31",
                                "changed_in_period": False,
                                "confidence": 0.91,
                                "evidence_quote": "国务院国资委",
                            }
                        )
                    }
                }
            ]
        }
        return httpx.Response(200, json=body)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    extractor = LlmExtractor(
        base_url="https://mock.llm/v1",
        api_key="test-key",
        model="mock-fast",
        cache_path=tmp_path / "llm_cache.sqlite",
        http_client=client,
    )
    try:
        o1 = extractor.extract(
            security_id="600000.SH",
            kind="annual_report",
            title="2020年年度报告",
            ann_date="2021-04-01",
            default_eff_date="2020-12-31",
            cninfo_url="u",
            excerpt="实际控制人为国务院国资委",
        )
        o2 = extractor.extract(
            security_id="600000.SH",
            kind="annual_report",
            title="2020年年度报告",
            ann_date="2021-04-01",
            default_eff_date="2020-12-31",
            cninfo_url="u",
            excerpt="实际控制人为国务院国资委",
        )
        assert calls == 1
        assert o1 == o2
        assert o1.ownership_type == "central_soe"
    finally:
        extractor.close()
        client.close()

    pages, status = extract_pdf_pages(b"not a pdf")
    assert pages == [] and status == "parse_error"


def test_end_to_end_corpus_to_baseline_reconcile_and_override(tmp_path: Path) -> None:
    ar_dir = tmp_path / "annual_reports"
    nf_dir = tmp_path / "control_notices"
    ar_dir.mkdir()
    nf_dir.mkdir()
    ar_rows = [
        {
            "security_id": "000651.SZ",
            "report_year": 2018,
            "ann_date": date(2019, 4, 29),
            "announcement_id": "a1",
            "title": "2018年年度报告",
            "is_revision": False,
            "cninfo_url": "finalpage/2019-04-29/1.PDF",
            "pdf_sha256": "0" * 64,
            "page_count": 200,
            "extract_status": "ok",
            "pages_text": [
                "目录",
                (
                    "3、公司实际控制人及其一致行动人\n"
                    "实际控制人性质：地方国资管理机构\n"
                    "实际控制人名称 珠海市人民政府国有资产监督管理委员会\n"
                    "公司报告期实际控制人未发生变更。"
                ),
            ],
        }
    ]
    pq.write_table(
        pa.Table.from_pylist(ar_rows, schema=ANNUAL_REPORT_SCHEMA),
        ar_dir / "2018.parquet",
    )
    nf_rows = [
        {
            "security_id": "000651.SZ",
            "notice_year": 2020,
            "ann_date": date(2020, 2, 4),
            "announcement_id": "n1",
            "title": "关于控股股东协议转让股份完成过户登记暨公司控股股东、实际控制人变更的公告",
            "cninfo_url": "finalpage/2020-02-04/2.PDF",
            "pdf_sha256": "1" * 64,
            "page_count": 2,
            "extract_status": "ok",
            "pages_text": [
                (
                    "过户日期为 2020 年 1 月 23 日。"
                    "本次股份转让过户登记完成后，公司将无控股股东和实际控制人。"
                )
            ],
        }
    ]
    pq.write_table(
        pa.Table.from_pylist(nf_rows, schema=CONTROL_NOTICE_SCHEMA),
        nf_dir / "2020.parquet",
    )
    ts_path = tmp_path / "stock_basic.json"
    ts_path.write_text(
        json.dumps(
            {
                "data": {
                    "fields": ["ts_code", "act_name", "act_ent_type"],
                    "items": [["000651.SZ", "珠海市国资委", "地方国有企业"]],
                }
            }
        ),
        encoding="utf-8",
    )
    ov_path = tmp_path / "overrides.csv"
    ov_path.write_text(
        "security_id,in_date,out_date,ownership_type,controller_name\n",
        encoding="utf-8",
    )
    out_dir = tmp_path / "out"
    meta = build_baseline_from_corpus(
        corpus_dir=tmp_path,
        list_dates={"000651.SZ": "1996-11-18"},
        out_dir=out_dir,
        overrides_path=ov_path,
        tushare_snapshot_path=ts_path,
    )
    assert meta["rows"] == 2
    assert meta["review_items"] == 1  # mismatch against stale Tushare mock
    table = pq.read_table(out_dir / "baseline.parquet")
    assert table.schema.equals(SECURITY_OWNERSHIP_SCHEMA)

    # Verify explicit override replaces baseline rows cleanly.
    ov2 = tmp_path / "ov2.csv"
    ov2.write_text(
        "security_id,in_date,out_date,ownership_type,controller_name\n"
        "000651.SZ,2010-01-04,,local_soe,珠海市国资委\n",
        encoding="utf-8",
    )
    stock_map = {}
    apply_overrides_csv(stock_map, ov2)
    assert reconcile_with_tushare(stock_map, ts_path) == []


def test_shard_flush_compaction_resumable_and_keep_pdfs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fetch_corpus as fc

    def fake_extract(pdf_bytes: bytes) -> tuple[list[str], str]:
        if b"SCAN" in pdf_bytes:
            return ["   "], "needs_ocr"
        return [
            "目录",
            "实际控制人性质：境内自然人\n公司报告期实际控制人未发生变更。",
        ], "ok"

    monkeypatch.setattr(fc, "extract_pdf_pages", fake_extract)

    class FakeClient:
        def __init__(self, min_interval_secs: float = 0.0) -> None:
            pass

        def close(self) -> None:
            pass

        def lookup_org_id(self, sec_code: str) -> str:
            return f"org_{sec_code}"

        def query_announcements(self, *, stock: str | None = None, **_: object) -> list:
            code = stock.split(",")[0]
            return [
                fc.AnnouncementMeta(
                    announcement_id=f"ann_{code}",
                    sec_code=code,
                    sec_name=code,
                    title="2018年年度报告",
                    ann_date="2019-04-20",
                    adjunct_url=f"finalpage/{code}.PDF",
                )
            ]

        def download_pdf(self, adjunct_url: str) -> tuple[bytes, str]:
            data = b"%PDF-SCAN" if "000018" in adjunct_url else b"%PDF-TEXT"
            return data, "a" * 64

    secs = [
        SecurityRow("000018.SZ", "000018", "SZSE", "1992-06-16", "2020-01-07"),
        SecurityRow("000651.SZ", "000651", "SZSE", "1996-11-18", None),
    ]
    corpus_dir = tmp_path / "corpus"
    keep_dir = tmp_path / "raw_pdfs"
    stats1 = fetch_corpus(
        securities=secs,
        corpus_dir=corpus_dir,
        start_year=2018,
        end_year=2018,
        workers=2,
        min_interval_secs=0.0,
        keep_pdfs_dir=keep_dir,
        include_notices=False,
        ar_batch_size=1,
        client_factory=FakeClient,
    )
    assert stats1 == {
        "annual_reports": 2,
        "control_notices": 0,
        "needs_ocr": 1,
        "skipped": 0,
        "errors": 0,
    }
    # Compaction removes shard files and leaves one sorted Parquet per year.
    shard_dir = corpus_dir / "annual_reports" / "shards" / "2018"
    assert list(shard_dir.glob("part_*.parquet")) == []
    ar = pq.read_table(corpus_dir / "annual_reports" / "2018.parquet").to_pylist()
    assert [r["security_id"] for r in ar] == ["000018.SZ", "000651.SZ"]
    # Scanned PDF archived automatically; both PDFs kept via keep_pdfs_dir.
    assert (corpus_dir / "scanned_pdfs" / "2018" / "000018_ann_000018.pdf").is_file()
    assert (keep_dir / "2018" / "000018_ann_000018.pdf").is_file()
    assert (keep_dir / "2018" / "000651_ann_000651.pdf").is_file()

    # Re-run skips already fetched & compacted announcement IDs.
    stats2 = fetch_corpus(
        securities=secs,
        corpus_dir=corpus_dir,
        start_year=2018,
        end_year=2018,
        workers=1,
        min_interval_secs=0.0,
        include_notices=False,
        ar_batch_size=1,
        client_factory=FakeClient,
    )
    assert stats2 == {
        "annual_reports": 0,
        "control_notices": 0,
        "needs_ocr": 0,
        "skipped": 2,
        "errors": 0,
    }


def test_fetch_error_is_recorded_and_crawl_continues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3

    import fetch_corpus as fc

    monkeypatch.setattr(
        fc,
        "extract_pdf_pages",
        lambda _b: (["目录", "实际控制人性质：境内自然人"], "ok"),
    )

    class FlakyClient:
        def __init__(self, min_interval_secs: float = 0.0) -> None:
            pass

        def close(self) -> None:
            pass

        def lookup_org_id(self, sec_code: str) -> str:
            return f"org_{sec_code}"

        def query_announcements(self, *, stock: str | None = None, **_: object) -> list:
            code = stock.split(",")[0]
            return [
                fc.AnnouncementMeta(
                    announcement_id=f"ann_{code}",
                    sec_code=code,
                    sec_name=code,
                    title="2018年年度报告",
                    ann_date="2019-04-20",
                    adjunct_url=f"finalpage/{code}.PDF",
                )
            ]

        def download_pdf(self, adjunct_url: str) -> tuple[bytes, str]:
            if "000018" in adjunct_url:
                raise RuntimeError("HTTP 404 simulated")
            return b"%PDF-OK", "b" * 64

    secs = [
        SecurityRow("000018.SZ", "000018", "SZSE", "1992-06-16", "2020-01-07"),
        SecurityRow("000651.SZ", "000651", "SZSE", "1996-11-18", None),
    ]
    corpus_dir = tmp_path / "corpus"
    stats = fetch_corpus(
        securities=secs,
        corpus_dir=corpus_dir,
        start_year=2018,
        end_year=2018,
        workers=2,
        min_interval_secs=0.0,
        include_notices=False,
        ar_batch_size=1,
        client_factory=FlakyClient,
    )
    assert stats["annual_reports"] == 1
    assert stats["errors"] == 1
    ar = pq.read_table(corpus_dir / "annual_reports" / "2018.parquet").to_pylist()
    assert [r["security_id"] for r in ar] == ["000651.SZ"]
    conn = sqlite3.connect(corpus_dir / "state" / "fetch_ledger.sqlite")
    errs = conn.execute("SELECT kind, security_id, detail FROM fetch_errors").fetchall()
    conn.close()
    assert len(errs) == 1
    assert errs[0][0] == "annual_report_pdf"
    assert errs[0][1] == "000018.SZ"
    assert "404" in errs[0][2]


def _make_minimal_pdf(text: str) -> bytes:
    safe_text = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    stream = f"BT /F1 10 Tf 36 720 Td ({safe_text}) Tj ET".encode("ascii")
    objects = [
        b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
        b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n",
        (
            b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >> endobj\n"
        ),
        b"4 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
        (
            f"5 0 obj << /Length {len(stream)} >> stream\n".encode("ascii")
            + stream
            + b"\nendstream endobj\n"
        ),
    ]
    buf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(buf))
        buf.extend(obj)
    xref_pos = len(buf)
    buf.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets[1:]:
        buf.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    buf.extend(
        (
            f"trailer << /Size {len(offsets)} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("ascii")
    )
    return bytes(buf)


def test_sanitize_utf8_and_arrow_serialization() -> None:
    cleaned = sanitize_utf8("hello\x00world\r\nbad\ud835surrogate\rline")
    assert cleaned == "helloworld\nbadsurrogate\nline"
    row = {
        "security_id": "000001.SZ",
        "report_year": 2020,
        "ann_date": date(2021, 4, 1),
        "announcement_id": "a1",
        "title": cleaned,
        "is_revision": False,
        "cninfo_url": "finalpage/2021-04-01/1.PDF",
        "pdf_sha256": "0" * 64,
        "page_count": 1,
        "extract_status": "ok",
        "pages_text": [cleaned],
    }
    table = pa.Table.from_pylist([row], schema=ANNUAL_REPORT_SCHEMA)
    assert table.num_rows == 1


def test_pdfium_pypdf_and_spawn_pool_extract_pdf() -> None:
    import fetch_corpus as fc

    payload = "Actual controller report text " * 25
    pdf_bytes = _make_minimal_pdf(payload)

    pages_default, status_default = extract_pdf_pages(pdf_bytes)
    assert status_default == "ok"
    assert len(pages_default) == 1
    assert "Actual controller report text" in pages_default[0]

    pages_pypdf, status_pypdf = extract_pdf_pages_pypdf(pdf_bytes)
    assert status_pypdf == "ok"
    assert len(pages_pypdf) == 1
    assert "Actual controller report text" in pages_pypdf[0]

    pool = fc._PdfExtractorPool(max_workers=2)
    try:
        pages_pool, status_pool = pool.extract(pdf_bytes)
        assert status_pool == "ok"
        assert len(pages_pool) == 1
        assert "Actual controller report text" in pages_pool[0]
    finally:
        pool.close()


def test_poisoned_row_flush_is_isolated_without_cascade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3

    import fetch_corpus as fc

    def fake_extract(pdf_bytes: bytes) -> tuple[list[str], str]:
        if b"BAD" in pdf_bytes:
            return ["bad\ud835page"], "ok"
        return ["healthy page"], "ok"

    monkeypatch.setattr(fc, "extract_pdf_pages", fake_extract)

    class MixedClient:
        def __init__(self, min_interval_secs: float = 0.0) -> None:
            pass

        def close(self) -> None:
            pass

        def lookup_org_id(self, sec_code: str) -> str:
            return f"org_{sec_code}"

        def query_announcements(self, *, stock: str | None = None, **_: object) -> list:
            code = stock.split(",")[0]
            return [
                fc.AnnouncementMeta(
                    announcement_id=f"ann_{code}",
                    sec_code=code,
                    sec_name=code,
                    title="2018年年度报告",
                    ann_date="2019-04-20",
                    adjunct_url=f"finalpage/{code}.PDF",
                )
            ]

        def download_pdf(self, adjunct_url: str) -> tuple[bytes, str]:
            return (b"%PDF-BAD" if "000078" in adjunct_url else b"%PDF-OK"), "c" * 64

    secs = [
        SecurityRow("000078.SZ", "000078", "SZSE", "1997-01-01", None),
        SecurityRow("000079.SZ", "000079", "SZSE", "1997-01-01", None),
        SecurityRow("000080.SZ", "000080", "SZSE", "1997-01-01", None),
    ]
    corpus_dir = tmp_path / "corpus"
    stats = fetch_corpus(
        securities=secs,
        corpus_dir=corpus_dir,
        start_year=2018,
        end_year=2018,
        workers=1,
        min_interval_secs=0.0,
        include_notices=False,
        ar_batch_size=2,
        client_factory=MixedClient,
    )
    assert stats["annual_reports"] == 2
    assert stats["errors"] == 1
    ar = pq.read_table(corpus_dir / "annual_reports" / "2018.parquet").to_pylist()
    assert [r["security_id"] for r in ar] == ["000079.SZ", "000080.SZ"]
    conn = sqlite3.connect(corpus_dir / "state" / "fetch_ledger.sqlite")
    errs = conn.execute("SELECT kind, security_id, detail FROM fetch_errors").fetchall()
    conn.close()
    assert len(errs) == 1
    assert errs[0][0] == "annual_report_flush"
    assert errs[0][1] == "000078.SZ"
    assert "surrogates" in errs[0][2]
