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
    is_garbled_pdf_text,
    locate_controller_excerpt,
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


def test_l1_sse_decoy_avoidance_and_2010_2023_templates() -> None:
    # SSE 2023 legal-person with Top-10 decoy page and boilerplate `□适用 √不适用`.
    sse_2023_pages = [
        "目录\n第六节 股份变动及股东情况",
        "三、股东和实际控制人情况\n前十名股东持股情况\n普通股股东总数 161,640",
        (
            "(二) 实际控制人情况\n1 法人\n√适用 □不适用\n"
            "名称 贵州省人民政府国有资产监督管理委员会\n"
            "2 自然人\n□适用 √不适用\n"
            "3 公司不存在实际控制人情况的特别说明\n□适用 √不适用\n"
            "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用"
        ),
    ]
    ex_mt = locate_controller_excerpt(sse_2023_pages)
    obs_mt = extract_l1_annual_report(
        security_id="600519.SH",
        report_year=2023,
        ann_date="2024-04-03",
        cninfo_url="u",
        excerpt=ex_mt,
    )
    assert obs_mt is not None
    assert obs_mt.ownership_type == "local_soe"
    assert obs_mt.controller_name == "贵州省人民政府国有资产监督管理委员会"
    assert obs_mt.changed_in_period is False

    # SSE 2023 & 2012 natural-person layouts.
    obs_hr23 = extract_l1_annual_report(
        security_id="600276.SH",
        report_year=2023,
        ann_date="2024-04-18",
        cninfo_url="u",
        excerpt=(
            "(二) 实际控制人情况\n1 法人\n□适用 √不适用\n"
            "2 自然人\n√适用 □不适用\n姓名 孙飘扬\n国籍 中国\n"
            "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用"
        ),
    )
    assert obs_hr23 is not None
    assert obs_hr23.ownership_type == "private"
    assert obs_hr23.controller_name == "孙飘扬"
    assert obs_hr23.changed_in_period is False

    obs_hr12 = extract_l1_annual_report(
        security_id="600276.SH",
        report_year=2012,
        ann_date="2013-04-10",
        cninfo_url="u",
        excerpt=(
            "(二) 实际控制人情况\n1、自然人\n姓名 孙飘扬\n国籍 中国\n"
            "是否取得其他国家或地区居留权 无"
        ),
    )
    assert obs_hr12 is not None
    assert obs_hr12.ownership_type == "private"
    assert obs_hr12.controller_name == "孙飘扬"

    # SZSE natural-person table without `实际控制人性质` (domestic + foreign).
    obs_md = extract_l1_annual_report(
        security_id="000333.SZ",
        report_year=2018,
        ann_date="2019-04-20",
        cninfo_url="u",
        excerpt=(
            "3、公司实际控制人及其一致行动人\n"
            "实际控制人姓名 国籍 是否取得其他国家或地区居留权\n何享健 中国 否"
        ),
    )
    assert obs_md is not None
    assert obs_md.ownership_type == "private"
    assert obs_md.controller_name == "何享健"

    obs_fg = extract_l1_annual_report(
        security_id="000999.SZ",
        report_year=2018,
        ann_date="2019-04-20",
        cninfo_url="u",
        excerpt="实际控制人姓名 国籍 是否取得其他国家或地区居留权\nJohn 美国 否",
    )
    assert obs_fg is not None and obs_fg.ownership_type == "foreign"

    # SZSE 2012/2023 `实际控制人与(公司)控股股东一致` pulling previous page table.
    same_sh_pages = [
        "控股股东名称\n深圳市人民政府国有资产监督管理委员会\n主要经营业务 不适用",
        (
            "3、公司实际控制人及其一致行动人\n公司实际控制人与公司控股股东一致。\n"
            "实际控制人报告期内变更\n□适用 ☑不适用"
        ),
    ]
    ex_same = locate_controller_excerpt(same_sh_pages)
    obs_same = extract_l1_annual_report(
        security_id="000006.SZ",
        report_year=2023,
        ann_date="2024-04-16",
        cninfo_url="u",
        excerpt=ex_same,
    )
    assert obs_same is not None
    assert obs_same.ownership_type == "local_soe"
    assert obs_same.changed_in_period is False

    # SZSE 2012 legal-person table & 2010-2011 prose.
    obs_sz12 = extract_l1_annual_report(
        security_id="000014.SZ",
        report_year=2012,
        ann_date="2013-04-10",
        cninfo_url="u",
        excerpt=(
            "3、公司实际控制人情况\n法人\n实际控制人名称\n深圳市国资委\n"
            "报告期实际控制人变更 □适用 √不适用"
        ),
    )
    assert obs_sz12 is not None and obs_sz12.ownership_type == "local_soe"

    obs_cm = extract_l1_annual_report(
        security_id="000024.SZ",
        report_year=2010,
        ann_date="2011-03-22",
        cninfo_url="u",
        excerpt="2、实际控制人：招商局集团\n法定代表人：傅育宁",
    )
    assert obs_cm is not None and obs_cm.ownership_type == "central_soe"

    obs_pr = extract_l1_annual_report(
        security_id="000502.SZ",
        report_year=2010,
        ann_date="2011-04-12",
        cninfo_url="u",
        excerpt="公司实际控制人为余斌先生。",
    )
    assert obs_pr is not None
    assert obs_pr.ownership_type == "private"
    assert obs_pr.controller_name == "余斌"

    # SSE bank 7.3 no_controller.
    bank_pages = [
        "6.8 上市公司及实际控制人涉嫌违法违规\n6.9 关联交易事项",
        "7.3 控股股东及实际控制人情况\n公司不存在控股股东或实际控制人。",
    ]
    ex_bank = locate_controller_excerpt(bank_pages)
    obs_bank = extract_l1_annual_report(
        security_id="600000.SH",
        report_year=2023,
        ann_date="2024-04-29",
        cninfo_url="u",
        excerpt=ex_bank,
    )
    assert obs_bank is not None and obs_bank.ownership_type == "no_controller"


def test_garbled_detection_allow_shards_and_tushare_dir(tmp_path: Path) -> None:
    gibberish = ["⏅ഇᏖ໽ഄ䲚ಶ" * 40]
    assert is_garbled_pdf_text(gibberish) is True
    assert is_garbled_pdf_text(["深圳市公司股东年度报告" * 20]) is False

    shard_dir = tmp_path / "annual_reports" / "shards" / "2023"
    shard_dir.mkdir(parents=True)
    rows = [
        {
            "security_id": "000001.SZ",
            "report_year": 2023,
            "ann_date": date(2024, 3, 15),
            "announcement_id": "g1",
            "title": "2023年年度报告",
            "is_revision": False,
            "cninfo_url": "u_g",
            "pdf_sha256": "0" * 64,
            "page_count": 1,
            "extract_status": "ok",
            "pages_text": gibberish,
        },
        {
            "security_id": "600519.SH",
            "report_year": 2023,
            "ann_date": date(2024, 4, 3),
            "announcement_id": "m1",
            "title": "2023年年度报告",
            "is_revision": False,
            "cninfo_url": "u_m",
            "pdf_sha256": "1" * 64,
            "page_count": 1,
            "extract_status": "ok",
            "pages_text": [
                "(二) 实际控制人情况\n1 法人\n√适用 □不适用\n"
                "名称 贵州省人民政府国有资产监督管理委员会\n"
                "3 公司不存在实际控制人情况的特别说明\n□适用 √不适用\n"
                "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用"
            ],
        },
    ]
    pq.write_table(
        pa.Table.from_pylist(rows, schema=ANNUAL_REPORT_SCHEMA),
        shard_dir / "part_00000.parquet",
    )

    ts_dir = tmp_path / "stock_basic_2024-04-03"
    ts_dir.mkdir()
    (ts_dir / "status=L.json").write_text(
        json.dumps(
            {
                "data": {
                    "fields": ["ts_code", "act_name", "act_ent_type"],
                    "items": [["600519.SH", "贵州省国资委", "地方国有企业"]],
                }
            }
        ),
        encoding="utf-8",
    )
    out_dir = tmp_path / "out"
    meta = build_baseline_from_corpus(
        corpus_dir=tmp_path,
        list_dates={"600519.SH": "2001-08-27"},
        out_dir=out_dir,
        tushare_snapshot_path=ts_dir,
        allow_shards=True,
    )
    assert meta["garbled"] == 1
    assert meta["l1_matched"] == 1
    assert meta["securities"] == 1
    assert meta["by_type"] == {"local_soe": 1}
    assert meta["review_items"] == 1  # only garbled_encoding, zero tushare mismatch


def test_wrapped_header_rejected_and_same_type_churn_suppressed() -> None:
    # Wrapped table header `居留权\n国籍` must never become controller_name='国籍'.
    obs_hdr = extract_l1_annual_report(
        security_id="000004.SZ",
        report_year=2015,
        ann_date="2016-04-30",
        cninfo_url="u",
        excerpt="实际控制人性质：境内自然人\n是否取得其他国家或地区居留权\n国籍\n中国 否",
    )
    assert obs_hdr is not None
    assert obs_hdr.ownership_type == "private"
    assert obs_hdr.controller_name == "自然人"

    # Generic placeholder drift & unchanged abbreviation drift stay in 1 interval.
    obs_soe = [
        OwnershipObservation(
            "000008.SZ", "2019-04-25", "2018-12-31", "central_soe", "国投集团",
            "annual_report_l1", "snapshot", False, 0.95, "u1", "e1",
        ),
        OwnershipObservation(
            "000008.SZ", "2022-04-29", "2021-12-31", "central_soe", "中央国资管理机构",
            "annual_report_l1", "snapshot", False, 0.95, "u2", "e2",
        ),
        OwnershipObservation(
            "000008.SZ", "2023-04-22", "2022-12-31", "central_soe", "国投集团",
            "annual_report_l1", "snapshot", False, 0.95, "u3", "e3",
        ),
    ]
    ivs_soe, _, _ = merge_security_observations("000008.SZ", "1992-05-07", obs_soe)
    assert len(ivs_soe) == 1
    assert ivs_soe[0].controller_name == "国投集团"

    # Generic initial placeholder upgrades in place; SASAC short name does not split.
    obs_upg = [
        OwnershipObservation(
            "000333.SZ", "2018-04-20", "2017-12-31", "private", "自然人",
            "annual_report_l1", "snapshot", False, 0.93, "u1", "e1",
        ),
        OwnershipObservation(
            "000333.SZ", "2019-04-20", "2018-12-31", "private", "何享健",
            "annual_report_l1", "snapshot", False, 0.93, "u2", "e2",
        ),
    ]
    ivs_upg, _, _ = merge_security_observations("000333.SZ", "2013-09-18", obs_upg)
    assert len(ivs_upg) == 1
    assert ivs_upg[0].controller_name == "何享健"

    obs_sasac = [
        OwnershipObservation(
            "000006.SZ", "2022-04-20", "2021-12-31", "local_soe",
            "深圳市人民政府国有资产监督管理委员会",
            "annual_report_l1", "snapshot", False, 0.94, "u1", "e1",
        ),
        OwnershipObservation(
            "000006.SZ", "2023-04-28", "2022-12-31", "local_soe", "深圳市人民政府",
            "annual_report_l1", "snapshot", False, 0.94, "u2", "e2",
        ),
    ]
    ivs_sasac, _, _ = merge_security_observations("000006.SZ", "1992-04-27", obs_sasac)
    assert len(ivs_sasac) == 1
    assert ivs_sasac[0].controller_name == "深圳市人民政府国有资产监督管理委员会"

    # Genuine same-type handover with changed_in_period=True MUST split a new interval.
    obs_hand = [
        OwnershipObservation(
            "000010.SZ", "2019-04-20", "2018-12-31", "private", "郑方",
            "annual_report_l1", "snapshot", False, 0.93, "u1", "e1",
        ),
        OwnershipObservation(
            "000010.SZ", "2020-05-29", "2019-12-31", "private", "蒋文",
            "annual_report_l1", "snapshot", True, 0.93, "u2", "e2",
        ),
    ]
    ivs_hand, _, _ = merge_security_observations("000010.SZ", "1995-10-27", obs_hand)
    assert len(ivs_hand) == 2
    assert ivs_hand[0].controller_name == "郑方"
    assert ivs_hand[1].controller_name == "蒋文"


def test_2015_sse_plain_na_boilerplate_and_invalid_entity_filter() -> None:
    # 2015 SSE format uses `2 公司不存在实际控制人情况的特别说明\n不适用` (no checkbox).
    obs_hr15 = extract_l1_annual_report(
        security_id="600276.SH",
        report_year=2015,
        ann_date="2016-04-13",
        cninfo_url="u",
        excerpt=(
            "(二) 实际控制人情况\n1 自然人\n姓名 孙飘扬\n国籍 中国\n"
            "2 公司不存在实际控制人情况的特别说明\n不适用\n"
            "3 报告期内实际控制人变更情况索引及日期\n不适用"
        ),
    )
    assert obs_hr15 is not None
    assert obs_hr15.ownership_type == "private"
    assert obs_hr15.controller_name == "孙飘扬"

    # SZSE legal-person boilerplate phrases must never be captured as controller_name.
    obs_bp = extract_l1_annual_report(
        security_id="000001.SZ",
        report_year=2020,
        ann_date="2021-04-20",
        cninfo_url="u",
        excerpt=(
            "实际控制人性质：地方国资管理机构\n"
            "实际控制人名称\n"
            "实际控制人通过信托或其他资产管理方式控制公司\n"
            "报告期内控制的其他境内外上市公司"
        ),
    )
    assert obs_bp is not None
    assert obs_bp.ownership_type == "local_soe"
    assert obs_bp.controller_name == "地方国资管理机构"


def test_sse_multipage_table_and_reverse_prose() -> None:
    # Multi-page SSE legal-person spill-over (600019.SH style): page P must outscore P+1.
    pages_legal = [
        "封面",
        (
            "(二) 实际控制人情况\n1 法人\n√适用 □不适用\n"
            "名称 中国宝武钢铁集团有限公司\n单位负责人 胡望明\n"
        ),
        (
            "2 自然人\n□适用 √不适用\n"
            "3 公司不存在实际控制人情况的特别说明\n□适用 √不适用\n"
            "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用\n"
            "5 公司与实际控制人之间的产权及控制关系的方框图\n√适用 □不适用\n"
            "6 实际控制人通过信托或其他资产管理方式控制公司\n□适用 √不适用\n"
            "(三) 控股股东及实际控制人其他情况介绍\n□适用 √不适用"
        ),
    ]
    ex_legal = locate_controller_excerpt(pages_legal)
    obs_legal = extract_l1_annual_report(
        security_id="600019.SH",
        report_year=2023,
        ann_date="2024-04-27",
        cninfo_url="u",
        excerpt=ex_legal,
    )
    assert obs_legal is not None
    assert obs_legal.ownership_type == "central_soe"
    assert obs_legal.controller_name == "中国宝武钢铁集团有限公司"
    assert obs_legal.changed_in_period is False

    # Multi-page SSE natural-person spill-over (688013.SH style).
    pages_nat = [
        "封面",
        (
            "(二) 实际控制人情况\n1 法人\n□适用 √不适用\n"
            "2 自然人\n√适用 □不适用\n姓名 陈望东\n国籍 中国\n"
        ),
        (
            "3 公司不存在实际控制人情况的特别说明\n□适用 √不适用\n"
            "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用\n"
            "5 公司与实际控制人之间的产权及控制关系的方框图\n√适用 □不适用"
        ),
    ]
    ex_nat = locate_controller_excerpt(pages_nat)
    obs_nat = extract_l1_annual_report(
        security_id="688013.SH",
        report_year=2023,
        ann_date="2024-04-20",
        cninfo_url="u",
        excerpt=ex_nat,
    )
    assert obs_nat is not None
    assert obs_nat.ownership_type == "private"
    assert obs_nat.controller_name == "陈望东"
    assert obs_nat.changed_in_period is False

    # Reverse prose phrasing (600028.SH / 600018.SH styles).
    obs_sinopec = extract_l1_annual_report(
        security_id="600028.SH",
        report_year=2023,
        ann_date="2024-03-25",
        cninfo_url="u",
        excerpt="(3) 实际控制人情况\n中国石化集团公司是中国石化的实际控制人。",
    )
    assert obs_sinopec is not None
    assert obs_sinopec.ownership_type == "central_soe"
    assert obs_sinopec.controller_name == "中国石化集团公司"

    obs_sipg = extract_l1_annual_report(
        security_id="600018.SH",
        report_year=2014,
        ann_date="2015-03-28",
        cninfo_url="u",
        excerpt="(一) 实际控制人情况\n上海市国有资产监督管理委员会是本公司的控股股东和实际控制人。",
    )
    assert obs_sipg is not None
    assert obs_sipg.ownership_type == "local_soe"
    assert obs_sipg.controller_name == "上海市国有资产监督管理委员会"


def test_low_confidence_l2_is_ignored_without_overwriting_state() -> None:
    obs = [
        OwnershipObservation(
            security_id="600019.SH",
            ann_date="2020-04-20",
            effective_as_of="2019-12-31",
            ownership_type="central_soe",
            controller_name="国务院国资委",
            source="annual_report_l1",
            event_status="snapshot",
            changed_in_period=False,
            confidence=0.95,
            cninfo_url="u1",
            evidence_excerpt="e1",
        ),
        OwnershipObservation(
            security_id="600019.SH",
            ann_date="2021-04-20",
            effective_as_of="2020-12-31",
            ownership_type="other",
            controller_name="",
            source="annual_report_l2",
            event_status="snapshot",
            changed_in_period=None,
            confidence=0.25,
            cninfo_url="u2",
            evidence_excerpt="e2",
        ),
        OwnershipObservation(
            security_id="600019.SH",
            ann_date="2022-04-20",
            effective_as_of="2021-12-31",
            ownership_type="other",
            controller_name="未知",
            source="annual_report_l2",
            event_status="snapshot",
            changed_in_period=None,
            confidence=0.75,
            cninfo_url="u3",
            evidence_excerpt="e3",
        ),
    ]
    intervals, audit, review = merge_security_observations("600019.SH", "2000-12-12", obs)
    assert len(intervals) == 1
    assert intervals[0].ownership_type == "central_soe"
    assert [a["disposition"] for a in audit] == [
        "applied_initial",
        "ignored_low_confidence",
        "ignored_low_confidence",
    ]
    assert [r["reason"] for r in review] == ["low_confidence", "low_confidence"]


def test_backfill_recent_ipos_in_build_baseline(tmp_path: Path) -> None:
    ar_dir = tmp_path / "annual_reports"
    ar_dir.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "security_id": "600519.SH",
                    "report_year": 2023,
                    "ann_date": date(2024, 4, 3),
                    "announcement_id": "m1",
                    "title": "2023年年度报告",
                    "is_revision": False,
                    "cninfo_url": "u",
                    "pdf_sha256": "0" * 64,
                    "page_count": 1,
                    "extract_status": "ok",
                    "pages_text": [
                        "(二) 实际控制人情况\n1 法人\n√适用 □不适用\n"
                        "名称 贵州省人民政府国有资产监督管理委员会\n"
                        "4 报告期内公司控制权发生变更的情况说明\n□适用 √不适用"
                    ],
                }
            ],
            schema=ANNUAL_REPORT_SCHEMA,
        ),
        ar_dir / "2023.parquet",
    )
    snap_dir = tmp_path / "2026-12-25"
    snap_dir.mkdir()
    (snap_dir / "status=L.json").write_text(
        json.dumps(
            {
                "data": {
                    "fields": ["ts_code", "act_name", "act_ent_type"],
                    "items": [
                        ["600519.SH", "其他误报", "民营企业"],
                        ["605901.SH", "李四", "民营企业"],
                        ["600999.SH", "老股", "地方国有企业"],
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    out_dir = tmp_path / "out"
    meta = build_baseline_from_corpus(
        corpus_dir=tmp_path,
        list_dates={
            "600519.SH": "2001-08-27",
            "605901.SH": "2026-06-15",
            "600999.SH": "2005-01-01",
        },
        out_dir=out_dir,
        tushare_snapshot_path=snap_dir,
    )
    assert meta["ipo_backfilled"] == 1
    assert meta["securities"] == 2
    assert meta["by_type"] == {"local_soe": 1, "private": 1}
    rows = {r["security_id"]: r for r in pq.read_table(out_dir / "baseline.parquet").to_pylist()}
    assert rows["600519.SH"]["ownership_type"] == "local_soe"
    assert rows["605901.SH"]["in_date"] == date(2026, 6, 15)
    assert "600999.SH" not in rows
    audit = pq.read_table(out_dir / "evidence_audit.parquet").to_pylist()
    assert any(
        r["source"] == "tushare_ipo_backfill" and r["security_id"] == "605901.SH"
        for r in audit
    )
