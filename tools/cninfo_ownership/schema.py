"""Canonical ownership enum and PyArrow schemas aligned with QSuite Rust crates."""

from __future__ import annotations

import pyarrow as pa

SECURITY_OWNERSHIP_START_DATE = "2010-01-04"

OWNERSHIP_TYPES: tuple[str, ...] = (
    "central_soe",
    "local_soe",
    "private",
    "foreign",
    "no_controller",
    "other",
)

TUSHARE_ENT_TYPE_MAP: dict[str, str] = {
    "中央国有企业": "central_soe",
    "中央国企": "central_soe",
    "央企": "central_soe",
    "国务院国资委": "central_soe",
    "中央国家机关": "central_soe",
    "地方国有企业": "local_soe",
    "地方国企": "local_soe",
    "地方国资委": "local_soe",
    "地方政府": "local_soe",
    "民营企业": "private",
    "私营企业": "private",
    "自然人": "private",
    "境内自然人": "private",
    "家族企业": "private",
    "外资企业": "foreign",
    "外商独资企业": "foreign",
    "中外合资企业": "foreign",
    "境外自然人": "foreign",
    "港澳台企业": "foreign",
    "无": "no_controller",
    "无实际控制人": "no_controller",
    "公众企业": "no_controller",
    "集体企业": "other",
    "其他": "other",
    "其他企业": "other",
    "高校": "other",
    "事业单位": "other",
    "社团组织": "other",
}

ANNUAL_REPORT_SCHEMA = pa.schema(
    [
        pa.field("security_id", pa.utf8(), nullable=False),
        pa.field("report_year", pa.int16(), nullable=False),
        pa.field("ann_date", pa.date32(), nullable=False),
        pa.field("announcement_id", pa.utf8(), nullable=False),
        pa.field("title", pa.utf8(), nullable=False),
        pa.field("is_revision", pa.bool_(), nullable=False),
        pa.field("cninfo_url", pa.utf8(), nullable=False),
        pa.field("pdf_sha256", pa.utf8(), nullable=False),
        pa.field("page_count", pa.int32(), nullable=False),
        pa.field("extract_status", pa.utf8(), nullable=False),
        pa.field("pages_text", pa.list_(pa.utf8()), nullable=False),
    ]
)

CONTROL_NOTICE_SCHEMA = pa.schema(
    [
        pa.field("security_id", pa.utf8(), nullable=False),
        pa.field("notice_year", pa.int16(), nullable=False),
        pa.field("ann_date", pa.date32(), nullable=False),
        pa.field("announcement_id", pa.utf8(), nullable=False),
        pa.field("title", pa.utf8(), nullable=False),
        pa.field("cninfo_url", pa.utf8(), nullable=False),
        pa.field("pdf_sha256", pa.utf8(), nullable=False),
        pa.field("page_count", pa.int32(), nullable=False),
        pa.field("extract_status", pa.utf8(), nullable=False),
        pa.field("pages_text", pa.list_(pa.utf8()), nullable=False),
    ]
)

# Exact schema match with `crates/qsuite-store/src/ownership.rs`.
SECURITY_OWNERSHIP_SCHEMA = pa.schema(
    [
        pa.field("security_id", pa.utf8(), nullable=False),
        pa.field("in_date", pa.date32(), nullable=False),
        pa.field("out_date", pa.date32(), nullable=True),
        pa.field("ownership_type", pa.utf8(), nullable=False),
        pa.field("controller_name", pa.utf8(), nullable=False),
    ]
)

EVIDENCE_AUDIT_SCHEMA = pa.schema(
    [
        pa.field("security_id", pa.utf8(), nullable=False),
        pa.field("in_date", pa.date32(), nullable=False),
        pa.field("effective_as_of", pa.date32(), nullable=False),
        pa.field("ownership_type", pa.utf8(), nullable=False),
        pa.field("controller_name", pa.utf8(), nullable=False),
        pa.field("source", pa.utf8(), nullable=False),
        pa.field("confidence", pa.float64(), nullable=False),
        pa.field("cninfo_url", pa.utf8(), nullable=False),
        pa.field("evidence_excerpt", pa.utf8(), nullable=False),
        pa.field("disposition", pa.utf8(), nullable=False),
    ]
)


def normalize_tushare_ent_type(raw: str | None) -> str | None:
    """Maps Tushare act_ent_type to canonical snake_case, returning None for blanks."""
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if cleaned not in TUSHARE_ENT_TYPE_MAP:
        raise ValueError(f"unrecognized Tushare act_ent_type: {cleaned!r}")
    return TUSHARE_ENT_TYPE_MAP[cleaned]
