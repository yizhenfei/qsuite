"""Two-tier actual-controller extractor: L1 deterministic regex + L2 cached LLM fallback."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import httpx

from schema import OWNERSHIP_TYPES

PROMPT_VERSION = "ownership-v2"

TOC_RE = re.compile(r"目\s*录")
STRONG_CTRL_HEADER_RE = re.compile(
    r"(?:[（(][一二三四1234][）)]|[1234]、|\d+\.\d+\s*)\s*(?:公司)?(?:控股股东及)?实际控制人"
    r"(?:情况|及其一致行动人|简介|和公司控股股东)"
)
DECOY_STRONG_TOKENS = ("承诺事项履行情况", "对外担保", "关联交易", "担保总额")
DECOY_MILD_TOKENS = (
    "前十名股东",
    "前 10 名",
    "普通股股东总数",
    "股东和实际控制人情况",
    "股东及实际控制人情况",
)
SAME_AS_CTRL_SH_RE = re.compile(
    r"(?:实际控制人与(?:公司)?控股股东一致|与(?:公司)?控股股东一致|同控股股东|见上表)"
)
GARBLED_ANCHORS = ("公司", "股东", "报告", "财务", "董事", "股份")

NON_TRANSITION_TITLE_RE = re.compile(
    r"(拟(?:发生)?变更|筹划|框架协议|提示性公告|进展公告|未发生变更|法律意见书|停牌|问询函|核查意见|回复)"
)
COMPLETED_TITLE_RE = re.compile(
    r"(完成过户登记|完成变更|已完成|股份过户|无偿划转.*完成|控制权.*变更的公告|实际控制人变更的公告)"
)
DATE_CN_RE = re.compile(r"(20\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日")

CENTRAL_SOE_RE = re.compile(
    r"(国务院国有资产监督管理委员会|国务院国资委|中央国资|财政部|中央汇金|中国科学院|"
    r"中央人民政府|国务院|全国社会保障基金|"
    r"中国电子|中国航天|中国航空工业|中国石油|中国石化|中国移动|中国联通|中国电信|"
    r"中国船舶|中国中车|中国宝武|中国五矿|中国建筑|中国交建|中国铁建|中国中铁|"
    r"中国电建|中国能建|中国华电|中国大唐|中国华能|国家电投|中国一汽|东风汽车|"
    r"中国通用|中国医药集团|国药集团|中远海运|中国远洋|中国邮政|中国烟草|中国铁路|"
    r"招商局集团|保利集团|华润集团|中信集团|中粮集团|国家能源|国家电网|中国兵器|中国核工业)"
)
LOCAL_SOE_RE = re.compile(
    r"(地方国资|[\u4e00-\u9fff]{2,8}(?:省|市|区|县)(?:人民政府)?(?:国有资产监督管理委员会|"
    r"国有资产管理委员会|国资委|财政厅|财政局|人民政府|国资管理机构|国资局)|"
    r"国有资产监督管理委员会|国有资产管理委员会|国资委|国资运营|国有资本运营|国有资产经营)"
)
UNIVERSITY_RE = re.compile(r"(大学|高校|学院|科研院所|教育部|集体企业|职工持股会)")
FOREIGN_RE = re.compile(
    r"(境外自然人|境外法人|外资|外商|港澳台|香港|澳门|台湾|"
    r"新加坡|美国|英国|日本|德国|法国|加拿大|澳大利亚|新西兰|韩国|马来西亚|开曼|维尔京)"
)
PRIVATE_RE = re.compile(r"(境内自然人|自然人|民营企业|私营企业)")

SSE_NO_CTRL_BOILERPLATE_RE = re.compile(
    r"(?:\d+\s*)?公司不存在(?:控股股东(?:[、和及与或]|及)?)?实际控制人情况的特别说明"
    r"[\s\S]{0,30}?(?:□\s*适用\s*[√✓☑]\s*不适用|(?<!\S)不适用)"
)
INVALID_ENTITY_SUBSTRINGS = (
    "境内外上市公司",
    "境内上市公司",
    "信托或其他",
    "资产管理方式",
    "报告期内变更",
    "报告期内控制",
    "未知实际控制人",
    "未获知实际控制人",
    "实际控制人性质",
    "实际控制人通过",
    "一致行动人",
)
SSE_NO_CTRL_APPLICABLE_RE = re.compile(
    r"(?:\d+\s*)?公司不存在实际控制人情况的特别说明[\s\S]{0,30}?[√✓☑]\s*适用"
)
NO_CTRL_RE = re.compile(
    r"(不存在控股股东(?:[、和及与或]|及)?实际控制人|"
    r"无控股股东(?:[、和及与或]无?)?实际控制人|"
    r"无实际控制人|不存在实际控制人|公司无实际控制人)"
)

SZSE_NATURE_RE = re.compile(r"实际控制人性质[：:]\s*([^\n\r。；]{2,30})")
SZSE_NAME_RE = re.compile(
    r"实际控制人名称[\s\S]{0,160}?(?:主要经营业务\s+|注册资本\s+|组织机构代码\s+)?"
    r"([\u4e00-\u9fff（）()]{2,35}(?:国有资产监督管理委员会|国有资产管理委员会|委员会|"
    r"国资委|人民政府|政府|财政厅|财政局|集团|公司|大学|管理机构|投资控股|资产经营))"
)
INVALID_PERSON_TOKENS = frozenset(
    {
        "国籍",
        "与实际控制人关系",
        "是否取得",
        "其他国家",
        "其他国家或地区",
        "居留权",
        "自然人",
        "境内自然人",
        "境外自然人",
        "主要职业",
        "主要职业及职务",
        "职务",
        "不适用",
        "适用",
        "无",
        "否",
        "是",
        "中国",
        "姓名",
        "名称",
    }
)
NAT_TOKEN_PAT = (
    r"(中国(?:大陆|香港|澳门|台湾)?|香港|澳门|台湾|美国|英国|日本|新加坡|澳大利亚|"
    r"加拿大|德国|法国|新西兰|韩国|马来西亚|开曼|维尔京|意大利|瑞士|荷兰|比利时|瑞典|境外)"
)
SZSE_NAT_TABLE_RE = re.compile(
    r"实际控制人姓名[\s\S]{0,80}?国籍[\s\S]{0,80}?居留权\s+([^\s\d]{2,20})\s+"
    + NAT_TOKEN_PAT
)
SSE_CTRL_SECTION_RE = re.compile(
    r"(?:[（(][一二三123][）)]|[123]、)?\s*实际控制人情况([\s\S]{0,2400})"
)
SSE_LEGAL_APPLICABLE_RE = re.compile(r"1\s*法人[\s\S]{0,30}?[√✓☑]\s*适用([\s\S]{0,500})")
SSE_LEGAL_FALLBACK_RE = re.compile(r"法人[\s\S]{0,100}?名称\s+([^\n\r\s]{2,50})")
SSE_NAT_APPLICABLE_RE = re.compile(r"2\s*自然人[\s\S]{0,30}?[√✓☑]\s*适用([\s\S]{0,500})")
SSE_NAT_FALLBACK_RE = re.compile(r"自然人[\s\S]{0,80}?姓名\s+([^\n\r\s]{2,20})([\s\S]{0,200})")
SSE_NAME_RE = re.compile(r"名称\s+([^\n\r\s]{2,50})")
SSE_PERSON_NAME_RE = re.compile(r"姓名\s+([^\n\r\s]{2,20})")
SSE_PERSON_NAT_RE = re.compile(r"国籍\s+([^\n\r\s]{2,15})")
SAME_SH_NAME_RE = re.compile(
    r"控股股东名称[\s\S]{0,180}?(?:主要经营业务\s+|注册资本\s+|组织机构代码\s+)?"
    r"([\u4e00-\u9fff（）()]{2,35}(?:国有资产监督管理委员会|国有资产管理委员会|委员会|"
    r"国资委|人民政府|政府|财政厅|财政局|集团|公司|大学|管理机构|投资控股|资产经营))"
)
SAME_SH_INLINE_RE = re.compile(
    r"控股股东(?:名称)?[：:为是]\s*([\u4e00-\u9fff（）()]{2,35})"
)
PROSE_CTRL_RE = re.compile(
    r"(?:公司)?实际控制人(?:为|是|[：:])\s*([\u4e00-\u9fff（）()]{2,35})"
)
REVERSE_PROSE_CTRL_RE = re.compile(
    r"([\u4e00-\u9fff（）()]{2,35})(?:为|是)(?:本公司|公司|[\u4e00-\u9fff]{2,10})的"
    r"(?:控股股东(?:[、和及与]|及)?)?实际控制人"
)
UNCHANGED_RE = re.compile(
    r"(报告期(?:内)?实际控制人(?:未发生变更|未发生变化|没有发生变更|无变更)|"
    r"□\s*适用\s*[√✓☑]\s*不适用[\s\S]{0,40}实际控制人|"
    r"报告期内公司控制权发生变更的情况说明[\s\S]{0,30}?□\s*适用\s*[√✓☑]\s*不适用|"
    r"(?:实际控制人报告期内变更|报告期(?:内)?实际控制人变更)"
    r"[\s\S]{0,30}?□\s*适用\s*[√✓☑]\s*不适用)"
)
CHANGED_RE = re.compile(
    r"(实际控制人报告期内变更\s*[√✓☑]\s*适用|"
    r"报告期内实际控制人变更情况索引[\s\S]{0,20}?[√✓☑]\s*适用|"
    r"报告期内公司控制权发生变更的情况说明[\s\S]{0,20}?[√✓☑]\s*适用)"
)

TABLE_HEADER_PREFIXES = (
    "主要经营业务",
    "组织机构代码",
    "成立日期",
    "法定代表人",
    "单位负责人",
    "注册资本",
)


@dataclass(frozen=True)
class OwnershipObservation:
    security_id: str
    ann_date: str
    effective_as_of: str
    ownership_type: str
    controller_name: str
    source: str  # "annual_report_l1" | "annual_report_l2" | "notice_l1" | "notice_l2"
    event_status: str  # "snapshot" | "completed" | "non_transitioning"
    changed_in_period: bool | None
    confidence: float
    cninfo_url: str
    evidence_excerpt: str


def is_garbled_pdf_text(pages_text: list[str]) -> bool:
    """Detects legacy broken-CMap PDFs whose extracted characters are mostly gibberish."""
    sample = "\n".join(p for p in pages_text[:15] if p)
    non_ws = len(re.sub(r"\s+", "", sample))
    if non_ws < 200:
        return False
    return not any(tok in sample for tok in GARBLED_ANCHORS)


def _score_controller_page(idx: int, text: str) -> int:
    if not text or "实际控制人" not in text:
        return -999
    if idx < 10 and TOC_RE.search(text[:300]):
        return -999
    stripped = SSE_NO_CTRL_BOILERPLATE_RE.sub("", text)
    has_strong_header = bool(STRONG_CTRL_HEADER_RE.search(text))
    has_applicable_sse = bool(
        SSE_LEGAL_APPLICABLE_RE.search(text) or SSE_NAT_APPLICABLE_RE.search(text)
    )
    has_no_ctrl_applicable = bool(SSE_NO_CTRL_APPLICABLE_RE.search(stripped))
    has_no_ctrl_decl = bool(NO_CTRL_RE.search(stripped))
    has_strong_signal = (
        "实际控制人性质" in text
        or has_strong_header
        or has_applicable_sse
        or has_no_ctrl_applicable
        or has_no_ctrl_decl
        or "实际控制人名称" in text
        or "实际控制人姓名" in text
        or bool(SAME_AS_CTRL_SH_RE.search(text))
    )
    score = 0
    if "实际控制人性质" in text:
        score += 25
    if has_strong_header:
        score += 25
    if has_applicable_sse:
        score += 14
    if has_no_ctrl_applicable:
        score += 14
    if "实际控制人名称" in text or "实际控制人姓名" in text:
        score += 12
    if has_no_ctrl_decl:
        score += 10
    if SAME_AS_CTRL_SH_RE.search(text):
        score += 10
    if any(
        tok in text
        for tok in (
            "实际控制人报告期内变更",
            "报告期实际控制人变更",
            "报告期内公司控制权发生变更的情况说明",
            "变更情况索引",
        )
    ):
        score += 2
    if (
        "公司与实际控制人之间的产权及控制关系" in text
        or "公司与实际控制人之间的产权和控制关系" in text
    ):
        score += 2
    if any(
        tok in stripped for tok in ("实际控制人情况", "控股股东及实际控制人情况", "实际控制人简介")
    ):
        score += 3
    if "实际控制人" in stripped:
        score += 1
    if not has_strong_signal:
        if any(tok in text for tok in DECOY_STRONG_TOKENS):
            score -= 10
        if any(tok in text for tok in DECOY_MILD_TOKENS):
            score -= 6
    return score


def locate_controller_excerpt(pages_text: list[str], *, max_chars: int = 3600) -> str:
    """Locates statutory actual-controller disclosure pages while avoiding TOC and decoys."""
    scored: list[tuple[int, int]] = []
    for idx, text in enumerate(pages_text):
        sc = _score_controller_page(idx, text)
        if sc >= 1:
            scored.append((sc, -idx))
    if not scored:
        return "\n".join(pages_text[:2])[:max_chars]

    strong = [item for item in scored if item[0] >= 3]
    best_score, neg_idx = max(strong if strong else scored)
    del best_score
    top_idx = -neg_idx
    top_pg = pages_text[top_idx]
    if (
        top_idx > 0
        and not STRONG_CTRL_HEADER_RE.search(top_pg)
        and "实际控制人性质" not in top_pg
    ):
        prev_pg = pages_text[top_idx - 1]
        if (
            STRONG_CTRL_HEADER_RE.search(prev_pg)
            or SSE_LEGAL_APPLICABLE_RE.search(prev_pg)
            or SSE_NAT_APPLICABLE_RE.search(prev_pg)
            or "实际控制人情况" in prev_pg
        ):
            top_idx -= 1

    window = "\n".join(pages_text[top_idx : top_idx + 2])
    if len(window) < max_chars and top_idx + 2 < len(pages_text):
        window = window + "\n" + pages_text[top_idx + 2]

    m = STRONG_CTRL_HEADER_RE.search(window)
    if m:
        anchor = m.start()
    else:
        anchor = -1
        for key in (
            "实际控制人性质",
            "实际控制人名称",
            "实际控制人姓名",
            "实际控制人情况",
            "实际控制人",
        ):
            pos = window.find(key)
            if pos != -1:
                anchor = pos
                break
    start = max(0, anchor - 80) if anchor != -1 else 0
    excerpt = window[start : start + max_chars].strip()

    if SAME_AS_CTRL_SH_RE.search(excerpt):
        prev_prefix = pages_text[top_idx - 1][-1200:] if top_idx > 0 else ""
        local_prefix = window[max(0, start - 1200) : start]
        ctx_prefix = (prev_prefix + "\n" + local_prefix)[-1200:].strip()
        if ctx_prefix:
            excerpt = f"{ctx_prefix}\n{excerpt}"[: max_chars + 1200]
    return excerpt


def _valid_person_name(raw: str) -> str:
    cleaned = re.sub(r"\s+", "", raw).strip("。，；：:、（）()")
    if (
        not cleaned
        or cleaned in INVALID_PERSON_TOKENS
        or cleaned.startswith(("是否", "与实际", "国籍"))
    ):
        return ""
    return cleaned


def _clean_entity_name(raw: str) -> str:
    cleaned = re.sub(r"\s+", "", raw)
    for hdr in TABLE_HEADER_PREFIXES:
        if hdr in cleaned:
            cleaned = cleaned.split(hdr)[-1]
    cleaned = cleaned.strip("。，；：:")
    if cleaned in {"无", "不适用", "其他情况说明"}:
        return ""
    if any(bad in cleaned for bad in INVALID_ENTITY_SUBSTRINGS):
        return ""
    return cleaned


def _classify_nationality(nat: str) -> tuple[str, float]:
    n = nat.strip()
    if any(tok in n for tok in ("香港", "澳门", "台湾")):
        return "foreign", 0.91
    if n.startswith("中国") or "境内" in n:
        return "private", 0.93
    if FOREIGN_RE.search(n):
        return "foreign", 0.91
    return "foreign", 0.85


def classify_controller_text(nature: str, name: str) -> tuple[str | None, float]:
    """Classifies ownership_type from extracted nature & controller name."""
    combined = f"{nature} {name}".strip()
    if NO_CTRL_RE.search(combined) or name in ("无", "不存在", "无实际控制人"):
        return "no_controller", 0.96
    if CENTRAL_SOE_RE.search(combined):
        return "central_soe", 0.95
    if LOCAL_SOE_RE.search(combined):
        return "local_soe", 0.94
    if UNIVERSITY_RE.search(combined):
        return "other", 0.90
    if FOREIGN_RE.search(combined):
        return "foreign", 0.90
    if PRIVATE_RE.search(nature):
        return "private", 0.93
    return None, 0.0


def _parse_effective_date(excerpt: str, fallback: str) -> str:
    pat = (
        r"(?:过户日期为|变更日期为|变更为[^。]{0,40}?)\s*"
        r"(20\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日"
    )
    m = re.search(pat, excerpt)
    if m:
        return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    return fallback


def _make_ar_obs(
    security_id: str,
    ann_date: str,
    eff: str,
    kind: str,
    ctrl: str,
    changed: bool | None,
    conf: float,
    cninfo_url: str,
    excerpt: str,
) -> OwnershipObservation:
    return OwnershipObservation(
        security_id=security_id,
        ann_date=ann_date,
        effective_as_of=eff,
        ownership_type=kind,
        controller_name="" if kind == "no_controller" else ctrl,
        source="annual_report_l1",
        event_status="snapshot",
        changed_in_period=changed,
        confidence=conf,
        cninfo_url=cninfo_url,
        evidence_excerpt=excerpt[:2000],
    )


def _detect_changed_flag(excerpt: str) -> bool | None:
    if CHANGED_RE.search(excerpt):
        return True
    if UNCHANGED_RE.search(excerpt) or "未发生变更" in excerpt:
        return False
    return None


def _extract_sse_structured(block: str) -> tuple[str, str, float] | None:
    if SSE_NO_CTRL_APPLICABLE_RE.search(block):
        return "no_controller", "", 0.95
    nat_m = SSE_NAT_APPLICABLE_RE.search(block)
    if nat_m:
        sub = nat_m.group(1)
        person_m = SSE_PERSON_NAME_RE.search(sub)
        country_m = SSE_PERSON_NAT_RE.search(sub)
        name = _valid_person_name(person_m.group(1)) if person_m else ""
        if not name:
            name = "自然人"
        if country_m:
            kind, conf = _classify_nationality(country_m.group(1))
        else:
            kind, conf = "private", 0.90
        return kind, name, conf
    legal_m = SSE_LEGAL_APPLICABLE_RE.search(block)
    if legal_m:
        nm = SSE_NAME_RE.search(legal_m.group(1))
        if nm:
            name = _clean_entity_name(nm.group(1))
            if name:
                kind, conf = classify_controller_text("", name)
                if kind is not None:
                    return kind, name, conf
    legal_fb = SSE_LEGAL_FALLBACK_RE.search(block)
    if legal_fb:
        name = _clean_entity_name(legal_fb.group(1))
        if name:
            kind, conf = classify_controller_text("", name)
            if kind is not None:
                return kind, name, conf
    nat_fb = SSE_NAT_FALLBACK_RE.search(block)
    if nat_fb:
        name = _valid_person_name(nat_fb.group(1)) or "自然人"
        country_m = SSE_PERSON_NAT_RE.search(nat_fb.group(2))
        if country_m:
            kind, conf = _classify_nationality(country_m.group(1))
        else:
            kind, conf = "private", 0.90
        return kind, name, conf
    return None


def extract_l1_annual_report(
    *,
    security_id: str,
    report_year: int,
    ann_date: str,
    cninfo_url: str,
    excerpt: str,
) -> OwnershipObservation | None:
    """Deterministic L1 extractor for SZSE/SSE statutory annual-report controller tables."""
    eff = f"{report_year}-12-31"
    changed = _detect_changed_flag(excerpt)
    stripped = SSE_NO_CTRL_BOILERPLATE_RE.sub("", excerpt)

    # 1. Explicit no_controller disclosure (boilerplate already stripped above).
    if SSE_NO_CTRL_APPLICABLE_RE.search(stripped):
        return _make_ar_obs(
            security_id, ann_date, eff, "no_controller", "", changed, 0.95, cninfo_url, excerpt
        )
    if (
        NO_CTRL_RE.search(stripped)
        and "实际控制人性质" not in stripped
        and not SSE_LEGAL_APPLICABLE_RE.search(stripped)
        and not SSE_NAT_APPLICABLE_RE.search(stripped)
    ):
        return _make_ar_obs(
            security_id, ann_date, eff, "no_controller", "", changed, 0.92, cninfo_url, excerpt
        )

    # 2. SZSE structured pattern (`实际控制人性质：...`).
    nature_m = SZSE_NATURE_RE.search(excerpt)
    if nature_m:
        nature = nature_m.group(1).strip()
        name = ""
        if "自然人" in nature:
            nm = re.search(r"实际控制人姓名[\s\S]{0,80}?居留权\s+([^\s\d]{2,12})", excerpt)
            if not nm:
                nm = re.search(r"居留权\s+([^\s\d]{2,12})", excerpt)
            name = _valid_person_name(nm.group(1)) if nm else ""
            if not name:
                name = "自然人"
        else:
            nm = SZSE_NAME_RE.search(excerpt)
            if nm:
                name = _clean_entity_name(nm.group(1))
        kind, conf = classify_controller_text(nature, name)
        if kind is not None:
            return _make_ar_obs(
                security_id, ann_date, eff, kind, name or nature, changed, conf, cninfo_url, excerpt
            )

    # 3. SSE structured pattern (`(二) 实际控制人情况`).
    sse_m = SSE_CTRL_SECTION_RE.search(stripped)
    if sse_m:
        parsed_sse = _extract_sse_structured(sse_m.group(1))
        if parsed_sse is not None:
            kind, name, conf = parsed_sse
            return _make_ar_obs(
                security_id, ann_date, eff, kind, name, changed, conf, cninfo_url, excerpt
            )

    # 4. Natural-person table without `实际控制人性质` (e.g., SZSE 2012-2018 tables).
    nat_tbl_m = SZSE_NAT_TABLE_RE.search(excerpt)
    if nat_tbl_m:
        name = _valid_person_name(nat_tbl_m.group(1)) or "自然人"
        kind, conf = _classify_nationality(nat_tbl_m.group(2))
        return _make_ar_obs(
            security_id, ann_date, eff, kind, name, changed, conf, cninfo_url, excerpt
        )

    # 5. SZSE 2012-2014 legal-person table (`实际控制人名称`).
    legal_tbl_m = SZSE_NAME_RE.search(excerpt)
    if legal_tbl_m:
        name = _clean_entity_name(legal_tbl_m.group(1))
        if name:
            kind, conf = classify_controller_text("", name)
            if kind is not None:
                return _make_ar_obs(
                    security_id, ann_date, eff, kind, name, changed, conf, cninfo_url, excerpt
                )

    # 6. Same-as-controlling-shareholder (`实际控制人与控股股东一致` / `同控股股东`).
    if SAME_AS_CTRL_SH_RE.search(excerpt):
        sh_m = SAME_SH_NAME_RE.search(excerpt) or SAME_SH_INLINE_RE.search(excerpt)
        if sh_m:
            name = _clean_entity_name(sh_m.group(1))
            if name:
                kind, conf = classify_controller_text("", name)
                if kind is not None:
                    return _make_ar_obs(
                        security_id, ann_date, eff, kind, name, changed, conf, cninfo_url, excerpt
                    )

    # 7. Prose fallback (`公司实际控制人为XXX` / `XXX是公司的实际控制人`).
    for pat in (PROSE_CTRL_RE, REVERSE_PROSE_CTRL_RE):
        for pm in pat.finditer(stripped):
            raw_name = _clean_entity_name(pm.group(1))
            if not raw_name or raw_name in ("一致行动人", "情况", "及控股股东"):
                continue
            if raw_name.endswith(("先生", "女士")):
                return _make_ar_obs(
                    security_id,
                    ann_date,
                    eff,
                    "private",
                    raw_name[:-2],
                    changed,
                    0.90,
                    cninfo_url,
                    excerpt,
                )
            kind, conf = classify_controller_text("", raw_name)
            if kind is not None:
                return _make_ar_obs(
                    security_id, ann_date, eff, kind, raw_name, changed, conf, cninfo_url, excerpt
                )
    return None


def extract_l1_notice(
    *,
    security_id: str,
    title: str,
    ann_date: str,
    cninfo_url: str,
    excerpt: str,
) -> OwnershipObservation | None:
    """Fast L1 pre-filter & extractor for control-change notices."""
    if NON_TRANSITION_TITLE_RE.search(title) and not COMPLETED_TITLE_RE.search(title):
        return OwnershipObservation(
            security_id=security_id,
            ann_date=ann_date,
            effective_as_of=ann_date,
            ownership_type="other",
            controller_name="",
            source="notice_l1",
            event_status="non_transitioning",
            changed_in_period=False,
            confidence=0.98,
            cninfo_url=cninfo_url,
            evidence_excerpt=excerpt[:500],
        )
    if "无控股股东和实际控制人" in excerpt or "无控股股东、实际控制人" in excerpt:
        if COMPLETED_TITLE_RE.search(title):
            eff = _parse_effective_date(excerpt, ann_date)
            return OwnershipObservation(
                security_id=security_id,
                ann_date=ann_date,
                effective_as_of=eff,
                ownership_type="no_controller",
                controller_name="",
                source="notice_l1",
                event_status="completed",
                changed_in_period=True,
                confidence=0.94,
                cninfo_url=cninfo_url,
                evidence_excerpt=excerpt[:2000],
            )
    return None


class LlmExtractor:
    """Thread-safe OpenAI-compatible structured JSON extractor with SQLite SHA-256 cache."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        cache_path: Path,
        max_retries: int = 4,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model = model
        self._max_retries = max(1, max_retries)
        self._owns = http_client is None
        self._client = http_client or httpx.Client(timeout=60.0)
        self._lock = threading.Lock()
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(cache_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS llm_cache (cache_key TEXT PRIMARY KEY, response_json TEXT)"
        )
        self._conn.commit()

    @classmethod
    def from_env(cls, cache_path: Path) -> LlmExtractor | None:
        base = os.environ.get("OWNERSHIP_LLM_BASE_URL", "").strip()
        key = os.environ.get("OWNERSHIP_LLM_API_KEY", "").strip()
        model = os.environ.get("OWNERSHIP_LLM_MODEL", "").strip()
        if not (base and key and model):
            return None
        return cls(base_url=base, api_key=key, model=model, cache_path=cache_path)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
        if self._owns:
            self._client.close()

    def _cache_key(self, kind: str, title: str, excerpt: str) -> str:
        raw = f"{self._model}|{PROMPT_VERSION}|{kind}|{title}|{excerpt}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _post_with_retry(self, body: dict[str, object]) -> dict[str, object]:
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            try:
                resp = self._client.post(
                    f"{self._base_url}/chat/completions",
                    headers={"Authorization": f"Bearer {self._api_key}"},
                    json=body,
                )
                if resp.status_code in (429, 500, 502, 503, 504):
                    time.sleep(min(16.0, 0.8 * (2**attempt)))
                    continue
                resp.raise_for_status()
                content = resp.json()["choices"][0]["message"]["content"]
                return json.loads(content)
            except (httpx.HTTPError, ValueError, KeyError, IndexError) as exc:
                last_exc = exc
                time.sleep(min(16.0, 0.8 * (2**attempt)))
        raise RuntimeError(
            f"LLM extraction failed after {self._max_retries} retries"
        ) from last_exc

    def extract(
        self,
        *,
        security_id: str,
        kind: str,  # "annual_report" | "notice"
        title: str,
        ann_date: str,
        default_eff_date: str,
        cninfo_url: str,
        excerpt: str,
    ) -> OwnershipObservation:
        ckey = self._cache_key(kind, title, excerpt)
        with self._lock:
            cached = self._conn.execute(
                "SELECT response_json FROM llm_cache WHERE cache_key = ?", (ckey,)
            ).fetchone()
        if cached:
            payload = json.loads(cached[0])
        else:
            system_msg = (
                "你是中国A股信息披露抽取助手。仅根据给定原文严格输出JSON对象，禁止编造。"
                f"ownership_type 必须为 {list(OWNERSHIP_TYPES)} 之一："
                "central_soe(央企/国务院国资委/财政部/中央汇金/中央部委)；"
                "local_soe(地方政府/地方国资委/地方财政/地方国资运营)；"
                "private(境内自然人/民营/私营/家族企业)；"
                "foreign(外资/港澳台/境外自然人或境外法人)；"
                "no_controller(明确无实际控制人/不存在实际控制人)；"
                "other(高校/科研院所/集体企业/无法判断)。"
                "对控制权变更公告，仅在完成过户登记或正式完成变更时设为 completed；"
                "拟变更、筹划、框架协议、进展、提示性公告、问询回复一律设为 non_transitioning。"
                "若原文未披露实际控制人信息（例如仅含目录、方框图空壳或无关段落），"
                "请设 ownership_type='other'、confidence<=0.3，严禁猜测。"
                '字段: {"ownership_type": str, "controller_name": str, '
                '"event_status": "snapshot"|"completed"|"non_transitioning", '
                '"effective_as_of": "YYYY-MM-DD", "changed_in_period": bool|null, '
                '"confidence": float(0..1), "evidence_quote": str}'
            )
            user_msg = (
                f"类型={kind}\n股票={security_id}\n公告日={ann_date}\n"
                f"标题={title}\n原文:\n{excerpt}"
            )
            payload = self._post_with_retry(
                {
                    "model": self._model,
                    "temperature": 0,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {"role": "system", "content": system_msg},
                        {"role": "user", "content": user_msg},
                    ],
                }
            )
            with self._lock:
                self._conn.execute(
                    "INSERT OR REPLACE INTO llm_cache VALUES (?, ?)",
                    (ckey, json.dumps(payload, ensure_ascii=False)),
                )
                self._conn.commit()

        own_type = str(payload.get("ownership_type", "other")).strip()
        if own_type not in OWNERSHIP_TYPES:
            own_type = "other"
        ctrl = (
            ""
            if own_type == "no_controller"
            else str(payload.get("controller_name") or "").strip()
        )
        default_status = "snapshot" if kind == "annual_report" else "non_transitioning"
        status = str(payload.get("event_status") or default_status)
        if status not in ("snapshot", "completed", "non_transitioning"):
            status = "non_transitioning"
        eff = (
            default_eff_date
            if kind == "annual_report"
            else str(payload.get("effective_as_of") or default_eff_date).strip()
        )
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", eff):
            eff = default_eff_date
        changed = payload.get("changed_in_period")
        if changed is not None:
            changed = bool(changed)
        conf = float(payload.get("confidence") or 0.0)
        return OwnershipObservation(
            security_id=security_id,
            ann_date=ann_date,
            effective_as_of=eff,
            ownership_type=own_type,
            controller_name=ctrl,
            source="annual_report_l2" if kind == "annual_report" else "notice_l2",
            event_status=status,
            changed_in_period=changed,
            confidence=max(0.0, min(1.0, conf)),
            cninfo_url=cninfo_url,
            evidence_excerpt=str(payload.get("evidence_quote") or excerpt)[:2000],
        )
