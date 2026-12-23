"""Two-tier actual-controller extractor: L1 deterministic regex + L2 cached LLM fallback."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import httpx

from schema import OWNERSHIP_TYPES

PROMPT_VERSION = "ownership-v1"

NON_TRANSITION_TITLE_RE = re.compile(
    r"(拟(?:发生)?变更|筹划|框架协议|提示性公告|进展公告|未发生变更|法律意见书|停牌|问询函|核查意见|回复)"
)
COMPLETED_TITLE_RE = re.compile(
    r"(完成过户登记|完成变更|已完成|股份过户|无偿划转.*完成|控制权.*变更的公告|实际控制人变更的公告)"
)
DATE_CN_RE = re.compile(r"(20\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日")

CENTRAL_SOE_RE = re.compile(
    r"(国务院国有资产监督管理委员会|国务院国资委|中央国资|财政部|中央汇金|中国科学院|"
    r"中国电子|中国航天|中国石油|中国石化|中国移动|中国联通|中国电信|中国船舶|中国中车|"
    r"招商局集团|保利集团|华润集团|中信集团|中粮集团|国家能源|国家电网|中国兵器|中国核工业)"
)
LOCAL_SOE_RE = re.compile(
    r"(地方国资|[\u4e00-\u9fff]{2,8}(?:省|市|区|县)(?:人民政府)?(?:国有资产监督管理委员会|"
    r"国资委|财政厅|财政局|人民政府|国资管理机构|国资局)|国资运营|国有资产经营)"
)
UNIVERSITY_RE = re.compile(r"(大学|高校|学院|科研院所|教育部|集体企业|职工持股会)")
FOREIGN_RE = re.compile(r"(境外自然人|境外法人|外资|外商|港澳台|新加坡|美国|英国|日本|开曼|维尔京)")
PRIVATE_RE = re.compile(r"(境内自然人|自然人|民营企业|私营企业)")
NO_CTRL_RE = re.compile(
    r"(无控股股东[、和及与]?实际控制人|无实际控制人|不存在实际控制人|公司无实际控制人)"
)

SZSE_NATURE_RE = re.compile(r"实际控制人性质[：:]\s*([^\n\r。；]{2,30})")
SZSE_NAME_RE = re.compile(
    r"实际控制人名称[\s\S]{0,120}?(?:主要经营业务\s+)?"
    r"([\u4e00-\u9fff]{2,30}(?:国有资产监督管理委员会|委员会|国资委|政府|财政厅|财政局|集团|公司|大学))"
)
SSE_CTRL_SECTION_RE = re.compile(
    r"\([二三]\)?\s*实际控制人情况([\s\S]{0,1200})"
)
SSE_NAME_RE = re.compile(r"名称\s+([^\n\r\s]{2,40})")
UNCHANGED_RE = re.compile(
    r"(报告期(?:内)?实际控制人未发生变更|□\s*适用\s*√\s*不适用[\s\S]{0,40}实际控制人)"
)
CHANGED_RE = re.compile(
    r"(实际控制人报告期内变更\s*√\s*适用|报告期内实际控制人变更情况索引[\s\S]{0,20}√\s*适用)"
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


def locate_controller_excerpt(pages_text: list[str], *, max_chars: int = 2400) -> str:
    """Locates statutory actual-controller disclosure pages while skipping table of contents."""
    scored: list[tuple[int, int, str]] = []
    for idx, text in enumerate(pages_text):
        if not text:
            continue
        if idx < 5 and "目录" in text:
            continue
        score = 0
        if "实际控制人性质" in text:
            score += 5
        if "实际控制人情况" in text or "控股股东及实际控制人情况" in text:
            score += 4
        if "实际控制人及其一致行动人" in text:
            score += 3
        if "报告期内变更" in text or "变更情况索引" in text:
            score += 2
        if "实际控制人" in text:
            score += 1
        if score >= 3:
            scored.append((score, -idx, text))
    if not scored:
        # Fallback for short control-change announcements: concatenate leading pages.
        joined = "\n".join(pages_text[:2])
        return joined[:max_chars]
    scored.sort(reverse=True)
    top_idx = -scored[0][1]
    window = "\n".join(pages_text[top_idx : top_idx + 2])
    pos = window.find("实际控制人情况")
    if pos == -1:
        pos = window.find("实际控制人性质")
    if pos == -1:
        pos = window.find("实际控制人")
    start = max(0, pos - 80) if pos != -1 else 0
    return window[start : start + max_chars].strip()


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
    changed: bool | None = None
    if CHANGED_RE.search(excerpt):
        changed = True
    elif "未发生变更" in excerpt or UNCHANGED_RE.search(excerpt):
        changed = False

    if NO_CTRL_RE.search(excerpt) and "实际控制人性质" not in excerpt and "名称" not in excerpt:
        return OwnershipObservation(
            security_id=security_id,
            ann_date=ann_date,
            effective_as_of=eff,
            ownership_type="no_controller",
            controller_name="",
            source="annual_report_l1",
            event_status="snapshot",
            changed_in_period=changed,
            confidence=0.92,
            cninfo_url=cninfo_url,
            evidence_excerpt=excerpt[:2000],
        )

    # SZSE structured pattern.
    nature_m = SZSE_NATURE_RE.search(excerpt)
    if nature_m:
        nature = nature_m.group(1).strip()
        name = ""
        if "自然人" in nature:
            nm = re.search(r"居留权\s+([^\s\d]{2,10})", excerpt)
            name = nm.group(1).strip() if nm else "自然人"
        else:
            nm = SZSE_NAME_RE.search(excerpt)
            if nm:
                raw_name = re.sub(r"\s+", "", nm.group(1))
                for hdr in ("主要经营业务", "组织机构代码", "成立日期", "法定代表人", "单位负责人"):
                    if hdr in raw_name:
                        raw_name = raw_name.split(hdr)[-1]
                name = raw_name
        kind, conf = classify_controller_text(nature, name)
        if kind is not None:
            ctrl = "" if kind == "no_controller" else (name or nature)
            return OwnershipObservation(
                security_id=security_id,
                ann_date=ann_date,
                effective_as_of=eff,
                ownership_type=kind,
                controller_name=ctrl,
                source="annual_report_l1",
                event_status="snapshot",
                changed_in_period=changed,
                confidence=conf,
                cninfo_url=cninfo_url,
                evidence_excerpt=excerpt[:2000],
            )

    # SSE structured pattern.
    sse_m = SSE_CTRL_SECTION_RE.search(excerpt)
    if sse_m:
        block = sse_m.group(1)
        nm = SSE_NAME_RE.search(block)
        if nm:
            name = nm.group(1).strip()
            kind, conf = classify_controller_text("", name)
            if kind is None and "自然人" in block and "√适用" in block[:200]:
                kind, conf = "private", 0.90
            if kind is not None:
                ctrl = "" if kind == "no_controller" else name
                return OwnershipObservation(
                    security_id=security_id,
                    ann_date=ann_date,
                    effective_as_of=eff,
                    ownership_type=kind,
                    controller_name=ctrl,
                    source="annual_report_l1",
                    event_status="snapshot",
                    changed_in_period=changed,
                    confidence=conf,
                    cninfo_url=cninfo_url,
                    evidence_excerpt=excerpt[:2000],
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
    """OpenAI-compatible structured JSON extractor with SQLite SHA-256 cache."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        cache_path: Path,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model = model
        self._owns = http_client is None
        self._client = http_client or httpx.Client(timeout=60.0)
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(cache_path)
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
        self._conn.close()
        if self._owns:
            self._client.close()

    def _cache_key(self, kind: str, title: str, excerpt: str) -> str:
        raw = f"{self._model}|{PROMPT_VERSION}|{kind}|{title}|{excerpt}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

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
        cached = self._conn.execute(
            "SELECT response_json FROM llm_cache WHERE cache_key = ?", (ckey,)
        ).fetchone()
        if cached:
            payload = json.loads(cached[0])
        else:
            system_msg = (
                "你是中国A股信息披露抽取助手。仅根据给定原文严格输出JSON对象，禁止编造。"
                f"ownership_type 必须为 {list(OWNERSHIP_TYPES)} 之一。"
                '字段: {"ownership_type": str, "controller_name": str, '
                '"event_status": "snapshot"|"completed"|"non_transitioning", '
                '"effective_as_of": "YYYY-MM-DD", "changed_in_period": bool|null, '
                '"confidence": float(0..1), "evidence_quote": str}'
            )
            user_msg = (
                f"类型={kind}\n股票={security_id}\n公告日={ann_date}\n"
                f"标题={title}\n原文:\n{excerpt}"
            )
            resp = self._client.post(
                f"{self._base_url}/chat/completions",
                headers={"Authorization": f"Bearer {self._api_key}"},
                json={
                    "model": self._model,
                    "temperature": 0,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {"role": "system", "content": system_msg},
                        {"role": "user", "content": user_msg},
                    ],
                },
            )
            resp.raise_for_status()
            content = resp.json()["choices"][0]["message"]["content"]
            payload = json.loads(content)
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
        eff = str(payload.get("effective_as_of") or default_eff_date).strip()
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
