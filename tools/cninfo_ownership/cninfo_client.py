"""Polite Cninfo disclosure client and in-memory PDF page extractor."""

from __future__ import annotations

import hashlib
import io
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from pypdf import PdfReader

try:
    import pypdfium2 as _pdfium
except ImportError:  # pragma: no cover - optional fast backend fallback
    _pdfium = None

_PDFIUM_LOCK = threading.Lock()

TOP_SEARCH_URL = "http://www.cninfo.com.cn/new/information/topSearch/query"
ANNOUNCEMENT_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
STATIC_BASE_URL = "http://static.cninfo.com.cn/"

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; QSuiteResearch/1.0)",
    "Referer": "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
}


@dataclass(frozen=True)
class AnnouncementMeta:
    announcement_id: str
    sec_code: str
    sec_name: str
    title: str
    ann_date: str  # YYYY-MM-DD (Asia/Shanghai)
    adjunct_url: str


def millis_to_cn_date(ts_ms: int) -> str:
    """Converts Cninfo epoch milliseconds to YYYY-MM-DD in Asia/Shanghai (UTC+8)."""
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC) + timedelta(hours=8)
    return dt.strftime("%Y-%m-%d")


def sanitize_utf8(text: str) -> str:
    """Normalizes line endings, strips NULs, and drops lone UTF-16 surrogates."""
    return (
        text.replace("\x00", "")
        .replace("\r\n", "\n")
        .replace("\r", "\n")
        .encode("utf-8", errors="ignore")
        .decode("utf-8")
    )


def _classify_pages(pages: list[str]) -> tuple[list[str], str]:
    page_count = len(pages)
    total_chars = sum(len(p.strip()) for p in pages)
    if page_count > 0 and (total_chars < 500 or total_chars / page_count < 30):
        return pages, "needs_ocr"
    return pages, "ok"


def extract_pdf_pages_pypdf(pdf_bytes: bytes) -> tuple[list[str], str]:
    """Fallback pure-Python extractor via pypdf with UTF-8 sanitization."""
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        pages = [sanitize_utf8(page.extract_text() or "") for page in reader.pages]
    except Exception:
        return [], "parse_error"
    return _classify_pages(pages)


def _extract_pages_pdfium(pdf_bytes: bytes) -> list[str]:
    assert _pdfium is not None
    # PDFium is not thread-safe within a single process; use separate processes for parallelism.
    with _PDFIUM_LOCK:
        doc = _pdfium.PdfDocument(pdf_bytes)
        try:
            pages: list[str] = []
            for idx in range(len(doc)):
                page = doc[idx]
                try:
                    textpage = page.get_textpage()
                    try:
                        pages.append(sanitize_utf8(textpage.get_text_range() or ""))
                    finally:
                        textpage.close()
                finally:
                    page.close()
            return pages
        finally:
            doc.close()


def extract_pdf_pages(pdf_bytes: bytes) -> tuple[list[str], str]:
    """Extracts per-page UTF-8 text and classifies as ok / needs_ocr / parse_error."""
    if _pdfium is not None:
        try:
            pages = _extract_pages_pdfium(pdf_bytes)
        except Exception:
            return [], "parse_error"
        return _classify_pages(pages)
    return extract_pdf_pages_pypdf(pdf_bytes)


class CninfoClient:
    """Rate-limited HTTP client for Cninfo public announcement discovery and PDF download."""

    def __init__(
        self,
        min_interval_secs: float = 0.2,
        timeout_secs: float = 30.0,
        max_retries: int = 4,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._min_interval = min_interval_secs
        self._max_retries = max_retries
        self._last_ts = 0.0
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(
            headers=DEFAULT_HEADERS,
            timeout=timeout_secs,
            follow_redirects=True,
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _throttle(self) -> None:
        if self._min_interval <= 0:
            return
        elapsed = time.monotonic() - self._last_ts
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last_ts = time.monotonic()

    def _request_with_retry(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            self._throttle()
            try:
                resp = self._client.request(method, url, **kwargs)
                if resp.status_code in (429, 500, 502, 503, 504):
                    time.sleep(min(16.0, 0.8 * (2**attempt)))
                    continue
                resp.raise_for_status()
                return resp
            except (httpx.HTTPError, OSError) as exc:
                last_exc = exc
                time.sleep(min(16.0, 0.8 * (2**attempt)))
        raise RuntimeError(
            f"Cninfo request failed after {self._max_retries} retries: {url}"
        ) from last_exc

    def lookup_org_id(self, sec_code: str) -> str | None:
        resp = self._request_with_retry(
            "POST",
            TOP_SEARCH_URL,
            data={"keyWord": sec_code, "maxNum": 10},
        )
        items = resp.json()
        if not isinstance(items, list):
            return None
        for item in items:
            if item.get("code") == sec_code and item.get("category") == "A股":
                org_id = item.get("orgId")
                if isinstance(org_id, str) and org_id:
                    return org_id
        for item in items:
            if item.get("code") == sec_code:
                org_id = item.get("orgId")
                if isinstance(org_id, str) and org_id:
                    return org_id
        return None

    def query_announcements(
        self,
        *,
        column: str,
        se_date: str,
        stock: str | None = None,
        plate: str | None = None,
        category: str | None = None,
        searchkey: str | None = None,
        page_size: int = 30,
        max_pages: int = 100,
    ) -> list[AnnouncementMeta]:
        results: list[AnnouncementMeta] = []
        seen_ids: set[str] = set()
        for page_num in range(1, max_pages + 1):
            params: dict[str, Any] = {
                "pageNum": page_num,
                "pageSize": page_size,
                "column": column,
                "tabName": "fulltext",
                "seDate": se_date,
                "isHLtitle": "false",
            }
            if stock:
                params["stock"] = stock
            if plate:
                params["plate"] = plate
            if category:
                params["category"] = category
            if searchkey:
                params["searchkey"] = searchkey
            resp = self._request_with_retry("POST", ANNOUNCEMENT_URL, data=params)
            payload = resp.json()
            anns = payload.get("announcements") or []
            for row in anns:
                ann_id = str(row.get("announcementId") or "")
                adjunct = str(row.get("adjunctUrl") or "")
                if not ann_id or not adjunct or ann_id in seen_ids:
                    continue
                seen_ids.add(ann_id)
                results.append(
                    AnnouncementMeta(
                        announcement_id=ann_id,
                        sec_code=str(row.get("secCode") or ""),
                        sec_name=sanitize_utf8(str(row.get("secName") or "")),
                        title=sanitize_utf8(str(row.get("announcementTitle") or "").strip()),
                        ann_date=millis_to_cn_date(int(row["announcementTime"])),
                        adjunct_url=adjunct,
                    )
                )
            if not payload.get("hasMore") or len(anns) < page_size:
                break
        return results

    def download_pdf(self, adjunct_url: str) -> tuple[bytes, str]:
        url = adjunct_url if adjunct_url.startswith("http") else STATIC_BASE_URL + adjunct_url
        resp = self._request_with_retry("GET", url)
        data = resp.content
        return data, hashlib.sha256(data).hexdigest()
