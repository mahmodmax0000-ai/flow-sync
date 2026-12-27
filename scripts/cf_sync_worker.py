import base64
import hashlib
import io
import json
import os
import queue
import random
import re
import struct
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlparse, urlunparse
from bs4 import BeautifulSoup
from curl_cffi import requests

API_ENDPOINT = os.environ.get("MANGAFLOW_INGEST_URL", "https://manga-flow.com/api/v1/sources.php").strip()
CACHE_SYNC_ENDPOINT = os.environ.get(
    "MANGAFLOW_CACHE_SYNC_URL",
    API_ENDPOINT.rsplit("/", 1)[0] + "/cache_sync.php",
).strip()
API_KEY = os.environ.get("MANGAFLOW_API_KEY", "").strip()
PRIMARY_SOURCE_ID = os.environ.get("PRIMARY_SOURCE_ID", "starz").strip()

SOURCE_TIMEOUT_SEC = float(os.environ.get("SOURCE_TIMEOUT_SEC", "10.0"))
CHAPTER_TIMEOUT_SEC = float(os.environ.get("CHAPTER_TIMEOUT_SEC", "9.0"))
DETAIL_TIMEOUT_SEC = float(os.environ.get("DETAIL_TIMEOUT_SEC", "11.0"))
MAX_WORKERS = int(os.environ.get("SYNC_MAX_WORKERS", "10"))

# حماية ضد حظر Cloudflare: سقف تزامن لكل دومين + تهدئة بين الطلبات + قاطع دائرة تلقائي
PER_HOST_CONCURRENCY = int(os.environ.get("PER_HOST_CONCURRENCY", "2"))
PER_HOST_MIN_INTERVAL_SEC = float(os.environ.get("PER_HOST_MIN_INTERVAL_SEC", "0.45"))
SOURCE_CB_THRESHOLD = int(os.environ.get("SOURCE_CB_THRESHOLD", "4"))
MAX_DETAIL_JOBS_PER_SOURCE = int(os.environ.get("MAX_DETAIL_JOBS_PER_SOURCE", "20"))

# إعدادات الكاش والتوسّع + بوابة الجاهزية (Staging Gate)
PREFETCH_DETAILS_AR = int(os.environ.get("PREFETCH_DETAILS_AR", "20"))
PREFETCH_DETAILS_EN = int(os.environ.get("PREFETCH_DETAILS_EN", "8"))
PREFETCH_CHAPTERS_AR = int(os.environ.get("PREFETCH_CHAPTERS_AR", "12"))
PREFETCH_CHAPTERS_EN = int(os.environ.get("PREFETCH_CHAPTERS_EN", "5"))
WARM_QUEUE_LIMIT = int(os.environ.get("WARM_QUEUE_LIMIT", "60"))
STAGING_QUEUE_LIMIT = int(os.environ.get("STAGING_QUEUE_LIMIT", "50"))
AR_CATALOG_EXPAND_PER_SOURCE = int(os.environ.get("AR_CATALOG_EXPAND_PER_SOURCE", "6"))
FRESH_MIN_REMAINING_SEC = int(os.environ.get("FRESH_MIN_REMAINING_SEC", "3600"))
MAX_SERVER_STAGING_ITEMS = int(os.environ.get("MAX_SERVER_STAGING_ITEMS", "8"))
SERVER_REQ_MIN_INTERVAL_SEC = float(os.environ.get("SERVER_REQ_MIN_INTERVAL_SEC", "1.4"))
INGEST_BATCH_SIZE = int(os.environ.get("INGEST_BATCH_SIZE", "45"))
HOSTINGER_FALLBACK_SOURCES = {"starz", "azorafly", "linkmanga_en", "lekmanga", "lionzmanga"}
MAX_HOSTINGER_DETAIL_FALLBACKS = int(os.environ.get("MAX_HOSTINGER_DETAIL_FALLBACKS", "12"))
MAX_HOSTINGER_PAGE_FALLBACKS = int(os.environ.get("MAX_HOSTINGER_PAGE_FALLBACKS", "12"))
SYNC_CONTENT_WITHOUT_COVERS = os.environ.get("SYNC_CONTENT_WITHOUT_COVERS", "0").strip().lower() in ("1", "true", "yes")
COVER_SYNC_BATCH_LIMIT = int(os.environ.get("COVER_SYNC_BATCH_LIMIT", "25"))
LOCALIZE_COVERS_LIMIT = int(os.environ.get("LOCALIZE_COVERS_LIMIT", "25"))
COVER_MIN_HD_WIDTH = int(os.environ.get("COVER_MIN_HD_WIDTH", "420"))
TRANSLATE_DESCRIPTIONS_AR = os.environ.get("TRANSLATE_DESCRIPTIONS_AR", "1").strip().lower() not in ("0", "false", "no")
TRANSLATE_SYNC_BATCH_LIMIT = int(os.environ.get("TRANSLATE_SYNC_BATCH_LIMIT", "20"))

# المصادر العربية الإضافية التي تُكيش منها فقط الأعمال غير الموجودة في starz
STARZ_DEDUP_SOURCES = {
    s.strip().lower()
    for s in os.environ.get("STARZ_DEDUP_SOURCES", "lionzmanga,lekmanga").split(",")
    if s.strip()
}

DETAIL_TTL_AR_SEC = 86400
DETAIL_TTL_EN_SEC = 86400
PAGES_TTL_SEC = 86400

MIN_VALID_TS_MS = 1_577_836_800_000  # 2020-01-01T00:00:00Z
MAX_FUTURE_SKEW_MS = 36 * 3_600_000

# المصادر (تُصفّى تلقائياً عند التشغيل بناءً على المصادر المفعّلة في السيرفر عبر action=list)
CF_SOURCES = [
    {"id": "starz", "base": "https://starzmanga.org", "engine": "madara", "lang": "ar"},
    {"id": "azorafly", "base": "https://azorafly.com", "api_host": "https://api.azorafly.com", "engine": "iken_api", "lang": "ar"},
    {"id": "lekmanga", "base": "https://mangaleknet.com", "engine": "madara", "lang": "ar"},
    {"id": "lionzmanga", "base": "https://lionzmanga.com", "engine": "madara", "lang": "ar"},
    {"id": "olympustaff", "base": "https://fareeqx.com", "engine": "themesia", "lang": "ar"},
    {"id": "3asq", "base": "https://3asq.online", "engine": "madara", "lang": "ar"},
    {"id": "linkmanga", "base": "https://link-manga.net", "engine": "madara", "lang": "ar"},
    {"id": "mangatik", "base": "https://mangatik.com", "engine": "mangatik", "lang": "ar"},
    {"id": "linkmanga_en", "base": "https://linkmanga.com", "engine": "madara", "lang": "en"},
    {"id": "aquamanga_en", "base": "https://aquamanga.io", "engine": "madara", "lang": "en"},
    {"id": "mangaeclipse_en", "base": "https://mangaeclipse.com", "engine": "madara", "lang": "en"},
    {"id": "arenascan_en", "base": "https://arenascan.com", "engine": "themesia", "lang": "en"},
    {"id": "kingofshojo_en", "base": "https://kingofshojo.com", "engine": "themesia", "lang": "en"},
]

ARABIC_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
AR_NORM_MAP = str.maketrans("أإآٱةىؤئ", "اااايهوي")
LOCKED_MARKERS = (
    "🔒", "🔐", "مقفل", "مدفوع", "عملات", "كوين", "premium", "locked",
    "early access", "vip", "coin", "fastpass", "premium-block", "fa-lock"
)
CF_BLOCK_SIGNATURES = (
    "just a moment", "attention required", "access denied",
    "cf-browser-verification", "checking your browser",
    "error 1020", "error 1015", "you have been blocked",
    "challenge-platform", "403 forbidden", "enable javascript and cookies to continue",
    "verify you are human"
)
BADGE_TITLES = {
    "hot", "new", "up", "end", "top", "raw", "vip", "pro", "best",
    "manhwa", "manga", "manhua", "webtoon", "comic", "novel",
    "جديد", "حصري", "حار", "مكتمل", "مستمر", "مانهوا", "مانجا", "مانها",
}
BADGE_CLASS_MARKERS = ("badge", "c-new-tag", "manga-title-badges", "new-tag", "hot-tag", "status-tag")

BAD_IMG_PATTERNS = re.compile(
    r"(?:blank|loading|loader|spinner|spacer|new|hot|1x1)\.gif"
    r"|dflazy|favicon|cropped-icon|site[-_]?logo|emoji"
    r"|/themes/[^/]+/images/|/ads/|/banners?/|/avatars?/|/logos?/",
    re.I,
)
AR_MONTHS = {
    "كانون الثاني": "January", "تشرين الأول": "October", "تشرين الاول": "October",
    "تشرين الثاني": "November", "كانون الأول": "December", "كانون الاول": "December",
    "يناير": "January", "فبراير": "February", "مارس": "March",
    "أبريل": "April", "ابريل": "April", "مايو": "May", "يونيو": "June",
    "يوليو": "July", "أغسطس": "August", "اغسطس": "August",
    "سبتمبر": "September", "أكتوبر": "October", "اكتوبر": "October",
    "نوفمبر": "November", "ديسمبر": "December",
    "شباط": "February", "آذار": "March", "اذار": "March",
    "نيسان": "April", "أيار": "May", "ايار": "May", "حزيران": "June",
    "تموز": "July", "آب": "August", "اب": "August", "أيلول": "September", "ايلول": "September",
    "،": ",",
}
AR_MONTH_REGEX = "|".join(re.escape(k) for k in AR_MONTHS if k != "،")
TRAILING_VIEWS_REL_RE = re.compile(
    r"((?:ثانية|ثانيتين|ثوانٍ|ثواني|دقيقة|دقيقتين|دقائق|دقايق|ساعة|ساعتين|ساعات|يوم|يومين|أيام|ايام|"
    r"أسبوع|اسبوع|أسبوعين|اسبوعين|أسابيع|اسابيع|شهر|شهرين|أشهر|اشهر|شهور|سنة|سنه|سنتين|سنوات|عام|عامين|"
    r"أمس|امس|البارح|اليوم|الآن|الان|ago|yesterday|today|just now))\s+\d[\d,\.]*$",
    re.I,
)
CALENDAR_DATE_EXTRACT_RE = re.compile(
    rf"(\d{{1,2}}\s+(?:{AR_MONTH_REGEX}|[A-Za-z]+)[،,]?\s+\d{{4}}"
    rf"|(?:{AR_MONTH_REGEX}|[A-Za-z]+)\s+\d{{1,2}}[،,]?\s+\d{{4}}"
    rf"|\d{{1,2}}[/-]\d{{1,2}}[/-]\d{{4}})",
    re.I,
)


class SourceGuard:
    """ينظم التزامن والتهدئة وإعادة استخدام الجلسات وقاطع الحماية لكل دومين بشكل مستقل"""

    def __init__(self, source_id: str, concurrency: int, min_interval: float, cb_threshold: int):
        self.source_id = source_id
        self.semaphore = threading.Semaphore(max(1, concurrency))
        self.sessions: queue.Queue = queue.Queue()
        self.min_interval = max(0.0, min_interval)
        self.cb_threshold = max(2, cb_threshold)
        self._rate_lock = threading.Lock()
        self._next_allowed = 0.0
        self._cb_lock = threading.Lock()
        self._consecutive_blocks = 0
        self._tripped = False
        self._trip_reason = ""

    def is_tripped(self) -> bool:
        with self._cb_lock:
            return self._tripped

    def trip_reason(self) -> str:
        with self._cb_lock:
            return self._trip_reason

    def record_success(self) -> None:
        with self._cb_lock:
            self._consecutive_blocks = 0

    def record_block(self, reason: str) -> None:
        with self._cb_lock:
            self._consecutive_blocks += 1
            if self._consecutive_blocks >= self.cb_threshold and not self._tripped:
                self._tripped = True
                self._trip_reason = reason
                print(f"[CB_OPEN] {self.source_id}: paused remaining jobs after {self._consecutive_blocks} blocks ({reason})")

    def pace(self) -> None:
        if self.min_interval <= 0:
            return
        with self._rate_lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            jitter = random.uniform(0.05, 0.25)
            self._next_allowed = max(now, self._next_allowed) + self.min_interval + jitter
        if wait > 0:
            time.sleep(wait)

    def acquire_session(self) -> requests.Session:
        try:
            return self.sessions.get_nowait()
        except queue.Empty:
            return requests.Session(impersonate="chrome")

    def release_session(self, sess: requests.Session, discard: bool = False) -> None:
        if discard:
            try:
                sess.close()
            except Exception:
                pass
            return
        self.sessions.put(sess)


_GUARDS_LOCK = threading.Lock()
_SOURCE_GUARDS: dict[str, SourceGuard] = {}
_KNOWN_MANGA_URLS_LOCK = threading.Lock()
_KNOWN_MANGA_URLS: dict[tuple[str, str], str] = {}


def get_source_guard(source_id: str) -> SourceGuard:
    with _GUARDS_LOCK:
        g = _SOURCE_GUARDS.get(source_id)
        if g is None:
            g = SourceGuard(source_id, PER_HOST_CONCURRENCY, PER_HOST_MIN_INTERVAL_SEC, SOURCE_CB_THRESHOLD)
            _SOURCE_GUARDS[source_id] = g
        return g


def remember_manga_url(source_id: str, slug: str, full_url: str) -> None:
    if not source_id or not slug or not full_url:
        return
    with _KNOWN_MANGA_URLS_LOCK:
        _KNOWN_MANGA_URLS[(source_id, slug)] = full_url


def lookup_manga_url(source_id: str, slug: str) -> str:
    with _KNOWN_MANGA_URLS_LOCK:
        return _KNOWN_MANGA_URLS.get((source_id, slug), "")


def interleave_by_source(jobs: list, key_fn) -> list:
    """توزيع دائري للمهام بين المصادر لمنع ضرب نفس الدومين بطلبات متتالية"""
    buckets: dict[str, list] = defaultdict(list)
    order: list[str] = []
    for job in jobs:
        k = key_fn(job)
        if k not in buckets:
            order.append(k)
        buckets[k].append(job)

    interleaved = []
    active = True
    while active:
        active = False
        for k in order:
            if buckets[k]:
                interleaved.append(buckets[k].pop(0))
                active = True
    return interleaved


def browser_headers(referer: str) -> dict[str, str]:
    return {
        "Referer": referer,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
        "Upgrade-Insecure-Requests": "1",
    }


def api_auth_headers(api_key: str, json_body: bool = False) -> dict[str, str]:
    headers = {"X-MangaFlow-Key": api_key}
    if json_body:
        headers["Content-Type"] = "application/json"
    return headers


_SERVER_RATE_LOCK = threading.Lock()
_SERVER_NEXT_ALLOWED = 0.0


def pace_server_request(min_gap: float | None = None) -> None:
    """تهدئة جميع الطلبات المرسلة إلى manga-flow.com لمنع HTTP 429 من Hostinger/Cloudflare"""
    global _SERVER_NEXT_ALLOWED
    gap = SERVER_REQ_MIN_INTERVAL_SEC if min_gap is None else max(0.0, min_gap)
    with _SERVER_RATE_LOCK:
        now = time.monotonic()
        wait = _SERVER_NEXT_ALLOWED - now
        _SERVER_NEXT_ALLOWED = max(now, _SERVER_NEXT_ALLOWED) + gap
    if wait > 0:
        time.sleep(wait)


def server_request_with_retry(
    sess,
    method: str,
    url: str,
    api_key: str,
    params: dict | None = None,
    json_body: dict | None = None,
    timeout: int = 30,
    max_attempts: int = 4,
):
    """إرسال طلب إلى سيرفر manga-flow.com مع تهدئة وإعادة محاولة ذكية عند 429 أو 5xx"""
    headers = api_auth_headers(api_key, json_body=(json_body is not None))
    last_resp = None
    for attempt in range(1, max_attempts + 1):
        pace_server_request()
        try:
            if method.upper() == "POST":
                resp = sess.post(url, params=params, headers=headers, json=json_body, timeout=timeout)
            else:
                resp = sess.get(url, params=params, headers=headers, timeout=timeout)
            last_resp = resp
            if resp.status_code == 429:
                retry_hdr = str(resp.headers.get("Retry-After") or "").strip()
                wait_sec = float(retry_hdr) if retry_hdr.isdigit() else (6.0 * attempt)
                wait_sec = min(35.0, max(4.0, wait_sec))
                print(f"[RATE_LIMIT] HTTP 429 on {url} — sleeping {wait_sec:.0f}s (attempt {attempt}/{max_attempts})")
                time.sleep(wait_sec)
                continue
            if resp.status_code >= 500 and attempt < max_attempts:
                time.sleep(3.0 * attempt)
                continue
            return resp
        except Exception as e:
            if attempt < max_attempts:
                time.sleep(3.0 * attempt)
                continue
            raise e
    return last_resp


def sync_live_source_urls(poster, api_key: str) -> None:
    """قراءة المصادر المفعّلة وروابطها الديناميكية من السيرفر واستبعاد المصادر المعطّلة تلقائياً."""
    try:
        r = server_request_with_retry(poster, "GET", API_ENDPOINT, api_key, params={"action": "list"}, timeout=15)
        if r is None or r.status_code != 200:
            return
        payload = r.json()
        if not payload.get("ok") or not isinstance(payload.get("sources"), list):
            return
        live_map = {
            str(s.get("id") or "").strip().lower(): str(s.get("base_url") or "").strip().rstrip("/")
            for s in payload["sources"]
            if isinstance(s, dict) and s.get("id") and s.get("base_url")
        }
        if not live_map:
            return

        updated = 0
        kept_sources: list[dict] = []
        disabled_ids: list[str] = []
        for src in CF_SOURCES:
            sid = src["id"].strip().lower()
            if sid not in live_map:
                disabled_ids.append(sid)
                continue
            new_base = live_map[sid]
            if new_base and new_base != src["base"].rstrip("/"):
                print(f"[URL_OVERRIDE] {sid}: {src['base']} -> {new_base}")
                src["base"] = new_base
                updated += 1
            kept_sources.append(src)

        if kept_sources:
            CF_SOURCES[:] = kept_sources
        if disabled_ids:
            print(f"[SOURCES_FILTER] Skipped {len(disabled_ids)} disabled source(s): {', '.join(disabled_ids)}")
        if updated:
            print(f"[URL_OVERRIDE] Applied {updated} dynamic URL override(s) from server")
    except Exception as e:
        print(f"[URL_OVERRIDE] Skip: {type(e).__name__}")


def extract_page_title(html: str) -> str:
    m = re.search(r"<title[^>]*>(.*?)</title>", (html or "")[:12000], re.I | re.S)
    return re.sub(r"\s+", " ", m.group(1)).strip()[:90] if m else ""


def is_cf_blocked(html: str, title: str = "") -> bool:
    blob = f"{title} {(html or '')[:6000]}".lower()
    return any(sig in blob for sig in CF_BLOCK_SIGNATURES)


def is_badge_title(title: str | None) -> bool:
    if not title:
        return True
    clean = re.sub(r"[^\w\u0600-\u06FF]+", "", title.strip()).lower()
    return len(clean) <= 1 or clean in BADGE_TITLES


def title_from_slug(slug: str) -> str:
    s = re.sub(r"^r\d+-", "", unquote((slug or "").strip()), flags=re.I)
    s = re.sub(r"[-_]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s.title() if s else slug


def compact_work_key(text: str) -> str:
    s = unquote((text or "").strip()).translate(ARABIC_DIGITS).translate(AR_NORM_MAP).lower()
    s = re.sub(r"^r\d+-", "", s)
    s = re.sub(r"[\u064B-\u065F\u0670\u0640]", "", s)
    s = re.sub(r"\b(the|a|an|of|manhwa|manga|manhua|webtoon|comic|scans?|مانجا|مانهوا|مانها)\b", " ", s)
    s = re.sub(r"[^a-z0-9\u0621-\u064A]+", "", s)
    return s


_TRANS_AR_LOCK = threading.Lock()
_TRANS_AR_CACHE: dict[str, str] = {}


def needs_arabic_translation(text: str | None) -> bool:
    t = re.sub(r"\s+", " ", (text or "").strip())
    if len(t) < 12:
        return False
    ar_cnt = len(re.findall(r"[\u0600-\u06FF]", t))
    lat_cnt = len(re.findall(r"[A-Za-z]", t))
    if lat_cnt < 10:
        return False
    return (ar_cnt / max(1, ar_cnt + lat_cnt)) < 0.20


def _split_translation_chunks(text: str, max_chars: int = 900) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    sentences = re.split(r"(?<=[\.\!\?])\s+", text)
    chunks: list[str] = []
    cur = ""
    for s in sentences:
        if cur and (len(cur) + len(s) + 1) > max_chars:
            chunks.append(cur)
            cur = s
        else:
            cur = f"{cur} {s}".strip() if cur else s
    if cur:
        chunks.append(cur)
    return chunks


def translate_text_to_arabic(sess, text: str | None, timeout_sec: float = 5.0) -> str:
    """ترجمة قصة/وصف العمل الإنجليزي إلى العربية عبر Google Translate GTX مع MyMemory كاحتياطي."""
    if not TRANSLATE_DESCRIPTIONS_AR:
        return ""
    clean = re.sub(r"<[^>]+>", " ", (text or ""))
    clean = re.sub(r"\s+", " ", clean).strip()
    if not needs_arabic_translation(clean):
        return ""
    if len(clean) > 2400:
        clean = clean[:2400]

    h_key = hashlib.sha1(clean.encode("utf-8")).hexdigest()
    with _TRANS_AR_LOCK:
        if h_key in _TRANS_AR_CACHE:
            return _TRANS_AR_CACHE[h_key]

    parts: list[str] = []
    for ck in _split_translation_chunks(clean, 900):
        translated = ""
        # 1) Google Translate GTX (مجاني بدون مفتاح)
        try:
            r = sess.get(
                "https://translate.googleapis.com/translate_a/single",
                params={"client": "gtx", "sl": "auto", "tl": "ar", "dt": "t", "q": ck},
                headers={"Accept": "application/json,text/plain,*/*"},
                timeout=timeout_sec,
            )
            if r.status_code == 200 and r.text:
                dec = r.json()
                if isinstance(dec, list) and dec and isinstance(dec[0], list):
                    joined = "".join(str(seg[0]) for seg in dec[0] if isinstance(seg, list) and seg and seg[0])
                    joined = re.sub(r"\s+", " ", joined).strip()
                    if len(re.findall(r"[\u0600-\u06FF]", joined)) >= 3:
                        translated = joined
        except Exception:
            pass

        # 2) احتياطي: MyMemory API
        if not translated and len(ck) <= 480:
            try:
                r2 = sess.get(
                    "https://api.mymemory.translated.net/get",
                    params={"q": ck, "langpair": "en|ar"},
                    headers={"Accept": "application/json"},
                    timeout=timeout_sec,
                )
                if r2.status_code == 200 and r2.text:
                    t2 = str(((r2.json() or {}).get("responseData") or {}).get("translatedText") or "").strip()
                    if t2 and "MYMEMORY WARNING" not in t2.upper() and len(re.findall(r"[\u0600-\u06FF]", t2)) >= 3:
                        translated = re.sub(r"\s+", " ", t2).strip()
            except Exception:
                pass

        if not translated:
            return ""
        parts.append(translated)

    final_ar = " ".join(parts).strip()
    if final_ar:
        with _TRANS_AR_LOCK:
            _TRANS_AR_CACHE[h_key] = final_ar
    return final_ar


def get_text_without_badges(el) -> str:
    if not el:
        return ""
    parts: list[str] = []
    for node in el.descendants:
        if isinstance(node, str):
            cur = getattr(node, "parent", None)
            skip = False
            while cur is not None and cur is not el:
                classes = " ".join(cur.get("class") or []).lower()
                if any(mk in classes for mk in BADGE_CLASS_MARKERS):
                    skip = True
                    break
                cur = getattr(cur, "parent", None)
            if not skip:
                txt = node.strip()
                if txt:
                    parts.append(txt)
    return re.sub(r"\s+", " ", " ".join(parts)).strip()


def extract_non_link_text(container, exclude_el) -> str:
    if not container:
        return ""
    parts: list[str] = []
    for node in container.descendants:
        if isinstance(node, str):
            cur = getattr(node, "parent", None)
            inside_excluded = False
            while cur is not None and cur is not container:
                if cur is exclude_el:
                    inside_excluded = True
                    break
                cur = getattr(cur, "parent", None)
            if not inside_excluded:
                txt = node.strip()
                if txt:
                    parts.append(txt)
    return re.sub(r"\s+", " ", " ".join(parts)).strip()


def extract_clean_title(card, title_el, link_el, slug: str) -> str:
    candidates: list[str] = []
    if title_el is not None:
        candidates.append(get_text_without_badges(title_el))
        if title_el.get("title"):
            candidates.append(str(title_el.get("title")).strip())
    if link_el is not None and link_el is not title_el:
        if link_el.get("title"):
            candidates.append(str(link_el.get("title")).strip())
        candidates.append(get_text_without_badges(link_el))
    if card is not None:
        img = card.select_one("img[alt]")
        if img and img.get("alt"):
            candidates.append(str(img.get("alt")).strip())

    for cand in candidates:
        cleaned = re.sub(r"\s+", " ", (cand or "")).strip()
        if cleaned and not is_badge_title(cleaned) and not is_cf_blocked("", cleaned):
            return cleaned
    return title_from_slug(slug)


def format_chapter_fallback_title(ch_num: str, lang: str) -> str:
    return f"Chapter {ch_num}" if lang == "en" else f"الفصل {ch_num}"


def clean_date_label(label: str | None) -> str:
    if not label:
        return ""
    s = re.sub(r"\s+", " ", label.strip())
    if not s or is_badge_title(s):
        return ""
    s = TRAILING_VIEWS_REL_RE.sub(r"\1", s).strip()
    m_cal = CALENDAR_DATE_EXTRACT_RE.search(s.translate(ARABIC_DIGITS))
    if m_cal:
        m_orig = CALENDAR_DATE_EXTRACT_RE.search(s)
        if m_orig:
            return m_orig.group(1).strip()
    s = re.sub(r"\s+\d{1,3}(?:,\d{3})+$", "", s).strip()
    return s


def parse_relative_ts_ms(label: str | None, now_ms: int) -> int:
    if not label:
        return 0
    cleaned_lbl = clean_date_label(label)
    if not cleaned_lbl:
        return 0
    raw = cleaned_lbl.translate(ARABIC_DIGITS).strip()
    if not raw:
        return 0
    lower = raw.lower()

    m_iso = re.search(r"(\d{4})-(\d{2})-(\d{2})(?:[Tt\s](\d{2}):(\d{2})(?::(\d{2}))?)?", raw)
    if m_iso:
        try:
            y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
            hh = int(m_iso.group(4)) if m_iso.group(4) else 0
            mm = int(m_iso.group(5)) if m_iso.group(5) else 0
            ss = int(m_iso.group(6)) if m_iso.group(6) else 0
            dt = datetime(y, mo, d, hh, mm, ss, tzinfo=timezone.utc)
            ts = int(dt.timestamp() * 1000)
            if ts > now_ms + MAX_FUTURE_SKEW_MS or ts < MIN_VALID_TS_MS:
                return 0
            if not m_iso.group(4) and ts > now_ms - 3_600_000:
                return now_ms - (6 * 3_600_000)
            return min(ts, now_ms)
        except Exception:
            pass

    norm_date = raw
    for ar_m, en_m in AR_MONTHS.items():
        if ar_m in norm_date:
            norm_date = norm_date.replace(ar_m, en_m)
    norm_date = re.sub(r"\s+", " ", norm_date).strip()

    m_date = re.search(
        r"(\d{1,2}\s+[A-Za-z]+,?\s+\d{4}|[A-Za-z]+\s+\d{1,2},?\s+\d{4}|\d{1,2}[/-]\d{1,2}[/-]\d{4})",
        norm_date,
    )
    if m_date:
        date_only = m_date.group(1).strip()
        for fmt in (
            "%B %d, %Y", "%b %d, %Y", "%B %d %Y", "%b %d %Y",
            "%d %B, %Y", "%d %b, %Y", "%d %B %Y", "%d %b %Y",
            "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y",
        ):
            try:
                dt = datetime.strptime(date_only, fmt).replace(tzinfo=timezone.utc)
                ts = int(dt.timestamp() * 1000)
                if ts > now_ms + MAX_FUTURE_SKEW_MS or ts < MIN_VALID_TS_MS:
                    return 0
                if ts > now_ms - 3_600_000:
                    return now_ms - (6 * 3_600_000)
                return min(ts, now_ms)
            except Exception:
                pass

    rel_clean = re.sub(r"\b\d{1,3}(?:,\d{3})+\b", " ", lower)
    rel_clean = re.sub(r"\s+", " ", rel_clean).strip()

    def unit_num(pattern: str) -> int | None:
        m = re.search(pattern, rel_clean)
        return int(m.group(1)) if m else None

    age_ms = None
    if any(k in rel_clean for k in ("الآن", "الان", "just now", "moments ago", "a few seconds")):
        age_ms = 15_000
    elif any(k in rel_clean for k in ("أقل من دقيقة", "اقل من دقيقة", "less than a minute")):
        age_ms = 30_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:ثان|ثوان|sec|s\b)")) is not None:
        age_ms = max(1, n) * 1_000
    elif any(k in rel_clean for k in ("ثانية", "ثانيه", "a second", "second ago")):
        age_ms = 15_000
    elif "دقيقتين" in rel_clean:
        age_ms = 2 * 60_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:دقيق|دقائق|دقايق|min|m\b|د(?:\s|$))")) is not None:
        age_ms = max(1, n) * 60_000
    elif any(k in rel_clean for k in ("دقيقة", "دقيقه", "a minute", "minute ago", "min ago")):
        age_ms = 60_000
    elif "ساعتين" in rel_clean:
        age_ms = 2 * 3_600_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:ساع|hour|hr|h\b|س(?:\s|$))")) is not None:
        age_ms = max(1, n) * 3_600_000
    elif any(k in rel_clean for k in ("ساعة", "ساعه", "an hour", "hour ago", "hr ago")):
        age_ms = 3_600_000
    elif "يومين" in rel_clean:
        age_ms = 2 * 86_400_000
    elif any(k in rel_clean for k in ("أمس", "امس", "البارح", "yesterday")):
        age_ms = 86_400_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:يوم|أيام|ايام|day|d\b|ي(?:\s|$))")) is not None:
        age_ms = max(1, n) * 86_400_000
    elif any(k in rel_clean for k in ("يوم واحد", "منذ يوم", "قبل يوم", "a day", "day ago")):
        age_ms = 86_400_000
    elif any(k in rel_clean for k in ("أسبوعين", "اسبوعين")):
        age_ms = 14 * 86_400_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:أسبوع|اسبوع|أسابيع|اسابيع|week|wk|w\b)")) is not None:
        age_ms = max(1, n) * 7 * 86_400_000
    elif any(k in rel_clean for k in ("أسبوع", "اسبوع", "a week", "week ago")):
        age_ms = 7 * 86_400_000
    elif "شهرين" in rel_clean:
        age_ms = 60 * 86_400_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:شهر|أشهر|اشهر|شهور|month|mo\b)")) is not None:
        age_ms = max(1, n) * 30 * 86_400_000
    elif any(k in rel_clean for k in ("شهر", "a month", "month ago")):
        age_ms = 30 * 86_400_000
    elif any(k in rel_clean for k in ("سنتين", "عامين")):
        age_ms = 730 * 86_400_000
    elif (n := unit_num(r"(?:^|\s)(\d+)\s*(?:سنة|سنه|سنوات|أعوام|اعوام|عام|year|yr|y\b)")) is not None:
        age_ms = max(1, n) * 365 * 86_400_000
    elif any(k in rel_clean for k in ("سنة", "سنه", "عام", "a year", "year ago")):
        age_ms = 365 * 86_400_000
    elif any(k in rel_clean for k in ("اليوم", "today")):
        age_ms = 6 * 3_600_000

    if age_ms is not None:
        ts = max(1, now_ms - age_ms)
        return ts if ts >= MIN_VALID_TS_MS else 0
    return 0


def normalize_title_key(title: str) -> str:
    t = (title or "").translate(ARABIC_DIGITS).lower()
    t = re.sub(r"[\u064B-\u065F\u0670]", "", t)
    t = re.sub(r"[^\w\s\u0600-\u06FF]", " ", t)
    t = re.sub(r"\b(manga|manhwa|manhua|webtoon|comic|مانجا|مانهوا|مانها|الفصل|فصل)\b", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return hashlib.sha1(t.encode("utf-8")).hexdigest()[:12] if t else ""


def parse_ch_float(ch_str: str | None) -> float:
    if not ch_str:
        return -1.0
    m = re.search(r"(\d+(?:\.\d+)?)", str(ch_str).translate(ARABIC_DIGITS))
    return float(m.group(1)) if m else -1.0


def extract_ch_num_str(label: str, fallback_slug: str = "") -> str:
    norm = (label or "").translate(ARABIC_DIGITS)
    m = (
        re.search(r"(?:الفصل|فصل|chapter|ch\.?)\s*[:#\-]?\s*(\d+(?:\.\d+)?)", norm, re.I)
        or re.search(r"(\d+(?:\.\d+)?)", norm)
        or re.search(r"(\d+(?:\.\d+)?)", (fallback_slug or "").translate(ARABIC_DIGITS))
    )
    return m.group(1) if m else ""


def is_locked_node(node, href: str = "", text: str = "") -> bool:
    blob = f"{str(node).lower()} {href.lower()} {text.lower()}"
    if href.strip() in ("", "#") or href.lower().startswith("javascript:"):
        return True
    return any(mk in blob for mk in LOCKED_MARKERS)


def is_valid_img_url(url: str | None) -> bool:
    if not url:
        return False
    low = url.strip().lower()
    if not (low.startswith("http://") or low.startswith("https://")):
        return False
    if low.startswith("data:") or low.endswith(".svg") or BAD_IMG_PATTERNS.search(low):
        return False
    return True


_COVER_PROBE_LOCK = threading.Lock()
_COVER_PROBE_CACHE: dict[str, str] = {}
_WP_THUMB_RE = re.compile(r"-(\d{2,4})x(\d{2,4})(\.(?:jpe?g|png|webp|avif))(?=$|[?#])", re.I)
_CF_IMG_W_RE = re.compile(r"(/cdn-cgi/image/(?:[^/]*?,)?(?:w|width)=)(\d+)", re.I)


def cover_quality_info(url: str | None) -> tuple[int, str | None]:
    """ترجع (درجة الجودة 0..3، رابط النسخة الأصلية المقترحة للتحقق إن وُجدت)."""
    u = (url or "").strip()
    if not u or not is_valid_img_url(u):
        return 0, None

    parsed = urlparse(u)
    path = parsed.path or ""
    w = h = 0
    candidate: str | None = None

    m = _WP_THUMB_RE.search(path)
    if m:
        w, h = int(m.group(1)), int(m.group(2))
        if w < 320 or h < 420:
            stripped = _WP_THUMB_RE.sub(r"\3", u, count=1)
            if stripped and stripped != u:
                candidate = stripped

    if parsed.query:
        q_items = parse_qsl(parsed.query, keep_blank_values=True)
        q_dict = dict(q_items)
        for rk in ("resize", "fit"):
            if rk in q_dict:
                dm = re.search(r"(\d+)\D+(\d+)", q_dict[rk])
                if dm:
                    qw, qh = int(dm.group(1)), int(dm.group(2))
                    if w == 0 or qw < w:
                        w, h = qw, qh
                    if (qw < 320 or qh < 420) and candidate is None:
                        new_q = [(k, v) for k, v in q_items if k != rk]
                        candidate = urlunparse(parsed._replace(query=urlencode(new_q)))
        for wk in ("w", "width"):
            if wk in q_dict and q_dict[wk].isdigit():
                qw = int(q_dict[wk])
                if qw > 0 and (w == 0 or qw < w):
                    w = qw
                if 0 < qw < 320 and candidate is None:
                    if "/_next/image" in path.lower():
                        new_q = [
                            (k, "640" if k == wk else ("85" if k == "q" and v.isdigit() and int(v) < 85 else v))
                            for k, v in q_items
                        ]
                        candidate = urlunparse(parsed._replace(query=urlencode(new_q)))
                    else:
                        new_q = [(k, v) for k, v in q_items if k not in (wk, "h", "height")]
                        candidate = urlunparse(parsed._replace(query=urlencode(new_q)))

    cm = _CF_IMG_W_RE.search(u)
    if cm:
        cw = int(cm.group(2))
        if cw > 0 and (w == 0 or cw < w):
            w = cw
        if 0 < cw < 320 and candidate is None:
            candidate = _CF_IMG_W_RE.sub(r"\g<1>600", u, count=1)

    quality = 3
    if (0 < w <= 165) or (0 < h <= 230):
        quality = 1
    elif (0 < w <= 275) or (0 < h <= 370):
        quality = 2
    return quality, candidate


def cover_quality_score(url: str | None) -> int:
    return cover_quality_info(url)[0]


def normalize_safe_cover_url(url: str) -> str:
    u = url.strip().replace(" ", "%20")
    if u.lower().startswith("http://"):
        u = "https://" + u[7:]
    if "/_next/image" in u.lower() and "?" in u:
        u = re.sub(
            r"([?&]w=)(\d+)",
            lambda m: m.group(1) + "640" if int(m.group(2)) < 640 else m.group(0),
            u,
            flags=re.I,
        )
        u = re.sub(
            r"([?&]q=)(\d+)",
            lambda m: m.group(1) + "85" if int(m.group(2)) < 85 else m.group(0),
            u,
            flags=re.I,
        )
    if re.match(r"^https://i[0-3]\.wp\.com/", u, re.I) and "?" in u:
        parsed = urlparse(u)
        q_items = parse_qsl(parsed.query, keep_blank_values=True)
        q_dict = dict(q_items)
        drop_keys: set[str] = set()
        for rk in ("resize", "fit"):
            if rk in q_dict:
                dm = re.search(r"(\d+)\D+(\d+)", q_dict[rk])
                if dm and (int(dm.group(1)) < 320 or int(dm.group(2)) < 420):
                    drop_keys.add(rk)
        if q_dict.get("w", "").isdigit() and int(q_dict["w"]) < 320:
            drop_keys.update({"w", "h"})
        if drop_keys:
            new_q = [(k, v) for k, v in q_items if k not in drop_keys]
            u = urlunparse(parsed._replace(query=urlencode(new_q)))
    return u


def probe_upgrade_cover_url(session, cover_url: str | None, referer: str) -> str | None:
    """التحقق الفعلي عبر الجلسة النشطة (200/206) قبل استبدال غلاف مصغّر بالنسخة الأصلية عالية الدقة."""
    if not cover_url:
        return cover_url
    quality, candidate = cover_quality_info(cover_url)
    if quality >= 3 or not candidate or candidate == cover_url:
        return cover_url

    with _COVER_PROBE_LOCK:
        if cover_url in _COVER_PROBE_CACHE:
            return _COVER_PROBE_CACHE[cover_url]

    upgraded = cover_url
    try:
        hdrs = browser_headers(referer)
        hdrs["Range"] = "bytes=0-255"
        hdrs["Accept"] = "image/avif,image/webp,image/apng,image/*,*/*;q=0.8"
        r = session.get(candidate, headers=hdrs, timeout=4.0, allow_redirects=True)
        ct = (r.headers.get("content-type") or "").lower()
        body_head = (r.content[:64] if r.content else b"").lstrip().lower()
        is_html = body_head.startswith((b"<!doctype", b"<html", b"<head"))
        if r.status_code in (200, 206) and not is_html and ("text/html" not in ct and "application/json" not in ct):
            upgraded = normalize_safe_cover_url(candidate)
    except Exception:
        pass

    with _COVER_PROBE_LOCK:
        _COVER_PROBE_CACHE[cover_url] = upgraded
    return upgraded


def _pick_srcset_url(srcset: str, base_url: str = "") -> tuple[str, int]:
    """اختيار أعلى دقة متاحة داخل srcset (أكبر عرض w أو كثافة x) بدلاً من أول مصغّرة."""
    best_url = ""
    best_weight = -1
    for idx, part in enumerate(srcset.split(",")):
        tokens = part.strip().split()
        if not tokens:
            continue
        raw_u = tokens[0].strip()
        if not raw_u or raw_u.lower().startswith("data:") or raw_u.lower().endswith(".svg"):
            continue
        full = normalize_safe_cover_url(urljoin(base_url + "/", raw_u)) if base_url else raw_u
        if base_url and not is_valid_img_url(full):
            continue

        weight = idx
        if len(tokens) >= 2:
            desc = tokens[1].lower()
            if desc.endswith("w") and desc[:-1].isdigit():
                weight = int(desc[:-1])
            elif desc.endswith("x"):
                try:
                    weight = int(float(desc[:-1]) * 1000)
                except ValueError:
                    pass

        q_score = cover_quality_score(full)
        rank = (q_score * 100000) + weight
        if rank > best_weight:
            best_weight = rank
            best_url = full
    return best_url, best_weight


def extract_img(base_url: str, card) -> str | None:
    if not card:
        return None
    if getattr(card, "name", "") == "img":
        imgs = [card]
    else:
        primary = card.select(".item-thumb img, .tab-thumb img, .summary_image img, .thumb img, .imgu img, .manga-poster img")
        rest = card.find_all("img")
        seen_ids = {id(x) for x in primary}
        imgs = primary + [x for x in rest if id(x) not in seen_ids]

    for img in imgs:
        best_url = ""
        best_rank = -1
        for attr_idx, attr in enumerate(("data-srcset", "srcset", "data-original", "data-src", "data-lazy-src", "data-cfsrc", "data-litespeed-src", "src")):
            val = (img.get(attr) or "").strip()
            if not val:
                continue
            if attr in ("srcset", "data-srcset"):
                cand, w_rank = _pick_srcset_url(val, base_url)
                if not cand:
                    continue
                rank = w_rank + 50
            else:
                if val.lower().startswith("data:") or val.lower().endswith(".svg"):
                    continue
                cand = normalize_safe_cover_url(urljoin(base_url + "/", val))
                if not is_valid_img_url(cand):
                    continue
                rank = (cover_quality_score(cand) * 100000) + (20 - attr_idx)

            if rank > best_rank:
                best_rank = rank
                best_url = cand

        if best_url:
            return best_url
    return None


def clean_chapter_rel_id(href: str) -> str:
    path = re.sub(r"^https?://[^/]+", "", href.strip(), flags=re.I).split("?")[0].split("#")[0].strip("/")
    for prefix in ("manga/", "series/", "webtoon/", "comic/", "comics/"):
        if path.lower().startswith(prefix):
            path = path[len(prefix):]
            break
    return path.strip("/")


def parse_madara(html: str, base_url: str, source_id: str, lang: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".page-item-detail, .manga__item, .c-tabs-item__content, article.aqua-manga-card")
    items, seen = [], set()

    for idx, card in enumerate(cards):
        title_a = card.select_one(
            ".post-title h3 a, .post-title h5 a, .post-title h4 a, .post-title a, "
            "h3.h5 a, h3 a, h4 a, .aqua-manga-card__title a"
        )
        link_a = title_a or card.select_one("a[href*='/manga/'], a[href*='/series/'], a[href*='/webtoon/']")
        if not link_a or not link_a.get("href"):
            continue
        raw_href = str(link_a["href"]).strip()
        m = re.search(r"/(?:manga|series|webtoon)/([^/?#]+)", raw_href, re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in ("page", "feed") or slug in seen:
            continue
        seen.add(slug)
        remember_manga_url(source_id, slug, urljoin(base_url + "/", raw_href))

        title = extract_clean_title(card, title_a, link_a, slug)
        if is_cf_blocked("", title):
            continue

        chapters = []
        seen_ch = set()
        for ch_row in card.select(".list-chapter .chapter-item, .manga__item .chapter-item, .aqua-manga-card__chapters li"):
            ch_a = ch_row.select_one("a[href]")
            if not ch_a:
                continue
            ch_href = (ch_a.get("href") or "").strip()
            ch_txt = get_text_without_badges(ch_a) or ch_a.get_text(" ", strip=True)
            if is_locked_node(ch_row, ch_href, ch_txt):
                continue

            rel_id = clean_chapter_rel_id(ch_href)
            if not rel_id or "/" not in rel_id:
                continue
            ch_num = extract_ch_num_str(ch_txt, rel_id.rsplit("/", 1)[-1])
            if not ch_num or ch_num in seen_ch:
                continue
            seen_ch.add(ch_num)

            date_candidates: list[str] = []
            for sel in (".c-new-tag a[title]", ".post-on a[title]", "a[title]"):
                el = ch_row.select_one(sel)
                if el and el.get("title") and el is not ch_a:
                    date_candidates.append(str(el["title"]).strip())
            time_el = ch_row.select_one("time[datetime]")
            if time_el and time_el.get("datetime"):
                date_candidates.append(str(time_el["datetime"]).strip())
            post_on = ch_row.select_one(".post-on, .chapter-release-date, .aqua-manga-card__date, time")
            if post_on:
                date_candidates.append(post_on.get_text(" ", strip=True))
            non_link = extract_non_link_text(ch_row, ch_a)
            if non_link:
                date_candidates.append(non_link)

            ch_ts = 0
            pub_label = ""
            for cand in date_candidates:
                clean_cand = clean_date_label(cand)
                if not clean_cand:
                    continue
                parsed = parse_relative_ts_ms(clean_cand, now_ms - idx * 500)
                if parsed > 0:
                    ch_ts = parsed
                    pub_label = clean_cand
                    break
            if not pub_label and date_candidates:
                pub_label = clean_date_label(date_candidates[0])

            chapters.append({
                "id": rel_id,
                "chapter": ch_num,
                "title": ch_txt or format_chapter_fallback_title(ch_num, lang),
                "language": lang,
                "publish_at": pub_label,
                "added_timestamp_ms": ch_ts,
                "support_source_id": source_id,
            })

        best_ts = max((c["added_timestamp_ms"] for c in chapters), default=0)
        latest_ch = chapters[0]["chapter"] if chapters else ""

        items.append({
            "id": slug,
            "title": title,
            "title_key": normalize_title_key(title),
            "cover": None if SYNC_CONTENT_WITHOUT_COVERS else extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at_ms": best_ts,
            "latest_chapters": chapters[:3],
        })
    return items[:25]


def parse_themesia(html: str, base_url: str, source_id: str, lang: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".uta, .bs")
    items, seen = [], set()

    for idx, card in enumerate(cards):
        title_el = card.select_one(".luf h4, .luf h3, .bigor .tt, h3, h4, .tt")
        link_a = card.select_one(".luf a[href*='/series/'], .luf a[href*='/manga/'], .bsx a[href], a[href*='/series/'], a[href*='/manga/'], a")
        if not link_a or not link_a.get("href"):
            continue
        raw_href = str(link_a["href"]).strip()
        m = re.search(r"/(?:series|manga)/([^/?#]+)", raw_href, re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in ("add", "search", "series", "manga", "page") or slug in seen:
            continue
        seen.add(slug)
        remember_manga_url(source_id, slug, urljoin(base_url + "/", raw_href))

        title = extract_clean_title(card, title_el, link_a, slug)
        if is_cf_blocked("", title):
            continue

        chapters = []
        seen_ch = set()
        for li in card.select(".luf li"):
            ch_a = li.select_one("a[href]")
            if not ch_a:
                continue
            ch_href = (ch_a.get("href") or "").strip()
            ch_txt = get_text_without_badges(ch_a) or ch_a.get_text(" ", strip=True)
            if is_locked_node(li, ch_href, ch_txt):
                continue
            rel_id = clean_chapter_rel_id(ch_href)
            if not rel_id:
                continue
            ch_num = extract_ch_num_str(ch_txt, rel_id.rsplit("/", 1)[-1])
            if not ch_num or ch_num in seen_ch:
                continue
            seen_ch.add(ch_num)

            date_candidates: list[str] = []
            for sel in ("time[datetime]", ".dt", ".chapterdate", ".time", ".date", ".epxdate", "i", "small"):
                el = li.select_one(sel)
                if el:
                    val = (el.get("datetime") or el.get("title") or el.get_text(" ", strip=True) or "").strip()
                    if val:
                        date_candidates.append(val)
            for sp in reversed(li.find_all("span")):
                if sp.find_parent("a") is not None:
                    continue
                val = (sp.get("title") or sp.get_text(" ", strip=True) or "").strip()
                if val:
                    date_candidates.append(val)
            non_link = extract_non_link_text(li, ch_a)
            if non_link:
                date_candidates.append(non_link)

            ch_ts = 0
            time_lbl = ""
            for cand in date_candidates:
                clean_cand = clean_date_label(cand)
                if not clean_cand:
                    continue
                parsed = parse_relative_ts_ms(clean_cand, now_ms - idx * 500)
                if parsed > 0:
                    ch_ts = parsed
                    time_lbl = clean_cand
                    break
            if not time_lbl and date_candidates:
                time_lbl = clean_date_label(date_candidates[0])

            chapters.append({
                "id": rel_id,
                "chapter": ch_num,
                "title": ch_txt or format_chapter_fallback_title(ch_num, lang),
                "language": lang,
                "publish_at": time_lbl,
                "added_timestamp_ms": ch_ts,
                "support_source_id": source_id,
            })

        if not chapters:
            epxs = card.select_one(".epxs")
            ep_txt = epxs.get_text(" ", strip=True) if epxs else ""
            ch_num = extract_ch_num_str(ep_txt)
            date_el = card.select_one(".epxdate, .date, time")
            raw_dt = (date_el.get("datetime") or date_el.get("title") or date_el.get_text(" ", strip=True) or "").strip() if date_el else ""
            time_lbl = clean_date_label(raw_dt)
            ch_ts = parse_relative_ts_ms(time_lbl, now_ms - idx * 500)
            if ch_num:
                chapters.append({
                    "id": f"{slug}/chapter-{ch_num.replace('.', '-')}",
                    "chapter": ch_num,
                    "title": ep_txt or format_chapter_fallback_title(ch_num, lang),
                    "language": lang,
                    "publish_at": time_lbl,
                    "added_timestamp_ms": ch_ts,
                    "support_source_id": source_id,
                })

        best_ts = max((c["added_timestamp_ms"] for c in chapters), default=0)
        latest_ch = chapters[0]["chapter"] if chapters else ""

        items.append({
            "id": slug,
            "title": title,
            "title_key": normalize_title_key(title),
            "cover": None if SYNC_CONTENT_WITHOUT_COVERS else extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at_ms": best_ts,
            "latest_chapters": chapters[:3],
        })
    return items[:25]


def parse_mangatik(html: str, base_url: str, source_id: str, lang: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for idx, card in enumerate(soup.select("article.manga-card")):
        title_a = card.select_one(".manga-title a, h3 a, h4 a")
        link_a = title_a or card.select_one("a[href*='/manga/']")
        if not link_a or not link_a.get("href"):
            continue
        raw_href = str(link_a["href"]).strip()
        m = re.search(r"/manga/([^/?#]+)", raw_href, re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in seen:
            continue
        seen.add(slug)
        remember_manga_url(source_id, slug, urljoin(base_url + "/", raw_href))

        title = extract_clean_title(card, title_a, link_a, slug)
        if is_cf_blocked("", title):
            continue

        date_candidates: list[str] = []
        for sel in ("time", ".chapter-time", ".manga-time", ".time", ".date", ".updated", "small", "span"):
            for el in card.select(sel):
                val = (el.get("datetime") or el.get("title") or el.get_text(" ", strip=True) or "").strip()
                if val and len(val) <= 60:
                    date_candidates.append(val)

        card_ts = 0
        time_lbl = ""
        for cand in date_candidates:
            clean_cand = clean_date_label(cand)
            if not clean_cand:
                continue
            parsed = parse_relative_ts_ms(clean_cand, now_ms - idx * 500)
            if parsed > 0:
                card_ts = parsed
                time_lbl = clean_cand
                break

        chapters = []
        for ch_a in card.select("a[href*='/chapter'], a[href*='/manga/']"):
            href = (ch_a.get("href") or "").strip()
            if href.rstrip("/").endswith(f"/manga/{slug}"):
                continue
            rel_id = clean_chapter_rel_id(href)
            ch_txt = get_text_without_badges(ch_a) or ch_a.get_text(" ", strip=True)
            ch_num = extract_ch_num_str(ch_txt, rel_id.rsplit("/", 1)[-1])
            if rel_id and ch_num:
                chapters.append({
                    "id": rel_id,
                    "chapter": ch_num,
                    "title": ch_txt or format_chapter_fallback_title(ch_num, lang),
                    "language": lang,
                    "publish_at": time_lbl,
                    "added_timestamp_ms": card_ts,
                    "support_source_id": source_id,
                })
                break

        items.append({
            "id": slug,
            "title": title,
            "title_key": normalize_title_key(title),
            "cover": None if SYNC_CONTENT_WITHOUT_COVERS else extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": chapters[0]["chapter"] if chapters else "",
            "updated_at_ms": card_ts,
            "latest_chapters": chapters,
        })
    return items[:25]


_IKEN_POST_IDS_LOCK = threading.Lock()
_IKEN_POST_IDS: dict[tuple[str, str], str] = {}


def remember_iken_post_id(source_id: str, slug: str, post_id) -> None:
    if not source_id or not slug or post_id is None:
        return
    pid = str(post_id).strip()
    if pid:
        with _IKEN_POST_IDS_LOCK:
            _IKEN_POST_IDS[(source_id, slug.strip().lower())] = pid


def lookup_iken_post_id(source_id: str, slug: str) -> str:
    with _IKEN_POST_IDS_LOCK:
        return _IKEN_POST_IDS.get((source_id, slug.strip().lower()), "")


def iken_api_host_for(src: dict) -> str:
    base = src["base"].rstrip("/")
    explicit = str(src.get("api_host") or "").strip().rstrip("/")
    parsed = urlparse(base)
    host = (parsed.netloc or "").lower()
    if host.startswith("www."):
        host = host[4:]
    if explicit:
        exp_host = (urlparse(explicit).netloc or "").lower()
        if host and exp_host.endswith(host):
            return explicit
    return f"https://api.{host}" if host else base


def iken_api_headers(referer: str) -> dict[str, str]:
    origin = referer.rstrip("/")
    return {
        "Referer": origin + "/",
        "Origin": origin,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    }


def is_iken_chapter_locked(ch_obj: dict) -> bool:
    if not isinstance(ch_obj, dict):
        return True
    if ch_obj.get("isLocked") is True or ch_obj.get("is_locked") is True or ch_obj.get("locked") is True:
        return True
    if ch_obj.get("isPaid") is True or ch_obj.get("isPremium") is True:
        return True
    try:
        if float(ch_obj.get("price") or 0) > 0:
            return True
    except (TypeError, ValueError):
        pass
    status = str(ch_obj.get("chapterStatus") or ch_obj.get("status") or "").strip().upper()
    if status in ("LOCKED", "PREMIUM", "PAID", "PRIVATE", "DRAFT"):
        return True
    return False


def parse_iken_chapters_list(
    raw_chapters: list,
    slug: str,
    source_id: str,
    lang: str,
    now_ms: int,
) -> list[dict]:
    chapters: list[dict] = []
    seen_ids: set[str] = set()

    for idx, ch in enumerate(raw_chapters or []):
        if not isinstance(ch, dict) or is_iken_chapter_locked(ch):
            continue
        ch_slug = str(ch.get("slug") or "").strip().strip("/")
        raw_num = ch.get("number")
        ch_num = ""
        if raw_num is not None and str(raw_num).strip() != "":
            num_s = str(raw_num).strip()
            if num_s.endswith(".0"):
                num_s = num_s[:-2]
            ch_num = num_s
        ch_title_raw = str(ch.get("title") or ch.get("chapterTitle") or "").strip()
        if not ch_num:
            ch_num = extract_ch_num_str(ch_title_raw, ch_slug)
        if not ch_slug and ch_num:
            ch_slug = f"chapter-{ch_num.replace('.', '-')}"
        if not ch_slug:
            continue

        rel_id = ch_slug if "/" in ch_slug else f"{slug}/{ch_slug}"
        if rel_id in seen_ids:
            continue
        seen_ids.add(rel_id)

        pub_raw = str(ch.get("createdAt") or ch.get("updatedAt") or ch.get("publishAt") or "").strip()
        ch_ts = parse_relative_ts_ms(pub_raw, now_ms - idx * 100)
        if ch_title_raw and ch_num and ch_num not in ch_title_raw:
            disp_title = f"{format_chapter_fallback_title(ch_num, lang)} - {ch_title_raw}"
        else:
            disp_title = ch_title_raw or format_chapter_fallback_title(ch_num or str(idx + 1), lang)

        chapters.append({
            "id": rel_id,
            "chapter": ch_num or str(idx + 1),
            "title": disp_title,
            "language": lang,
            "publish_at": pub_raw,
            "added_timestamp_ms": ch_ts,
            "support_source_id": source_id,
        })

    chapters.sort(key=lambda c: (parse_ch_float(c.get("chapter")), int(c.get("added_timestamp_ms") or 0)), reverse=True)
    return chapters


def parse_iken_posts(
    posts: list,
    base_url: str,
    source_id: str,
    lang: str,
    now_ms: int,
) -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()

    for idx, post in enumerate(posts or []):
        if not isinstance(post, dict):
            continue
        if post.get("isNovel") is True:
            continue
        p_type = str(post.get("postType") or post.get("seriesType") or "").strip().upper()
        if "NOVEL" in p_type:
            continue

        slug = str(post.get("slug") or "").strip().strip("/")
        if not slug or slug in seen:
            continue
        seen.add(slug)

        remember_iken_post_id(source_id, slug, post.get("id"))
        remember_manga_url(source_id, slug, f"{base_url.rstrip('/')}/series/{slug}")

        title = str(post.get("postTitle") or post.get("title") or "").strip()
        if not title or is_badge_title(title):
            title = title_from_slug(slug)
        if is_cf_blocked("", title):
            continue

        raw_cov = "" if SYNC_CONTENT_WITHOUT_COVERS else str(post.get("featuredImage") or post.get("cover") or post.get("thumbnail") or "").strip()
        cover = normalize_safe_cover_url(urljoin(base_url + "/", raw_cov)) if raw_cov else None
        if cover and not is_valid_img_url(cover):
            cover = None

        chapters = parse_iken_chapters_list(post.get("chapters") or [], slug, source_id, lang, now_ms - idx * 200)
        post_ts = parse_relative_ts_ms(str(post.get("updatedAt") or post.get("createdAt") or ""), now_ms - idx * 200)
        best_ts = max([post_ts] + [int(c.get("added_timestamp_ms") or 0) for c in chapters], default=0)
        latest_ch = chapters[0]["chapter"] if chapters else ""

        items.append({
            "id": slug,
            "title": title,
            "title_key": normalize_title_key(title),
            "cover": cover,
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at_ms": best_ts,
            "latest_chapters": chapters[:3],
        })
    return items[:25]


def extract_iken_chapter_images(html_text: str, base_url: str, manga_id: str = "") -> list[str]:
    """استخراج صور فصل Iken بالترتيب الصحيح من JSON/RSC أو DOM مع استبعاد صور الغلاف /featured/."""
    ordered: list[tuple[int, int, str]] = []
    seen: set[str] = set()

    def _is_page_img(u: str) -> bool:
        if not is_valid_img_url(u):
            return False
        low = u.lower()
        if any(bad in low for bad in ("/featured/", "/banners/", "/avatars/", "/logos/", "favicon", "discord")):
            return False
        return True

    # 1) فك سلاسل Next.js RSC المهربة (\"images\":[{\"url\":\"...\",\"order\":1}]) أو JSON العادي
    unescaped = html_text.replace('\\"', '"').replace("\\/", "/")
    for arr_txt in re.findall(r'"images"\s*:\s*\[([^\]]{15,500000})\]', unescaped, re.I):
        try:
            decoded = json.loads("[" + arr_txt + "]")
            if isinstance(decoded, list):
                for idx_i, obj in enumerate(decoded):
                    if isinstance(obj, dict):
                        raw_u = str(obj.get("url") or obj.get("src") or obj.get("image") or "").strip()
                        try:
                            ord_v = int(obj.get("order") if obj.get("order") is not None else idx_i)
                        except (TypeError, ValueError):
                            ord_v = idx_i
                    elif isinstance(obj, str):
                        raw_u, ord_v = obj.strip(), idx_i
                    else:
                        continue
                    if not raw_u:
                        continue
                    full = normalize_safe_cover_url(urljoin(base_url + "/", raw_u))
                    if _is_page_img(full) and full not in seen:
                        seen.add(full)
                        ordered.append((ord_v, len(ordered), full))
        except Exception:
            for idx_i, raw_u in enumerate(re.findall(r'"url"\s*:\s*"(https?://[^"]+)"', arr_txt, re.I)):
                full = normalize_safe_cover_url(raw_u)
                if _is_page_img(full) and full not in seen:
                    seen.add(full)
                    ordered.append((idx_i, len(ordered), full))

    if len(ordered) >= 2:
        ordered.sort(key=lambda x: (x[0], x[1]))
        return [x[2] for x in ordered]

    # 2) مطابقة مباشرة لمسار /upload/series/{manga_id}/ داخل الصفحة
    urls: list[str] = []
    seen2: set[str] = set()
    for raw_u in re.findall(r'https?://[^"\'\s<>\\]+/upload/series/[^"\'\s<>\\]+\.(?:webp|jpe?g|png|avif)(?:\?[^"\'\s<>\\]*)?', unescaped, re.I):
        full = normalize_safe_cover_url(raw_u)
        if _is_page_img(full) and full not in seen2:
            if not manga_id or f"/{manga_id.lower()}/" in full.lower() or "page-" in full.lower():
                seen2.add(full)
                urls.append(full)
    if len(urls) >= 2:
        return urls

    # 3) احتياطي DOM عبر extract_chapter_page_urls العام مع تصفية /featured/
    dom = extract_chapter_page_urls(html_text, base_url, "iken_api")
    return [u for u in dom if _is_page_img(u)]


def prefetch_iken_detail_entry(src: dict, item: dict) -> tuple[str, dict | None, str]:
    sid = src["id"]
    manga_id = (item.get("id") or "").strip().strip("/")
    if not manga_id:
        return sid, None, "invalid"

    guard = get_source_guard(sid)
    if guard.is_tripped():
        return sid, None, "cb_skipped"

    t0 = time.time()
    base = src["base"].rstrip("/")
    api_host = iken_api_host_for(src)
    lang = src.get("lang") or "ar"
    now_ms = int(t0 * 1000)

    with guard.semaphore:
        if guard.is_tripped():
            return sid, None, "cb_skipped"
        session = guard.acquire_session()
        discard_session = False
        try:
            post_obj: dict = {}
            post_id = lookup_iken_post_id(sid, manga_id)
            raw_chapters: list = []
            hdrs_api = iken_api_headers(base)
            last_reason = "iken_detail_empty"

            # أ) محاولة endpoint المباشر /api/post?postSlug=
            for post_url in (
                f"{api_host}/api/post?postSlug={manga_id}",
                f"{base}/api/post?postSlug={manga_id}",
            ):
                try:
                    guard.pace()
                    r = session.get(post_url, headers=hdrs_api, timeout=DETAIL_TIMEOUT_SEC)
                    if r.status_code in (403, 429, 503):
                        last_reason = f"cf_{r.status_code}"
                        discard_session = True
                        break
                    if r.status_code == 200 and r.text:
                        j = r.json()
                        cand = j.get("post") if isinstance(j, dict) and isinstance(j.get("post"), dict) else (j if isinstance(j, dict) and j.get("slug") else None)
                        if isinstance(cand, dict):
                            post_obj = cand
                            if cand.get("id") is not None:
                                post_id = str(cand["id"]).strip()
                                remember_iken_post_id(sid, manga_id, post_id)
                            if isinstance(cand.get("chapters"), list) and cand["chapters"]:
                                raw_chapters = cand["chapters"]
                            break
                except Exception:
                    continue

            # ب) إذا لم نحصل على post_id بعد، نبحث عنه عبر /api/query ثم صفحة HTML
            if not post_id:
                q_term = str(item.get("title") or manga_id.replace("-", " ")).strip()
                try:
                    guard.pace()
                    rq = session.get(
                        f"{api_host}/api/query",
                        params={"page": "1", "perPage": "12", "searchTerm": q_term},
                        headers=hdrs_api,
                        timeout=DETAIL_TIMEOUT_SEC,
                    )
                    if rq.status_code == 200 and rq.text:
                        posts = (rq.json() or {}).get("posts") or []
                        for p in posts:
                            if isinstance(p, dict) and str(p.get("slug") or "").strip().lower() == manga_id.lower():
                                post_obj = post_obj or p
                                if p.get("id") is not None:
                                    post_id = str(p["id"]).strip()
                                    remember_iken_post_id(sid, manga_id, post_id)
                                break
                except Exception:
                    pass

            if not post_id:
                try:
                    guard.pace()
                    rh = session.get(f"{base}/series/{manga_id}", headers=browser_headers(f"{base}/"), timeout=DETAIL_TIMEOUT_SEC)
                    if rh.status_code == 200 and rh.text and not is_cf_blocked(rh.text):
                        unesc = rh.text.replace('\\"', '"')
                        m_pid = re.search(r'"postId"\s*:\s*(\d+)', unesc) or re.search(
                            rf'"id"\s*:\s*(\d+)\s*,\s*"slug"\s*:\s*"{re.escape(manga_id)}"', unesc, re.I
                        )
                        if m_pid:
                            post_id = m_pid.group(1)
                            remember_iken_post_id(sid, manga_id, post_id)
                except Exception:
                    pass

            # ج) جلب قائمة الفصول الكاملة عبر /api/chapters?postId=...
            if post_id and len(raw_chapters) < 5:
                for ch_url in (
                    f"{api_host}/api/chapters?postId={post_id}&skip=0&take=1000&order=desc",
                    f"{base}/api/chapters?postId={post_id}&skip=0&take=1000&order=desc",
                ):
                    try:
                        guard.pace()
                        rc = session.get(ch_url, headers=hdrs_api, timeout=DETAIL_TIMEOUT_SEC)
                        if rc.status_code in (403, 429, 503):
                            last_reason = f"cf_{rc.status_code}"
                            discard_session = True
                            break
                        if rc.status_code == 200 and rc.text:
                            jc = rc.json()
                            chs_list = None
                            if isinstance(jc, dict):
                                if isinstance(jc.get("post"), dict) and isinstance(jc["post"].get("chapters"), list):
                                    chs_list = jc["post"]["chapters"]
                                    if not post_obj:
                                        post_obj = jc["post"]
                                elif isinstance(jc.get("chapters"), list):
                                    chs_list = jc["chapters"]
                            elif isinstance(jc, list):
                                chs_list = jc
                            if chs_list:
                                raw_chapters = chs_list
                                break
                    except Exception:
                        continue

            chapters = parse_iken_chapters_list(raw_chapters, manga_id, sid, lang, now_ms)
            if not chapters:
                if last_reason.startswith("cf_"):
                    guard.record_block(last_reason)
                return sid, None, last_reason if last_reason.startswith("cf_") else "no_chapters"

            title = str(post_obj.get("postTitle") or post_obj.get("title") or item.get("title") or title_from_slug(manga_id)).strip()
            raw_cov = "" if SYNC_CONTENT_WITHOUT_COVERS else str(post_obj.get("featuredImage") or post_obj.get("cover") or item.get("cover") or "").strip()
            cover = normalize_safe_cover_url(urljoin(base + "/", raw_cov)) if raw_cov else None
            if cover and not is_valid_img_url(cover):
                cover = None
            desc = re.sub(r"<[^>]+>", " ", str(post_obj.get("postContent") or post_obj.get("description") or "")).strip()
            desc = re.sub(r"\s+", " ", desc)
            status = str(post_obj.get("seriesStatus") or post_obj.get("postStatus") or "").strip()
            genres = [
                str(g.get("name") if isinstance(g, dict) else g).strip()
                for g in (post_obj.get("genres") or [])
                if (g.get("name") if isinstance(g, dict) else g)
            ]

            desc_ar = translate_text_to_arabic(session, desc) if needs_arabic_translation(desc) else ""
            guard.record_success()
            ms = int((time.time() - t0) * 1000)
            entry = {
                "source_id": sid,
                "action": "detail",
                "params": {"id": manga_id},
                "ttl_sec": DETAIL_TTL_AR_SEC if lang == "ar" else DETAIL_TTL_EN_SEC,
                "data": {
                    "ok": True,
                    "source_id": sid,
                    "latency_ms": ms,
                    "description_ar": desc_ar,
                    "detail": {
                        "id": manga_id,
                        "title": title,
                        "cover": cover,
                        "description": desc,
                        "description_ar": desc_ar,
                        "status": status,
                        "genres": genres,
                    },
                    "chapters": chapters,
                    "count": len(chapters),
                    "synced_by": "github_actions_iken_detail",
                },
            }
            return sid, entry, "ok"
        finally:
            guard.release_session(session, discard=discard_session)


def extract_chapter_page_urls(html: str, base_url: str, engine: str) -> list[str]:
    js_urls: list[str] = []
    seen_js: set[str] = set()
    for block in re.findall(r'(?:"images"\s*:\s*|chapter_preloaded_images\s*=\s*)[\[\{]([^\]\}]{10,400000})[\]\}]', html, re.I):
        for raw in re.findall(r'["\'](https?:(?:\\\/|/){2}[^"\']+)["\']', block, re.I):
            cleaned = raw.replace("\\/", "/").replace("\\u002F", "/").replace("\\u002f", "/").replace(" ", "%20")
            full = urljoin(base_url + "/", cleaned)
            if is_valid_img_url(full) and full not in seen_js:
                seen_js.add(full)
                js_urls.append(full)
    if len(js_urls) >= 3:
        return js_urls

    soup = BeautifulSoup(html, "html.parser")
    selectors = (
        "#readerarea img, .reading-content img, .chapter-images img, "
        ".chapter-content img, .page-break img, img.wp-manga-chapter-img, "
        "img[id^='image-'], article img, main img"
        if engine != "mangatik"
        else ".chapter-images img, .reader-images img, .manga-reader img, main img, article img"
    )
    dom_urls: list[str] = []
    seen: set[str] = set()
    for img in soup.select(selectors):
        for attr in ("data-src", "data-lazy-src", "data-original", "data-cfsrc", "data-litespeed-src", "src"):
            val = (img.get(attr) or "").strip()
            if not val or val.lower().startswith("data:") or val.lower().endswith(".svg"):
                continue
            full = urljoin(base_url + "/", val.replace(" ", "%20"))
            if is_valid_img_url(full):
                if full not in seen:
                    seen.add(full)
                    dom_urls.append(full)
                break

    if not dom_urls:
        for img in soup.find_all("img"):
            for attr in ("data-src", "data-lazy-src", "data-original", "data-cfsrc", "src"):
                val = (img.get(attr) or "").strip()
                if not val:
                    continue
                low = val.lower()
                if any(h in low for h in ("tempmanhwa.", "tempsolo.", "mangalik.", "/manga/arb", "/data/manga_", "/wp-manga/data/")):
                    full = urljoin(base_url + "/", val.replace(" ", "%20"))
                    if is_valid_img_url(full) and full not in seen:
                        seen.add(full)
                        dom_urls.append(full)
                    break

    return dom_urls if len(dom_urls) >= len(js_urls) else js_urls


def extract_detail_metadata(
    soup: BeautifulSoup,
    base_url: str,
    fallback_title: str,
    fallback_cover: str | None,
    slug: str = "",
) -> tuple[str, str | None, str, str, list[str]]:
    title_el = soup.select_one(".post-title h1, .entry-title, h1.manga-title, h1")
    raw_title = get_text_without_badges(title_el) if title_el else ""
    if not raw_title or is_badge_title(raw_title):
        raw_title = fallback_title if not is_badge_title(fallback_title) else title_from_slug(slug)
    title = raw_title

    if SYNC_CONTENT_WITHOUT_COVERS:
        cover = None
    else:
        cover_box = soup.select_one(".summary_image, .thumbook .thumb, .manga-cover, .seriestucontl .thumb")
        cover_candidates: list[str] = []
        box_cover = extract_img(base_url, cover_box)
        if box_cover:
            cover_candidates.append(box_cover)
        og = soup.select_one("meta[property='og:image'][content]")
        if og and og.get("content"):
            og_url = normalize_safe_cover_url(urljoin(base_url + "/", og["content"].strip()))
            if is_valid_img_url(og_url):
                cover_candidates.append(og_url)
        if fallback_cover and is_valid_img_url(fallback_cover):
            cover_candidates.append(normalize_safe_cover_url(fallback_cover))

        cover = max(cover_candidates, key=cover_quality_score) if cover_candidates else fallback_cover

    desc_el = soup.select_one(
        ".summary__content, .description-summary, .entry-content[itemprop='description'], .manga-description, .sinopsis"
    )
    desc = desc_el.get_text(" ", strip=True) if desc_el else ""

    status = ""
    for item in soup.select(".post-status .post-content_item, .tsinfo .imptdt"):
        txt = item.get_text(" ", strip=True)
        if any(k in txt.lower() for k in ("status", "الحالة", "حالة")):
            status = re.sub(r"^(?:status|الحالة|حالة)\s*[:\-]?\s*", "", txt, flags=re.I).strip()
            break

    genres: list[str] = []
    seen_g: set[str] = set()
    for g_el in soup.select(".genres-content a, .mgen a, .manga-genres a"):
        g_txt = g_el.get_text(" ", strip=True)
        if g_txt and g_txt.lower() not in seen_g:
            seen_g.add(g_txt.lower())
            genres.append(g_txt)

    return title, cover, desc, status, genres


def parse_chapter_rows_from_soup(
    soup: BeautifulSoup,
    selectors: str,
    source_id: str,
    lang: str,
    now_ms: int,
    manga_id: str = "",
) -> list[dict]:
    chapters: list[dict] = []
    seen_ch: set[str] = set()

    for idx, row in enumerate(soup.select(selectors)):
        ch_a = row if getattr(row, "name", "") == "a" else row.select_one("a[href]")
        if not ch_a:
            continue
        ch_href = (ch_a.get("href") or "").strip()
        ch_txt = get_text_without_badges(ch_a) or ch_a.get_text(" ", strip=True)
        if is_locked_node(row, ch_href, ch_txt):
            continue

        rel_id = clean_chapter_rel_id(ch_href)
        if not rel_id or rel_id in seen_ch:
            continue
        if manga_id and rel_id.rstrip("/") == manga_id.rstrip("/"):
            continue

        num_node = row.select_one(".chapternum, .epl-num") if getattr(row, "name", "") != "a" else None
        num_source = num_node.get_text(" ", strip=True) if num_node else ch_txt
        ch_num = extract_ch_num_str(num_source, rel_id.rsplit("/", 1)[-1]) or str(idx + 1)

        seen_ch.add(rel_id)

        date_el = (
            row.select_one(".chapter-release-date a[title], .chapter-release-date i, .chapter-release-date, .chapterdate, .epl-date, time")
            if getattr(row, "name", "") != "a"
            else None
        )
        raw_pub = ""
        if date_el:
            raw_pub = (date_el.get("datetime") or date_el.get("title") or date_el.get_text(" ", strip=True) or "").strip()
        pub_label = clean_date_label(raw_pub)
        ch_ts = parse_relative_ts_ms(pub_label, now_ms - idx * 200)

        chapters.append({
            "id": rel_id,
            "chapter": ch_num,
            "title": ch_txt or format_chapter_fallback_title(ch_num, lang),
            "language": lang,
            "publish_at": pub_label,
            "added_timestamp_ms": ch_ts,
            "support_source_id": source_id,
        })

    return chapters


def fetch_all_madara_chapters(
    guard: SourceGuard,
    session,
    base: str,
    manga_url: str,
    raw_html: str,
    soup: BeautifulSoup,
    source_id: str,
    lang: str,
    now_ms: int,
    manga_id: str,
) -> list[dict]:
    madara_selectors = "li.wp-manga-chapter, .version-chap li, .listing-chapters_wrap li"

    inline_chs = parse_chapter_rows_from_soup(
        soup,
        ".version-chap li.wp-manga-chapter, .listing-chapters_wrap li.wp-manga-chapter",
        source_id,
        lang,
        now_ms,
        manga_id,
    )
    if inline_chs:
        return inline_chs

    ajax_headers = {
        "Referer": manga_url,
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "*/*",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    }

    try:
        guard.pace()
        r_ajax = session.post(
            manga_url.rstrip("/") + "/ajax/chapters/",
            headers=ajax_headers,
            timeout=DETAIL_TIMEOUT_SEC,
        )
        if (
            r_ajax.status_code == 200
            and r_ajax.text
            and not is_cf_blocked(r_ajax.text)
            and ("wp-manga-chapter" in r_ajax.text or "<li" in r_ajax.text)
        ):
            ajax_soup = BeautifulSoup(r_ajax.text, "html.parser")
            chs = parse_chapter_rows_from_soup(ajax_soup, madara_selectors, source_id, lang, now_ms, manga_id)
            if chs:
                return chs
    except Exception:
        pass

    holder = soup.select_one("#manga-chapters-holder[data-id], .rating-post-id[value], input[name='post_id'][value]")
    post_id = (holder.get("data-id") or holder.get("value") or "").strip() if holder else ""
    if not post_id:
        m_pid = re.search(r"\bpostid-(\d+)\b", raw_html, re.I)
        if m_pid:
            post_id = m_pid.group(1)

    if post_id:
        try:
            guard.pace()
            r_wp = session.post(
                f"{base}/wp-admin/admin-ajax.php",
                headers=ajax_headers,
                data={"action": "manga_get_chapters", "manga": post_id},
                timeout=DETAIL_TIMEOUT_SEC,
            )
            if (
                r_wp.status_code == 200
                and r_wp.text
                and not is_cf_blocked(r_wp.text)
                and ("wp-manga-chapter" in r_wp.text or "<li" in r_wp.text)
            ):
                wp_soup = BeautifulSoup(r_wp.text, "html.parser")
                chs = parse_chapter_rows_from_soup(wp_soup, madara_selectors, source_id, lang, now_ms, manga_id)
                if chs:
                    return chs
        except Exception:
            pass

    return parse_chapter_rows_from_soup(soup, madara_selectors, source_id, lang, now_ms, manga_id)


def prefetch_detail_entry(src: dict, item: dict) -> tuple[str, dict | None, str]:
    if src.get("engine") == "iken_api":
        return prefetch_iken_detail_entry(src, item)
    sid = src["id"]
    manga_id = (item.get("id") or "").strip().strip("/")
    if not manga_id:
        return sid, None, "invalid"

    guard = get_source_guard(sid)
    if guard.is_tripped():
        return sid, None, "cb_skipped"

    t0 = time.time()
    base = src["base"].rstrip("/")
    eng = src["engine"]
    lang = src.get("lang") or ("en" if sid.endswith("_en") else "ar")
    now_ms = int(t0 * 1000)

    known_url = lookup_manga_url(sid, manga_id)
    default_urls = (
        [f"{base}/series/{manga_id}/", f"{base}/manga/{manga_id}/"]
        if eng == "themesia"
        else [f"{base}/manga/{manga_id}/", f"{base}/series/{manga_id}/"]
    )
    candidate_urls: list[str] = []
    for u in ([known_url] if known_url else []) + default_urls:
        if u and u not in candidate_urls:
            candidate_urls.append(u)

    html_text = ""
    final_manga_url = candidate_urls[0]
    last_reason = "http_err"
    saw_cf_block = False

    with guard.semaphore:
        if guard.is_tripped():
            return sid, None, "cb_skipped"

        session = guard.acquire_session()
        discard_session = False
        try:
            for cand_url in candidate_urls:
                try:
                    guard.pace()
                    r = session.get(
                        cand_url,
                        headers=browser_headers(f"{base}/"),
                        timeout=DETAIL_TIMEOUT_SEC,
                    )
                    if r.status_code == 200 and r.text and not is_cf_blocked(r.text):
                        html_text = r.text
                        final_manga_url = str(getattr(r, "url", cand_url) or cand_url)
                        break
                    if r.status_code in (403, 429, 503) or is_cf_blocked(r.text or ""):
                        saw_cf_block = True
                        last_reason = f"cf_{r.status_code}"
                        discard_session = True
                        break
                    last_reason = f"http_{r.status_code}"
                    if r.status_code != 404:
                        break
                except Exception as e:
                    saw_cf_block = True
                    last_reason = f"err_{type(e).__name__}"
                    discard_session = True
                    break

            if not html_text:
                if saw_cf_block:
                    guard.record_block(last_reason)
                return sid, None, last_reason

            soup = BeautifulSoup(html_text, "html.parser")
            title, cover, desc, status, genres = extract_detail_metadata(
                soup, base, str(item.get("title") or manga_id), item.get("cover"), manga_id
            )
            if cover and cover_quality_score(cover) < 3:
                cover = probe_upgrade_cover_url(session, cover, final_manga_url)
            if is_cf_blocked("", title):
                guard.record_block("cf_title")
                return sid, None, "cf_title"

            if eng == "madara":
                chapters = fetch_all_madara_chapters(
                    guard, session, base, final_manga_url, html_text, soup, sid, lang, now_ms, manga_id
                )
            elif eng == "themesia":
                chapters = parse_chapter_rows_from_soup(
                    soup,
                    "#chapterlist li, .eplister li, ul.clstyle li, .bxcl li, .eplister a[href], .chapter-card a[href]",
                    sid,
                    lang,
                    now_ms,
                    manga_id,
                )
                if not chapters:
                    chapters = parse_chapter_rows_from_soup(
                        soup,
                        f"a[href*='/series/{manga_id}/'], a[href*='/manga/{manga_id}/']",
                        sid,
                        lang,
                        now_ms,
                        manga_id,
                    )
            else:
                chapters = parse_chapter_rows_from_soup(
                    soup,
                    ".chapter-list a, .chapters-list a, .chapters a[href], a[href*='/chapter'], a[href*='/manga/']",
                    sid,
                    lang,
                    now_ms,
                    manga_id,
                )

            if not chapters:
                return sid, None, "no_chapters"

            desc_ar = translate_text_to_arabic(session, desc) if needs_arabic_translation(desc) else ""
            guard.record_success()
            ms = int((time.time() - t0) * 1000)
            entry = {
                "source_id": sid,
                "action": "detail",
                "params": {"id": manga_id},
                "ttl_sec": DETAIL_TTL_AR_SEC if lang == "ar" else DETAIL_TTL_EN_SEC,
                "data": {
                    "ok": True,
                    "source_id": sid,
                    "latency_ms": ms,
                    "description_ar": desc_ar,
                    "detail": {
                        "id": manga_id,
                        "title": title,
                        "cover": cover,
                        "description": desc,
                        "description_ar": desc_ar,
                        "status": status,
                        "genres": genres,
                    },
                    "chapters": chapters,
                    "count": len(chapters),
                    "synced_by": "github_actions_detail_prefetch",
                },
            }
            return sid, entry, "ok"
        finally:
            guard.release_session(session, discard=discard_session)


def prefetch_chapter_entry(src: dict, item: dict, ch: dict) -> tuple[dict | None, str]:
    sid = src["id"]
    rel_id = (ch.get("id") or "").strip().strip("/")
    manga_id = (item.get("id") or "").strip().strip("/")
    if not rel_id or not manga_id:
        return None, "invalid"

    guard = get_source_guard(sid)
    if guard.is_tripped():
        return None, "cb_skipped"

    base = src["base"].rstrip("/")
    eng = src["engine"]

    if rel_id.lower().startswith(("http://", "https://")):
        candidate_urls = [rel_id]
    elif eng == "madara":
        clean_rel = re.sub(r"^manga/", "", rel_id, flags=re.I)
        candidate_urls = [
            f"{base}/manga/{clean_rel}/?style=list",
            f"{base}/manga/{clean_rel}/",
            f"{base}/series/{clean_rel}/",
        ]
    elif eng == "iken_api":
        clean_rel = re.sub(r"^(?:series|manga)/", "", rel_id, flags=re.I)
        candidate_urls = [
            f"{base}/series/{clean_rel}",
            f"{base}/series/{clean_rel}/",
            f"{base}/manga/{clean_rel}",
        ]
    elif eng == "themesia":
        clean_rel = re.sub(r"^(?:series|manga)/", "", rel_id, flags=re.I)
        candidate_urls = [
            f"{base}/{clean_rel}/",
            f"{base}/series/{clean_rel}/",
            f"{base}/manga/{clean_rel}/",
        ]
    else:
        clean_rel = re.sub(r"^manga/", "", rel_id, flags=re.I)
        candidate_urls = [
            f"{base}/manga/{clean_rel}/",
            f"{base}/{clean_rel}/",
        ]

    with guard.semaphore:
        if guard.is_tripped():
            return None, "cb_skipped"
        session = guard.acquire_session()
        discard_session = False
        try:
            for ch_url in candidate_urls:
                try:
                    guard.pace()
                    r = session.get(
                        ch_url,
                        headers=browser_headers(f"{base}/"),
                        timeout=CHAPTER_TIMEOUT_SEC,
                    )
                    if r.status_code in (403, 429, 503) or is_cf_blocked(r.text or ""):
                        tag = f"cf_{r.status_code}"
                        guard.record_block(f"pages_{tag}")
                        discard_session = True
                        return None, tag
                    if r.status_code != 200 or not r.text:
                        continue
                    pages = extract_iken_chapter_images(r.text, base, manga_id) if eng == "iken_api" else extract_chapter_page_urls(r.text, base, eng)
                    if len(pages) >= 2:
                        guard.record_success()
                        return {
                            "source_id": sid,
                            "action": "pages",
                            "params": {"id": manga_id, "chapter_id": rel_id, "page": "1"},
                            "ttl_sec": PAGES_TTL_SEC,
                            "data": {
                                "ok": True,
                                "pages": pages,
                                "count": len(pages),
                                "synced_by": "github_actions_prefetch",
                            },
                        }, "ok"
                except Exception:
                    discard_session = True
                    continue
            return None, "no_pages"
        finally:
            guard.release_session(session, discard=discard_session)


def fallback_detail_via_hostinger(poster, source_id: str, manga_id: str, api_key: str) -> tuple[bool, list[dict], bool]:
    """توجيه سحب صفحة عمل لسيرفر Hostinger عند حظر GitHub بـ cf_403"""
    try:
        r = server_request_with_retry(
            poster,
            "GET",
            API_ENDPOINT,
            api_key,
            params={"action": "detail", "source": source_id, "id": manga_id, "force_server": "1"},
            timeout=25,
            max_attempts=2,
        )
        if r is None:
            return False, [], False
        if r.status_code == 429:
            return False, [], True
        if r.status_code == 200:
            data = r.json()
            chs = data.get("chapters") if isinstance(data.get("chapters"), list) else []
            if data.get("ok") and chs:
                return True, chs, False
    except Exception:
        pass
    return False, [], False


def fallback_pages_via_hostinger(poster, source_id: str, manga_id: str, chapter_id: str, api_key: str) -> tuple[bool, int, bool]:
    """توجيه سحب صور فصل لسيرفر Hostinger عند حظر GitHub بـ cf_403"""
    try:
        r = server_request_with_retry(
            poster,
            "GET",
            API_ENDPOINT,
            api_key,
            params={"action": "pages", "source": source_id, "id": manga_id, "chapter_id": chapter_id, "force_server": "1"},
            timeout=25,
            max_attempts=2,
        )
        if r is None:
            return False, 0, False
        if r.status_code == 429:
            return False, 0, True
        if r.status_code == 200:
            data = r.json()
            pages = data.get("pages") if isinstance(data.get("pages"), list) else []
            if data.get("ok") and pages:
                return True, len(pages), False
    except Exception:
        pass
    return False, 0, False


def warm_server_side_item(poster, item: dict, api_key: str) -> tuple[str, bool, bool, bool]:
    sid = str(item.get("source_id") or "").strip().lower()
    mid = str(item.get("manga_id") or "").strip()
    c_src = str(item.get("chapter_source") or sid).strip().lower()
    cid = str(item.get("chapter_id") or "").strip().strip("/")

    detail_ok = not bool(item.get("needs_detail"))
    pages_ok = (not bool(item.get("needs_pages"))) or (cid == "")
    hit_429 = False

    try:
        if not detail_ok and sid and mid:
            r = server_request_with_retry(
                poster,
                "GET",
                API_ENDPOINT,
                api_key,
                params={"action": "detail", "source": sid, "id": mid, "force_server": "1"},
                timeout=22,
                max_attempts=2,
            )
            if r is not None:
                if r.status_code == 429:
                    hit_429 = True
                elif r.status_code == 200:
                    d = r.json()
                    detail_ok = bool(d.get("ok") and d.get("chapters"))

        if not hit_429 and not pages_ok and c_src and cid:
            r2 = server_request_with_retry(
                poster,
                "GET",
                API_ENDPOINT,
                api_key,
                params={"action": "pages", "source": c_src, "id": mid, "chapter_id": cid, "force_server": "1"},
                timeout=22,
                max_attempts=2,
            )
            if r2 is not None:
                if r2.status_code == 429:
                    hit_429 = True
                elif r2.status_code == 200:
                    p = r2.json()
                    pages_ok = bool(p.get("ok") and p.get("pages"))
    except Exception:
        pass

    return f"{sid}/{mid}", detail_ok, pages_ok, hit_429


def fetch_source_worker(src: dict) -> tuple[str, list[dict], int]:
    t0 = time.time()
    sid = src["id"]
    base = src["base"].rstrip("/")
    eng = src["engine"]
    lang = src.get("lang") or ("en" if sid.endswith("_en") else "ar")
    now_ms = int(t0 * 1000)
    guard = get_source_guard(sid)

    if eng == "iken_api":
        api_host = iken_api_host_for(src)
        q_qs = "page=1&perPage=25&orderBy=updatedAt&orderDirection=desc"
        with guard.semaphore:
            session = guard.acquire_session()
            discard_session = False
            last_diag = ""
            try:
                for api_url in (f"{api_host}/api/query?{q_qs}", f"{base}/api/query?{q_qs}"):
                    try:
                        guard.pace()
                        r = session.get(api_url, headers=iken_api_headers(base), timeout=SOURCE_TIMEOUT_SEC)
                        ms = int((time.time() - t0) * 1000)
                        if r.status_code != 200 or not r.text:
                            last_diag = f"HTTP {r.status_code} url={api_url}"
                            if r.status_code in (403, 429, 503):
                                discard_session = True
                            continue
                        payload = r.json()
                        posts = payload.get("posts") if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
                        parsed = parse_iken_posts(posts or [], base, sid, lang, now_ms)
                        if parsed:
                            guard.record_success()
                            return sid, parsed, ms
                        last_diag = f"HTTP 200 0_posts url={api_url}"
                    except Exception as e:
                        discard_session = True
                        last_diag = f"ERR {type(e).__name__}: {str(e)[:120]}"
            finally:
                guard.release_session(session, discard=discard_session)
        ms = int((time.time() - t0) * 1000)
        print(f"[DIAG] {sid} ({ms}ms): {last_diag}")
        return sid, [], ms

    if eng == "mangatik":
        candidate_urls = [f"{base}/latest", f"{base}/"]
    elif eng == "madara":
        candidate_urls = [f"{base}/", f"{base}/manga/?m_orderby=latest"]
    else:
        candidate_urls = [f"{base}/", f"{base}/manga/?order=update"]

    last_diag = ""
    with guard.semaphore:
        session = guard.acquire_session()
        discard_session = False
        try:
            for url in candidate_urls:
                try:
                    guard.pace()
                    r = session.get(
                        url,
                        headers=browser_headers(f"{base}/"),
                        timeout=SOURCE_TIMEOUT_SEC,
                    )
                    ms = int((time.time() - t0) * 1000)
                    if r.status_code != 200 or not r.text or is_cf_blocked(r.text):
                        last_diag = f"HTTP {r.status_code} blocked={is_cf_blocked(r.text)} url={getattr(r, 'url', url)} title={extract_page_title(r.text)!r}"
                        if r.status_code in (403, 429, 503) or is_cf_blocked(r.text or ""):
                            discard_session = True
                        continue

                    if eng == "madara":
                        parsed = parse_madara(r.text, base, sid, lang, now_ms)
                    elif eng == "themesia":
                        parsed = parse_themesia(r.text, base, sid, lang, now_ms)
                    else:
                        parsed = parse_mangatik(r.text, base, sid, lang, now_ms)

                    if parsed:
                        guard.record_success()
                        return sid, parsed, ms

                    last_diag = f"HTTP 200 0_cards len={len(r.text)} url={getattr(r, 'url', url)} title={extract_page_title(r.text)!r}"
                except Exception as e:
                    discard_session = True
                    last_diag = f"ERR {type(e).__name__}: {str(e)[:120]}"
        finally:
            guard.release_session(session, discard=discard_session)

    ms = int((time.time() - t0) * 1000)
    print(f"[DIAG] {sid} ({ms}ms): {last_diag}")
    return sid, [], ms


def fetch_ar_catalog_page(src: dict, page_num: int) -> tuple[str, list[dict]]:
    sid = src["id"]
    guard = get_source_guard(sid)
    if guard.is_tripped():
        return sid, []

    base = src["base"].rstrip("/")
    eng = src["engine"]
    now_ms = int(time.time() * 1000)

    if eng == "iken_api":
        api_host = iken_api_host_for(src)
        q_qs = f"page={page_num}&perPage=24&orderBy=totalViews&orderDirection=desc"
        with guard.semaphore:
            session = guard.acquire_session()
            discard_session = False
            try:
                for api_url in (f"{api_host}/api/query?{q_qs}", f"{base}/api/query?{q_qs}"):
                    try:
                        guard.pace()
                        r = session.get(api_url, headers=iken_api_headers(base), timeout=SOURCE_TIMEOUT_SEC)
                        if r.status_code != 200 or not r.text:
                            if r.status_code in (403, 429, 503):
                                discard_session = True
                            continue
                        payload = r.json()
                        posts = payload.get("posts") if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
                        items = parse_iken_posts(posts or [], base, sid, "ar", now_ms)
                        if items:
                            return sid, items
                    except Exception:
                        discard_session = True
                        continue
                return sid, []
            finally:
                guard.release_session(session, discard=discard_session)

    if eng == "madara":
        urls = [f"{base}/manga/page/{page_num}/?m_orderby=views", f"{base}/page/{page_num}/"]
    elif eng == "themesia":
        urls = [f"{base}/manga/?page={page_num}&order=popular"]
    else:
        urls = [f"{base}/latest?page={page_num}"]

    with guard.semaphore:
        session = guard.acquire_session()
        discard_session = False
        try:
            for url in urls:
                try:
                    guard.pace()
                    r = session.get(
                        url,
                        headers=browser_headers(f"{base}/"),
                        timeout=SOURCE_TIMEOUT_SEC,
                    )
                    if r.status_code != 200 or not r.text or is_cf_blocked(r.text):
                        if r.status_code in (403, 429, 503) or is_cf_blocked(r.text or ""):
                            discard_session = True
                        continue
                    if eng == "madara":
                        items = parse_madara(r.text, base, sid, "ar", now_ms)
                    elif eng == "themesia":
                        items = parse_themesia(r.text, base, sid, "ar", now_ms)
                    else:
                        items = parse_mangatik(r.text, base, sid, "ar", now_ms)
                    if items:
                        return sid, items
                except Exception:
                    discard_session = True
                    continue
            return sid, []
        finally:
            guard.release_session(session, discard=discard_session)


def fetch_staging_queue(poster, api_key: str, limit: int) -> list[dict]:
    """جلب طابور بوابة الجاهزية الكامل (AR + EN: الأعمال المعلّقة is_ready=0 + warm_queue)"""
    if limit <= 0:
        return []
    try:
        r = server_request_with_retry(
            poster, "GET", CACHE_SYNC_ENDPOINT, api_key,
            params={"action": "staging_queue", "limit": str(limit)}, timeout=18,
        )
        if r is not None and r.status_code == 200:
            payload = r.json()
            if payload.get("ok") and isinstance(payload.get("items"), list):
                return payload["items"]
    except Exception as e:
        print(f"[STAGING_QUEUE] Skip: {type(e).__name__}")
    return []


def fetch_fresh_details_map(poster, api_key: str, min_remaining_sec: int) -> dict[str, dict]:
    try:
        r = server_request_with_retry(
            poster, "GET", API_ENDPOINT, api_key,
            params={"action": "fresh_details", "min_remaining": str(max(0, min_remaining_sec))}, timeout=15,
        )
        if r is not None and r.status_code == 200:
            payload = r.json()
            if payload.get("ok") and isinstance(payload.get("fresh"), dict):
                return payload["fresh"]
    except Exception as e:
        print(f"[FRESH_DETAILS] Skip: {type(e).__name__}")
    return {}


# =============================================================================
# STARZ DEDUP INDEX — استبعاد الأعمال الموجودة مسبقاً في starz للمصادر الإضافية
# =============================================================================

def fetch_starz_index(
    poster,
    api_key: str,
    fresh_details_map: dict[str, dict],
    live_starz_items: list[dict],
) -> tuple[set[str], set[str]]:
    """يبني فهرساً محلياً سريعاً (slugs + compact keys) لكل أعمال starz المكيشة والحالية"""
    slugs: set[str] = set()
    compact_keys: set[str] = set()

    def _add(slug: str, title: str = "") -> None:
        s = (slug or "").strip().lower()
        if s:
            slugs.add(s)
            ck = compact_work_key(s)
            if len(ck) >= 3:
                compact_keys.add(ck)
        if title:
            tk_val = compact_work_key(title)
            if len(tk_val) >= 3:
                compact_keys.add(tk_val)

    for k in fresh_details_map.keys():
        if k.startswith(f"{PRIMARY_SOURCE_ID}|"):
            _add(k.split("|", 1)[1])

    for it in live_starz_items:
        _add(str(it.get("id") or ""), str(it.get("title") or ""))

    try:
        r = server_request_with_retry(
            poster,
            "GET",
            CACHE_SYNC_ENDPOINT,
            api_key,
            params={"action": "manifest", "source": PRIMARY_SOURCE_ID},
            timeout=25,
            max_attempts=3,
        )
        if r is not None and r.status_code == 200:
            payload = r.json()
            works = payload.get("works") if isinstance(payload.get("works"), dict) else {}
            for w_slug, w_meta in works.items():
                w_title = str(w_meta.get("title") or "") if isinstance(w_meta, dict) else ""
                _add(str(w_slug), w_title)
    except Exception as e:
        print(f"[STARZ_INDEX] Manifest skip: {type(e).__name__}")

    print(f"[STARZ_INDEX] Loaded {len(slugs):,} slugs / {len(compact_keys):,} normalized keys for '{PRIMARY_SOURCE_ID}'")
    return slugs, compact_keys


def filter_out_starz_works(
    poster,
    api_key: str,
    items: list[dict],
    starz_slugs: set[str],
    starz_keys: set[str],
    use_server_batch_match: bool = True,
) -> tuple[list[dict], int]:
    """
    يُبقي فقط الأعمال غير الموجودة في starz (فحص محلي بالـ slug/الاسم ثم مطابقة ذكية عبر batch_match على السيرفر).
    """
    if not items:
        return [], 0

    survivors: list[dict] = []
    skipped = 0

    for it in items:
        slug = str(it.get("id") or "").strip().lower()
        title = str(it.get("title") or "").strip()
        if not slug:
            continue
        ck_s = compact_work_key(slug)
        ck_t = compact_work_key(title)
        if slug in starz_slugs or (ck_s and ck_s in starz_keys) or (ck_t and ck_t in starz_keys):
            skipped += 1
            continue
        survivors.append(it)

    if not survivors or not use_server_batch_match:
        return survivors, skipped

    # مطابقة إضافية عبر catalog_index في sources.php لاكتشاف الأعمال التي اختلف الـ slug فيها عن starz
    try:
        query_items = [
            {"title": str(it.get("title") or ""), "slug": str(it.get("id") or "")}
            for it in survivors[:250]
        ]
        r = server_request_with_retry(
            poster,
            "POST",
            f"{API_ENDPOINT}?action=batch_match",
            api_key,
            json_body={"lang": "ar", "items": query_items},
            timeout=20,
            max_attempts=2,
        )
        if r is not None and r.status_code == 200:
            payload = r.json()
            if payload.get("ok") and isinstance(payload.get("matched"), list):
                starz_matched_queries: set[str] = set()
                for m in payload["matched"]:
                    match_obj = m.get("match") if isinstance(m, dict) else None
                    if isinstance(match_obj, dict) and str(match_obj.get("source_id") or "").lower() == PRIMARY_SOURCE_ID:
                        q_str = str(m.get("query") or "").strip()
                        if q_str:
                            starz_matched_queries.add(q_str.lower())
                            ck_q = compact_work_key(q_str)
                            if ck_q:
                                starz_keys.add(ck_q)
                if starz_matched_queries:
                    final_items: list[dict] = []
                    for it in survivors:
                        t_low = str(it.get("title") or "").strip().lower()
                        s_low = str(it.get("id") or "").strip().lower()
                        if (t_low and t_low in starz_matched_queries) or (s_low and s_low in starz_matched_queries):
                            skipped += 1
                            continue
                        final_items.append(it)
                    return final_items, skipped
    except Exception as e:
        print(f"[STARZ_BATCH_MATCH] Skip: {type(e).__name__}")

    return survivors, skipped


def should_skip_fresh_detail(
    fresh_map: dict[str, dict],
    source_id: str,
    manga_id: str,
    incoming_latest_ch: str = "",
) -> bool:
    info = fresh_map.get(f"{source_id}|{manga_id}")
    if not isinstance(info, dict):
        return False
    in_num = parse_ch_float(incoming_latest_ch)
    cached_num = parse_ch_float(str(info.get("latest_chapter") or ""))
    if in_num >= 0.0 and cached_num >= 0.0 and in_num > cached_num + 0.001:
        return False
    return True


def build_merged_feed(
    results_by_source: dict[str, list[dict]],
    primary_id: str,
    src_map: dict[str, dict],
) -> tuple[list[dict], str]:
    primary_lang = (src_map.get(primary_id) or {}).get("lang", "ar")
    effective_primary = primary_id

    if not results_by_source.get(effective_primary):
        for s in CF_SOURCES:
            sid = s["id"]
            if s.get("lang") == primary_lang and results_by_source.get(sid):
                effective_primary = sid
                print(f"[MERGED] Primary '{primary_id}' unavailable; using fallback '{effective_primary}'")
                break

    primary_items = results_by_source.get(effective_primary, [])
    if not primary_items:
        return [], effective_primary

    by_key: dict[str, dict] = {}
    for it in primary_items:
        k = it.get("title_key") or normalize_title_key(it["title"])
        if not k:
            continue
        item_copy = dict(it)
        item_copy["is_primary"] = (effective_primary == primary_id)
        item_copy["support_sources"] = []
        item_copy["latest_chapters"] = list(it.get("latest_chapters") or [])
        by_key[k] = item_copy

    for sid, items in results_by_source.items():
        if sid == effective_primary:
            continue
        if (src_map.get(sid) or {}).get("lang", "ar") != primary_lang:
            continue
        for sup in items:
            k = sup.get("title_key") or normalize_title_key(sup["title"])
            if not k or k not in by_key:
                continue

            base_it = by_key[k]
            sup_ch = sup.get("latest_chapter", "")
            base_it["support_sources"].append({
                "source_id": sid,
                "id": sup["id"],
                "manga_id": sup["id"],
                "chapter": sup_ch,
                "latest_chapter": sup_ch,
                "updated_at_ms": sup.get("updated_at_ms", 0),
            })

            # ترقية الغلاف داخل merged_feed إذا كان غلاف المصدر الداعم أعلى دقة من غلاف المصدر الأساسي
            if sup.get("cover") and cover_quality_score(sup.get("cover")) > cover_quality_score(base_it.get("cover")):
                base_it["cover"] = sup["cover"]
                base_it["cover_source_id"] = sid

            base_ch_num = parse_ch_float(base_it.get("latest_chapter"))
            existing_ch_nums = {
                parse_ch_float(c.get("chapter"))
                for c in base_it.get("latest_chapters", [])
                if parse_ch_float(c.get("chapter")) >= 0
            }

            added_newer = False
            for sc in sup.get("latest_chapters", []):
                sc_num = parse_ch_float(sc.get("chapter"))
                if sc_num > base_ch_num and sc_num not in existing_ch_nums:
                    base_it["latest_chapters"].insert(0, sc)
                    existing_ch_nums.add(sc_num)
                    base_it["latest_chapter"] = sc.get("chapter") or base_it["latest_chapter"]
                    added_newer = True

            base_it["latest_chapters"] = base_it["latest_chapters"][:5]
            sup_ts = int(sup.get("updated_at_ms") or 0)
            if added_newer and sup_ts > int(base_it.get("updated_at_ms") or 0):
                base_it["updated_at_ms"] = sup_ts

    merged = list(by_key.values())
    merged.sort(key=lambda x: int(x.get("updated_at_ms") or 0), reverse=True)
    return merged[:40], effective_primary


def post_ingest_batches(
    poster,
    ingest_url: str,
    api_key: str,
    entries: list[dict],
    batch_size: int = INGEST_BATCH_SIZE,
    tag: str = "INGEST",
) -> None:
    total_batches = (len(entries) + batch_size - 1) // batch_size

    for idx in range(0, len(entries), batch_size):
        batch = entries[idx : idx + batch_size]
        batch_num = (idx // batch_size) + 1
        try:
            resp = server_request_with_retry(
                poster,
                "POST",
                ingest_url,
                api_key,
                json_body={"entries": batch},
                timeout=35,
                max_attempts=4,
            )
            if resp is not None:
                print(f"[{tag} {batch_num}/{total_batches}] HTTP {resp.status_code}: {resp.text[:300]}")
        except Exception as e:
            print(f"[{tag} {batch_num}/{total_batches}] ERR: {type(e).__name__}")
        if batch_num < total_batches:
            time.sleep(2.0)


def run_server_localize_covers(poster, api_key: str, limit: int = LOCALIZE_COVERS_LIMIT) -> int:
    """ضغط الأغلفة الخارجية الجديدة محلياً بصيغة WebP وتشغيل محرك الإنقاذ التلقائي (v7) لأغلفة 403 والفارغة."""
    if limit <= 0:
        return 0
    try:
        r = server_request_with_retry(
            poster,
            "GET",
            API_ENDPOINT,
            api_key,
            params={"action": "localize_covers", "limit": str(max(1, limit))},
            timeout=55,
            max_attempts=2,
        )
        if r is not None and r.status_code == 200:
            j = r.json() or {}
            print(
                f"[LOCALIZE_COVERS] localized={j.get('localized', 0)} | "
                f"fallback_fixed={j.get('fallback_fixed', 0)} | failed={j.get('failed', 0)} | "
                f"rem_ext={j.get('remaining_external', 0)} | total_webp={j.get('total_local_webp', 0)}"
            )
            return int(j.get("localized") or 0)
        print(f"[LOCALIZE_COVERS] HTTP {r.status_code if r is not None else 0}")
    except Exception as e:
        print(f"[LOCALIZE_COVERS] ERR: {type(e).__name__}")
    return 0


# =============================================================================
# DEDICATED HD COVER SYNC ENGINE (مفصول عن سحب الفصول — حسب cover_priority والـ WxH الحقيقي)
# =============================================================================

def get_image_dimensions_from_bytes(data: bytes) -> tuple[int, int, str]:
    """قراءة الأبعاد الحقيقية بالبكسل (Width, Height) لـ PNG / JPEG / WebP / GIF بدون مكتبات خارجية."""
    if not data or len(data) < 16:
        return 0, 0, "unknown"
    if data[:8] == b"\x89PNG\r\n\x1a\n" and len(data) >= 24:
        w, h = struct.unpack(">II", data[16:24])
        return w, h, "PNG"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        w, h = struct.unpack("<HH", data[6:10])
        return w, h, "GIF"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP" and len(data) >= 30:
        chunk = data[12:16]
        if chunk == b"VP8X" and len(data) >= 30:
            w = 1 + int.from_bytes(data[24:27], "little")
            h = 1 + int.from_bytes(data[27:30], "little")
            return w, h, "WEBP"
        if chunk == b"VP8 " and len(data) >= 30 and data[23:26] == b"\x9d\x01\x2a":
            w = struct.unpack("<H", data[26:28])[0] & 0x3FFF
            h = struct.unpack("<H", data[28:30])[0] & 0x3FFF
            return w, h, "WEBP"
        if chunk == b"VP8L" and len(data) >= 25 and data[20] == 0x2F:
            b0, b1, b2, b3 = data[21:25]
            w = 1 + (((b1 & 0x3F) << 8) | b0)
            h = 1 + (((b3 & 0x0F) << 10) | (b2 << 2) | ((b1 & 0xC0) >> 6))
            return w, h, "WEBP"
        return 0, 0, "WEBP"
    if data[:2] == b"\xff\xd8":
        idx, size = 2, len(data)
        while idx < size - 1:
            if data[idx] != 0xFF:
                idx += 1
                continue
            while idx < size and data[idx] == 0xFF:
                idx += 1
            if idx >= size:
                break
            marker = data[idx]
            idx += 1
            if marker in (0xD8, 0xD9, 0x01) or (0xD0 <= marker <= 0xD7):
                continue
            if idx + 2 > size:
                break
            seg_len = struct.unpack(">H", data[idx:idx + 2])[0]
            if seg_len < 2 or idx + seg_len > size:
                break
            if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                if idx + 7 <= size:
                    h, w = struct.unpack(">HH", data[idx + 3:idx + 7])
                    return w, h, "JPEG"
            idx += seg_len
    return 0, 0, "unknown"


def _encode_cover_payload_b64(raw_bytes: bytes, max_upload_bytes: int = 1_200_000) -> str:
    """ضغط الصورة محلياً إلى WebP (600px) إذا توفرت Pillow، أو إرسالها مباشرة إذا كانت <= 1.2MB ليضغطها السيرفر."""
    if not raw_bytes or len(raw_bytes) < 256:
        return ""
    try:
        from PIL import Image as _PILImage  # optional
        with _PILImage.open(io.BytesIO(raw_bytes)) as im:
            if im.mode not in ("RGB", "RGBA"):
                im = im.convert("RGB")
            w, h = im.size
            if w > 600:
                nh = max(1, int(round(h * (600.0 / w))))
                im = im.resize((600, nh), _PILImage.Resampling.LANCZOS)
            buf = io.BytesIO()
            im.save(buf, format="WEBP", quality=82, method=4)
            webp_bytes = buf.getvalue()
            if 256 <= len(webp_bytes) <= max_upload_bytes:
                return base64.b64encode(webp_bytes).decode("ascii")
    except Exception:
        pass
    if len(raw_bytes) <= max_upload_bytes:
        return base64.b64encode(raw_bytes).decode("ascii")
    return ""


def verify_cover_url_dimensions(sess, url: str, referer: str = "") -> tuple[str, int, int, str]:
    """فحص فعلي لرابط الغلاف (مع تجربة الأصل بدون أبعاد WP) وإرجاع (الرابط، العرض، الارتفاع، image_b64)."""
    u = normalize_safe_cover_url(url)
    if not u or not is_valid_img_url(u):
        return "", 0, 0, ""

    candidates = []
    if _WP_THUMB_RE.search(u):
        stripped = _WP_THUMB_RE.sub(r"\3", u, count=1)
        if stripped and stripped != u:
            candidates.append(stripped)
    candidates.append(u)

    hdrs = {
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
    }
    if referer:
        hdrs["Referer"] = referer

    for cand in candidates:
        try:
            r = sess.get(cand, headers=hdrs, timeout=10.0, allow_redirects=True)
            ct = (r.headers.get("content-type") or "").lower()
            if r.status_code != 200 or "text/html" in ct or "application/json" in ct:
                continue
            raw = r.content or b""
            if len(raw) < 256 or len(raw) > 10_000_000:
                continue
            w, h, _ = get_image_dimensions_from_bytes(raw)
            if w > 0 and h > 0:
                b64 = _encode_cover_payload_b64(raw)
                return cand, w, h, b64
        except Exception:
            continue
    return "", 0, 0, ""


def _cover_work_matches(target_keys: set[str], cand_title: str, cand_slug: str) -> bool:
    c_keys = {compact_work_key(cand_title), compact_work_key(cand_slug)}
    c_keys.discard("")
    if not c_keys or not target_keys:
        return False
    if target_keys & c_keys:
        return True
    for tk in target_keys:
        if len(tk) < 5:
            continue
        for ck in c_keys:
            if len(ck) < 5:
                continue
            if tk in ck or ck in tk:
                ratio = min(len(tk), len(ck)) / max(1, max(len(tk), len(ck)))
                if ratio >= 0.78:
                    return True
    return False


def _build_cover_search_queries(title: str, slug: str) -> list[str]:
    queries: list[str] = []
    clean_slug = re.sub(r"-[0-9a-f]{6,10}$", "", (slug or "").strip(), flags=re.I)
    slug_words = re.sub(r"[-_]+", " ", unquote(clean_slug)).strip()
    slug_words = re.sub(r"\s+", " ", slug_words)
    if slug_words and len(slug_words) >= 3:
        queries.append(" ".join(slug_words.split()[:6]))
    t_clean = re.sub(r"\s+", " ", (title or "").strip())
    if t_clean and len(t_clean) >= 3:
        q_t = " ".join(t_clean.split()[:6])
        if q_t.lower() not in {x.lower() for x in queries}:
            queries.append(q_t)
    return queries


def sync_pending_covers(poster, api_key: str, batch_limit: int = COVER_SYNC_BATCH_LIMIT) -> None:
    """
    فقرة مستقلة تماماً لسحب وتحديث الأغلفة فقط حسب الترتيب الصارم cover_priority من السيرفر.
    تستبدل الغلاف القديم بالجديد فور التحقق من أبعاده الحقيقية بالبكسل، ولا تمسح أي غلاف قديم إن لم تجد بديلاً.
    """
    if batch_limit <= 0:
        return

    try:
        r = server_request_with_retry(
            poster,
            "GET",
            API_ENDPOINT,
            api_key,
            params={"action": "covers_pending", "limit": str(batch_limit)},
            timeout=30,
            max_attempts=3,
        )
        if r is None or r.status_code != 200:
            print(f"[COVER_SYNC] covers_pending HTTP {r.status_code if r is not None else 0}")
            return
        payload = r.json() or {}
    except Exception as e:
        print(f"[COVER_SYNC] covers_pending ERR: {type(e).__name__}")
        return

    items = payload.get("items") or []
    cover_priority = [str(s).strip().lower() for s in (payload.get("cover_priority") or []) if str(s).strip()]
    headers_map = payload.get("image_headers") if isinstance(payload.get("image_headers"), dict) else {}
    total_pending = int(payload.get("total_pending") or 0)

    if not items or not cover_priority:
        print(f"[COVER_SYNC] No pending covers (ready={payload.get('total_ready', 0)}, pending={total_pending})")
        return

    print(f"[COVER_SYNC] Processing {len(items)}/{total_pending} pending covers using priority: {', '.join(cover_priority[:6])}...")
    prio_rank = {sid: idx for idx, sid in enumerate(cover_priority)}
    top_search_sources = cover_priority[:8]
    img_sess = requests.Session(impersonate="chrome")
    upsert_entries: list[dict] = []

    for it in items:
        wk = str(it.get("work_key") or "").strip()
        title = str(it.get("title") or "").strip()
        slug = str(it.get("slug") or "").strip()
        cur_cov = str(it.get("current_cover") or "").strip()
        cur_sid = str(it.get("current_cover_source") or "").strip().lower()
        known_matches = it.get("known_matches") if isinstance(it.get("known_matches"), list) else []
        if not wk:
            continue

        target_keys = {compact_work_key(title), compact_work_key(slug), wk}
        target_keys.discard("")

        known_by_src = {
            str(km.get("source_id") or "").strip().lower(): km
            for km in known_matches
            if isinstance(km, dict) and km.get("source_id") and km.get("cover")
        }

        best_found: dict | None = None

        # أ) فحص المطابقات المعروفة مسبقاً في catalog_index بالترتيب الصارم لـ cover_priority
        for sid in cover_priority:
            km = known_by_src.get(sid)
            if not km:
                continue
            ref = str((headers_map.get(sid) or {}).get("Referer") or "")
            ver_url, w, h, img_b64 = verify_cover_url_dimensions(img_sess, str(km.get("cover") or ""), ref)
            if not ver_url or w <= 0:
                continue
            rank = prio_rank.get(sid, 999)
            cand_obj = {"cover_url": ver_url, "cover_source_id": sid, "width": w, "height": h, "rank": rank, "image_b64": img_b64}
            if best_found is None or (w >= COVER_MIN_HD_WIDTH and best_found["width"] < COVER_MIN_HD_WIDTH) or (
                (w >= COVER_MIN_HD_WIDTH) == (best_found["width"] >= COVER_MIN_HD_WIDTH) and rank < best_found["rank"]
            ):
                best_found = cand_obj
            if w >= COVER_MIN_HD_WIDTH and rank <= 5:
                break

        # ب) إذا لم نصل بعد لغلاف HD ضمن أعلى المصادر، نبحث حياً بالتسلسل في أعلى المصادر غير الموجودة في known_by_src
        if best_found is None or best_found["width"] < COVER_MIN_HD_WIDTH or best_found["rank"] > 5:
            queries = _build_cover_search_queries(title, slug)
            q_main = queries[0] if queries else ""
            searched_here = 0
            if q_main:
                for sid in top_search_sources:
                    if sid in known_by_src:
                        continue
                    if best_found is not None and best_found["width"] >= COVER_MIN_HD_WIDTH and prio_rank.get(sid, 999) >= best_found["rank"]:
                        break
                    if searched_here >= 4:
                        break
                    searched_here += 1
                    try:
                        sr = server_request_with_retry(
                            poster,
                            "GET",
                            API_ENDPOINT,
                            api_key,
                            params={"action": "search", "source": sid, "q": q_main, "page": "1"},
                            timeout=14,
                            max_attempts=1,
                        )
                        if sr is None or sr.status_code != 200:
                            continue
                        s_items = (sr.json() or {}).get("items") or []
                        for s_it in s_items:
                            if not isinstance(s_it, dict) or not s_it.get("cover"):
                                continue
                            if not _cover_work_matches(target_keys, str(s_it.get("title") or ""), str(s_it.get("id") or "")):
                                continue
                            ref = str((headers_map.get(sid) or {}).get("Referer") or "")
                            ver_url, w, h, img_b64 = verify_cover_url_dimensions(img_sess, str(s_it.get("cover") or ""), ref)
                            if ver_url and w >= COVER_MIN_HD_WIDTH:
                                rank = prio_rank.get(sid, 999)
                                if best_found is None or best_found["width"] < COVER_MIN_HD_WIDTH or rank < best_found["rank"]:
                                    best_found = {"cover_url": ver_url, "cover_source_id": sid, "width": w, "height": h, "rank": rank, "image_b64": img_b64}
                                break
                        if best_found is not None and best_found["width"] >= COVER_MIN_HD_WIDTH and best_found["rank"] <= 5:
                            break
                    except Exception:
                        continue

        if best_found is not None and best_found["cover_url"]:
            entry_obj = {
                "work_key": wk,
                "title": title,
                "slug": slug,
                "cover_url": best_found["cover_url"],
                "cover_source_id": best_found["cover_source_id"],
                "width": best_found["width"],
                "height": best_found["height"],
                "keep_existing": False,
            }
            if best_found.get("image_b64"):
                entry_obj["image_b64"] = best_found["image_b64"]
            upsert_entries.append(entry_obj)
        elif cur_cov:
            # نبقي الغلاف القديم فقط إذا كان موجوداً فعلاً، أما الفارغ فنتركه لـ localize_covers ليعالجه بمحرك الإنقاذ
            upsert_entries.append({
                "work_key": wk,
                "title": title,
                "slug": slug,
                "cover_url": cur_cov,
                "cover_source_id": cur_sid,
                "keep_existing": True,
            })

    try:
        img_sess.close()
    except Exception:
        pass

    if upsert_entries:
        chunk_size = 8
        for idx_c in range(0, len(upsert_entries), chunk_size):
            chunk = upsert_entries[idx_c : idx_c + chunk_size]
            try:
                up = server_request_with_retry(
                    poster,
                    "POST",
                    f"{API_ENDPOINT}?action=upsert_covers",
                    api_key,
                    json_body={"entries": chunk},
                    timeout=45,
                    max_attempts=3,
                )
                if up is not None and up.status_code == 200:
                    j = up.json() or {}
                    print(
                        f"[COVER_SYNC] replaced={j.get('replaced', 0)} | webp_saved={j.get('localized_webp', 0)} | "
                        f"kept={j.get('kept_existing', 0)} | local_total={j.get('local_webp_count', 0)} "
                        f"({j.get('local_webp_mb', 0)}MB) | pending={j.get('remaining_pending', 0)}"
                    )
                else:
                    print(f"[COVER_SYNC] upsert_covers HTTP {up.status_code if up is not None else 0}")
            except Exception as e:
                print(f"[COVER_SYNC] upsert_covers ERR: {type(e).__name__}")


def sync_pending_translations(poster, api_key: str, batch_limit: int = TRANSLATE_SYNC_BATCH_LIMIT) -> None:
    """ترجمة دفعة من قصص الأعمال الإنجليزية المكيشة التي لا تملك description_ar وحفظها دائماً على السيرفر."""
    if not TRANSLATE_DESCRIPTIONS_AR or batch_limit <= 0:
        return

    try:
        r = server_request_with_retry(
            poster,
            "GET",
            API_ENDPOINT,
            api_key,
            params={"action": "translations_pending", "lang": "en", "limit": str(batch_limit)},
            timeout=25,
            max_attempts=2,
        )
        if r is None or r.status_code != 200:
            print(f"[TRANS_SYNC] translations_pending HTTP {r.status_code if r is not None else 0}")
            return
        payload = r.json() or {}
    except Exception as e:
        print(f"[TRANS_SYNC] translations_pending ERR: {type(e).__name__}")
        return

    items = payload.get("items") or []
    if not items:
        print(f"[TRANS_SYNC] All cached EN descriptions translated (total={payload.get('total_translated', 0)})")
        return

    tr_sess = requests.Session(impersonate="chrome")
    out_entries: list[dict] = []
    for it in items:
        desc_en = str(it.get("description_en") or "").strip()
        if not desc_en:
            continue
        desc_ar = translate_text_to_arabic(tr_sess, desc_en, timeout_sec=5.0)
        if desc_ar:
            out_entries.append({
                "work_key": str(it.get("work_key") or ""),
                "cache_key": str(it.get("cache_key") or ""),
                "source_id": str(it.get("source_id") or ""),
                "manga_id": str(it.get("manga_id") or ""),
                "title": str(it.get("title") or ""),
                "description_en": desc_en,
                "description_ar": desc_ar,
            })
        time.sleep(0.15)
    try:
        tr_sess.close()
    except Exception:
        pass

    if out_entries:
        try:
            up = server_request_with_retry(
                poster,
                "POST",
                f"{API_ENDPOINT}?action=upsert_translations",
                api_key,
                json_body={"entries": out_entries},
                timeout=30,
                max_attempts=3,
            )
            if up is not None and up.status_code == 200:
                j = up.json() or {}
                print(
                    f"[TRANS_SYNC] saved={j.get('saved', 0)}/{len(items)} | "
                    f"cache_patched={j.get('cache_patched', 0)} | total_translated={j.get('total_translated', 0)}"
                )
            else:
                print(f"[TRANS_SYNC] upsert_translations HTTP {up.status_code if up is not None else 0}")
        except Exception as e:
            print(f"[TRANS_SYNC] upsert_translations ERR: {type(e).__name__}")


def warm_home_feeds(poster, api_key: str, force_refresh: bool = True) -> None:
    for lang in ("ar", "en"):
        try:
            params = {"action": "home_feed", "lang": lang}
            if force_refresh:
                params["refresh"] = "1"
            r = server_request_with_retry(poster, "GET", API_ENDPOINT, api_key, params=params, timeout=30, max_attempts=4)
            extra = ""
            if r is not None and r.status_code == 200:
                try:
                    j = r.json()
                    extra = f" ready={j.get('count')} staged={j.get('staged_pending_count')}"
                except Exception:
                    pass
            code = r.status_code if r is not None else 0
            print(f"[WARM_HOME] lang={lang} HTTP {code}{extra}")
        except Exception as e:
            print(f"[WARM_HOME] lang={lang} ERR: {type(e).__name__}")


def main():
    if not API_KEY:
        raise RuntimeError("Missing MANGAFLOW_API_KEY env var")

    poster = requests.Session(impersonate="chrome")
    ingest_url = f"{API_ENDPOINT}?action=ingest"

    # 0. مزامنة المصادر المفعّلة وروابطها المعدّلة ديناميكياً من السيرفر + خريطة التفاصيل السارية
    sync_live_source_urls(poster, API_KEY)
    src_map = {s["id"]: s for s in CF_SOURCES}
    ar_sources = [s for s in CF_SOURCES if s.get("lang") == "ar"]

    fresh_details_map = fetch_fresh_details_map(poster, API_KEY, FRESH_MIN_REMAINING_SEC)
    print(f"[FRESH_DETAILS] Loaded {len(fresh_details_map)} fresh cached manga details from server")

    results_by_source: dict[str, list[dict]] = {}
    latency_by_source: dict[str, int] = {}

    # 1. سحب الرئيسية لكل المصادر المفعّلة بالتوازي
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(fetch_source_worker, src) for src in CF_SOURCES]
        for fut in as_completed(futures):
            sid, items, ms = fut.result()
            results_by_source[sid] = items
            latency_by_source[sid] = ms
            dated = sum(1 for it in items if (it.get("updated_at_ms") or 0) >= MIN_VALID_TS_MS)
            print(f"[SYNC] {sid}: {len(items)} items ({dated} dated) in {ms}ms")

    # 1.2. بناء فهرس starz وتصفية المصادر الإضافية للإبقاء فقط على الأعمال غير الموجودة في starz
    starz_slugs, starz_keys = fetch_starz_index(
        poster, API_KEY, fresh_details_map, results_by_source.get(PRIMARY_SOURCE_ID, [])
    )
    filtered_results_by_source: dict[str, list[dict]] = {}
    for sid, items in results_by_source.items():
        if sid in STARZ_DEDUP_SOURCES and items:
            kept, skipped_starz = filter_out_starz_works(
                poster, API_KEY, items, starz_slugs, starz_keys, use_server_batch_match=True
            )
            filtered_results_by_source[sid] = kept
            print(f"[STARZ_FILTER] {sid}: kept={len(kept)} exclusive/missing | skipped_in_starz={skipped_starz}")
        else:
            filtered_results_by_source[sid] = items

    # 1.5. الرفع المبكر للرئيسية (يسجّل أي فصول جديدة في بوابة الانتظار is_ready=0 بوقتها الطبيعي)
    early_entries: list[dict] = []
    for sid, items in filtered_results_by_source.items():
        if not items or sid not in src_map:
            continue
        early_entries.append({
            "source_id": sid,
            "action": "feed",
            "params": {"type": "latest", "page": "1"},
            "ttl_sec": 3600,
            "data": {
                "ok": True,
                "latency_ms": latency_by_source.get(sid, 0),
                "items": items,
                "synced_by": "github_actions_cf_worker",
            },
        })

    merged_items, effective_primary = build_merged_feed(results_by_source, PRIMARY_SOURCE_ID, src_map)
    if merged_items:
        early_entries.append({
            "source_id": PRIMARY_SOURCE_ID,
            "action": "feed",
            "params": {"type": "merged_latest", "page": "1"},
            "ttl_sec": 1800,
            "data": {
                "ok": True,
                "primary_source": effective_primary,
                "items": merged_items,
                "synced_by": "github_actions_cf_worker_merged",
            },
        })

    # لو حظر Cloudflare المصادر الأساسية المفعّلة على IP الخاص بـ GitHub،
    # نجعل سيرفر Hostinger يسحب أحدث تحديثاتها مباشرةً حتى لا ينقطع المصدر الأساسي
    for pri_sid in ("starz", "azorafly", "linkmanga_en"):
        if pri_sid in src_map and not results_by_source.get(pri_sid):
            try:
                r_pri = server_request_with_retry(
                    poster, "GET", API_ENDPOINT, API_KEY,
                    params={"action": "feed", "source": pri_sid, "type": "latest", "page": "1", "refresh": "1"},
                    timeout=20, max_attempts=2,
                )
                if r_pri is not None and r_pri.status_code == 200:
                    j_pri = r_pri.json()
                    cnt_pri = len(j_pri.get("items") or [])
                    print(f"[SERVER_FEED_FALLBACK] {pri_sid}: ok={j_pri.get('ok')} items={cnt_pri}")
            except Exception as e:
                print(f"[SERVER_FEED_FALLBACK] {pri_sid} ERR: {type(e).__name__}")

    if early_entries:
        post_ingest_batches(poster, ingest_url, API_KEY, early_entries, batch_size=INGEST_BATCH_SIZE, tag="EARLY_INGEST")
        warm_home_feeds(poster, API_KEY, force_refresh=True)

    # 2. تجهيز طوابير التسخين: الأولوية القصوى لعناصر بوابة الجاهزية (staging_queue)
    bg_entries: list[dict] = []
    detail_jobs: list[tuple[dict, dict]] = []
    detail_count_by_src: dict[str, int] = defaultdict(int)
    seen_detail_keys: set[tuple[str, str]] = set()
    skipped_fresh_keys: set[tuple[str, str]] = set()
    prefetch_jobs: list[tuple[dict, dict, dict]] = []
    seen_page_keys: set[tuple[str, str, str]] = set()
    ar_priority_chapters_set: set[tuple[str, str]] = set()
    server_side_staging_items: list[dict] = []

    def is_duplicate_in_starz(sid: str, m_id: str, title: str = "") -> bool:
        if sid not in STARZ_DEDUP_SOURCES:
            return False
        s_low = (m_id or "").strip().lower()
        ck_s = compact_work_key(s_low)
        ck_t = compact_work_key(title)
        return (s_low in starz_slugs) or bool(ck_s and ck_s in starz_keys) or bool(ck_t and ck_t in starz_keys)

    def add_detail_job(s_obj: dict, m_obj: dict, force_bypass_fresh: bool = False) -> bool:
        sid = s_obj["id"]
        m_id = (m_obj.get("id") or "").strip().strip("/")
        if not m_id:
            return False
        if is_duplicate_in_starz(sid, m_id, str(m_obj.get("title") or "")):
            return False
        key = (sid, m_id)
        if key in seen_detail_keys:
            return False
        seen_detail_keys.add(key)

        in_ch = str(m_obj.get("latest_chapter") or "")
        if not force_bypass_fresh and should_skip_fresh_detail(fresh_details_map, sid, m_id, in_ch):
            skipped_fresh_keys.add(key)
            return False

        if not force_bypass_fresh and detail_count_by_src[sid] >= MAX_DETAIL_JOBS_PER_SOURCE:
            return False

        detail_count_by_src[sid] += 1
        detail_jobs.append((s_obj, m_obj))
        return True

    def add_page_job(s_obj: dict, m_obj: dict, c_obj: dict) -> None:
        m_id = (m_obj.get("id") or "").strip().strip("/")
        c_id = (c_obj.get("id") or "").strip().strip("/")
        if not m_id or not c_id:
            return
        if is_duplicate_in_starz(s_obj["id"], m_id, str(m_obj.get("title") or "")):
            return
        key = (s_obj["id"], m_id, c_id)
        if key in seen_page_keys:
            return
        seen_page_keys.add(key)
        prefetch_jobs.append((s_obj, m_obj, c_obj))

    # 2.1. سحب طابور بوابة الجاهزية الكامل (AR + EN) من cache_sync.php?action=staging_queue
    staging_items = fetch_staging_queue(poster, API_KEY, max(STAGING_QUEUE_LIMIT, WARM_QUEUE_LIMIT))
    staged_cf_details = 0
    staged_cf_pages = 0
    for st in staging_items:
        w_sid = str(st.get("source_id") or "").strip().lower()
        w_id = str(st.get("manga_id") or "").strip().strip("/")
        c_sid = str(st.get("chapter_source") or w_sid).strip().lower()
        c_id = str(st.get("chapter_id") or "").strip().strip("/")
        needs_d = bool(st.get("needs_detail"))
        needs_p = bool(st.get("needs_pages")) and bool(c_id)

        if not w_sid or not w_id:
            continue
        if is_duplicate_in_starz(w_sid, w_id, str(st.get("title") or "")):
            continue

        need_srv_d = False
        need_srv_p = False

        if needs_d:
            if w_sid in src_map and (results_by_source.get(w_sid) or w_sid not in ("starz", "linkmanga_en")):
                if add_detail_job(src_map[w_sid], {"id": w_id, "title": st.get("title") or w_id}, force_bypass_fresh=True):
                    staged_cf_details += 1
                    if src_map[w_sid].get("lang") == "ar":
                        ar_priority_chapters_set.add((w_sid, w_id))
            else:
                need_srv_d = True

        if needs_p:
            if c_sid in src_map and (results_by_source.get(c_sid) or c_sid not in ("starz", "linkmanga_en")):
                add_page_job(src_map[c_sid], {"id": w_id, "title": st.get("title") or w_id}, {"id": c_id})
                staged_cf_pages += 1
            else:
                need_srv_p = True

        if need_srv_d or need_srv_p:
            server_side_staging_items.append({
                "origin": str(st.get("origin") or "warm_queue"),
                "source_id": w_sid,
                "manga_id": w_id,
                "chapter_source": c_sid,
                "chapter_id": c_id,
                "needs_detail": need_srv_d,
                "needs_pages": need_srv_p,
            })

    server_side_staging_items.sort(key=lambda x: 0 if x["origin"] == "timeline_staging" else 1)
    capped_srv_items = server_side_staging_items[:MAX_SERVER_STAGING_ITEMS]

    if staging_items:
        print(
            f"[STAGING_QUEUE] Loaded {len(staging_items)} items -> "
            f"cf_details={staged_cf_details} | cf_pages={staged_cf_pages} | "
            f"server_api_items={len(capped_srv_items)}/{len(server_side_staging_items)}"
        )

    # 2.2. تسخين المصادر غير المحمية بـ CF بالتتابع الهادئ لتفادي 429 نهائياً
    if capped_srv_items:
        srv_ok = 0
        for it in capped_srv_items:
            label, d_ok, p_ok, hit_429 = warm_server_side_item(poster, it, API_KEY)
            if d_ok and p_ok:
                srv_ok += 1
            print(f"[STAGING_SERVER] ({it['origin']}) {label}: detail={d_ok} pages={p_ok}")
            if hit_429:
                print("[STAGING_SERVER] Stopping server-side loop early to protect rate limit for BG_INGEST")
                break
        print(f"[STAGING_SERVER] Completed {srv_ok}/{len(capped_srv_items)} API-engine items")

    # 2.3. إضافة أحدث أعمال الصفحة الرئيسية لكل مصدر (بعد تصفية الموجود في starz للمصادر الإضافية)
    for sid, items in filtered_results_by_source.items():
        if not items or sid not in src_map:
            continue
        s_obj = src_map[sid]
        is_ar = s_obj.get("lang") == "ar"

        d_limit = PREFETCH_DETAILS_AR if is_ar else PREFETCH_DETAILS_EN
        c_limit = PREFETCH_CHAPTERS_AR if is_ar else PREFETCH_CHAPTERS_EN

        for it in items[:d_limit]:
            add_detail_job(s_obj, it)

        for idx_it, it in enumerate(items[:c_limit]):
            m_id = str(it.get("id") or "").strip().strip("/")
            chs = it.get("latest_chapters") or []
            if chs and (idx_it < 3 or (sid, m_id) not in skipped_fresh_keys):
                add_page_job(s_obj, it, chs[0])
            if is_ar and m_id and (sid, m_id) not in skipped_fresh_keys:
                ar_priority_chapters_set.add((sid, m_id))

    # 3. توسّع تدريجي للكتالوج العربي (مع استبعاد أي عمل موجود في starz لمصدري lionzmanga و lekmanga)
    if AR_CATALOG_EXPAND_PER_SOURCE > 0 and ar_sources:
        rot_page = 2 + (int(time.time() // 1800) % 15)
        expanded_added = 0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            c_futures = [pool.submit(fetch_ar_catalog_page, s, rot_page) for s in ar_sources]
            for cf in as_completed(c_futures):
                c_sid, c_items = cf.result()
                if not c_items or c_sid not in src_map:
                    continue
                if c_sid in STARZ_DEDUP_SOURCES:
                    c_items, sk_cnt = filter_out_starz_works(
                        poster, API_KEY, c_items, starz_slugs, starz_keys, use_server_batch_match=True
                    )
                    if sk_cnt:
                        print(f"[AR_EXPAND_FILTER] {c_sid} p{rot_page}: kept={len(c_items)} | skipped_in_starz={sk_cnt}")
                if not c_items:
                    continue
                bg_entries.append({
                    "source_id": c_sid,
                    "action": "feed",
                    "params": {"type": "popular", "page": str(rot_page)},
                    "ttl_sec": 21600,
                    "data": {
                        "ok": True,
                        "items": c_items,
                        "synced_by": "github_actions_ar_catalog_expand",
                    },
                })
                added_here = 0
                for c_it in c_items:
                    if added_here >= AR_CATALOG_EXPAND_PER_SOURCE:
                        break
                    if add_detail_job(src_map[c_sid], c_it):
                        added_here += 1
                        expanded_added += 1
        print(f"[AR_EXPAND] Page {rot_page}: queued {expanded_added} additional popular AR works")

    detail_jobs = interleave_by_source(detail_jobs, lambda pair: pair[0]["id"])
    print(f"[PLAN] detail_jobs={len(detail_jobs)} | skipped_fresh={len(skipped_fresh_keys)} | initial_page_jobs={len(prefetch_jobs)}")

    hostinger_detail_fallbacks: list[tuple[str, str]] = []
    seen_h_det: set[tuple[str, str]] = set()
    hostinger_page_fallbacks: list[tuple[str, str, str]] = []
    seen_h_pg: set[tuple[str, str, str]] = set()

    # 4. سحب تفاصيل الأعمال وقوائم الفصول الكاملة (تُحفظ دائماً في sources_cache.sqlite)
    if detail_jobs:
        src_stats: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        details_ok = 0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            d_futures = {
                pool.submit(prefetch_detail_entry, s_obj, m_obj): (s_obj, m_obj)
                for s_obj, m_obj in detail_jobs
            }
            for df in as_completed(d_futures):
                s_orig, m_orig = d_futures[df]
                d_sid, d_entry, status_tag = df.result()
                src_stats[d_sid][status_tag] += 1
                if not d_entry:
                    if d_sid in HOSTINGER_FALLBACK_SOURCES and (status_tag.startswith("cf_") or status_tag == "cb_skipped"):
                        fb_mid = (m_orig.get("id") or "").strip().strip("/")
                        if fb_mid and (d_sid, fb_mid) not in seen_h_det:
                            seen_h_det.add((d_sid, fb_mid))
                            hostinger_detail_fallbacks.append((d_sid, fb_mid))
                    continue
                bg_entries.append(d_entry)
                details_ok += 1

                d_mid = d_entry["params"]["id"]
                if (d_sid, d_mid) in ar_priority_chapters_set and d_sid in src_map:
                    d_chs = (d_entry.get("data") or {}).get("chapters") or []
                    if d_chs:
                        stub_item = {"id": d_mid}
                        add_page_job(src_map[d_sid], stub_item, d_chs[0])
                        if len(d_chs) > 1:
                            add_page_job(src_map[d_sid], stub_item, d_chs[-1])

        print(f"[DETAILS] Cached {details_ok}/{len(detail_jobs)} full manga chapter lists")
        for s_key in sorted(src_stats.keys()):
            summary = ", ".join(f"{k}={v}" for k, v in sorted(src_stats[s_key].items()))
            print(f"[DETAILS_BY_SRC] {s_key}: {summary}")

    # 4.5. مسار احتياطي لسيرفر Hostinger عند حظر التفاصيل بـ cf_403 على GitHub
    if hostinger_detail_fallbacks:
        capped_det_fb = hostinger_detail_fallbacks[:MAX_HOSTINGER_DETAIL_FALLBACKS]
        print(
            f"[HOSTINGER_DETAIL_FALLBACK] Routing {len(capped_det_fb)}/{len(hostinger_detail_fallbacks)} "
            f"CF-blocked detail(s) to Hostinger (force_server=1)"
        )
        fb_det_ok = 0
        for fb_sid, fb_mid in capped_det_fb:
            ok_d, chs_d, hit_429 = fallback_detail_via_hostinger(poster, fb_sid, fb_mid, API_KEY)
            if ok_d:
                fb_det_ok += 1
                if chs_d and (fb_sid, fb_mid) in ar_priority_chapters_set:
                    top_cid = str(chs_d[0].get("id") or "").strip().strip("/")
                    if top_cid and (fb_sid, fb_mid, top_cid) not in seen_h_pg:
                        seen_h_pg.add((fb_sid, fb_mid, top_cid))
                        hostinger_page_fallbacks.append((fb_sid, fb_mid, top_cid))
            print(f"[HOSTINGER_DETAIL_FALLBACK] {fb_sid}/{fb_mid}: ok={ok_d} chapters={len(chs_d)}")
            if hit_429:
                print("[HOSTINGER_DETAIL_FALLBACK] Stopping early on HTTP 429 to protect BG_INGEST")
                break
        print(f"[HOSTINGER_DETAIL_FALLBACK] Recovered {fb_det_ok}/{len(capped_det_fb)} details via Hostinger")

    # 5. سحب روابط صور الفصول (تُحفظ دائماً في chapter_pages_cache.sqlite عبر ingest)
    if prefetch_jobs:
        prefetch_jobs = interleave_by_source(prefetch_jobs, lambda tri: tri[0]["id"])
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            p_futures = {
                pool.submit(prefetch_chapter_entry, s_obj, m_obj, c_obj): (s_obj, m_obj, c_obj)
                for s_obj, m_obj, c_obj in prefetch_jobs
            }
            prefetched = 0
            for pf in as_completed(p_futures):
                s_orig, m_orig, c_orig = p_futures[pf]
                p_entry, p_tag = pf.result()
                if p_entry:
                    bg_entries.append(p_entry)
                    prefetched += 1
                elif s_orig["id"] in HOSTINGER_FALLBACK_SOURCES and (p_tag.startswith("cf_") or p_tag == "cb_skipped"):
                    fb_sid = s_orig["id"]
                    fb_mid = str(m_orig.get("id") or "").strip().strip("/")
                    fb_cid = str(c_orig.get("id") or "").strip().strip("/")
                    if fb_mid and fb_cid and (fb_sid, fb_mid, fb_cid) not in seen_h_pg:
                        seen_h_pg.add((fb_sid, fb_mid, fb_cid))
                        hostinger_page_fallbacks.append((fb_sid, fb_mid, fb_cid))
            print(f"[PREFETCH] Cached {prefetched}/{len(prefetch_jobs)} chapter page lists")

    # 5.5. مسار احتياطي لسيرفر Hostinger عند حظر صور الفصول بـ cf_403 على GitHub
    if hostinger_page_fallbacks:
        capped_pg_fb = hostinger_page_fallbacks[:MAX_HOSTINGER_PAGE_FALLBACKS]
        print(
            f"[HOSTINGER_PAGE_FALLBACK] Routing {len(capped_pg_fb)}/{len(hostinger_page_fallbacks)} "
            f"CF-blocked chapter(s) to Hostinger (force_server=1)"
        )
        fb_pg_ok = 0
        for fb_sid, fb_mid, fb_cid in capped_pg_fb:
            ok_p, cnt_p, hit_429 = fallback_pages_via_hostinger(poster, fb_sid, fb_mid, fb_cid, API_KEY)
            if ok_p:
                fb_pg_ok += 1
            print(f"[HOSTINGER_PAGE_FALLBACK] {fb_sid}/{fb_cid}: ok={ok_p} pages={cnt_p}")
            if hit_429:
                print("[HOSTINGER_PAGE_FALLBACK] Stopping early on HTTP 429 to protect BG_INGEST")
                break
        print(f"[HOSTINGER_PAGE_FALLBACK] Recovered {fb_pg_ok}/{len(capped_pg_fb)} chapter page lists via Hostinger")

    # 6. رفع الكاش الدائم (يطلق تلقائياً الأعمال الجاهزة من بوابة الجاهزية بوقتها الطبيعي)
    if bg_entries:
        post_ingest_batches(poster, ingest_url, API_KEY, bg_entries, batch_size=INGEST_BATCH_SIZE, tag="BG_INGEST")

    # 6.5. فقرة مستقلة لسحب وتحديث الأغلفة حسب cover_priority والتحقق بالبكسل (استبدال بدون مسح القديم)
    sync_pending_covers(poster, API_KEY, batch_limit=COVER_SYNC_BATCH_LIMIT)

    # 6.55. ضغط الأغلفة الخارجية الجديدة أو الفارغة أو المحجوبة (403) إلى WebP محلي عبر محرك الإنقاذ (v7)
    loc_fixed = run_server_localize_covers(poster, API_KEY, limit=LOCALIZE_COVERS_LIMIT)

    # 6.6. ترجمة قصص الأعمال الإنجليزية تلقائياً إلى العربية (description_ar) وحفظها دائماً على السيرفر
    sync_pending_translations(poster, API_KEY, batch_limit=TRANSLATE_SYNC_BATCH_LIMIT)

    # 7. تسخين الكاش النهائي لـ home_feed بعد إطلاق الأعمال الجاهزة وضغط الأغلفة
    warm_home_feeds(poster, API_KEY, force_refresh=(loc_fixed > 0))


if __name__ == "__main__":
    main()
