import hashlib
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import unquote, urljoin
from bs4 import BeautifulSoup
from curl_cffi import requests

API_ENDPOINT = os.environ.get("MANGAFLOW_INGEST_URL", "https://manga-flow.com/api/v1/sources.php")
API_KEY = os.environ.get("MANGAFLOW_API_KEY", "")
PRIMARY_SOURCE_ID = os.environ.get("PRIMARY_SOURCE_ID", "lekmanga").strip()
SOURCE_TIMEOUT_SEC = float(os.environ.get("SOURCE_TIMEOUT_SEC", "8.0"))
CHAPTER_TIMEOUT_SEC = float(os.environ.get("CHAPTER_TIMEOUT_SEC", "7.0"))
DETAIL_TIMEOUT_SEC = float(os.environ.get("DETAIL_TIMEOUT_SEC", "9.0"))
MAX_WORKERS = int(os.environ.get("SYNC_MAX_WORKERS", "6"))
PREFETCH_CHAPTERS_PER_SOURCE = int(os.environ.get("PREFETCH_CHAPTERS_PER_SOURCE", "8"))
PREFETCH_DETAILS_PER_SOURCE = int(os.environ.get("PREFETCH_DETAILS_PER_SOURCE", "15"))

CF_SOURCES = [
    {"id": "lekmanga", "base": "https://mangalik.net", "engine": "madara"},
    {"id": "olympustaff", "base": "https://fareeqx.com/", "engine": "themesia"},
    {"id": "3asq", "base": "https://3asq.online", "engine": "madara"},
    {"id": "linkmanga", "base": "https://link-manga.net", "engine": "madara"},
    {"id": "starz", "base": "https://starzmanga.com", "engine": "madara"},
    {"id": "mangatik", "base": "https://mangatik.com", "engine": "mangatik"},
    {"id": "aquamanga_en", "base": "https://aquamanga.io", "engine": "madara"},
    {"id": "mangaeclipse_en", "base": "https://mangaeclipse.com", "engine": "madara"},
    {"id": "yakshacomics_en", "base": "https://yakshacomics.com", "engine": "madara"},
    {"id": "rizzcomic_en", "base": "https://rizzfables.com", "engine": "themesia"},
    {"id": "arenascan_en", "base": "https://arenascan.com", "engine": "themesia"},
    {"id": "kingofshojo_en", "base": "https://kingofshojo.com", "engine": "themesia"},
]

ARABIC_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
LOCKED_MARKERS = (
    "🔒", "🔐", "مقفل", "مدفوع", "عملات", "كوين", "premium", "locked",
    "early access", "vip", "coin", "fastpass", "premium-block", "fa-lock"
)
AR_MONTHS = {
    "يناير": "January", "فبراير": "February", "مارس": "March",
    "أبريل": "April", "ابريل": "April", "مايو": "May", "يونيو": "June",
    "يوليو": "July", "أغسطس": "August", "اغسطس": "August",
    "سبتمبر": "September", "أكتوبر": "October", "اكتوبر": "October",
    "نوفمبر": "November", "ديسمبر": "December", "،": ",",
}


def parse_relative_ts_ms(label: str | None, now_ms: int) -> int:
    if not label:
        return 0
    raw = label.translate(ARABIC_DIGITS).strip()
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
            if not m_iso.group(4) and ts > now_ms - 3_600_000:
                return now_ms - (6 * 3_600_000)
            return min(ts, now_ms)
        except Exception:
            pass

    norm_date = raw
    for ar_m, en_m in AR_MONTHS.items():
        if ar_m in norm_date:
            norm_date = norm_date.replace(ar_m, en_m)
    if re.search(r"\d{4}", norm_date) and 8 <= len(norm_date) <= 32:
        for fmt in ("%B %d, %Y", "%b %d, %Y", "%d %B %Y", "%d %b %Y", "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y"):
            try:
                dt = datetime.strptime(norm_date, fmt).replace(tzinfo=timezone.utc)
                ts = int(dt.timestamp() * 1000)
                if ts > now_ms - 3_600_000:
                    return now_ms - (6 * 3_600_000)
                return min(ts, now_ms)
            except Exception:
                pass

    m_num = re.search(r"(\d+)", lower)
    num = int(m_num.group(1)) if m_num else None

    age_ms = None
    if any(k in lower for k in ("الآن", "الان", "just now", "moments ago")):
        age_ms = 15_000
    elif any(k in lower for k in ("ثان", "ثوان", "sec")) or re.search(r"\b\d+\s*s\b", lower):
        age_ms = (num or 15) * 1_000
    elif "دقيقتين" in lower:
        age_ms = 2 * 60_000
    elif any(k in lower for k in ("دقيق", "دقائق", "دقايق", "min")) or re.search(r"\b\d+\s*m\b", lower):
        age_ms = (num or 1) * 60_000
    elif "ساعتين" in lower:
        age_ms = 2 * 3_600_000
    elif any(k in lower for k in ("ساع", "hour", "hr")) or re.search(r"\b\d+\s*h\b", lower):
        age_ms = (num or 1) * 3_600_000
    elif "يومين" in lower:
        age_ms = 2 * 86_400_000
    elif any(k in lower for k in ("أمس", "امس", "البارح", "yesterday")):
        age_ms = 86_400_000
    elif any(k in lower for k in ("يوم", "أيام", "ايام", "day")) or re.search(r"\b\d+\s*d\b", lower):
        age_ms = (num or 1) * 86_400_000
    elif any(k in lower for k in ("أسبوعين", "اسبوعين")):
        age_ms = 14 * 86_400_000
    elif any(k in lower for k in ("أسبوع", "اسبوع", "أسابيع", "اسابيع", "week")) or re.search(r"\b\d+\s*w\b", lower):
        age_ms = (num or 1) * 7 * 86_400_000
    elif "شهرين" in lower:
        age_ms = 60 * 86_400_000
    elif any(k in lower for k in ("شهر", "أشهر", "اشهر", "month")) or re.search(r"\b\d+\s*mo\b", lower):
        age_ms = (num or 1) * 30 * 86_400_000
    elif any(k in lower for k in ("سنة", "سنه", "سنوات", "year")) or re.search(r"\b\d+\s*y\b", lower):
        age_ms = (num or 1) * 365 * 86_400_000
    elif any(k in lower for k in ("اليوم", "today")):
        age_ms = 6 * 3_600_000

    if age_ms is not None:
        return max(1, now_ms - age_ms)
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


def is_locked_node(node, href: str = "", text: str = "") -> bool:
    blob = f"{str(node).lower()} {href.lower()} {text.lower()}"
    if href.strip() in ("", "#") or href.lower().startswith("javascript:"):
        return True
    return any(mk in blob for mk in LOCKED_MARKERS)


def extract_img(base_url: str, card) -> str | None:
    if not card:
        return None
    img = card if getattr(card, "name", "") == "img" else card.find("img")
    if not img:
        return None
    for attr in ("data-src", "data-lazy-src", "data-original", "data-cfsrc", "src"):
        val = (img.get(attr) or "").strip()
        if val and not val.lower().startswith("data:") and not val.lower().endswith(".svg"):
            return urljoin(base_url + "/", val.replace(" ", "%20"))
    return None


def clean_chapter_rel_id(href: str) -> str:
    path = re.sub(r"^https?://[^/]+", "", href.strip(), flags=re.I).split("?")[0].split("#")[0].strip("/")
    for prefix in ("manga/", "series/", "webtoon/", "comic/", "comics/"):
        if path.lower().startswith(prefix):
            path = path[len(prefix):]
            break
    return path.strip("/")


def parse_madara(html: str, base_url: str, source_id: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".page-item-detail, article.aqua-manga-card")
    items, seen = [], set()

    for idx, card in enumerate(cards):
        a = card.select_one(".post-title a, h3 a, a[href*='/manga/']")
        if not a or not a.get("href"):
            continue
        m = re.search(r"/(?:manga|series|webtoon)/([^/?#]+)", a["href"], re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in ("page", "feed") or slug in seen:
            continue
        seen.add(slug)

        title = a.get_text(" ", strip=True) or (a.get("title") or "").strip() or unquote(slug).replace("-", " ")
        chapters = []
        seen_ch = set()

        for ch_row in card.select(".list-chapter .chapter-item, .aqua-manga-card__chapters li"):
            ch_a = ch_row.select_one("a[href]")
            if not ch_a:
                continue
            ch_href = (ch_a.get("href") or "").strip()
            ch_txt = ch_a.get_text(" ", strip=True)
            if is_locked_node(ch_row, ch_href, ch_txt):
                continue

            rel_id = clean_chapter_rel_id(ch_href)
            if not rel_id or "/" not in rel_id:
                continue
            nm = re.search(r"(\d+(?:\.\d+)?)", ch_txt) or re.search(r"(\d+(?:\.\d+)?)", rel_id.rsplit("/", 1)[-1])
            if not nm:
                continue
            ch_num = nm.group(1)
            if ch_num in seen_ch:
                continue
            seen_ch.add(ch_num)

            date_candidates = []
            for sel in (".c-new-tag a[title]", ".post-on a[title]"):
                el = ch_row.select_one(sel)
                if el and el.get("title"):
                    date_candidates.append(el["title"].strip())
            time_el = ch_row.select_one("time[datetime]")
            if time_el and time_el.get("datetime"):
                date_candidates.append(time_el["datetime"].strip())
            post_on = ch_row.select_one(".post-on, .chapter-release-date, .aqua-manga-card__date")
            if post_on:
                date_candidates.append(post_on.get_text(" ", strip=True))

            ch_ts = 0
            pub_label = ""
            for cand in date_candidates:
                if not cand:
                    continue
                parsed = parse_relative_ts_ms(cand, now_ms - idx * 500)
                if parsed > 0:
                    ch_ts = parsed
                    pub_label = cand
                    break
            if not pub_label and date_candidates:
                pub_label = date_candidates[0]

            chapters.append({
                "id": rel_id,
                "chapter": ch_num,
                "title": ch_txt or f"الفصل {ch_num}",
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
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at_ms": best_ts,
            "latest_chapters": chapters[:3],
        })
    return items[:25]


def parse_themesia(html: str, base_url: str, source_id: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".uta, .bs")
    items, seen = [], set()

    for idx, card in enumerate(cards):
        a = card.select_one("a[href*='/series/'], a[href*='/manga/'], a")
        if not a or not a.get("href"):
            continue
        m = re.search(r"/(?:series|manga)/([^/?#]+)", a["href"], re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in ("add", "search", "series", "manga", "page") or slug in seen:
            continue
        seen.add(slug)

        h = card.select_one("h3, h4, .tt")
        title = (h.get_text(" ", strip=True) if h else "") or (a.get("title") or "").strip() or unquote(slug).replace("-", " ")

        chapters = []
        seen_ch = set()
        for li in card.select(".luf li"):
            ch_a = li.select_one("a[href]")
            if not ch_a:
                continue
            ch_href = (ch_a.get("href") or "").strip()
            ch_txt = ch_a.get_text(" ", strip=True)
            if is_locked_node(li, ch_href, ch_txt):
                continue
            rel_id = clean_chapter_rel_id(ch_href)
            if not rel_id:
                continue
            nm = re.search(r"(\d+(?:\.\d+)?)", ch_txt) or re.search(r"(\d+(?:\.\d+)?)", rel_id.rsplit("/", 1)[-1])
            if not nm:
                continue
            ch_num = nm.group(1)
            if ch_num in seen_ch:
                continue
            seen_ch.add(ch_num)

            time_el = li.select_one("span, time")
            time_lbl = (time_el.get("datetime") or time_el.get_text(" ", strip=True) or "").strip() if time_el else ""
            ch_ts = parse_relative_ts_ms(time_lbl, now_ms - idx * 500)

            chapters.append({
                "id": rel_id,
                "chapter": ch_num,
                "title": ch_txt or f"الفصل {ch_num}",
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
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at_ms": best_ts,
            "latest_chapters": chapters[:3],
        })
    return items[:25]


def parse_mangatik(html: str, base_url: str, source_id: str, now_ms: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for idx, card in enumerate(soup.select("article.manga-card")):
        a = card.select_one(".manga-title a, a[href*='/manga/']")
        if not a or not a.get("href"):
            continue
        m = re.search(r"/manga/([^/?#]+)", a["href"], re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in seen:
            continue
        seen.add(slug)

        time_el = card.select_one("time, .chapter-time, .manga-time")
        time_lbl = (time_el.get("datetime") or time_el.get("title") or time_el.get_text(" ", strip=True) or "").strip() if time_el else ""
        card_ts = parse_relative_ts_ms(time_lbl, now_ms - idx * 500)

        chapters = []
        for ch_a in card.select("a[href*='/chapter'], a[href*='/manga/']"):
            href = (ch_a.get("href") or "").strip()
            if href.rstrip("/").endswith(f"/manga/{slug}"):
                continue
            rel_id = clean_chapter_rel_id(href)
            nm = re.search(r"(\d+(?:\.\d+)?)", ch_a.get_text(" ", strip=True) or rel_id)
            if rel_id and nm:
                chapters.append({
                    "id": rel_id,
                    "chapter": nm.group(1),
                    "title": ch_a.get_text(" ", strip=True) or f"الفصل {nm.group(1)}",
                    "publish_at": time_lbl,
                    "added_timestamp_ms": card_ts,
                    "support_source_id": source_id,
                })
                break

        items.append({
            "id": slug,
            "title": a.get_text(" ", strip=True) or slug.replace("-", " "),
            "title_key": normalize_title_key(a.get_text(" ", strip=True) or slug.replace("-", " ")),
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": chapters[0]["chapter"] if chapters else "",
            "updated_at_ms": card_ts,
            "latest_chapters": chapters,
        })
    return items[:25]


def extract_chapter_page_urls(html: str, base_url: str, engine: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    selectors = (
        "#readerarea img, .reading-content img, .chapter-images img, "
        ".chapter-content img, .page-break img, article img, main img"
        if engine != "mangatik"
        else ".chapter-images img, .reader-images img, .manga-reader img, main img, article img"
    )
    urls: list[str] = []
    seen: set[str] = set()
    for img in soup.select(selectors):
        for attr in ("data-src", "data-lazy-src", "data-original", "data-cfsrc", "src"):
            val = (img.get(attr) or "").strip()
            if not val or val.lower().startswith("data:") or val.lower().endswith(".svg"):
                continue
            if re.search(r"logo|avatar|icon|emoji|loading|spinner|banner|ads", val, re.I):
                continue
            full = urljoin(base_url + "/", val.replace(" ", "%20"))
            if full not in seen:
                seen.add(full)
                urls.append(full)
            break
    return urls


def extract_detail_metadata(
    soup: BeautifulSoup,
    base_url: str,
    fallback_title: str,
    fallback_cover: str | None,
) -> tuple[str, str | None, str, str, list[str]]:
    title_el = soup.select_one(".post-title h1, .entry-title, h1.manga-title, h1")
    title = title_el.get_text(" ", strip=True) if title_el else ""
    title = title or fallback_title

    cover_box = soup.select_one(".summary_image, .thumbook .thumb, .manga-cover, .seriestucontl .thumb")
    cover = extract_img(base_url, cover_box) or fallback_cover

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
        ch_txt = ch_a.get_text(" ", strip=True)
        if is_locked_node(row, ch_href, ch_txt):
            continue

        rel_id = clean_chapter_rel_id(ch_href)
        if not rel_id or rel_id in seen_ch:
            continue
        if manga_id and rel_id.rstrip("/") == manga_id.rstrip("/"):
            continue

        num_node = row.select_one(".chapternum, .epl-num") if getattr(row, "name", "") != "a" else None
        num_source = num_node.get_text(" ", strip=True) if num_node else ch_txt
        nm = (
            re.search(r"(?:الفصل|فصل|chapter|ch\.?)\s*(\d+(?:\.\d+)?)", num_source.translate(ARABIC_DIGITS), re.I)
            or re.search(r"(\d+(?:\.\d+)?)", num_source.translate(ARABIC_DIGITS))
            or re.search(r"(\d+(?:\.\d+)?)", rel_id.rsplit("/", 1)[-1].translate(ARABIC_DIGITS))
        )
        ch_num = nm.group(1) if nm else str(idx + 1)

        seen_ch.add(rel_id)

        date_el = (
            row.select_one(".chapter-release-date i, .chapter-release-date, .chapterdate, .epl-date, time")
            if getattr(row, "name", "") != "a"
            else None
        )
        pub_label = ""
        if date_el:
            pub_label = (date_el.get("datetime") or date_el.get("title") or date_el.get_text(" ", strip=True) or "").strip()
        ch_ts = parse_relative_ts_ms(pub_label, now_ms - idx * 200)

        chapters.append({
            "id": rel_id,
            "chapter": ch_num,
            "title": ch_txt or f"الفصل {ch_num}",
            "publish_at": pub_label,
            "added_timestamp_ms": ch_ts,
            "support_source_id": source_id,
        })

    return chapters


def fetch_all_madara_chapters(
    session,
    base: str,
    manga_url: str,
    soup: BeautifulSoup,
    source_id: str,
    now_ms: int,
    manga_id: str,
) -> list[dict]:
    madara_selectors = "li.wp-manga-chapter, .version-chap li, .listing-chapters_wrap li"
    ajax_headers = {
        "Referer": manga_url,
        "X-Requested-With": "XMLHttpRequest",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    }

    # 1. طلب Madara القياسي: POST <manga_url>/ajax/chapters/
    try:
        r_ajax = session.post(
            manga_url.rstrip("/") + "/ajax/chapters/",
            headers=ajax_headers,
            timeout=DETAIL_TIMEOUT_SEC,
        )
        if r_ajax.status_code == 200 and r_ajax.text and ("wp-manga-chapter" in r_ajax.text or "<li" in r_ajax.text):
            ajax_soup = BeautifulSoup(r_ajax.text, "html.parser")
            chs = parse_chapter_rows_from_soup(ajax_soup, madara_selectors, source_id, now_ms, manga_id)
            if chs:
                return chs
    except Exception:
        pass

    # 2. مسار Madara البديل عبر admin-ajax.php باستخدام data-id
    holder = soup.select_one("#manga-chapters-holder[data-id], .rating-post-id[value], input[name='post_id'][value]")
    post_id = ""
    if holder:
        post_id = (holder.get("data-id") or holder.get("value") or "").strip()
    if post_id:
        try:
            r_wp = session.post(
                f"{base}/wp-admin/admin-ajax.php",
                headers=ajax_headers,
                data={"action": "manga_get_chapters", "manga": post_id},
                timeout=DETAIL_TIMEOUT_SEC,
            )
            if r_wp.status_code == 200 and r_wp.text and ("wp-manga-chapter" in r_wp.text or "<li" in r_wp.text):
                wp_soup = BeautifulSoup(r_wp.text, "html.parser")
                chs = parse_chapter_rows_from_soup(wp_soup, madara_selectors, source_id, now_ms, manga_id)
                if chs:
                    return chs
        except Exception:
            pass

    # 3. استخراج الفصول مباشرة من HTML الصفحة كخيار أخير
    return parse_chapter_rows_from_soup(soup, madara_selectors, source_id, now_ms, manga_id)


def prefetch_detail_entry(src: dict, item: dict) -> dict | None:
    manga_id = (item.get("id") or "").strip().strip("/")
    if not manga_id:
        return None

    t0 = time.time()
    base = src["base"].rstrip("/")
    eng = src["engine"]
    now_ms = int(t0 * 1000)

    candidate_urls = (
        [f"{base}/series/{manga_id}/", f"{base}/manga/{manga_id}/"]
        if eng == "themesia"
        else [f"{base}/manga/{manga_id}/"]
    )

    session = requests.Session(impersonate="chrome")
    html_text = ""
    final_manga_url = candidate_urls[0]

    for cand_url in candidate_urls:
        try:
            r = session.get(
                cand_url,
                headers={"Referer": f"{base}/", "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"},
                timeout=DETAIL_TIMEOUT_SEC,
            )
            if r.status_code == 200 and r.text and "Just a moment" not in r.text[:2000]:
                html_text = r.text
                final_manga_url = str(getattr(r, "url", cand_url) or cand_url)
                break
        except Exception:
            continue

    if not html_text:
        return None

    soup = BeautifulSoup(html_text, "html.parser")
    title, cover, desc, status, genres = extract_detail_metadata(
        soup, base, str(item.get("title") or manga_id), item.get("cover")
    )

    if eng == "madara":
        chapters = fetch_all_madara_chapters(session, base, final_manga_url, soup, src["id"], now_ms, manga_id)
    elif eng == "themesia":
        chapters = parse_chapter_rows_from_soup(
            soup,
            "#chapterlist li, .eplister li, ul.clstyle li, .bxcl li",
            src["id"],
            now_ms,
            manga_id,
        )
    else:
        chapters = parse_chapter_rows_from_soup(
            soup,
            ".chapter-list a, .chapters-list a, a[href*='/chapter'], a[href*='/manga/']",
            src["id"],
            now_ms,
            manga_id,
        )

    if not chapters:
        return None

    ms = int((time.time() - t0) * 1000)
    return {
        "source_id": src["id"],
        "action": "detail",
        "params": {"id": manga_id},
        "ttl_sec": 7200,
        "data": {
            "ok": True,
            "source_id": src["id"],
            "id": manga_id,
            "title": title,
            "cover": cover,
            "description": desc,
            "status": status,
            "genres": genres,
            "chapters": chapters,
            "count": len(chapters),
            "latency_ms": ms,
            "synced_by": "github_actions_detail_prefetch",
        },
    }


def prefetch_chapter_entry(src: dict, item: dict, ch: dict) -> dict | None:
    rel_id = (ch.get("id") or "").strip().strip("/")
    manga_id = (item.get("id") or "").strip().strip("/")
    if not rel_id or not manga_id:
        return None
    base = src["base"].rstrip("/")
    eng = src["engine"]
    ch_url = urljoin(base + "/", f"manga/{rel_id}/" if "/" not in rel_id else f"{rel_id}/")
    session = requests.Session(impersonate="chrome")
    try:
        r = session.get(
            ch_url,
            headers={"Referer": f"{base}/", "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"},
            timeout=CHAPTER_TIMEOUT_SEC,
        )
        if r.status_code != 200 or not r.text:
            return None
        pages = extract_chapter_page_urls(r.text, base, eng)
        if len(pages) < 2:
            return None
        return {
            "source_id": src["id"],
            "action": "pages",
            "params": {"id": manga_id, "chapter_id": rel_id, "page": "1"},
            "ttl_sec": 86400,
            "data": {
                "ok": True,
                "pages": pages,
                "count": len(pages),
                "synced_by": "github_actions_prefetch",
            },
        }
    except Exception:
        return None


def fetch_source_worker(src: dict) -> tuple[str, list[dict], int]:
    t0 = time.time()
    base = src["base"].rstrip("/")
    eng = src["engine"]
    now_ms = int(time.time() * 1000)
    session = requests.Session(impersonate="chrome")
    try:
        url = f"{base}/latest" if eng == "mangatik" else f"{base}/"
        r = session.get(
            url,
            headers={"Referer": f"{base}/", "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"},
            timeout=SOURCE_TIMEOUT_SEC,
        )
        ms = int((time.time() - t0) * 1000)
        if r.status_code != 200 or not r.text:
            print(f"[SKIP] {src['id']}: HTTP {r.status_code} ({ms}ms)")
            return src["id"], [], ms
        if eng == "madara":
            parsed = parse_madara(r.text, base, src["id"], now_ms)
        elif eng == "themesia":
            parsed = parse_themesia(r.text, base, src["id"], now_ms)
        else:
            parsed = parse_mangatik(r.text, base, src["id"], now_ms)
        return src["id"], parsed, ms
    except Exception as e:
        ms = int((time.time() - t0) * 1000)
        print(f"[ERR] {src['id']} ({ms}ms): {e}")
        return src["id"], [], ms


def build_merged_feed(results_by_source: dict[str, list[dict]], primary_id: str) -> list[dict]:
    primary_items = results_by_source.get(primary_id, [])
    by_key: dict[str, dict] = {}

    for it in primary_items:
        k = it.get("title_key") or normalize_title_key(it["title"])
        if not k:
            continue
        item_copy = dict(it)
        item_copy["is_primary"] = True
        item_copy["support_sources"] = []
        by_key[k] = item_copy

    for sid, items in results_by_source.items():
        if sid == primary_id:
            continue
        for sup in items:
            k = sup.get("title_key") or normalize_title_key(sup["title"])
            if not k:
                continue

            if k in by_key:
                base_it = by_key[k]
                base_it["support_sources"].append({
                    "source_id": sid,
                    "manga_id": sup["id"],
                    "latest_chapter": sup.get("latest_chapter", ""),
                    "updated_at_ms": sup.get("updated_at_ms", 0),
                })

                base_ch_num = parse_ch_float(base_it.get("latest_chapter"))
                existing_ch_nums = {
                    parse_ch_float(c.get("chapter"))
                    for c in base_it.get("latest_chapters", [])
                    if parse_ch_float(c.get("chapter")) >= 0
                }

                for sc in sup.get("latest_chapters", []):
                    sc_num = parse_ch_float(sc.get("chapter"))
                    if sc_num > base_ch_num and sc_num not in existing_ch_nums:
                        base_it["latest_chapters"].insert(0, sc)
                        existing_ch_nums.add(sc_num)
                        base_it["latest_chapter"] = sc.get("chapter") or base_it["latest_chapter"]

                base_it["latest_chapters"] = base_it["latest_chapters"][:5]
                if int(sup.get("updated_at_ms") or 0) > int(base_it.get("updated_at_ms") or 0):
                    base_it["updated_at_ms"] = int(sup.get("updated_at_ms") or 0)
            else:
                sup_copy = dict(sup)
                sup_copy["is_primary"] = False
                sup_copy["support_sources"] = []
                by_key[k] = sup_copy

    merged = list(by_key.values())
    merged.sort(key=lambda x: int(x.get("updated_at_ms") or 0), reverse=True)
    return merged[:40]


def post_ingest_batches(poster, ingest_url: str, api_key: str, entries: list[dict], batch_size: int = 35) -> None:
    total_batches = (len(entries) + batch_size - 1) // batch_size
    for idx in range(0, len(entries), batch_size):
        batch = entries[idx : idx + batch_size]
        batch_num = (idx // batch_size) + 1
        try:
            resp = poster.post(
                ingest_url,
                headers={"X-MangaFlow-Key": api_key, "Content-Type": "application/json"},
                json={"entries": batch},
                timeout=30,
            )
            print(f"[INGEST {batch_num}/{total_batches}] HTTP {resp.status_code}: {resp.text}")
        except Exception as e:
            print(f"[INGEST {batch_num}/{total_batches}] ERR: {e}")


def main():
    if not API_KEY:
        raise RuntimeError("Missing MANGAFLOW_API_KEY env var")

    results_by_source: dict[str, list[dict]] = {}
    latency_by_source: dict[str, int] = {}

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(fetch_source_worker, src) for src in CF_SOURCES]
        for fut in as_completed(futures):
            sid, items, ms = fut.result()
            results_by_source[sid] = items
            latency_by_source[sid] = ms
            dated = sum(1 for it in items if (it.get("updated_at_ms") or 0) > 1_577_836_800_000)
            print(f"[SYNC] {sid}: {len(items)} items ({dated} dated) in {ms}ms")

    entries: list[dict] = []
    detail_jobs: list[tuple[dict, dict]] = []
    prefetch_jobs: list[tuple[dict, dict, dict]] = []
    src_map = {s["id"]: s for s in CF_SOURCES}

    for sid, items in results_by_source.items():
        if items:
            entries.append({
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
            if sid in src_map:
                if PREFETCH_DETAILS_PER_SOURCE > 0:
                    for it in items[:PREFETCH_DETAILS_PER_SOURCE]:
                        detail_jobs.append((src_map[sid], it))
                if PREFETCH_CHAPTERS_PER_SOURCE > 0:
                    for it in items[:PREFETCH_CHAPTERS_PER_SOURCE]:
                        chs = it.get("latest_chapters") or []
                        if chs:
                            prefetch_jobs.append((src_map[sid], it, chs[0]))

    # 1. سحب وتخزين تفاصيل الأعمال وقائمة الفصول الكاملة (action=detail)
    if detail_jobs:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            d_futures = [pool.submit(prefetch_detail_entry, s_obj, m_obj) for s_obj, m_obj in detail_jobs]
            details_ok = 0
            for df in as_completed(d_futures):
                d_entry = df.result()
                if d_entry:
                    entries.append(d_entry)
                    details_ok += 1
            print(f"[DETAILS] Cached {details_ok}/{len(detail_jobs)} full manga chapter lists")

    # 2. سحب وتخزين صور أحدث الفصول (action=pages)
    if prefetch_jobs:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            p_futures = [pool.submit(prefetch_chapter_entry, s_obj, m_obj, c_obj) for s_obj, m_obj, c_obj in prefetch_jobs]
            prefetched = 0
            for pf in as_completed(p_futures):
                p_entry = pf.result()
                if p_entry:
                    entries.append(p_entry)
                    prefetched += 1
            print(f"[PREFETCH] Cached {prefetched}/{len(prefetch_jobs)} latest chapter page lists")

    merged_items = build_merged_feed(results_by_source, PRIMARY_SOURCE_ID)
    if merged_items:
        entries.append({
            "source_id": PRIMARY_SOURCE_ID,
            "action": "feed",
            "params": {"type": "merged_latest", "page": "1"},
            "ttl_sec": 1800,
            "data": {
                "ok": True,
                "primary_source": PRIMARY_SOURCE_ID,
                "items": merged_items,
                "synced_by": "github_actions_cf_worker_merged",
            },
        })

    if not entries:
        print("No entries collected.")
        return

    poster = requests.Session(impersonate="chrome")
    ingest_url = f"{API_ENDPOINT}?key={API_KEY}&action=ingest"
    post_ingest_batches(poster, ingest_url, API_KEY, entries, batch_size=35)


if __name__ == "__main__":
    main()
