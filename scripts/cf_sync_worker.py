import os
import re
import time
from datetime import datetime, timezone
from urllib.parse import urljoin, unquote
from bs4 import BeautifulSoup
from curl_cffi import requests

API_ENDPOINT = os.environ.get("MANGAFLOW_INGEST_URL", "https://manga-flow.com/api/v1/sources.php")
API_KEY = os.environ.get("MANGAFLOW_API_KEY", "")

# المصادر المحمية بـ Cloudflare التي تنجح عبر بصمة Chrome TLS
# (تم استبعاد mangafire_en و mangatek ليعملا بالـ Fallback المحلي الصامت بأحدث الفصول الحقيقية)
CF_SOURCES = [
    {"id": "lekmanga", "base": "https://mangalik.net", "engine": "madara"},
    {"id": "olympustaff", "base": "https://olympustaff.com", "engine": "themesia"},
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

    # 1. ISO-8601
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

    # 2. تواريخ نصية (Nov 20, 2026 أو 20 نوفمبر 2026)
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

    # 3. وقت نسبي عربي وإنجليزي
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


def is_locked_node(node, href: str = "", text: str = "") -> bool:
    blob = f"{str(node).lower()} {href.lower()} {text.lower()}"
    if href.strip() in ("", "#") or href.lower().startswith("javascript:"):
        return True
    return any(mk in blob for mk in LOCKED_MARKERS)


def extract_img(base_url: str, card) -> str | None:
    img = card.find("img")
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
            new_tag_a = ch_row.select_one(".c-new-tag a[title]")
            if new_tag_a and new_tag_a.get("title"):
                date_candidates.append(new_tag_a["title"].strip())
            post_on_a = ch_row.select_one(".post-on a[title]")
            if post_on_a and post_on_a.get("title"):
                date_candidates.append(post_on_a["title"].strip())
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
            })

        best_ts = max((c["added_timestamp_ms"] for c in chapters), default=0)
        latest_ch = chapters[0]["chapter"] if chapters else ""

        items.append({
            "id": slug,
            "title": title,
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
            time_lbl = ""
            if time_el:
                time_lbl = (time_el.get("datetime") or time_el.get_text(" ", strip=True) or "").strip()
            ch_ts = parse_relative_ts_ms(time_lbl, now_ms - idx * 500)

            chapters.append({
                "id": rel_id,
                "chapter": ch_num,
                "title": ch_txt or f"الفصل {ch_num}",
                "publish_at": time_lbl,
                "added_timestamp_ms": ch_ts,
            })

        best_ts = max((c["added_timestamp_ms"] for c in chapters), default=0)
        latest_ch = chapters[0]["chapter"] if chapters else ""

        items.append({
            "id": slug,
            "title": title,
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
        time_lbl = ""
        if time_el:
            time_lbl = (time_el.get("datetime") or time_el.get("title") or time_el.get_text(" ", strip=True) or "").strip()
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
                })
                break

        items.append({
            "id": slug,
            "title": a.get_text(" ", strip=True) or slug.replace("-", " "),
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": chapters[0]["chapter"] if chapters else "",
            "updated_at_ms": card_ts,
            "latest_chapters": chapters,
        })
    return items[:25]


def fetch_source(session: requests.Session, src: dict) -> list[dict]:
    base = src["base"].rstrip("/")
    eng = src["engine"]
    now_ms = int(time.time() * 1000)
    try:
        url = f"{base}/latest" if eng == "mangatik" else f"{base}/"
        r = session.get(url, headers={"Referer": f"{base}/", "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"}, timeout=20)
        if r.status_code != 200 or not r.text:
            print(f"[SKIP] {src['id']}: HTTP {r.status_code}")
            return []
        if eng == "madara":
            return parse_madara(r.text, base, src["id"], now_ms)
        if eng == "themesia":
            return parse_themesia(r.text, base, src["id"], now_ms)
        return parse_mangatik(r.text, base, src["id"], now_ms)
    except Exception as e:
        print(f"[ERR] {src['id']}: {e}")
        return []


def main():
    if not API_KEY:
        raise RuntimeError("Missing MANGAFLOW_API_KEY env var")

    session = requests.Session(impersonate="chrome")
    entries = []

    for src in CF_SOURCES:
        t0 = time.time()
        items = fetch_source(session, src)
        ms = int((time.time() - t0) * 1000)
        dated = sum(1 for it in items if (it.get("updated_at_ms") or 0) > 1_577_836_800_000)
        print(f"[SYNC] {src['id']}: {len(items)} items ({dated} dated) in {ms}ms")
        if items:
            entries.append({
                "source_id": src["id"],
                "action": "feed",
                "params": {"type": "latest", "page": "1"},
                "ttl_sec": 3600,
                "data": {
                    "ok": True,
                    "latency_ms": ms,
                    "items": items,
                    "synced_by": "github_actions_cf_worker",
                },
            })

    if not entries:
        print("No entries collected.")
        return

    ingest_url = f"{API_ENDPOINT}?key={API_KEY}&action=ingest"
    resp = session.post(
        ingest_url,
        headers={"X-MangaFlow-Key": API_KEY, "Content-Type": "application/json"},
        json={"entries": entries},
        timeout=25,
    )
    print(f"[INGEST] HTTP {resp.status_code}: {resp.text}")


if __name__ == "__main__":
    main()
