import base64
import os
import re
import time
from datetime import datetime, timezone
from urllib.parse import urljoin, unquote, urlencode
from bs4 import BeautifulSoup
from curl_cffi import requests

API_ENDPOINT = os.environ.get("MANGAFLOW_INGEST_URL", "https://manga-flow.com/api/v1/sources.php")
API_KEY = os.environ.get("MANGAFLOW_API_KEY", "")

MANGAFIRE_VRF_ROUNDS = [
    (
        base64.b64decode("yINlmUNho8VYJT+ibTIP+9ESiULpVEtMOoD6U6lRE0R/xwXo/Xp9NrUgC4cw/Lmo33vUyjUE40kUoEWIr/fxfNNcq2s79ShQ5NhNrFnJ4hXPwOu/SuXzIbuTQKGFvfm08E9jvCfqAtoDqvQq3dVWPQFmJjgvkISBeXY3BgANR+yVnjGbcxZ47d6kLNfZPIayTq3/YGySb1KuVZodWp/WGNAO5pfMcpaK53Hhs0allBszaMaxuouOwdxbwgxIw6YunSsXjI05Yi0j9j4eHKfSXR8Ifo/Od+8iamRfCXTyvm7NGRGYdcQ0ywcK/u6RXhrbcCm4t2eCtrDgQVecJGkQ+A=="),
        base64.b64decode("0Ec58JOY3uBzJK9m3zqIOpdlF7UFiax9DmA="),
        90,
    ),
    (
        base64.b64decode("IUFltCxD3Oc2cwCgkJffthaOg9cgPUb0LgW6H/VtfcF0kc5F25t+aWj6JH9VOhOaY0rAFdUxlDnl5BLNvwEJvQtP5qcw7vdb/K+chnbwnspSHT8mz5lqwz41TezG0hkO06FTjJZhsyNuFLDpD2ZZxQj/QIRcF90zpmQ7Byu483WsQqUE0C342HL+JXngRB6fRzxRyVTaKu83h7UYTJ0QMt6ixFh6S3F8gqkKwrGTL3jHNBsD45UnifK8+RGtishQV2K3rujLKEkiZxpr2dYcudFW4oFsDKhad3CLBvuyTqsCo4B7mL5IKQ1vXo/MOOvq1I1d8ar9X6Ttu5KF4fZgiA=="),
        base64.b64decode("AAdjb1iPY8CiDmq9H34tKTBF8a3oDQ=="),
        53,
    ),
    (
        base64.b64decode("NQHlu1/wVO5EmkwQymF810qqY2xG1k2obcas4Z9mCsPEIFl9pRIjFxbJ7ybMHbBckT5Ton85E0FOeHezbh/mjlEYpmpnlXOS8dgrqeq2KfxImTh1YK9y0PeMNhzA1OQzSY9brYOJq/l2QnE/hwOeZIhPixVSKIUlDb5vLcH6RWKxkIEMuP0bDwIqQ71AJJaEaMJL7A6YtyIwoRT+L5v4aZzodN/0+3nOGsfblFjgxSfPzVDjNFeNl5P26+kEC/8AHgdrpAbt3hHz3HrRN1Y6e+JHgF7ncFWnoF0y3THL1S71WgWGCa6KtSzTCCG58n68nTyj2T3Sshk7utqCtMi/ZQ=="),
        base64.b64decode("DELOJgPsVaCcblDtTGMdHzM="),
        186,
    ),
]

CF_SOURCES = [
    {"id": "mangafire_en", "base": "https://mangafire.to", "engine": "mangafire_vrf"},
    {"id": "mangatek", "base": "https://mangatek.com", "engine": "mangatek"},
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


def mangafire_vrf(relative_path: str, params: dict) -> str:
    filtered = sorted((k, str(v)) for k, v in params.items() if k != "vrf" and str(v) != "")
    qs = "&".join(f"{k}={v}" for k, v in filtered)
    payload = f"{relative_path}?{qs}" if qs else relative_path
    data = payload.encode("utf-8")
    for sbox, key, iv in MANGAFIRE_VRF_ROUNDS:
        out = bytearray(len(data))
        prev = iv
        klen = len(key)
        for i, b in enumerate(data):
            mapped = sbox[(b ^ key[i % klen] ^ prev) & 0xFF]
            out[i] = mapped
            prev = mapped
        data = bytes(out)
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def extract_img(base_url: str, card) -> str | None:
    img = card.find("img")
    if not img:
        return None
    for attr in ("data-src", "data-lazy-src", "data-original", "data-cfsrc", "src"):
        val = (img.get(attr) or "").strip()
        if val and not val.lower().startswith("data:") and not val.lower().endswith(".svg"):
            return urljoin(base_url + "/", val.replace(" ", "%20"))
    return None


def fetch_mangafire(session: requests.Session, base_url: str, source_id: str) -> list[dict]:
    # 1) سحب صفحة /updated أولاً لأنها تحتوي على أحدث الفصول الحقيقية بأرقامها وأوقات نزولها
    r_upd = session.get(
        f"{base_url}/updated",
        headers={"Referer": f"{base_url}/", "Accept-Language": "en-US,en;q=0.9"},
        timeout=20,
    )
    if r_upd.status_code == 200 and r_upd.text:
        soup = BeautifulSoup(r_upd.text, "html.parser")
        items, seen = [], set()
        for unit in soup.select("div.original div.unit, div.unit"):
            a = unit.select_one("div.info a[href*='/manga/'], a[href*='/manga/']")
            if not a or not a.get("href"):
                continue
            slug_part = a["href"].split("/manga/")[-1].strip("/").split("?")[0].split("#")[0]
            hid = slug_part.rsplit(".", 1)[-1] if "." in slug_part else slug_part
            if not hid or hid in seen:
                continue
            seen.add(hid)
            title = a.get_text(" ", strip=True)
            if not title:
                continue
            cover = extract_img(base_url, unit)
            type_el = unit.select_one(".type")
            m_type = type_el.get_text(" ", strip=True).lower() if type_el else "manga"

            latest_ch, updated_at = "", ""
            ch_link = unit.select_one("ul.content li a[href*='/read/'], a[href*='/read/']")
            if ch_link:
                spans = [s.get_text(" ", strip=True) for s in ch_link.select("span")]
                ch_txt = spans[0] if spans else ch_link.get_text(" ", strip=True)
                nm = re.search(r"(\d+(?:\.\d+)?)", ch_txt)
                if nm:
                    latest_ch = nm.group(1)
                if len(spans) > 1:
                    updated_at = spans[-1]

            items.append({
                "id": hid,
                "title": title,
                "cover": cover,
                "source_id": source_id,
                "latest_chapter": latest_ch,
                "updated_at": updated_at,
                "status": "ongoing",
                "type": m_type,
            })
        if items:
            return items[:25]

    # 2) بديل احتياطي عبر API الموقّع بـ VRF في حال عدم توفر صفحة /updated
    params = {"page": "1", "sort": "chapter_updated_at:desc"}
    params["vrf"] = mangafire_vrf("/titles", params)
    url = f"{base_url}/api/titles?{urlencode(sorted(params.items()))}"
    r = session.get(
        url,
        headers={
            "Referer": f"{base_url}/",
            "Accept": "application/json",
            "X-Requested-With": "XMLHttpRequest",
        },
        timeout=20,
    )
    if r.status_code != 200:
        print(f"[SKIP] {source_id}: HTTP {r.status_code}")
        return []
    data = r.json()
    items = []
    for obj in data.get("items") or []:
        hid = (obj.get("hid") or "").strip()
        title = (obj.get("title") or "").strip()
        if not hid or not title:
            continue
        poster = obj.get("poster") or {}
        cover = (poster.get("large") or poster.get("medium") or "").strip() or None
        latest_obj = obj.get("latest_chapter") or obj.get("latestChapter") or ((obj.get("latest_chapters") or [None])[0])
        latest_ch = str(latest_obj.get("number", "")) if isinstance(latest_obj, dict) else str(obj.get("latest_chapter_number", ""))
        ts_raw = obj.get("chapter_updated_at") or obj.get("updated_at") or ""
        updated_at = (
            datetime.fromtimestamp(int(ts_raw), tz=timezone.utc).isoformat()
            if isinstance(ts_raw, (int, float)) and ts_raw > 1_577_836_800
            else str(ts_raw)
        )
        items.append({
            "id": hid,
            "title": title,
            "cover": cover,
            "source_id": source_id,
            "latest_chapter": latest_ch,
            "updated_at": updated_at,
            "status": str(obj.get("status") or ""),
            "type": str(obj.get("type") or "manga"),
        })
    return items[:25]


def parse_mangatek(html: str, base_url: str, source_id: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for a in soup.select("a[href*='/manga/']"):
        href = a.get("href") or ""
        m = re.search(r"/manga/([^/?#]+)", href, re.I)
        if not m:
            continue
        slug = m.group(1).strip()
        if not slug or slug in seen:
            continue
        seen.add(slug)
        img = a.find("img")
        title = ((img.get("alt") if img else "") or a.get_text(" ", strip=True) or "").strip()
        if not title or title in ("المزيد", "المانجا"):
            continue
        items.append({
            "id": slug,
            "title": title,
            "cover": extract_img(base_url, a),
            "source_id": source_id,
            "latest_chapter": "",
        })
    return items[:25]


def parse_madara(html: str, base_url: str, source_id: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".page-item-detail, article.aqua-manga-card")
    items, seen = [], set()
    for card in cards:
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
        ch_a = card.select_one(".list-chapter a, .chapter-item a, a[href*='chapter']")
        latest_ch = ""
        if ch_a:
            nm = re.search(r"(\d+(?:\.\d+)?)", ch_a.get_text(" ", strip=True) or ch_a.get("href", ""))
            if nm:
                latest_ch = nm.group(1)

        items.append({
            "id": slug,
            "title": title,
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
        })
    return items[:25]


def parse_themesia(html: str, base_url: str, source_id: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".uta, .bs")
    items, seen = [], set()
    for card in cards:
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
        ch_el = card.select_one(".luf li a, .epxs, .chapter")
        latest_ch = ""
        if ch_el:
            nm = re.search(r"(\d+(?:\.\d+)?)", ch_el.get_text(" ", strip=True))
            if nm:
                latest_ch = nm.group(1)

        items.append({
            "id": slug,
            "title": title,
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": latest_ch,
        })
    return items[:25]


def parse_mangatik(html: str, base_url: str, source_id: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for card in soup.select("article.manga-card"):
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
        items.append({
            "id": slug,
            "title": a.get_text(" ", strip=True) or slug.replace("-", " "),
            "cover": extract_img(base_url, card),
            "source_id": source_id,
            "latest_chapter": "",
        })
    return items[:25]


def fetch_source(session: requests.Session, src: dict) -> list[dict]:
    base = src["base"].rstrip("/")
    eng = src["engine"]
    try:
        if eng == "mangafire_vrf":
            return fetch_mangafire(session, base, src["id"])
        url = f"{base}/latest" if eng in ("mangatik", "mangatek") else f"{base}/"
        r = session.get(url, headers={"Referer": f"{base}/", "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"}, timeout=20)
        if r.status_code != 200 or not r.text:
            print(f"[SKIP] {src['id']}: HTTP {r.status_code}")
            return []
        if eng == "mangatek":
            return parse_mangatek(r.text, base, src["id"])
        if eng == "madara":
            return parse_madara(r.text, base, src["id"])
        if eng == "themesia":
            return parse_themesia(r.text, base, src["id"])
        return parse_mangatik(r.text, base, src["id"])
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
        print(f"[SYNC] {src['id']}: {len(items)} items ({ms}ms)")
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
