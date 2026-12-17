#!/usr/bin/env python3
"""
AbedonSathi Live Government Job Circular Auto-Sync
Fetches active official recruitment circulars from alljobs.teletalk.com.bd,
resolves direct *.teletalk.com.bd / *.gov.bd apply portal URLs when active,
merges optional pinned-circulars.json, removes expired circulars, and writes
circulars.json for AbedonSathi (com.abedonsathi.app).

Zero external dependencies (Python 3 standard library only).
"""

import concurrent.futures
import datetime
import hashlib
import html as html_lib
import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_PATH = os.path.join(ROOT_DIR, "circulars.json")
PINNED_PATH = os.path.join(ROOT_DIR, "pinned-circulars.json")

BD_TZ = datetime.timezone(datetime.timedelta(hours=6))
MAX_CIRCULARS = 45
MAX_NOTIFICATIONS = 8
REQUEST_TIMEOUT = 18

USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
)

API_ENDPOINTS = [
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword=",
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs?jobType=government",
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/government",
]
HTML_LIST_URL = "https://alljobs.teletalk.com.bd/jobs/government"

FALLBACK_PORTALS = [
    {
        "badge": "AJ",
        "domain": "alljobs.teletalk.com.bd",
        "url": "https://alljobs.teletalk.com.bd/",
        "code": "ALLJOBS",
        "bnTitle": "AllJobs Teletalk (অলজবস পোর্টাল)",
        "enTitle": "AllJobs Teletalk Official Portal",
        "bnSub": "সকল সরকারি চাকরির মূল পোর্টাল • alljobs.teletalk.com.bd",
        "enSub": "Master BD govt job portal • alljobs.teletalk.com.bd",
        "deadline": "",
        "posts": 0,
        "pinned": True,
        "isLive": False,
    },
    {
        "badge": "BP",
        "domain": "bpsc.teletalk.com.bd",
        "url": "https://bpsc.teletalk.com.bd/",
        "code": "BPSC",
        "bnTitle": "বাংলাদেশ সরকারি কর্ম কমিশন (BPSC)",
        "enTitle": "Bangladesh Public Service Commission (BPSC)",
        "bnSub": "বিসিএস ও নন-ক্যাডার নিয়োগ পোর্টাল • bpsc.teletalk.com.bd",
        "enSub": "BCS & Non-Cadre recruitment portal • bpsc.teletalk.com.bd",
        "deadline": "",
        "posts": 0,
        "isLive": False,
    },
    {
        "badge": "DP",
        "domain": "dpe.teletalk.com.bd",
        "url": "https://dpe.teletalk.com.bd/",
        "code": "DPE",
        "bnTitle": "প্রাথমিক শিক্ষা অধিদপ্তর (DPE)",
        "enTitle": "Directorate of Primary Education (DPE)",
        "bnSub": "সহকারী শিক্ষক ও দপ্তর নিয়োগ • dpe.teletalk.com.bd",
        "enSub": "Primary teacher & office recruitment • dpe.teletalk.com.bd",
        "deadline": "",
        "posts": 0,
        "isLive": False,
    },
    {
        "badge": "DF",
        "domain": "dgfood.teletalk.com.bd",
        "url": "https://dgfood.teletalk.com.bd/",
        "code": "DGFOOD",
        "bnTitle": "খাদ্য অধিদপ্তর (DGFOOD)",
        "enTitle": "Directorate General of Food (DGFOOD)",
        "bnSub": "খাদ্য অধিদপ্তর নিয়োগ ও অ্যাডমিট • dgfood.teletalk.com.bd",
        "enSub": "DGFOOD recruitment & admit portal • dgfood.teletalk.com.bd",
        "deadline": "",
        "posts": 0,
        "isLive": False,
    },
    {
        "badge": "BR",
        "domain": "br.teletalk.com.bd",
        "url": "https://br.teletalk.com.bd/",
        "code": "BR",
        "bnTitle": "বাংলাদেশ রেলওয়ে (BR)",
        "enTitle": "Bangladesh Railway (BR)",
        "bnSub": "রেলওয়ে নিয়োগ ও আবেদন পোর্টাল • br.teletalk.com.bd",
        "enSub": "Bangladesh Railway job portal • br.teletalk.com.bd",
        "deadline": "",
        "posts": 0,
        "isLive": False,
    },
]

BN_DIGITS = str.maketrans("0123456789", "০১২৩৪৫৬৭৮৯")
BN_MONTHS = [
    "", "জানু", "ফেব্রু", "মার্চ", "এপ্রি", "মে", "জুন",
    "জুলা", "আগ", "সেপ্টে", "অক্টো", "নভে", "ডিসে",
]
EN_MONTHS = [
    "", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]


def is_trusted_url(raw_url: str) -> bool:
    if not raw_url or not isinstance(raw_url, str):
        return False
    try:
        u = urllib.parse.urlparse(raw_url.strip())
        if u.scheme not in ("http", "https"):
            return False
        host = (u.hostname or "").lower()
        return (
            host == "teletalk.com.bd"
            or host.endswith(".teletalk.com.bd")
            or host.endswith(".gov.bd")
        )
    except Exception:
        return False


def normalize_url(raw_url: str) -> str:
    if not raw_url:
        return ""
    s = str(raw_url).strip()
    if s.startswith("//"):
        s = "https:" + s
    elif s.startswith("/"):
        s = "https://alljobs.teletalk.com.bd" + s
    elif not re.match(r"^https?://", s, re.I):
        if ".teletalk.com.bd" in s.lower() or ".gov.bd" in s.lower():
            s = "https://" + s
    return s if is_trusted_url(s) else ""


def clean_text(val) -> str:
    if val is None:
        return ""
    s = html_lib.unescape(str(val))
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def extract_code(title: str, explicit_code: str = "", url: str = "") -> str:
    if explicit_code:
        c = re.sub(r"[^A-Za-z0-9]", "", str(explicit_code)).upper()
        if 2 <= len(c) <= 14:
            return c
    # Look for short code inside parentheses e.g. "Local Government Engineering Department (LGED)"
    matches = re.findall(r"\(([A-Za-z0-9\s._-]{2,18})\)", title or "")
    for m in reversed(matches):
        cand = re.sub(r"[^A-Za-z0-9]", "", m).upper()
        if 2 <= len(cand) <= 14 and not cand.isdigit():
            return cand
    if url:
        try:
            host = (urllib.parse.urlparse(url).hostname or "").lower()
            if host.endswith(".teletalk.com.bd"):
                sub = host.replace(".teletalk.com.bd", "").split(".")[-1]
                if sub and sub not in ("www", "alljobs"):
                    return re.sub(r"[^A-Za-z0-9]", "", sub).upper()[:14]
        except Exception:
            pass
    words = [w for w in re.findall(r"[A-Za-z]+", title or "") if w.lower() not in ("of", "the", "and", "for", "in", "office", "ministry")]
    if words:
        return "".join(w[0] for w in words[:4]).upper()[:14]
    return "JOB"


def make_badge(code: str, title: str) -> str:
    c = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
    if len(c) >= 2:
        return c[:2] if len(c) != 3 else c[:3]
    letters = re.findall(r"[A-Za-z]", title or "")
    if len(letters) >= 2:
        return (letters[0] + letters[1]).upper()
    return "JB"


def parse_iso_date(raw) -> str:
    if not raw:
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    # YYYY-MM-DD (optionally followed by T or space)
    m = re.search(r"(20\d{2})-(\d{1,2})-(\d{1,2})", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            return ""
    # DD/MM/YYYY or DD-MM-YYYY
    m2 = re.search(r"(\d{1,2})[/-](\d{1,2})[/-](20\d{2})", s)
    if m2:
        d, mo, y = int(m2.group(1)), int(m2.group(2)), int(m2.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            return ""
    # "16 Dec 2026" or "December 16, 2026"
    for fmt in ("%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y"):
        try:
            return datetime.datetime.strptime(s[:24].strip(), fmt).date().isoformat()
        except ValueError:
            pass
    return ""


def is_expired(iso_date: str, today: datetime.date) -> bool:
    if not iso_date:
        return False
    try:
        dt = datetime.date.fromisoformat(iso_date)
        return dt < today
    except ValueError:
        return False


def format_date_bn(iso_date: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_date)
        day_bn = str(dt.day).translate(BN_DIGITS)
        return f"{day_bn} {BN_MONTHS[dt.month]}"
    except Exception:
        return iso_date


def format_date_en(iso_date: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_date)
        return f"{dt.day} {EN_MONTHS[dt.month]}"
    except Exception:
        return iso_date


def http_get_text(url: str, accept: str = "application/json, text/plain, */*") -> str:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": accept,
            "Accept-Language": "en-US,en;q=0.9,bn;q=0.8",
            "Referer": "https://alljobs.teletalk.com.bd/jobs/government",
            "Origin": "https://alljobs.teletalk.com.bd",
        },
    )
    with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
        raw = resp.read()
        charset = resp.headers.get_content_charset() or "utf-8"
        return raw.decode(charset, errors="replace")


def probe_teletalk_subdomain(code: str) -> str:
    """
    Checks if a short code corresponds to a live *.teletalk.com.bd apply portal
    (e.g. lged.teletalk.com.bd, bbs.teletalk.com.bd). Returns the direct URL if live,
    otherwise empty string so caller falls back to the AllJobs detail page.
    """
    sub = re.sub(r"[^a-z0-9]", "", (code or "").lower())
    if not sub or len(sub) < 2 or len(sub) > 20 or sub in ("alljobs", "www", "job", "govt", "bd"):
        return ""
    host = f"{sub}.teletalk.com.bd"

    # Try HTTPS first (verified), then HTTP (many BD agency subdomains use incomplete TLS or HTTP)
    for scheme, ctx in (("https", ssl.create_default_context()), ("http", None)):
        candidate = f"{scheme}://{host}/"
        try:
            req = urllib.request.Request(
                candidate,
                method="GET",
                headers={"User-Agent": USER_AGENT, "Accept": "text/html,*/*"},
            )
            with urllib.request.urlopen(req, timeout=4.5, context=ctx) as resp:
                status = getattr(resp, "status", 200)
                if 200 <= status < 400:
                    snippet = resp.read(2048).decode("utf-8", errors="ignore").lower()
                    if any(k in snippet for k in ("teletalk", "application", "admit", "circular", "apply", "online")):
                        return candidate
        except Exception:
            continue
    return ""


def find_job_list_in_json(obj) -> list:
    if isinstance(obj, list):
        return obj
    if not isinstance(obj, dict):
        return []
    for key in ("govtJobs", "governmentJobs", "publishedJobs", "jobs", "items", "results", "records"):
        val = obj.get(key)
        if isinstance(val, list) and len(val) > 0:
            return val
    for nest in ("data", "payload", "response", "props", "pageProps"):
        sub = obj.get(nest)
        if isinstance(sub, (dict, list)):
            found = find_job_list_in_json(sub)
            if found:
                return found
    return []


def parse_job_item(raw: dict) -> dict | None:
    if not isinstance(raw, dict):
        return None

    title_en = clean_text(
        raw.get("organizationName")
        or raw.get("companyName")
        or raw.get("orgName")
        or raw.get("organization")
        or raw.get("ministryName")
        or raw.get("title")
        or raw.get("name")
        or raw.get("jobTitle")
    )
    title_bn = clean_text(
        raw.get("organizationNameBn")
        or raw.get("companyNameBn")
        or raw.get("bnTitle")
        or raw.get("titleBn")
    )
    if not title_en and not title_bn:
        return None
    if not title_en:
        title_en = title_bn
    if not title_bn:
        title_bn = title_en

    explicit_code = clean_text(
        raw.get("companyShortName")
        or raw.get("shortCode")
        or raw.get("code")
        or raw.get("orgCode")
        or raw.get("prefix")
        or raw.get("subdomain")
    )

    # Extract explicit apply/portal URL if present
    explicit_url = ""
    for k in (
        "applyUrl", "applicationUrl", "portalUrl", "applyLink",
        "websiteUrl", "website", "url", "link", "jobUrl",
    ):
        cand = normalize_url(raw.get(k) or "")
        if cand:
            explicit_url = cand
            break

    # Extract AllJobs ID for fallback detail URL
    org_id = raw.get("organizationId") or raw.get("companyId") or raw.get("id") or raw.get("circularId") or ""
    job_id = raw.get("jobId") or raw.get("postId") or ""
    alljobs_url = ""
    if org_id and str(org_id).strip().isdigit():
        alljobs_url = f"https://alljobs.teletalk.com.bd/jobs/government/{str(org_id).strip()}"
        if job_id and str(job_id).strip().isdigit():
            alljobs_url += f"?jobId={str(job_id).strip()}"

    code = extract_code(title_en, explicit_code, explicit_url)

    # Openings / post count
    posts = 0
    for pk in ("openings", "totalOpenings", "postCount", "vacancies", "totalVacancy", "jobCount", "posts", "noOfPost"):
        val = raw.get(pk)
        if val is not None:
            m_num = re.search(r"\d+", str(val))
            if m_num:
                posts = int(m_num.group(0))
                break

    # Application deadline
    deadline = ""
    for dk in (
        "applicationEndDate", "endDate", "deadline", "lastDate",
        "applicationDeadline", "closingDate", "expireDate",
    ):
        d = parse_iso_date(raw.get(dk))
        if d:
            deadline = d
            break

    return {
        "enTitle": title_en,
        "bnTitle": title_bn,
        "code": code,
        "explicitUrl": explicit_url,
        "alljobsUrl": alljobs_url or HTML_LIST_URL,
        "posts": posts,
        "deadline": deadline,
    }


def fetch_from_api() -> list:
    for ep in API_ENDPOINTS:
        try:
            print(f"[INFO] Trying API: {ep}")
            body = http_get_text(ep, accept="application/json, text/plain, */*")
            data = json.loads(body)
            items = find_job_list_in_json(data)
            parsed = []
            for raw in items:
                item = parse_job_item(raw)
                if item:
                    parsed.append(item)
            if parsed:
                print(f"[OK] Fetched {len(parsed)} government circulars from API.")
                return parsed
        except Exception as exc:
            print(f"[WARN] API endpoint failed ({ep}): {exc}")
    return []


def fetch_from_html() -> list:
    try:
        print(f"[INFO] Trying HTML fallback: {HTML_LIST_URL}")
        page = http_get_text(HTML_LIST_URL, accept="text/html,application/xhtml+xml,*/*")

        # 1. Try Next.js __NEXT_DATA__ JSON payload
        m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', page, re.S | re.I)
        if m_next:
            try:
                nd = json.loads(m_next.group(1))
                items = find_job_list_in_json(nd)
                parsed = [p for p in (parse_job_item(x) for x in items) if p]
                if parsed:
                    print(f"[OK] Parsed {len(parsed)} circulars from __NEXT_DATA__.")
                    return parsed
            except Exception as exc:
                print(f"[WARN] __NEXT_DATA__ parse failed: {exc}")

        # 2. Parse job links / cards directly from HTML
        parsed = []
        seen_urls = set()
        link_pat = re.compile(
            r'<a[^>]+href=["\'](/jobs/government/\d+(?:\?[^"\']*)?)["\'][^>]*>(.*?)</a>',
            re.S | re.I,
        )
        for m in link_pat.finditer(page):
            href = m.group(1)
            full_url = normalize_url(href)
            if not full_url or full_url in seen_urls:
                continue
            # Grab surrounding card context (~500 chars before link) for organization name & openings
            start = max(0, m.start() - 500)
            ctx_chunk = clean_text(page[start : m.end() + 120])
            link_text = clean_text(m.group(2))
            title_cand = link_text
            if not title_cand or title_cand.lower() in ("view job", "see openings", "apply now", "details", "apply"):
                # Extract organization name before "Openings:"
                m_org = re.search(r"([A-Za-z0-9,.\-&'\u0980-\u09FF ]{6,140}\([A-Za-z0-9\s_-]{2,18}\))", ctx_chunk)
                if m_org:
                    title_cand = clean_text(m_org.group(1))
                else:
                    continue
            posts = 0
            m_open = re.search(r"Openings?\s*[:\-]?\s*(\d+)", ctx_chunk, re.I)
            if m_open:
                posts = int(m_open.group(1))
            code = extract_code(title_cand, "", full_url)
            seen_urls.add(full_url)
            parsed.append({
                "enTitle": title_cand,
                "bnTitle": title_cand,
                "code": code,
                "explicitUrl": "",
                "alljobsUrl": full_url,
                "posts": posts,
                "deadline": "",
            })
        if parsed:
            print(f"[OK] Parsed {len(parsed)} circulars from HTML cards.")
        return parsed
    except Exception as exc:
        print(f"[WARN] HTML fallback failed: {exc}")
        return []


def build_circular_record(item: dict, resolved_portal_url: str) -> dict | None:
    final_url = item.get("explicitUrl") or resolved_portal_url or item.get("alljobsUrl") or ""
    final_url = normalize_url(final_url)
    if not final_url:
        return None

    domain = (urllib.parse.urlparse(final_url).hostname or "alljobs.teletalk.com.bd").lower()
    code = item.get("code") or extract_code(item.get("enTitle", ""), "", final_url)
    badge = make_badge(code, item.get("enTitle", ""))
    posts = int(item.get("posts") or 0)
    deadline = item.get("deadline") or ""

    bn_parts = []
    en_parts = []
    if posts > 0:
        bn_parts.append(f"{str(posts).translate(BN_DIGITS)}টি পদ")
        en_parts.append(f"{posts} opening{'s' if posts != 1 else ''}")
    if deadline:
        bn_parts.append(f"শেষ: {format_date_bn(deadline)}")
        en_parts.append(f"Ends: {format_date_en(deadline)}")
    bn_parts.append(domain)
    en_parts.append(domain)

    return {
        "badge": badge,
        "domain": domain,
        "url": final_url,
        "code": code[:14],
        "bnTitle": item.get("bnTitle") or item.get("enTitle"),
        "enTitle": item.get("enTitle") or item.get("bnTitle"),
        "bnSub": " • ".join(bn_parts),
        "enSub": " • ".join(en_parts),
        "deadline": deadline,
        "posts": posts,
        "isLive": True,
    }


def load_json_safe(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as exc:
        print(f"[WARN] Failed reading {path}: {exc}")
        return {}


def main() -> int:
    now_bd = datetime.datetime.now(BD_TZ)
    today_bd = now_bd.date()
    print(f"[INFO] Starting AbedonSathi circular sync at {now_bd.isoformat()}")

    existing = load_json_safe(OUTPUT_PATH)
    pinned_cfg = load_json_safe(PINNED_PATH)

    raw_live = fetch_from_api()
    if not raw_live:
        raw_live = fetch_from_html()

    # Resolve direct Teletalk agency portals concurrently for up to 35 jobs (fast ~4-6s total)
    live_circulars = []
    if raw_live:
        candidates = raw_live[:MAX_CIRCULARS]
        codes_to_probe = list({
            c["code"] for c in candidates
            if not c.get("explicitUrl") and c.get("code")
        })
        probed_map = {}
        if codes_to_probe:
            print(f"[INFO] Probing {len(codes_to_probe)} Teletalk agency subdomains for direct Apply links...")
            with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
                future_map = {pool.submit(probe_teletalk_subdomain, code): code for code in codes_to_probe}
                for fut in concurrent.futures.as_completed(future_map):
                    code = future_map[fut]
                    try:
                        res = fut.result()
                        if res:
                            probed_map[code] = res
                    except Exception:
                        pass
            print(f"[OK] Resolved {len(probed_map)} direct *.teletalk.com.bd agency portals.")

        for item in candidates:
            if is_expired(item.get("deadline", ""), today_bd):
                continue
            direct_url = probed_map.get(item.get("code", ""), "")
            rec = build_circular_record(item, direct_url)
            if rec:
                live_circulars.append(rec)

    # Merge pinned circulars (manual overrides always come first)
    merged = []
    seen_keys = set()

    def add_unique(c: dict):
        if not isinstance(c, dict):
            return
        url = normalize_url(c.get("url", ""))
        if not url:
            return
        deadline = parse_iso_date(c.get("deadline", ""))
        if is_expired(deadline, today_bd):
            return
        code = str(c.get("code") or extract_code(c.get("enTitle", ""), "", url)).upper()[:14]
        key = (code if code not in ("JOB", "TELETALK") else url.lower())
        if key in seen_keys or url.lower() in seen_keys:
            return
        seen_keys.add(key)
        seen_keys.add(url.lower())
        domain = (urllib.parse.urlparse(url).hostname or "teletalk.com.bd").lower()
        merged.append({
            "badge": make_badge(str(c.get("badge") or code), str(c.get("enTitle") or "")),
            "domain": domain,
            "url": url,
            "code": code,
            "bnTitle": clean_text(c.get("bnTitle") or c.get("enTitle") or "সরকারি নিয়োগ"),
            "enTitle": clean_text(c.get("enTitle") or c.get("bnTitle") or "Govt Recruitment"),
            "bnSub": clean_text(c.get("bnSub") or c.get("enSub") or domain),
            "enSub": clean_text(c.get("enSub") or c.get("bnSub") or domain),
            "deadline": deadline,
            "posts": int(c.get("posts") or 0),
            "pinned": bool(c.get("pinned", False)),
            "isLive": bool(c.get("isLive", True)),
        })

    # Always pin https://alljobs.teletalk.com.bd/ at #1 (plus any user pinned circulars)
    pinned_list = pinned_cfg.get("pinnedCirculars", [])
    if pinned_list:
        for pc in pinned_list:
            pc_copy = dict(pc)
            pc_copy.setdefault("pinned", True)
            add_unique(pc_copy)
    add_unique(FALLBACK_PORTALS[0])

    if live_circulars:
        for lc in live_circulars:
            add_unique(lc)
    else:
        print("[WARN] Live fetch returned 0 circulars — preserving existing non-expired circulars.")
        for old_c in existing.get("circulars", []):
            add_unique(old_c)

    # Ensure core official portals exist if only the pinned AllJobs item is present
    if len(merged) <= 1:
        for fb in FALLBACK_PORTALS[1:]:
            add_unique(fb)

    merged = merged[:MAX_CIRCULARS]

    # Auto-build notifications from top live circulars + any manual pinned notifications
    notifications = []
    seen_notifs = set()
    for mn in pinned_cfg.get("notifications", []):
        if isinstance(mn, dict) and (mn.get("bnTitle") or mn.get("enTitle")):
            nid = str(mn.get("id") or f"pinned_{len(notifications)}")
            if nid not in seen_notifs:
                seen_notifs.add(nid)
                notifications.append(mn)

    today_bn = format_date_bn(today_bd.isoformat())
    today_en = format_date_en(today_bd.isoformat())
    for c in merged:
        if len(notifications) >= MAX_NOTIFICATIONS:
            break
        if not c.get("isLive") or c["code"] == "ALLJOBS":
            continue
        nid = "live_" + hashlib.sha1((c["code"] + "|" + c["url"]).encode("utf-8")).hexdigest()[:10]
        if nid in seen_notifs:
            continue
        seen_notifs.add(nid)
        notifications.append({
            "id": nid,
            "category": "circular",
            "code": c["code"],
            "bnTitle": c["bnTitle"],
            "enTitle": c["enTitle"],
            "bnBody": f"চলমান নিয়োগ বিজ্ঞপ্তি • {c['bnSub']}। সরাসরি আবেদন করতে ট্যাপ করুন।",
            "enBody": f"Active recruitment circular • {c['enSub']}. Tap to open official portal.",
            "timeBn": today_bn,
            "timeEn": today_en,
            "url": c["url"],
        })

    notice = pinned_cfg.get("notice") or existing.get("notice") or {
        "enabled": False,
        "bnText": "টেলিটক সার্ভার ব্যস্ত থাকলে রাত ১২টার পর আবেদন করার চেষ্টা করুন।",
        "enText": "If Teletalk server is busy, try applying after 12:00 AM.",
    }

    payload = {
        "schemaVersion": 1,
        "source": "alljobs.teletalk.com.bd",
        "disclaimer": "Unofficial personal job helper feed. All links point directly to official *.teletalk.com.bd / *.gov.bd portals.",
        "updatedAt": now_bd.strftime("%Y-%m-%dT%H:%M:%S+06:00"),
        "notice": notice,
        "circulars": merged,
        "notifications": notifications,
    }

    # Skip writing if circular & notice content is 100% identical (avoids noisy empty git commits)
    def content_fingerprint(doc: dict) -> str:
        core = {
            "notice": doc.get("notice"),
            "circulars": doc.get("circulars"),
            "notifications": [
                {k: v for k, v in n.items() if k not in ("timeBn", "timeEn")}
                for n in (doc.get("notifications") or [])
            ],
        }
        return hashlib.sha256(json.dumps(core, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()

    if existing and content_fingerprint(existing) == content_fingerprint(payload):
        print(f"[INFO] No circular changes detected ({len(merged)} active). Skipping file rewrite.")
        return 0

    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")

    print(f"[SUCCESS] Wrote {len(merged)} circulars & {len(notifications)} notifications to {OUTPUT_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
