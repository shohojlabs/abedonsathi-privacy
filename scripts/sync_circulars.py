#!/usr/bin/env python3
"""
AbedonSathi Live Government Job Circular Auto-Sync (v3)
Fetches active official recruitment circulars from alljobs.teletalk.com.bd:
  1. Primary: Official AllJobs Search API (/api/v1/published-jobs/search?searchKeyword=...)
     including automatic multi-keyword sweep if empty search returns few/zero items.
  2. Secondary: Next.js __NEXT_DATA__, App Router RSC chunks, HTML links & JS bundle API discovery.
  3. Direct Portal Resolution: Concurrently probes *.teletalk.com.bd agency portals for 1-tap Apply.
  4. Safety Guard: Never wipes existing valid circulars if Teletalk server is temporarily down.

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
MAX_NOTIFICATIONS = 10
REQUEST_TIMEOUT = 18

USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
)

SEARCH_API_BASE = "https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword="
FALLBACK_SEARCH_KEYWORDS = [
    "a", "e", "o", "i", "u",
    "Department", "Directorate", "Ministry", "Bangladesh", "Office", "Board", "Authority",
]
EXTRA_API_ENDPOINTS = [
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/government",
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/govt",
    "https://alljobs.teletalk.com.bd/api/v1/government-jobs",
    "https://alljobs.teletalk.com.bd/api/v1/jobs/government",
]
HTML_LIST_URLS = [
    "https://alljobs.teletalk.com.bd/jobs/government",
    "https://alljobs.teletalk.com.bd/",
]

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
    if val is None or isinstance(val, (dict, list, bool)):
        return ""
    s = html_lib.unescape(str(val))
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def extract_code(title: str, explicit_code: str = "", url: str = "") -> str:
    if explicit_code:
        c = re.sub(r"[^A-Za-z0-9]", "", str(explicit_code)).upper()
        if 2 <= len(c) <= 14 and not c.isdigit():
            return c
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
    words = [
        w for w in re.findall(r"[A-Za-z]+", title or "")
        if w.lower() not in ("of", "the", "and", "for", "in", "office", "ministry", "directorate", "department", "bangladesh")
    ]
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
    if not raw or isinstance(raw, (dict, list, bool)):
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    m = re.search(r"(20\d{2})-(\d{1,2})-(\d{1,2})", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            return ""
    m2 = re.search(r"(\d{1,2})[/-](\d{1,2})[/-](20\d{2})", s)
    if m2:
        d, mo, y = int(m2.group(1)), int(m2.group(2)), int(m2.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            return ""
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
    sub = re.sub(r"[^a-z0-9]", "", (code or "").lower())
    if not sub or len(sub) < 2 or len(sub) > 20 or sub in ("alljobs", "www", "job", "govt", "bd"):
        return ""
    host = f"{sub}.teletalk.com.bd"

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


def _pick_first(raw: dict, keys: tuple) -> str:
    for k in keys:
        if k in raw and raw[k] is not None and not isinstance(raw[k], (dict, list, bool)):
            val = clean_text(raw[k])
            if val:
                return val
    lower_map = {str(k).lower(): v for k, v in raw.items()}
    for k in keys:
        v = lower_map.get(k.lower())
        if v is not None and not isinstance(v, (dict, list, bool)):
            val = clean_text(v)
            if val:
                return val
    return ""


def _flatten_job_dict(raw: dict) -> dict:
    flat = dict(raw)
    for sub_key in ("organization", "company", "employer", "ministry", "department", "circular", "job", "organizationInfo", "companyInfo", "org"):
        sub = raw.get(sub_key)
        if isinstance(sub, dict):
            for k, v in sub.items():
                if not isinstance(v, (dict, list)):
                    flat.setdefault(f"{sub_key}_{k}", v)
                    if k not in flat or not flat[k]:
                        flat[k] = v
    return flat


def _is_non_govt_item(flat: dict) -> bool:
    for k in ("jobType", "job_type", "sector", "organizationType", "orgType", "companyType", "company_type", "categoryType"):
        v = str(flat.get(k) or "").strip().lower()
        if v and any(bad in v for bad in ("private", "ngo", "corporate", "non-govt", "nongovt", "foreign")):
            return True
    for k in ("isGovt", "is_govt", "isGovernment", "is_government"):
        if k in flat and flat[k] is False:
            return True
    return False


def _score_candidate_list(path: str, lst: list) -> int:
    dicts = [x for x in lst if isinstance(x, dict)]
    if not dicts:
        return -999
    p = path.lower()
    score = min(len(dicts), 40)
    if any(bad in p for bad in ("private", "ngo", "corporate", "district", "division", "menu", "banner", "faq", "slider", "footer")):
        score -= 200
    if any(good in p for good in ("govt", "government", "public")):
        score += 140
    if any(good in p for good in ("job", "circular", "org", "compan", "publish", "content", "result", "item", "data", "list")):
        score += 35

    sample_keys = " ".join(str(k).lower() for d in dicts[:3] for k in d.keys())
    for hint in ("organization", "company", "ministry", "jobtitle", "job_title", "post", "vacancy", "opening", "deadline", "enddate", "end_date", "apply", "teletalk", "shortname", "short_name", "circular"):
        if hint in sample_keys:
            score += 25
    if any(isinstance(v, str) and len(v.strip()) >= 3 for v in dicts[0].values()):
        score += 15
    else:
        score -= 100
    return score


def find_job_lists_in_json(obj, path: str = "root", out: list | None = None) -> list:
    if out is None:
        out = []
    if isinstance(obj, list):
        if any(isinstance(x, dict) for x in obj):
            out.append((_score_candidate_list(path, obj), path, obj))
        for idx, item in enumerate(obj[:5]):
            if isinstance(item, (dict, list)):
                find_job_lists_in_json(item, f"{path}[{idx}]", out)
    elif isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)):
                find_job_lists_in_json(v, f"{path}.{k}", out)
    return out


def parse_job_item(raw: dict) -> dict | None:
    if not isinstance(raw, dict):
        return None
    flat = _flatten_job_dict(raw)
    if _is_non_govt_item(flat):
        return None

    org_en = _pick_first(flat, (
        "organizationName", "organization_name", "organization_name_en", "orgName", "org_name",
        "companyName", "company_name", "company_name_en", "employerName", "employer_name",
        "ministryName", "ministry_name", "departmentName", "department_name",
        "organization_title", "company_title", "organizationTitle", "companyTitle",
    ))
    post_en = _pick_first(flat, (
        "jobTitle", "job_title", "postName", "post_name", "designation",
        "circularTitle", "circular_title", "title", "headline", "name", "enTitle",
    ))
    title_en = org_en or post_en

    # Generic fallback: pick best descriptive string field if none of the known keys matched
    if not title_en:
        best_str = ""
        for k, v in flat.items():
            if not isinstance(v, str):
                continue
            kl = str(k).lower()
            if any(skip in kl for skip in ("logo", "image", "img", "icon", "url", "link", "date", "time", "status", "type", "color", "slug", "hash", "token")):
                continue
            s = clean_text(v)
            if len(s) >= 6 and not s.startswith("http") and not s.isdigit() and len(s) > len(best_str):
                best_str = s
        title_en = best_str[:140]

    title_bn = _pick_first(flat, (
        "organizationNameBn", "organization_name_bn", "orgNameBn", "org_name_bn",
        "companyNameBn", "company_name_bn", "bnTitle", "bn_title", "titleBn", "title_bn",
        "nameBn", "name_bn", "organization_nameBn", "company_nameBn",
    ))
    if not title_en and not title_bn:
        return None
    if not title_en:
        title_en = title_bn
    if not title_bn:
        title_bn = title_en

    if len(title_en) < 3 or title_en.lower() in ("home", "about", "contact", "login", "register", "government", "private"):
        return None

    explicit_code = _pick_first(flat, (
        "companyShortName", "company_short_name", "organizationShortName", "organization_short_name",
        "shortName", "short_name", "shortCode", "short_code", "companyShortCode",
        "orgCode", "org_code", "code", "prefix", "subdomain", "slug",
    ))

    explicit_url = ""
    for k in (
        "applyUrl", "apply_url", "applicationUrl", "application_url",
        "portalUrl", "portal_url", "applyLink", "apply_link",
        "websiteUrl", "website_url", "website", "url", "link", "jobUrl", "job_url",
        "circularUrl", "circular_url", "domain", "webAddress", "web_address",
    ):
        cand = normalize_url(flat.get(k) or "")
        if cand:
            explicit_url = cand
            break

    # Extract AllJobs ID for fallback detail URL
    org_id = ""
    for ik in ("organizationId", "organization_id", "companyId", "company_id", "organization_id_fk", "employerId", "id", "circularId", "circular_id", "jobId", "job_id"):
        v = flat.get(ik)
        if v is not None and str(v).strip().isdigit():
            org_id = str(v).strip()
            break
    job_id = ""
    for jk in ("jobId", "job_id", "postId", "post_id", "publishedJobId", "published_job_id"):
        v = flat.get(jk)
        if v is not None and str(v).strip().isdigit():
            job_id = str(v).strip()
            break

    alljobs_url = ""
    if org_id:
        alljobs_url = f"https://alljobs.teletalk.com.bd/jobs/government/{org_id}"
        if job_id and job_id != org_id:
            alljobs_url += f"?jobId={job_id}"

    code = extract_code(title_en, explicit_code, explicit_url)

    posts = 0
    for pk in (
        "openings", "totalOpenings", "total_openings", "postCount", "post_count",
        "vacancies", "totalVacancy", "total_vacancy", "vacancy", "jobCount", "job_count",
        "posts", "totalPosts", "total_posts", "noOfPost", "no_of_post", "noOfPosts", "no_of_posts",
    ):
        val = flat.get(pk)
        if val is not None and not isinstance(val, (dict, list, bool)):
            m_num = re.search(r"\d+", str(val))
            if m_num:
                posts = int(m_num.group(0))
                break

    deadline = ""
    for dk in (
        "applicationEndDate", "application_end_date", "applyEndDate", "apply_end_date",
        "endDate", "end_date", "deadline", "lastDate", "last_date",
        "applicationDeadline", "application_deadline", "closingDate", "closing_date",
        "expireDate", "expire_date", "submissionEndDate", "submission_end_date",
    ):
        d = parse_iso_date(flat.get(dk))
        if d:
            deadline = d
            break

    # Include post subtitle if both org and post name exist and differ
    subtitle_hint = post_en if (org_en and post_en and post_en.lower() != org_en.lower()) else ""

    return {
        "enTitle": title_en,
        "bnTitle": title_bn,
        "postHint": subtitle_hint[:80],
        "code": code,
        "explicitUrl": explicit_url,
        "alljobsUrl": alljobs_url or HTML_LIST_URLS[0],
        "posts": posts,
        "deadline": deadline,
    }


def extract_jobs_from_json_payload(data, source_label: str) -> list:
    candidates = find_job_lists_in_json(data)
    candidates.sort(key=lambda x: x[0], reverse=True)
    for score, path, lst in candidates:
        if score < 0:
            continue
        parsed = []
        for raw in lst:
            item = parse_job_item(raw)
            if item:
                parsed.append(item)
        if parsed:
            sample_keys = list(lst[0].keys())[:12] if lst and isinstance(lst[0], dict) else []
            print(f"[OK] Extracted {len(parsed)} circulars from {source_label} (path={path}, score={score}, keys={sample_keys}).")
            return parsed

    if isinstance(data, dict):
        keys = list(data.keys())[:12]
        preview = json.dumps(data, ensure_ascii=False)[:320]
        print(f"[DEBUG] {source_label} returned JSON dict keys={keys}, preview={preview}")
    elif isinstance(data, list):
        sample = json.dumps(data[:1], ensure_ascii=False)[:320]
        print(f"[DEBUG] {source_label} returned JSON list len={len(data)}, sample={sample}")
    return []


def fetch_from_endpoints(endpoints: list, merge_all: bool = False) -> list:
    seen_eps = set()
    collected = []
    seen_keys = set()

    for ep in endpoints:
        if not ep or ep in seen_eps:
            continue
        seen_eps.add(ep)
        try:
            print(f"[INFO] Trying API: {ep}")
            body = http_get_text(ep, accept="application/json, text/plain, */*")
            stripped = body.lstrip()
            if not stripped or stripped[0] not in ("{", "["):
                print(f"[DEBUG] Non-JSON response from {ep}: {stripped[:120]!r}")
                continue
            data = json.loads(body)
            parsed = extract_jobs_from_json_payload(data, ep)
            if parsed:
                for it in parsed:
                    k = (it.get("code", ""), it.get("enTitle", "").lower())
                    if k not in seen_keys:
                        seen_keys.add(k)
                        collected.append(it)
                if not merge_all and len(collected) >= 8:
                    return collected
        except Exception as exc:
            print(f"[WARN] API endpoint failed ({ep}): {exc}")
    return collected


def fetch_alljobs_search_api() -> list:
    # 1. Try empty keyword first (gets full active list if backend permits)
    primary = fetch_from_endpoints([SEARCH_API_BASE], merge_all=False)
    if len(primary) >= 8:
        return primary

    # 2. If empty keyword returned 0 or only a handful, sweep broad vowels & govt keywords
    print(f"[INFO] Primary search returned {len(primary)} item(s); running multi-keyword sweep...")
    kw_urls = [SEARCH_API_BASE + urllib.parse.quote(kw) for kw in FALLBACK_SEARCH_KEYWORDS]
    swept = fetch_from_endpoints(kw_urls, merge_all=True)

    combined = list(primary)
    seen = {(x.get("code", ""), x.get("enTitle", "").lower()) for x in combined}
    for it in swept:
        k = (it.get("code", ""), it.get("enTitle", "").lower())
        if k not in seen:
            seen.add(k)
            combined.append(it)
    return combined


def extract_rsc_json_chunks(page: str) -> list:
    parsed = []
    pushes = re.findall(r'self\.__next_f\.push\(\[\s*\d+\s*,\s*"((?:[^"\\]|\\.)*)"\s*\]\)', page, re.S)
    if not pushes:
        return []
    combined = []
    for raw_str in pushes:
        try:
            decoded = json.loads('"' + raw_str + '"')
            combined.append(decoded)
        except Exception:
            continue
    blob = "\n".join(combined)
    for m in re.finditer(r'\[(?:\s*\{[^{}]{20,}\}\s*,?){2,}\]', blob):
        chunk = m.group(0)
        if not any(k in chunk.lower() for k in ("organization", "company", "teletalk", "openings", "job")):
            continue
        try:
            arr = json.loads(chunk)
            items = extract_jobs_from_json_payload(arr, "RSC_chunk")
            if items:
                parsed.extend(items)
                break
        except Exception:
            continue
    return parsed


def discover_api_endpoints_from_html(page: str) -> list:
    found_paths = []
    for p in re.findall(r'["\'](/api/(?:v\d+/)?[a-zA-Z0-9/_-]{3,80}(?:\?[a-zA-Z0-9_=&%-]{0,60})?)["\']', page):
        if any(k in p.lower() for k in ("job", "gov", "circ", "org", "comp", "publish")):
            found_paths.append(p)

    script_srcs = re.findall(r'<script[^>]+src=["\']([^"\']+\.js(?:\?[^"\']*)?)["\']', page, re.I)
    candidates = []
    for src in script_srcs:
        if src.startswith("//"):
            u = "https:" + src
        elif src.startswith("/"):
            u = "https://alljobs.teletalk.com.bd" + src
        elif src.startswith("https://alljobs.teletalk.com.bd/"):
            u = src
        else:
            continue
        prio = 0
        low = u.lower()
        if any(k in low for k in ("government", "jobs", "page", "index", "main", "app")):
            prio = 2
        elif "/_next/static/chunks/" in low or "/assets/" in low:
            prio = 1
        candidates.append((prio, u))

    candidates.sort(key=lambda x: x[0], reverse=True)
    for _, js_url in candidates[:8]:
        try:
            js_text = http_get_text(js_url, accept="application/javascript, text/javascript, */*")
            for p in re.findall(r'["\']((?:https://alljobs\.teletalk\.com\.bd)?/api/(?:v\d+/)?[a-zA-Z0-9/_-]{3,90}(?:\?[a-zA-Z0-9_=&%-]{0,60})?)["\']', js_text):
                if any(k in p.lower() for k in ("job", "gov", "circ", "org", "comp", "publish")):
                    found_paths.append(p)
        except Exception:
            continue

    discovered_urls = []
    seen = set()
    for p in found_paths:
        if "${" in p or any(skip in p.lower() for skip in ("auth", "login", "register", "profile", "apply/", "payment", "user")):
            continue
        full = p if p.startswith("http") else ("https://alljobs.teletalk.com.bd" + p)
        if full not in seen:
            seen.add(full)
            discovered_urls.append(full)
    if discovered_urls:
        print(f"[INFO] Auto-discovered {len(discovered_urls)} API path(s) from site JS: {discovered_urls[:6]}")
    return discovered_urls[:10]


def fetch_from_html() -> list:
    for list_url in HTML_LIST_URLS:
        try:
            print(f"[INFO] Trying HTML & bundle discovery: {list_url}")
            page = http_get_text(list_url, accept="text/html,application/xhtml+xml,*/*")
            print(f"[DEBUG] HTML length={len(page)} from {list_url}")

            m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', page, re.S | re.I)
            if m_next:
                try:
                    nd = json.loads(m_next.group(1))
                    parsed = extract_jobs_from_json_payload(nd, "__NEXT_DATA__")
                    if parsed:
                        return parsed
                except Exception as exc:
                    print(f"[WARN] __NEXT_DATA__ parse failed: {exc}")

            rsc_items = extract_rsc_json_chunks(page)
            if rsc_items:
                return rsc_items

            parsed = []
            seen_urls = set()
            link_pat = re.compile(
                r'<a[^>]+href=["\']((?:/jobs/government/[^"\']+|https?://[a-z0-9-]+\.teletalk\.com\.bd/?[^"\']*))["\'][^>]*>(.*?)</a>',
                re.S | re.I,
            )
            for m in link_pat.finditer(page):
                href = m.group(1)
                full_url = normalize_url(href)
                if not full_url or full_url in seen_urls:
                    continue
                if re.match(r"^https?://(?:www\.|alljobs\.)?teletalk\.com\.bd/?(?:jobs/government/?)?$", full_url, re.I):
                    continue
                start = max(0, m.start() - 500)
                ctx_chunk = clean_text(page[start : m.end() + 120])
                link_text = clean_text(m.group(2))
                title_cand = link_text
                if not title_cand or title_cand.lower() in ("view job", "see openings", "apply now", "details", "apply", "view"):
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
                    "postHint": "",
                    "code": code,
                    "explicitUrl": full_url if ".teletalk.com.bd" in full_url and "alljobs." not in full_url else "",
                    "alljobsUrl": full_url,
                    "posts": posts,
                    "deadline": "",
                })
            if parsed:
                print(f"[OK] Parsed {len(parsed)} circulars from HTML cards.")
                return parsed

            discovered = discover_api_endpoints_from_html(page)
            if discovered:
                disc_items = fetch_from_endpoints(discovered, merge_all=False)
                if disc_items:
                    return disc_items
        except Exception as exc:
            print(f"[WARN] HTML fallback failed ({list_url}): {exc}")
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
    post_hint = clean_text(item.get("postHint") or "")

    bn_parts = []
    en_parts = []
    if post_hint:
        bn_parts.append(post_hint)
        en_parts.append(post_hint)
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
    print(f"[INFO] Starting AbedonSathi circular sync v3 at {now_bd.isoformat()}")

    existing = load_json_safe(OUTPUT_PATH)
    pinned_cfg = load_json_safe(PINNED_PATH)

    raw_live = fetch_alljobs_search_api()
    if not raw_live:
        raw_live = fetch_from_endpoints(EXTRA_API_ENDPOINTS, merge_all=False)
    if not raw_live:
        raw_live = fetch_from_html()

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

    if len(merged) <= 1:
        for fb in FALLBACK_PORTALS[1:]:
            add_unique(fb)

    merged = merged[:MAX_CIRCULARS]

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
