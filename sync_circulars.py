#!/usr/bin/env python3
"""
AbedonSathi Live Direct Teletalk Circulars Auto-Sync & FCM Push (v6)
====================================================================
Runs automatically in `abedonsathi-privacy` via `.github/workflows/sync-circulars.yml`
(`python sync_circulars.py`).

4-Layer Zero-Miss Discovery Pipeline:
  1. Layer 1 — Playwright Headless Chromium on `alljobs.teletalk.com.bd/jobs/government`:
     - Executes real JS (solves SPA / client-rendered 0-result problem), intercepts live XHR/Fetch
       JSON API responses automatically, paginates across pages, and parses rendered DOM cards.
     - Falls back to direct AllJobs API/HTML fetch if Playwright is unavailable.
  2. Layer 2 — Public Certificate Transparency Log (`crt.sh`) for `%.teletalk.com.bd`:
     - Automatically discovers brand-new official Teletalk recruitment subdomains issued in the
       last 120 days (district offices, tax zones, ministries, directorates) with zero manual list.
  3. Layer 3 — Parallel Deep Official Portal Verification (`https://<sub>.teletalk.com.bd/`):
     - Follows HTML meta-refresh & JS redirects (e.g., `/acc_2026/`, `/home.php`).
     - Probes `/apply.php` when homepage lacks text deadline (catches portals like `msw` whose
       deadlines are inside PDFs by verifying live selectable post radio buttons on `apply.php`!).
     - Cleans titles (strips `| Powered By Teletalk`), extracts dates, post counts & direct URLs.
  4. Layer 4 — Safe Merge, BDT (UTC+6) Expiry Guard & FCM HTTP v1 Push:
     - Preserves `pinned-circulars.json`, keeps ALLJOBS pinned #1 (`AJ`), supports up to 120
       active circulars & 25 notifications, tracks sent pushes in `notified_history.json`,
       and sends clean Bangla FCM push to topic `abedonsathi_circulars`.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import html as html_lib
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import requests
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    requests = None  # type: ignore

try:
    from bs4 import BeautifulSoup
except Exception:
    BeautifulSoup = None  # type: ignore

# ==================== PATHS & SETTINGS ====================
SCRIPT_PATH = Path(__file__).resolve()
ROOT_DIR = SCRIPT_PATH.parent.parent if SCRIPT_PATH.parent.name == "scripts" else SCRIPT_PATH.parent
OUTPUT_PATH = ROOT_DIR / "circulars.json"
PINNED_PATH = ROOT_DIR / "pinned-circulars.json"
HISTORY_PATH = ROOT_DIR / "notified_history.json"

BD_TZ = datetime.timezone(datetime.timedelta(hours=6))
MAX_CIRCULARS = 120
MAX_NOTIFICATIONS = 25
REQUEST_TIMEOUT = 15
PROBE_TIMEOUT = 7
PROBE_WORKERS = 24
MAX_DISCOVERED_SUBS = 220

FCM_TOPIC = "abedonsathi_circulars"
FCM_CHANNEL_ID = "abedon_circulars"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SEARCH_API_BASE = "https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword="
EXTRA_API_ENDPOINTS = [
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/government",
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/govt",
    "https://alljobs.teletalk.com.bd/api/v1/government-jobs",
    "https://alljobs.teletalk.com.bd/api/v1/jobs/government",
]
ALLJOBS_GOVT_URL = "https://alljobs.teletalk.com.bd/jobs/government"

IGNORED_SUBDOMAINS = {
    "alljobs", "www", "mail", "webmail", "smtp", "ftp", "ns1", "ns2", "cpanel",
    "vas", "my", "care", "support", "help", "portal", "login", "api", "cdn",
    "static", "assets", "media", "img", "images", "files", "download", "test",
    "dev", "staging", "demo", "old", "backup", "teletalk", "corporate", "eshop",
    "selfcare", "recharge", "pay", "payment", "sms", "otp", "career", "job", "govt", "bd",
    "vas1", "vas2", "portal2", "uat", "beta", "admin", "status", "m", "mobile",
}

# Known official Bangla & English names for major Teletalk agencies
KNOWN_ORGS: Dict[str, Tuple[str, str]] = {
    "katax": ("কর কমিশনারের কার্যালয়, কর আপিল অঞ্চল-খুলনা (KATAX)", "Taxes Appeal Zone, Khulna (KATAX)"),
    "msw": ("সমাজকল্যাণ মন্ত্রণালয় (MSW)", "Ministry of Social Welfare (MSW)"),
    "ndr": ("জাতীয় নিরাপত্তা গোয়েন্দা (NSI)", "National Security Intelligence (NSI)"),
    "nsi": ("জাতীয় নিরাপত্তা গোয়েন্দা অধিদপ্তর (NSI)", "National Security Intelligence (NSI)"),
    "dpe": ("প্রাথমিক শিক্ষা অধিদপ্তর (DPE)", "Directorate of Primary Education (DPE)"),
    "dgfood": ("খাদ্য অধিদপ্তর (DGFOOD)", "Directorate General of Food (DGFOOD)"),
    "acc": ("দুর্নীতি দমন কমিশন (ACC)", "Anti-Corruption Commission (ACC)"),
    "br": ("বাংলাদেশ রেলওয়ে (BR)", "Bangladesh Railway (BR)"),
    "dgbpo": ("বাংলাদেশ ডাক বিভাগ (DGBPO)", "Bangladesh Post Office (DGBPO)"),
    "bcs": ("বাংলাদেশ সরকারি কর্ম কমিশন (BCS)", "Bangladesh Public Service Commission (BCS)"),
    "bpsc": ("বাংলাদেশ সরকারি কর্ম কমিশন (BPSC)", "Bangladesh Public Service Commission (BPSC)"),
    "ntrca": ("বেসরকারি শিক্ষক নিবন্ধন ও প্রত্যয়ন কর্তৃপক্ষ (NTRCA)", "NTRCA Teacher Registration"),
    "lged": ("স্থানীয় সরকার প্রকৌশল অধিদপ্তর (LGED)", "Local Government Engineering Dept (LGED)"),
    "dghs": ("স্বাস্থ্য অধিদপ্তর (DGHS)", "Directorate General of Health Services (DGHS)"),
    "dgfp": ("পরিবার পরিকল্পনা অধিদপ্তর (DGFP)", "Directorate General of Family Planning (DGFP)"),
    "dshe": ("মাধ্যমিক ও উচ্চশিক্ষা অধিদপ্তর (DSHE)", "Directorate of Secondary & Higher Education (DSHE)"),
    "dss": ("সমাজসেবা অধিদপ্তর (DSS)", "Department of Social Services (DSS)"),
    "bbs": ("বাংলাদেশ পরিসংখ্যান ব্যুরো (BBS)", "Bangladesh Bureau of Statistics (BBS)"),
    "bwdb": ("বাংলাদেশ পানি উন্নয়ন বোর্ড (BWDB)", "Bangladesh Water Development Board (BWDB)"),
    "breb": ("বাংলাদেশ পল্লী বিদ্যুতায়ন বোর্ড (BREB)", "Bangladesh Rural Electrification Board (BREB)"),
    "bpdb": ("বাংলাদেশ বিদ্যুৎ উন্নয়ন বোর্ড (BPDB)", "Bangladesh Power Development Board (BPDB)"),
    "rhd": ("সড়ক ও জনপথ অধিদপ্তর (RHD)", "Roads and Highways Department (RHD)"),
    "pwd": ("গণপূর্ত অধিদপ্তর (PWD)", "Public Works Department (PWD)"),
    "dphe": ("জনস্বাস্থ্য প্রকৌশল অধিদপ্তর (DPHE)", "Dept. of Public Health Engineering (DPHE)"),
    "dae": ("কৃষি সম্প্রসারণ অধিদপ্তর (DAE)", "Department of Agricultural Extension (DAE)"),
    "dls": ("প্রাণিসম্পদ অধিদপ্তর (DLS)", "Department of Livestock Services (DLS)"),
    "dof": ("মৎস্য অধিদপ্তর (DOF)", "Department of Fisheries (DOF)"),
    "dyd": ("যুব উন্নয়ন অধিদপ্তর (DYD)", "Department of Youth Development (DYD)"),
    "dwa": ("মহিলা বিষয়ক অধিদপ্তর (DWA)", "Department of Women Affairs (DWA)"),
    "bmet": ("জনশক্তি কর্মসংস্থান ও প্রশিক্ষণ ব্যুরো (BMET)", "Bureau of Manpower Employment & Training (BMET)"),
    "bforest": ("বন অধিদপ্তর (Bangladesh Forest Dept)", "Bangladesh Forest Department"),
    "fire": ("ফায়ার সার্ভিস ও সিভিল ডিফেন্স (FSCD)", "Fire Service and Civil Defence"),
    "police": ("বাংলাদেশ পুলিশ", "Bangladesh Police"),
    "ansarvdp": ("বাংলাদেশ আনসার ও গ্রাম প্রতিরক্ষা বাহিনী", "Bangladesh Ansar & VDP"),
    "jail": ("কারা অধিদপ্তর (Bangladesh Jail)", "Department of Prisons (Bangladesh Jail)"),
    "caab": ("বাংলাদেশ বেসামরিক বিমান চলাচল কর্তৃপক্ষ (CAAB)", "Civil Aviation Authority of Bangladesh (CAAB)"),
    "biwta": ("বাংলাদেশ অভ্যন্তরীণ নৌ-পরিবহন কর্তৃপক্ষ (BIWTA)", "Bangladesh Inland Water Transport Authority (BIWTA)"),
    "brtc": ("বাংলাদেশ সড়ক পরিবহন কর্পোরেশন (BRTC)", "Bangladesh Road Transport Corporation (BRTC)"),
    "bscic": ("বাংলাদেশ ক্ষুদ্র ও কুটির শিল্প কর্পোরেশন (BSCIC)", "BSCIC Recruitment"),
    "pgcb": ("পাওয়ার গ্রিড বাংলাদেশ (PGCB)", "Power Grid Bangladesh PLC (PGCB)"),
    "desco": ("ঢাকা ইলেকট্রিক সাপ্লাই কোম্পানি (DESCO)", "DESCO Recruitment"),
    "dpdc": ("ঢাকা পাওয়ার ডিস্ট্রিবিউশন কোম্পানি (DPDC)", "DPDC Recruitment"),
    "nesco": ("নর্দান ইলেকট্রিসিটি সাপ্লাই কোম্পানি (NESCO)", "NESCO Recruitment"),
    "wzpdcl": ("ওয়েস্ট জোন পাওয়ার ডিস্ট্রিবিউশন (WZPDCL)", "WZPDCL Recruitment"),
    "btcl": ("বাংলাদেশ টেলিকমিউনিকেশন্স কোম্পানি (BTCL)", "BTCL Recruitment"),
    "bteab": ("বাংলাদেশ চা বোর্ড / BTEAB", "BTEAB Teletalk Portal"),
    "nbr": ("জাতীয় রাজস্ব বোর্ড (NBR)", "National Board of Revenue (NBR)"),
    "dip": ("ইমিগ্রেশন ও পাসপোর্ট অধিদপ্তর (DIP)", "Department of Immigration & Passports (DIP)"),
    "dnc": ("মাদকদ্রব্য নিয়ন্ত্রণ অধিদপ্তর (DNC)", "Department of Narcotics Control (DNC)"),
    "mopa": ("জনপ্রশাসন মন্ত্রণালয় (MOPA)", "Ministry of Public Administration (MOPA)"),
    "mora": ("ধর্ম বিষয়ক মন্ত্রণালয় (MORA)", "Ministry of Religious Affairs (MORA)"),
    "mod": ("প্রতিরক্ষা মন্ত্রণালয় (MOD)", "Ministry of Defence (MOD)"),
    "mof": ("অর্থ মন্ত্রণালয় (MOF)", "Ministry of Finance (MOF)"),
    "mol": ("ভূমি মন্ত্রণালয় (MOL)", "Ministry of Land (MOL)"),
    "minlandir": ("ভূমি মন্ত্রণালয় (MINLANDIR)", "Ministry of Land (MINLANDIR)"),
    "moa": ("কৃষি মন্ত্রণালয় (MOA)", "Ministry of Agriculture (MOA)"),
    "cga": ("হিসাব মহানিয়ন্ত্রকের কার্যালয় (CGA)", "Controller General of Accounts (CGA)"),
    "barc": ("বাংলাদেশ কৃষি গবেষণা কাউন্সিল (BARC)", "Bangladesh Agricultural Research Council (BARC)"),
    "bari": ("বাংলাদেশ কৃষি গবেষণা ইনস্টিটিউট (BARI)", "Bangladesh Agricultural Research Institute (BARI)"),
    "brri": ("বাংলাদেশ ধান গবেষণা ইনস্টিটিউট (BRRI)", "Bangladesh Rice Research Institute (BRRI)"),
    "bcsir": ("বাংলাদেশ বিজ্ঞান ও শিল্প গবেষণা পরিষদ (BCSIR)", "BCSIR Recruitment"),
    "badc": ("বাংলাদেশ কৃষি উন্নয়ন কর্পোরেশন (BADC)", "Bangladesh Agricultural Development Corp (BADC)"),
    "erlb": ("ইস্টার্ন রিফাইনারি লিমিটেড (ERLB)", "Eastern Refinery Limited (ERLB)"),
    "gsb": ("বাংলাদেশ ভূতাত্ত্বিক জরিপ অধিদপ্তর (GSB)", "Geological Survey of Bangladesh (GSB)"),
}

WATCHLIST_SUBDOMAINS = sorted(KNOWN_ORGS.keys())

ALLJOBS_PINNED_RECORD = {
    "badge": "AJ",
    "domain": "alljobs.teletalk.com.bd",
    "url": "https://alljobs.teletalk.com.bd/",
    "code": "ALLJOBS",
    "bnTitle": "AllJobs Teletalk (অলজবস পোর্টাল)",
    "enTitle": "AllJobs Teletalk Official Portal",
    "bnSub": "সকল সরকারি চাকরির মূল পোর্টাল • alljobs.teletalk.com.bd",
    "enSub": "Master BD govt job portal • alljobs.teletalk.com.bd",
    "startDate": "",
    "deadline": "",
    "posts": 0,
    "pinned": True,
    "isUpcoming": False,
    "isLive": False,
}

# ==================== TEXT, DATE & URL HELPERS ====================
BN_TO_EN = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
EN_TO_BN = str.maketrans("0123456789", "০১২৩৪৫৬৭৮৯")
BN_MONTHS = ["", "জানু", "ফেব্রু", "মার্চ", "এপ্রি", "মে", "জুন", "জুলা", "আগ", "সেপ্টে", "অক্টো", "নভে", "ডিসে"]
EN_MONTHS = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

MONTH_NAME_MAP = {
    "jan": 1, "january": 1, "জানুয়ারি": 1, "জানুয়ারি": 1, "জানু": 1,
    "feb": 2, "february": 2, "ফেব্রুয়ারি": 2, "ফেব্রুয়ারি": 2, "ফেব": 2, "ফেব্রু": 2,
    "mar": 3, "march": 3, "মার্চ": 3,
    "apr": 4, "april": 4, "এপ্রিল": 4, "এপ্রি": 4,
    "may": 5, "মে": 5,
    "jun": 6, "june": 6, "জুন": 6,
    "jul": 7, "july": 7, "জুলাই": 7, "জুলা": 7,
    "aug": 8, "august": 8, "আগস্ট": 8, "আগষ্ট": 8, "আগ": 8,
    "sep": 9, "sept": 9, "september": 9, "সেপ্টেম্বর": 9, "সেপ্টে": 9,
    "oct": 10, "october": 10, "অক্টোবর": 10, "অক্টো": 10,
    "nov": 11, "november": 11, "নভেম্বর": 11, "নভে": 11,
    "dec": 12, "december": 12, "ডিসেম্বর": 12, "ডিসে": 12,
}

TELETALK_URL_RE = re.compile(
    r"https?://([a-z0-9][a-z0-9-]{0,30})\.teletalk\.com\.bd(?:/[^\s\"'<>)\]]*)?",
    re.IGNORECASE,
)

SSL_RELAXED = ssl.create_default_context()
SSL_RELAXED.check_hostname = False
SSL_RELAXED.verify_mode = ssl.CERT_NONE


def to_en_digits(s: str) -> str:
    return (s or "").translate(BN_TO_EN)


def to_bn_digits(s: Any) -> str:
    return str(s).translate(EN_TO_BN)


def is_trusted_url(raw_url: str) -> bool:
    if not raw_url or not isinstance(raw_url, str):
        return False
    try:
        u = urllib.parse.urlparse(raw_url.strip())
        if u.scheme not in ("http", "https"):
            return False
        host = (u.hostname or "").lower()
        return host == "teletalk.com.bd" or host.endswith(".teletalk.com.bd") or host.endswith(".gov.bd")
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
    if not is_trusted_url(s):
        return ""
    if s.lower().startswith("http://") and ".teletalk.com.bd" in s.lower():
        s = "https://" + s[7:]
    return s


def extract_teletalk_subdomain(raw_url: str) -> str:
    try:
        host = (urllib.parse.urlparse(raw_url).hostname or "").lower().strip()
        if not host.endswith(".teletalk.com.bd"):
            return ""
        sub = host[: -len(".teletalk.com.bd")]
        if "." in sub or not sub or sub in IGNORED_SUBDOMAINS:
            return ""
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}", sub):
            return ""
        return sub
    except Exception:
        return ""


def is_blocked_non_circular_url(raw_url: str) -> bool:
    """
    Rejects non-recruitment corporate/utility Teletalk hosts such as www.teletalk.com.bd,
    teletalk.com.bd, my.teletalk.com.bd, vas.teletalk.com.bd, or generic alljobs root links
    so footer/navbar links can NEVER sneak into circulars.json.
    """
    if not raw_url:
        return True
    try:
        u = urllib.parse.urlparse(raw_url.strip())
        host = (u.hostname or "").lower().strip()
        path = (u.path or "").lower().strip()
        if not host:
            return True
        if host in ("teletalk.com.bd", "www.teletalk.com.bd"):
            return True
        if host == "alljobs.teletalk.com.bd":
            # Only allow specific job detail pages; root/list pages are handled by ALLJOBS_PINNED_RECORD
            return not bool(re.search(r"/jobs/government/\d+", path))
        if host.endswith(".teletalk.com.bd"):
            sub = host[: -len(".teletalk.com.bd")]
            if "." in sub or not sub or sub in IGNORED_SUBDOMAINS:
                return True
        return False
    except Exception:
        return True


def clean_text(val: Any) -> str:
    if val is None or isinstance(val, (dict, list, bool)):
        return ""
    s = html_lib.unescape(str(val))
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def clean_org_title(raw: str) -> str:
    t = clean_text(raw)
    t = re.sub(r"\s*\|\s*Powered\s+By\s+Teletalk.*$", "", t, flags=re.I)
    t = re.sub(r"\s*[-|:]\s*(?:Teletalk\s*Bangladesh.*|Teletalk|Home|Online\s*Application.*)$", "", t, flags=re.I)
    return t.strip(" -|:")


def extract_code(title: str, explicit_code: str = "", url: str = "") -> str:
    if explicit_code:
        c = re.sub(r"[^A-Za-z0-9]", "", str(explicit_code)).upper()
        if 2 <= len(c) <= 14 and not c.isdigit():
            return c
    if url:
        sub = extract_teletalk_subdomain(url)
        if sub:
            return re.sub(r"[^A-Za-z0-9]", "", sub).upper()[:14]
    matches = re.findall(r"\(([A-Za-z0-9\s._-]{2,18})\)", title or "")
    for m in reversed(matches):
        cand = re.sub(r"[^A-Za-z0-9]", "", m).upper()
        if 2 <= len(cand) <= 14 and not cand.isdigit():
            return cand
    words = [
        w for w in re.findall(r"[A-Za-z]+", title or "")
        if w.lower() not in ("of", "the", "and", "for", "in", "office", "ministry", "directorate", "department", "bangladesh")
    ]
    if words:
        return "".join(w[0] for w in words[:4]).upper()[:14]
    return "JOB"


def make_badge(code: str, title: str = "") -> str:
    c = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
    if c == "ALLJOBS":
        return "AJ"
    if len(c) >= 2:
        return c[:3] if len(c) == 3 else c[:2]
    letters = re.findall(r"[A-Za-z]", title or "")
    if len(letters) >= 2:
        return (letters[0] + letters[1]).upper()
    return "JB"


def _valid_date_iso(y: int, mo: int, d: int) -> str:
    if not (2024 <= y <= 2033 and 1 <= mo <= 12 and 1 <= d <= 31):
        return ""
    try:
        return datetime.date(y, mo, d).isoformat()
    except ValueError:
        return ""


def parse_iso_date(raw: Any) -> str:
    if not raw or isinstance(raw, (dict, list, bool)):
        return ""
    s = to_en_digits(clean_text(raw))
    if not s:
        return ""

    m = re.search(r"\b(20\d{2})[-/.](\d{1,2})[-/.](\d{1,2})\b", s)
    if m:
        res = _valid_date_iso(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        if res:
            return res

    month_pat = "|".join(sorted(MONTH_NAME_MAP.keys(), key=len, reverse=True))
    m = re.search(rf"\b(\d{{1,2}})\s*(?:st|nd|rd|th)?[\s,.-]+({month_pat})[\s,.-]+(20\d{{2}})\b", s, re.I)
    if m:
        mon = MONTH_NAME_MAP.get(m.group(2).lower(), 0)
        res = _valid_date_iso(int(m.group(3)), mon, int(m.group(1)))
        if res:
            return res

    m = re.search(rf"\b({month_pat})[\s,.-]+(\d{{1,2}})(?:st|nd|rd|th)?[\s,.-]+(20\d{{2}})\b", s, re.I)
    if m:
        mon = MONTH_NAME_MAP.get(m.group(1).lower(), 0)
        res = _valid_date_iso(int(m.group(3)), mon, int(m.group(2)))
        if res:
            return res

    m = re.search(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](20\d{2})\b", s)
    if m:
        res = _valid_date_iso(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        if res:
            return res

    return ""


def extract_dates_from_text(text: str, today_bd: datetime.date) -> Tuple[str, str]:
    if not text:
        return "", ""
    s = to_en_digits(clean_text(text))
    start_date = ""
    deadline = ""

    dl_re = re.compile(
        r"(?:deadline|last\s*date|closing\s*date|ends?\s*(?:on|date)?|application\s*end|"
        r"আবেদনের\s*শেষ\s*(?:তারিখ|সময়|সময়)|শেষ\s*তারিখ)\s*[:ঃ\-–]?\s*([^\n;|]{4,42})",
        re.I,
    )
    for m in dl_re.finditer(s):
        d = parse_iso_date(m.group(1))
        if d:
            deadline = d
            break

    st_re = re.compile(
        r"(?:start\s*date|application\s*start|starts?\s*(?:on|from)?|"
        r"আবেদন\s*শুরু|শুরুর\s*তারিখ)\s*[:ঃ\-–]?\s*([^\n;|]{4,42})",
        re.I,
    )
    for m in st_re.finditer(s):
        d = parse_iso_date(m.group(1))
        if d:
            start_date = d
            break

    if not deadline:
        all_dates: List[str] = []
        month_pat = "|".join(sorted(MONTH_NAME_MAP.keys(), key=len, reverse=True))
        for pat in (
            r"\b20\d{2}[-/.]\d{1,2}[-/.]\d{1,2}\b",
            rf"\b\d{{1,2}}\s*(?:st|nd|rd|th)?[\s,.-]+(?:{month_pat})[\s,.-]+20\d{{2}}\b",
            rf"\b(?:{month_pat})[\s,.-]+\d{{1,2}}(?:st|nd|rd|th)?[\s,.-]+20\d{{2}}\b",
            r"\b\d{1,2}[-/.]\d{1,2}[-/.]20\d{2}\b",
        ):
            for m in re.finditer(pat, s, re.I):
                d = parse_iso_date(m.group(0))
                if d and d not in all_dates:
                    all_dates.append(d)
        today_iso = today_bd.isoformat()
        max_future = (today_bd + datetime.timedelta(days=180)).isoformat()
        future_dates = sorted(d for d in all_dates if today_iso <= d <= max_future)
        if future_dates:
            deadline = future_dates[-1]
            if not start_date:
                earlier = sorted(d for d in all_dates if d < deadline)
                if earlier:
                    start_date = earlier[-1]

    if start_date and deadline and start_date > deadline:
        start_date = ""
    return start_date, deadline


def extract_post_count(text: str) -> int:
    if not text:
        return 0
    s = to_en_digits(clean_text(text))
    for pat in (
        r"(?:পদ\s*সংখ্যা|মোট\s*পদ|vacanc(?:y|ies)|total\s*posts?|openings?)\s*[:ঃ\-–]?\s*(\d{1,5})",
        r"(\d{1,5})\s*(?:টি\s*পদে|পদে|টি\s*পদ|posts?|vacancies|openings?)",
    ):
        m = re.search(pat, s, re.I)
        if m:
            n = int(m.group(1))
            if 1 <= n <= 50000:
                return n
    return 0


def is_expired(iso_date: str, today: datetime.date) -> bool:
    if not iso_date:
        return False
    try:
        return datetime.date.fromisoformat(iso_date) < today
    except ValueError:
        return False


def format_date_bn(iso_date: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_date)
        return f"{str(dt.day).translate(EN_TO_BN)} {BN_MONTHS[dt.month]}"
    except Exception:
        return iso_date


def format_date_en(iso_date: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_date)
        return f"{dt.day} {EN_MONTHS[dt.month]}"
    except Exception:
        return iso_date


def http_get_with_final_url(
    url: str,
    accept: str = "text/html,application/xhtml+xml,*/*",
    timeout: int = REQUEST_TIMEOUT,
    retries: int = 1,
) -> Tuple[Optional[str], str]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": accept,
        "Accept-Language": "bn-BD,bn;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": "https://alljobs.teletalk.com.bd/jobs/government",
    }
    for attempt in range(retries + 1):
        try:
            if requests is not None:
                resp = requests.get(url, headers=headers, timeout=timeout, verify=False, allow_redirects=True)
                if resp.status_code >= 400:
                    return None, url
                resp.encoding = resp.encoding or "utf-8"
                return resp.text[:2_500_000], resp.url
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_RELAXED) as resp:
                status = getattr(resp, "status", 200)
                if status and status >= 400:
                    return None, url
                raw = resp.read(2_500_000)
                charset = resp.headers.get_content_charset() or "utf-8"
                return raw.decode(charset, errors="replace"), resp.geturl()
        except Exception:
            if attempt < retries:
                time.sleep(0.5 * (attempt + 1))
    return None, url


def http_get_text(
    url: str,
    accept: str = "application/json, text/plain, */*",
    timeout: int = REQUEST_TIMEOUT,
    retries: int = 1,
) -> Optional[str]:
    text, _ = http_get_with_final_url(url, accept=accept, timeout=timeout, retries=retries)
    return text


# ==================== JSON EXTRACTION HELPERS (FOR ALLJOBS API / PLAYWRIGHT XHR) ====================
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
    score = min(len(dicts), 50)
    if any(bad in p for bad in ("private", "ngo", "corporate", "district", "division", "menu", "banner", "faq", "slider", "footer", "blog", "article", "course", "prep", "study", "quiz", "mcq", "tip", "lesson", "chapter", "topic")):
        score -= 300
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


def find_job_lists_in_json(obj: Any, path: str = "root", out: Optional[list] = None) -> list:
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


def parse_job_item(raw: dict) -> Optional[dict]:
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
    title_en = clean_org_title(org_en or post_en)

    title_bn = clean_org_title(_pick_first(flat, (
        "organizationNameBn", "organization_name_bn", "orgNameBn", "org_name_bn",
        "companyNameBn", "company_name_bn", "bnTitle", "bn_title", "titleBn", "title_bn",
        "nameBn", "name_bn", "organization_nameBn", "company_nameBn",
    )))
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

    if not explicit_url:
        m_tt = TELETALK_URL_RE.search(json.dumps(raw, ensure_ascii=False))
        if m_tt and extract_teletalk_subdomain(m_tt.group(0)):
            explicit_url = normalize_url(m_tt.group(0))

    org_id = ""
    for ik in ("organizationId", "organization_id", "companyId", "company_id", "employerId", "id", "circularId", "circular_id"):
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
            m_num = re.search(r"\d+", to_en_digits(str(val)))
            if m_num:
                posts = int(m_num.group(0))
                break

    start_date = ""
    for sk in ("applicationStartDate", "application_start_date", "startDate", "start_date", "applyStartDate"):
        sd = parse_iso_date(flat.get(sk))
        if sd:
            start_date = sd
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

    # Reject blog/study/preparation articles that have neither a direct agency portal nor a deadline/opening count
    has_direct_sub = bool(extract_teletalk_subdomain(explicit_url))
    if not has_direct_sub and not deadline and posts <= 0:
        return None
    if not has_direct_sub and not org_en and re.search(r"^(?:how\s+do\s+you|how\s+to\s+|what\s+is\s+)", title_en, re.I):
        return None

    subtitle_hint = post_en if (org_en and post_en and post_en.lower() != org_en.lower()) else ""
    return {
        "enTitle": title_en[:125],
        "bnTitle": title_bn[:125],
        "postHint": subtitle_hint[:80],
        "code": code,
        "explicitUrl": explicit_url,
        "alljobsUrl": alljobs_url or ALLJOBS_GOVT_URL,
        "posts": posts,
        "startDate": start_date,
        "deadline": deadline,
        "source": "alljobs",
    }


def extract_jobs_from_json_payload(data: Any, source_label: str) -> List[dict]:
    candidates = find_job_lists_in_json(data)
    candidates.sort(key=lambda x: x[0], reverse=True)
    for score, path, lst in candidates:
        if score < 10:
            continue
        parsed = []
        for raw in lst:
            item = parse_job_item(raw)
            if item:
                parsed.append(item)
        if parsed:
            print(f"[OK] Extracted {len(parsed)} circulars from {source_label} (path={path}, score={score}).")
            return parsed
    return []


# ==================== LAYER 1: PLAYWRIGHT REAL BROWSER ALLJOBS SCRAPER ====================
def fetch_alljobs_with_playwright(today_bd: datetime.date) -> List[dict]:
    """
    Launches headless Chromium via Playwright on AllJobs Teletalk:
    - Intercepts JSON XHR/Fetch responses from ANY non-tracker backend host
      (including separate API subdomains like api.alljobs.teletalk.com.bd or external backends).
    - Opens homepage first, clicks GOVERNMENT JOBS card (matching real user flow),
      and also visits /jobs/government directly.
    - Extracts both live JSON payloads and rendered DOM job cards/links.
    """
    try:
        from playwright.sync_api import sync_playwright
    except Exception:
        print("[INFO] Playwright not installed — falling back to HTTP API probe.")
        return []

    collected: List[dict] = []
    seen_keys: Set[Tuple[str, str]] = set()
    intercepted_json_urls: List[str] = []
    SKIP_XHR_HOSTS = (
        "google-analytics.com", "googletagmanager.com", "doubleclick.net",
        "facebook.net", "clarity.ms", "fonts.googleapis.com",
    )
    SKIP_XHR_PATHS = (
        "blog", "article", "course", "prep", "study", "quiz", "mcq", "model-test",
        "career", "tip", "news", "video", "book", "syllabus", "subject", "topic",
        "chapter", "lesson", "faq", "banner", "slider", "testimonial", "private",
    )

    def add_items(items: List[dict]) -> None:
        for it in items:
            dl = it.get("deadline", "")
            if dl and is_expired(dl, today_bd):
                continue
            k = (it.get("code", "").upper(), it.get("enTitle", "").lower()[:50])
            if k not in seen_keys:
                seen_keys.add(k)
                collected.append(it)

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"],
            )
            context = browser.new_context(
                user_agent=USER_AGENT,
                ignore_https_errors=True,
                viewport={"width": 1280, "height": 900},
                locale="en-US",
            )
            page = context.new_page()

            def route_filter(route):
                if route.request.resource_type in ("image", "media", "font"):
                    route.abort()
                else:
                    route.continue_()

            page.route("**/*", route_filter)

            def on_response(resp):
                try:
                    if resp.status >= 400:
                        return
                    u = resp.url
                    ul = u.lower()
                    if any(sk in ul for sk in SKIP_XHR_HOSTS) or any(sp in ul for sp in SKIP_XHR_PATHS):
                        return
                    if resp.request.resource_type not in ("xhr", "fetch", "document"):
                        return
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "json" not in ct and "/api" not in ul and "job" not in ul:
                        return
                    txt_body = resp.text()
                    if not txt_body or txt_body.lstrip()[:1] not in ("{", "["):
                        return
                    data = json.loads(txt_body)
                    if len(intercepted_json_urls) < 12:
                        intercepted_json_urls.append(u[:120])
                    pu = urllib.parse.urlparse(u)
                    items = extract_jobs_from_json_payload(data, f"playwright_xhr:{pu.netloc}{pu.path}")
                    if items:
                        add_items(items)
                except Exception:
                    pass

            page.on("response", on_response)

            # Step 1: Open AllJobs homepage and click GOVERNMENT JOBS card (triggers real SPA API)
            print("[INFO] Layer 1 (Playwright): Opening https://alljobs.teletalk.com.bd/ ...")
            try:
                page.goto("https://alljobs.teletalk.com.bd/", wait_until="domcontentloaded", timeout=30000)
                try:
                    page.wait_for_load_state("networkidle", timeout=14000)
                except Exception:
                    page.wait_for_timeout(5000)
                clicked_govt = page.evaluate("""() => {
                    const els = Array.from(document.querySelectorAll('a, button, div, span, h2, h3, p'));
                    for (const el of els) {
                        const txt = (el.innerText || '').trim().toUpperCase();
                        if (txt === 'GOVERNMENT JOBS' || (txt.includes('GOVERNMENT JOBS') && txt.length < 40)) {
                            const clickable = el.closest('a, button, [role="button"], .card, [class*="card"]') || el;
                            clickable.click();
                            return true;
                        }
                    }
                    return false;
                }""")
                if clicked_govt:
                    print("[INFO] Clicked GOVERNMENT JOBS on AllJobs homepage; waiting for job list...")
                    try:
                        page.wait_for_load_state("networkidle", timeout=15000)
                    except Exception:
                        page.wait_for_timeout(5000)
            except Exception as home_exc:
                print(f"[WARN] Playwright homepage step note: {home_exc}")

            # Step 2: If still on homepage or got few items, directly open /jobs/government
            if len(collected) < 3 and "/jobs/government" not in (page.url or "").lower():
                try:
                    page.goto(ALLJOBS_GOVT_URL, wait_until="domcontentloaded", timeout=30000)
                    try:
                        page.wait_for_load_state("networkidle", timeout=14000)
                    except Exception:
                        page.wait_for_timeout(5000)
                except Exception as nav_exc:
                    print(f"[WARN] Playwright /jobs/government note: {nav_exc}")

            # Step 3: Scroll & step through pagination up to 8 pages
            for _ in range(8):
                try:
                    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                    page.wait_for_timeout(1200)
                    clicked = page.evaluate("""() => {
                        const btns = Array.from(document.querySelectorAll('button, a'));
                        for (const b of btns) {
                            if (b.disabled || b.getAttribute('aria-disabled') === 'true') continue;
                            const txt = (b.innerText || b.getAttribute('aria-label') || '').trim().toLowerCase();
                            if (/^(next|next page|load more|show more|more jobs|»|›|>)$/.test(txt)) {
                                const r = b.getBoundingClientRect();
                                if (r.width > 10 && r.height > 10) { b.click(); return true; }
                            }
                        }
                        return false;
                    }""")
                    if not clicked:
                        break
                    page.wait_for_timeout(2000)
                except Exception:
                    break

            # Step 4: Broad rendered DOM link/card extraction
            try:
                cur_url = page.url or ""
                dom_cards = page.evaluate("""() => {
                    const out = [];
                    const seen = new Set();
                    const anchors = Array.from(document.querySelectorAll('a[href]'));
                    for (const a of anchors) {
                        if (a.closest('footer, header, nav')) continue;
                        const href = a.href || '';
                        if (!href || seen.has(href)) continue;
                        if (/^https?:\/\/(?:www\.|my\.|vas\.|care\.|corporate\.|selfcare\.)?teletalk\.com\.bd(?:\/|$)/i.test(href)) continue;
                        const isJob = /\/(?:jobs|job|circular|government|govt)\/[a-z0-9_-]{2,}/i.test(href) ||
                            (/^https?:\/\/[a-z0-9-]+\.teletalk\.com\.bd/i.test(href) && !/(?:alljobs|www)\.teletalk\.com\.bd/i.test(href));
                        if (!isJob) continue;
                        if (/\/(?:login|register|signup|profile|about|contact|faq|privacy|terms)/i.test(href)) continue;
                        seen.add(href);
                        let card = a.closest('article, tr, li, .card, [class*="card"], [class*="job"], div') || a;
                        if (card && (card.innerText || '').length > 650 && a.parentElement) card = a.parentElement;
                        out.push({
                            href,
                            linkText: (a.innerText || '').trim(),
                            cardText: (card ? (card.innerText || '') : '').trim().slice(0, 500)
                        });
                    }
                    return out;
                }""") or []

                dom_items: List[dict] = []
                for c in dom_cards:
                    href = normalize_url(c.get("href") or "")
                    if not href or is_blocked_non_circular_url(href):
                        continue
                    card_txt = clean_text(c.get("cardText") or "")
                    link_txt = clean_text(c.get("linkText") or "")
                    title = link_txt
                    if not title or title.lower() in ("view job", "apply", "apply now", "details", "see openings", "view", "view details"):
                        first_line = (c.get("cardText") or "").split("\n")[0].strip()
                        title = clean_org_title(first_line)
                    title = clean_org_title(title)
                    if len(title) < 4:
                        continue
                    st, dl = extract_dates_from_text(card_txt, today_bd)
                    if dl and is_expired(dl, today_bd):
                        continue
                    sub = extract_teletalk_subdomain(href)
                    code = sub.upper()[:14] if sub else extract_code(title, "", href)
                    dom_items.append({
                        "enTitle": title[:125],
                        "bnTitle": title[:125],
                        "postHint": "",
                        "code": code,
                        "explicitUrl": href if sub else "",
                        "alljobsUrl": href,
                        "posts": extract_post_count(card_txt),
                        "startDate": st,
                        "deadline": dl,
                        "source": "playwright_dom",
                    })
                if dom_items:
                    print(f"[OK] Playwright DOM pass captured {len(dom_items)} job link(s) on {cur_url}")
                    add_items(dom_items)
            except Exception as dom_exc:
                print(f"[WARN] Playwright DOM extract note: {dom_exc}")

            browser.close()
    except Exception as exc:
        print(f"[WARN] Playwright AllJobs pass failed: {exc}")

    if intercepted_json_urls:
        print(f"[DEBUG] Playwright JSON endpoints seen: {intercepted_json_urls[:6]}")
    print(f"[INFO] Layer 1 (Playwright) intercepted {len(intercepted_json_urls)} JSON resp(s), total candidates: {len(collected)}")
    return collected


def fetch_alljobs_http_fallback() -> List[dict]:
    for ep in [SEARCH_API_BASE] + EXTRA_API_ENDPOINTS:
        body = http_get_text(ep, timeout=12, retries=0)
        if not body or body.lstrip()[:1] not in ("{", "["):
            continue
        try:
            items = extract_jobs_from_json_payload(json.loads(body), ep)
            if items:
                return items
        except Exception:
            continue
    return []


# ==================== LAYER 2: RESILIENT MULTI-SOURCE SUBDOMAIN DISCOVERY ====================
def _extract_valid_sub_from_host(raw_host: str) -> str:
    host = (raw_host or "").strip().lower().lstrip("*.")
    if not host.endswith(".teletalk.com.bd"):
        return ""
    sub = host[: -len(".teletalk.com.bd")]
    if "." in sub or not sub or sub in IGNORED_SUBDOMAINS:
        return ""
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,30}", sub):
        return ""
    return sub


def discover_subdomains_multi_source(today_bd: datetime.date) -> List[str]:
    """
    Discovers official *.teletalk.com.bd subdomains from 4 independent free public indexes
    so if crt.sh is rate-limited/down, CertSpotter / Wayback CDX / HackerTarget still succeed.
    """
    sub_score: Dict[str, str] = {}
    cutoff_120 = (today_bd - datetime.timedelta(days=120)).isoformat()
    cutoff_wayback = (today_bd - datetime.timedelta(days=180)).strftime("%Y%m%d")

    def add_sub(sub: str, ts: str = "") -> None:
        if not sub:
            return
        if sub not in sub_score or ts > sub_score[sub]:
            sub_score[sub] = ts

    # 2A. CertSpotter CT API (fast JSON)
    try:
        cs_txt = http_get_text(
            "https://api.certspotter.com/v1/issuances?domain=teletalk.com.bd&include_subdomains=true&expand=dns_names",
            accept="application/json",
            timeout=15,
            retries=0,
        )
        cs_cnt = 0
        if cs_txt and cs_txt.lstrip()[:1] == "[":
            for row in json.loads(cs_txt):
                nb = str(row.get("not_before") or "")[:10]
                for name in row.get("dns_names") or []:
                    sub = _extract_valid_sub_from_host(str(name))
                    if sub:
                        add_sub(sub, nb or "2026-01-01")
                        cs_cnt += 1
        if cs_cnt:
            print(f"[OK] Layer 2A (CertSpotter): found {cs_cnt} subdomain hit(s).")
    except Exception:
        pass

    # 2B. Wayback Machine CDX API (recently active *.teletalk.com.bd portals in last 180 days)
    try:
        wb_url = (
            f"https://web.archive.org/cdx/search/cdx?url=*.teletalk.com.bd/*"
            f"&output=json&fl=original,timestamp&collapse=urlkey&from={cutoff_wayback}&limit=450"
        )
        wb_txt = http_get_text(wb_url, accept="application/json", timeout=18, retries=0)
        wb_cnt = 0
        if wb_txt and wb_txt.lstrip()[:1] == "[":
            rows = json.loads(wb_txt)
            for row in rows[1:]:
                if isinstance(row, list) and row:
                    sub = extract_teletalk_subdomain(str(row[0]))
                    ts_raw = str(row[1])[:8] if len(row) > 1 else ""
                    ts_iso = f"{ts_raw[:4]}-{ts_raw[4:6]}-{ts_raw[6:8]}" if len(ts_raw) == 8 else "2026-01-01"
                    if sub:
                        add_sub(sub, ts_iso)
                        wb_cnt += 1
        if wb_cnt:
            print(f"[OK] Layer 2B (Wayback CDX): found {wb_cnt} recent portal hit(s).")
    except Exception:
        pass

    # 2C. HackerTarget Hostsearch (fast plain-text DNS index)
    try:
        ht_txt = http_get_text(
            "https://api.hackertarget.com/hostsearch/?q=teletalk.com.bd",
            accept="text/plain",
            timeout=14,
            retries=0,
        )
        ht_cnt = 0
        if ht_txt and "error" not in ht_txt[:120].lower() and "api count exceeded" not in ht_txt[:120].lower():
            for line in ht_txt.splitlines():
                host = line.split(",")[0].strip()
                sub = _extract_valid_sub_from_host(host)
                if sub:
                    add_sub(sub, "2025-12-01")
                    ht_cnt += 1
        if ht_cnt:
            print(f"[OK] Layer 2C (HackerTarget): found {ht_cnt} *.teletalk.com.bd subdomain(s).")
    except Exception:
        pass

    # 2D. crt.sh CT log (best-effort bonus)
    if len(sub_score) < 40:
        try:
            crt_txt = http_get_text("https://crt.sh/?q=%25.teletalk.com.bd&output=json", accept="application/json", timeout=16, retries=0)
            crt_cnt = 0
            if crt_txt and crt_txt.lstrip()[:1] == "[":
                for row in json.loads(crt_txt):
                    if not isinstance(row, dict):
                        continue
                    nb = str(row.get("not_before") or row.get("entry_timestamp") or "")[:10]
                    if nb and re.fullmatch(r"\d{4}-\d{2}-\d{2}", nb) and nb < cutoff_120:
                        continue
                    names_blob = f"{row.get('common_name') or ''}\n{row.get('name_value') or ''}"
                    for raw_name in names_blob.splitlines():
                        sub = _extract_valid_sub_from_host(raw_name)
                        if sub:
                            add_sub(sub, nb or "2026-01-01")
                            crt_cnt += 1
            if crt_cnt:
                print(f"[OK] Layer 2D (crt.sh): found {crt_cnt} recent cert hit(s).")
        except Exception:
            pass

    ordered = sorted(sub_score.keys(), key=lambda s: sub_score[s], reverse=True)[:MAX_DISCOVERED_SUBS]
    print(f"[INFO] Layer 2 total unique discovered *.teletalk.com.bd subdomains: {len(ordered)}")
    return ordered


# ==================== LAYER 3: DEEP OFFICIAL TELETALK PORTAL PROBE ====================
EXPIRED_PHRASES_RE = re.compile(
    r"(?:application\s*(?:date|time|period)\s*(?:has\s*been\s*)?(?:expired|over|closed)|"
    r"submission\s*(?:date|time)\s*(?:is\s*)?(?:over|closed|expired)|"
    r"time\s*(?:is\s*)?(?:over|expired)|"
    r"no\s*active\s*circular|circular\s*not\s*found|under\s*construction|"
    r"online\s*application\s*(?:is\s*)?closed)",
    re.I,
)
ACTIVE_APPLY_LINK_RE = re.compile(
    r'href\s*=\s*["\']([^"\']*(?:apply\.php|options/apply\.php|application\.php)[^"\']*)["\']',
    re.I,
)
META_REFRESH_RE = re.compile(
    r'<meta[^>]+http-equiv\s*=\s*["\']?refresh["\']?[^>]+content\s*=\s*["\'][^"\']*url\s*=\s*([^"\';\s>]+)',
    re.I,
)
JS_REDIRECT_RE = re.compile(
    r'(?:window\.location(?:\.href)?|location\.replace)\s*(?:=|\()\s*["\']([^"\']+)["\']',
    re.I,
)


def _extract_title_from_html(body: str) -> Tuple[str, str]:
    en_title = ""
    bn_title = ""
    if BeautifulSoup is not None:
        try:
            soup = BeautifulSoup(body, "html.parser")
            t_tag = soup.title.string if soup.title and soup.title.string else ""
            t_clean = clean_org_title(t_tag)
            if len(t_clean) >= 4 and t_clean.lower() not in ("teletalk", "home", "index", "welcome", "404 not found", "403 forbidden"):
                if re.search(r"[\u0980-\u09FF]", t_clean):
                    bn_title = t_clean
                else:
                    en_title = t_clean
            if not en_title and not bn_title:
                for htag in soup.find_all(["h1", "h2", "h3", "h4"], limit=6):
                    ht = clean_org_title(htag.get_text(" ", strip=True))
                    if 5 <= len(ht) <= 115 and "teletalk" not in ht.lower():
                        if re.search(r"[\u0980-\u09FF]", ht):
                            bn_title = ht
                        else:
                            en_title = ht
                        break
            return bn_title, en_title
        except Exception:
            pass
    tm = re.search(r"<title[^>]*>(.*?)</title>", body, re.I | re.S)
    if tm:
        t_clean = clean_org_title(tm.group(1))
        if len(t_clean) >= 4 and t_clean.lower() not in ("teletalk", "home", "index", "welcome"):
            if re.search(r"[\u0980-\u09FF]", t_clean):
                bn_title = t_clean
            else:
                en_title = t_clean
    return bn_title, en_title


def _count_active_apply_posts(apply_html: str) -> Tuple[int, bool]:
    if not apply_html or len(apply_html) < 20:
        return 0, False
    plain = clean_text(apply_html)
    if EXPIRED_PHRASES_RE.search(plain):
        return 0, True
    radios = re.findall(r'<input[^>]+type\s*=\s*["\']?radio["\']?[^>]*>', apply_html, re.I)
    active_radios = [r for r in radios if not re.search(r'\bdisabled\b', r, re.I)]
    if active_radios:
        return len(active_radios), False
    if re.search(r'<form[^>]+(?:application|apply)', apply_html, re.I) and re.search(r'name\s*=\s*["\']?(?:name|applicant|post_code)', apply_html, re.I):
        return 1, False
    return 0, False


def probe_teletalk_portal(sub: str, today_bd: datetime.date) -> Tuple[str, Optional[dict], bool]:
    sub = re.sub(r"[^a-z0-9-]", "", (sub or "").lower())
    if not sub or len(sub) < 2 or len(sub) > 30 or sub in IGNORED_SUBDOMAINS:
        return sub, None, False

    base_https = f"https://{sub}.teletalk.com.bd/"
    body, final_url = http_get_with_final_url(base_https, timeout=PROBE_TIMEOUT, retries=0)
    if body is None:
        body, final_url = http_get_with_final_url(f"http://{sub}.teletalk.com.bd/", timeout=PROBE_TIMEOUT, retries=0)
    if not body or len(body) < 80:
        return sub, None, False

    redir = None
    m_meta = META_REFRESH_RE.search(body[:2500])
    if m_meta:
        redir = m_meta.group(1).strip()
    elif len(body) < 1800:
        m_js = JS_REDIRECT_RE.search(body)
        if m_js:
            redir = m_js.group(1).strip()
    if redir and not redir.startswith(("javascript:", "#")):
        next_url = urllib.parse.urljoin(final_url, redir)
        if is_trusted_url(next_url) and next_url != final_url:
            body2, final_url2 = http_get_with_final_url(next_url, timeout=PROBE_TIMEOUT, retries=0)
            if body2 and len(body2) >= 120:
                body, final_url = body2, final_url2

    low_body = body.lower()
    if not any(k in low_body for k in ("teletalk", "application", "admit", "circular", "apply", "online", "bangladesh")):
        return sub, None, False

    plain = clean_text(body)
    st, dl = extract_dates_from_text(plain, today_bd)
    if dl and is_expired(dl, today_bd):
        return sub, None, True
    if EXPIRED_PHRASES_RE.search(plain) and not dl:
        return sub, None, True

    posts = extract_post_count(plain)
    bn_title, en_title = _extract_title_from_html(body)

    has_active_apply_form = False
    m_apply = ACTIVE_APPLY_LINK_RE.search(body)
    apply_probe_url = urllib.parse.urljoin(final_url, m_apply.group(1)) if m_apply else urllib.parse.urljoin(final_url, "apply.php")

    if (not dl) or (m_apply is not None and posts == 0):
        apply_body, _ = http_get_with_final_url(apply_probe_url, timeout=6, retries=0)
        if apply_body:
            a_st, a_dl = extract_dates_from_text(clean_text(apply_body), today_bd)
            if a_dl and is_expired(a_dl, today_bd):
                return sub, None, True
            if a_dl and not dl:
                dl = a_dl
            if a_st and not st:
                st = a_st
            radio_cnt, apply_expired = _count_active_apply_posts(apply_body)
            if apply_expired and not dl:
                return sub, None, True
            if radio_cnt > 0:
                has_active_apply_form = True
                if posts == 0:
                    posts = radio_cnt
            if not bn_title and not en_title:
                bn_title, en_title = _extract_title_from_html(apply_body)

    if not dl and not has_active_apply_form:
        return sub, None, False

    known_bn, known_en = KNOWN_ORGS.get(sub, ("", ""))
    final_en = en_title or known_en or f"{sub.upper()} Recruitment Portal"
    final_bn = bn_title or known_bn or final_en

    portal_url = normalize_url(final_url) or base_https
    parsed_u = urllib.parse.urlparse(portal_url)
    if parsed_u.path.lower() in ("", "/", "/index.php", "/home.php", "/index.html"):
        portal_url = f"https://{sub}.teletalk.com.bd/"

    return sub, {
        "enTitle": final_en[:125],
        "bnTitle": final_bn[:125],
        "postHint": "",
        "code": sub.upper()[:14],
        "explicitUrl": portal_url,
        "alljobsUrl": portal_url,
        "posts": posts,
        "startDate": st,
        "deadline": dl,
        "verifiedLive": True,
        "hasActiveApplyForm": has_active_apply_form,
        "source": "direct_probe",
    }, False


# ==================== RECORD BUILDING & MERGING ====================
def build_circular_record(item: dict, resolved_portal_url: str, today_bd: datetime.date) -> Optional[dict]:
    final_url = normalize_url(item.get("explicitUrl") or resolved_portal_url or item.get("alljobsUrl") or "")
    if not final_url:
        return None

    domain = (urllib.parse.urlparse(final_url).hostname or "alljobs.teletalk.com.bd").lower()
    sub = extract_teletalk_subdomain(final_url)
    code = (sub.upper()[:14] if sub else str(item.get("code") or extract_code(item.get("enTitle", ""), "", final_url)).upper()[:14])
    badge = make_badge(code, item.get("enTitle", ""))
    posts = int(item.get("posts") or 0)
    start_date = parse_iso_date(item.get("startDate", ""))
    deadline = parse_iso_date(item.get("deadline", ""))
    post_hint = clean_text(item.get("postHint") or "")

    known_bn, known_en = KNOWN_ORGS.get(sub, ("", ""))
    en_title = clean_org_title(item.get("enTitle") or "") or known_en or f"{code} Recruitment Portal"
    bn_title = clean_org_title(item.get("bnTitle") or "") or known_bn or en_title

    is_upcoming = bool(start_date and start_date > today_bd.isoformat())
    is_live = False if code == "ALLJOBS" else (not is_upcoming)

    bn_parts: List[str] = []
    en_parts: List[str] = []
    if post_hint:
        bn_parts.append(post_hint)
        en_parts.append(post_hint)
    if posts > 0:
        bn_parts.append(f"{to_bn_digits(posts)}টি পদ")
        en_parts.append(f"{posts} opening{'s' if posts != 1 else ''}")
    if is_upcoming and start_date:
        bn_parts.append(f"শুরু: {format_date_bn(start_date)}")
        en_parts.append(f"Starts: {format_date_en(start_date)}")
    if deadline:
        bn_parts.append(f"শেষ: {format_date_bn(deadline)}")
        en_parts.append(f"Ends: {format_date_en(deadline)}")
    bn_parts.append(domain)
    en_parts.append(domain)

    return {
        "badge": badge,
        "domain": domain,
        "url": final_url,
        "code": code,
        "bnTitle": bn_title[:125],
        "enTitle": en_title[:125],
        "bnSub": " • ".join(bn_parts)[:110],
        "enSub": " • ".join(en_parts)[:110],
        "startDate": start_date,
        "deadline": deadline,
        "posts": posts,
        "pinned": bool(item.get("pinned", False)),
        "isUpcoming": is_upcoming,
        "isLive": is_live,
    }


def merge_two_records(old_rec: dict, new_rec: dict, today_bd: datetime.date) -> dict:
    if old_rec.get("code") == "ALLJOBS":
        return dict(ALLJOBS_PINNED_RECORD)

    merged = dict(old_rec)

    def is_generic(t: str) -> bool:
        tl = (t or "").lower()
        return (not tl) or tl.endswith("recruitment portal") or tl in ("govt circular", "govt recruitment", "সরকারি নিয়োগ", "সরকারি সার্কুলার")

    old_has_bn = bool(re.search(r"[\u0980-\u09FF]", old_rec.get("bnTitle", "")))
    new_has_bn = bool(re.search(r"[\u0980-\u09FF]", new_rec.get("bnTitle", "")))
    if (new_has_bn and not old_has_bn) or (is_generic(old_rec.get("bnTitle", "")) and not is_generic(new_rec.get("bnTitle", ""))):
        merged["bnTitle"] = new_rec["bnTitle"]
    if is_generic(old_rec.get("enTitle", "")) and not is_generic(new_rec.get("enTitle", "")):
        merged["enTitle"] = new_rec["enTitle"]

    if extract_teletalk_subdomain(new_rec.get("url", "")) and not extract_teletalk_subdomain(old_rec.get("url", "")):
        merged["url"] = new_rec["url"]
        merged["domain"] = new_rec["domain"]

    if new_rec.get("deadline") and (not old_rec.get("deadline") or new_rec["deadline"] > old_rec["deadline"]):
        merged["deadline"] = new_rec["deadline"]
    if new_rec.get("startDate") and not old_rec.get("startDate"):
        merged["startDate"] = new_rec["startDate"]
    if int(new_rec.get("posts") or 0) > int(old_rec.get("posts") or 0):
        merged["posts"] = int(new_rec["posts"])
    if new_rec.get("pinned"):
        merged["pinned"] = True

    posts = int(merged.get("posts") or 0)
    st = merged.get("startDate", "")
    dl = merged.get("deadline", "")
    dom = merged.get("domain", "")
    is_up = bool(st and st > today_bd.isoformat())
    merged["isUpcoming"] = is_up
    merged["isLive"] = not is_up

    bn_parts: List[str] = []
    en_parts: List[str] = []
    if posts > 0:
        bn_parts.append(f"{to_bn_digits(posts)}টি পদ")
        en_parts.append(f"{posts} opening{'s' if posts != 1 else ''}")
    if is_up and st:
        bn_parts.append(f"শুরু: {format_date_bn(st)}")
        en_parts.append(f"Starts: {format_date_en(st)}")
    if dl:
        bn_parts.append(f"শেষ: {format_date_bn(dl)}")
        en_parts.append(f"Ends: {format_date_en(dl)}")
    if dom:
        bn_parts.append(dom)
        en_parts.append(dom)
    if bn_parts:
        merged["bnSub"] = " • ".join(bn_parts)[:110]
        merged["enSub"] = " • ".join(en_parts)[:110]
    return merged


# ==================== HISTORY & FCM HTTP v1 PUSH ====================
def load_json_safe(path: Path) -> Any:
    if not path.exists():
        return {}
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        print(f"[WARN] Failed reading {path.name}: {exc}")
        return {}


def load_notified_history(path: Path) -> Tuple[Set[str], Dict[str, str]]:
    raw = load_json_safe(path)
    keys: Set[str] = set()
    dated: Dict[str, str] = {}
    today_iso = datetime.datetime.now(BD_TZ).date().isoformat()

    if isinstance(raw, list):
        for item in raw:
            s = str(item).strip().lower()
            if s:
                keys.add(s)
                dated[s] = today_iso
    elif isinstance(raw, dict):
        if isinstance(raw.get("notified"), list):
            for item in raw["notified"]:
                s = str(item).strip().lower()
                if s:
                    keys.add(s)
                    dated[s] = today_iso
        if isinstance(raw.get("history"), dict):
            for k, v in raw["history"].items():
                sk = str(k).strip().lower()
                if sk:
                    keys.add(sk)
                    dated[sk] = str(v)[:10] or today_iso
        for k, v in raw.items():
            if k in ("notified", "history", "updatedAt", "schemaVersion"):
                continue
            sk = str(k).strip().lower()
            if sk and isinstance(v, (str, int, float, bool)):
                keys.add(sk)
                dated[sk] = str(v)[:10] if isinstance(v, str) and re.match(r"20\d{2}-\d{2}-\d{2}", v) else today_iso
    return keys, dated


def save_notified_history(path: Path, dated: Dict[str, str], today_bd: datetime.date) -> None:
    cutoff = (today_bd - datetime.timedelta(days=120)).isoformat()
    pruned = {
        k: v for k, v in sorted(dated.items())
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v) or v >= cutoff
    }
    payload = {
        "updatedAt": datetime.datetime.now(BD_TZ).strftime("%Y-%m-%dT%H:%M:%S+06:00"),
        "notified": sorted(pruned.keys()),
        "history": pruned,
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def send_fcm_push_for_new_circulars(new_circulars: List[dict]) -> bool:
    sa_raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
    if not sa_raw or not new_circulars or requests is None:
        return False

    try:
        from google.oauth2 import service_account
        from google.auth.transport.requests import Request as GoogleAuthRequest
    except Exception as exc:
        print(f"[WARN] `google-auth` not installed — skipping FCM push ({exc}).")
        return False

    try:
        sa_info = json.loads(sa_raw)
        project_id = str(sa_info.get("project_id") or "").strip()
        if not project_id:
            return False

        creds = service_account.Credentials.from_service_account_info(
            sa_info,
            scopes=["https://www.googleapis.com/auth/firebase.messaging"],
        )
        creds.refresh(GoogleAuthRequest())
        token = creds.token
        if not token:
            return False

        first = new_circulars[0]
        count = len(new_circulars)
        if count == 1:
            dl_part = f" (শেষ: {format_date_bn(first['deadline'])})" if first.get("deadline") else ""
            title = "নতুন সরকারি নিয়োগ বিজ্ঞপ্তি"
            body = f"{first['bnTitle']}{dl_part} — সরাসরি আবেদন করতে ট্যাপ করুন।"
        else:
            title = f"নতুন {to_bn_digits(count)}টি সরকারি নিয়োগ বিজ্ঞপ্তি"
            body = f"{first['bnTitle']} সহ আরও {to_bn_digits(count - 1)}টি নতুন টেলিটক সার্কুলার এসেছে।"

        fcm_url = f"https://fcm.googleapis.com/v1/projects/{project_id}/messages:send"
        msg_payload = {
            "message": {
                "topic": FCM_TOPIC,
                "notification": {"title": title, "body": body},
                "data": {
                    "targetTab": "circulars",
                    "url": first.get("url", ""),
                    "code": first.get("code", ""),
                    "count": str(count),
                },
                "android": {
                    "priority": "high",
                    "notification": {
                        "channel_id": FCM_CHANNEL_ID,
                        "sound": "default",
                    },
                },
            }
        }

        resp = requests.post(
            fcm_url,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json; charset=UTF-8"},
            json=msg_payload,
            timeout=15,
        )
        if 200 <= resp.status_code < 300:
            print(f"[OK] Sent FCM push to topic '{FCM_TOPIC}' for {count} new circular(s).")
            return True
        print(f"[WARN] FCM push failed (HTTP {resp.status_code}): {resp.text[:250]}")
        return False
    except Exception as exc:
        print(f"[WARN] FCM push error: {exc}")
        return False


# ==================== MAIN ORCHESTRATOR ====================
def main() -> int:
    now_bd = datetime.datetime.now(BD_TZ)
    today_bd = now_bd.date()
    today_iso = today_bd.isoformat()
    print(f"[INFO] Starting AbedonSathi Playwright + Multi-Index Circular Sync (v6) at {now_bd.isoformat()}")

    existing_raw = load_json_safe(OUTPUT_PATH)
    existing = existing_raw if isinstance(existing_raw, dict) else {}
    pinned_raw = load_json_safe(PINNED_PATH)
    pinned_cfg = pinned_raw if isinstance(pinned_raw, dict) else {}

    had_history_file = HISTORY_PATH.exists()
    notified_keys, notified_dated = load_notified_history(HISTORY_PATH)

    # Layer 1: Playwright Headless Chromium on AllJobs (with HTTP fallback)
    raw_alljobs = fetch_alljobs_with_playwright(today_bd)
    if not raw_alljobs:
        raw_alljobs = fetch_alljobs_http_fallback()
    print(f"[INFO] Layer 1 (AllJobs) total candidates: {len(raw_alljobs)}")

    # Layer 2: Public crt.sh Certificate Transparency discovery for recent *.teletalk.com.bd portals
    crtsh_subs = discover_subdomains_multi_source(today_bd)

    # Layer 3: Parallel Deep Verification of AllJobs + crt.sh + Existing + Watchlist subdomains
    discovered_subs: Set[str] = set(crtsh_subs) | set(WATCHLIST_SUBDOMAINS)
    for it in raw_alljobs:
        sub = extract_teletalk_subdomain(it.get("explicitUrl", ""))
        if not sub:
            c = re.sub(r"[^a-z0-9]", "", str(it.get("code") or "").lower())
            if 2 <= len(c) <= 20 and c not in IGNORED_SUBDOMAINS:
                sub = c
        if sub:
            discovered_subs.add(sub)

    for old_c in existing.get("circulars", []) or []:
        if isinstance(old_c, dict):
            sub = extract_teletalk_subdomain(str(old_c.get("url", "")))
            if sub:
                discovered_subs.add(sub)

    probe_targets = sorted(discovered_subs)
    print(f"[INFO] Layer 3: Deep-probing {len(probe_targets)} official *.teletalk.com.bd portals in parallel...")

    probed_items: Dict[str, dict] = {}
    explicitly_expired_subs: Set[str] = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=PROBE_WORKERS) as pool:
        futs = {pool.submit(probe_teletalk_portal, sub, today_bd): sub for sub in probe_targets}
        for fut in concurrent.futures.as_completed(futs):
            try:
                sub, item, is_exp = fut.result()
                if is_exp:
                    explicitly_expired_subs.add(sub)
                elif item:
                    probed_items[sub] = item
            except Exception:
                pass
    print(f"[OK] Layer 3 live verified portals: {len(probed_items)} | Explicitly expired: {len(explicitly_expired_subs)}")

    # Layer 4: Clean Deduplicated Merge
    records_by_key: Dict[str, dict] = {}

    def record_key(rec: dict) -> str:
        if rec.get("code") == "ALLJOBS":
            return "code:ALLJOBS"
        sub = extract_teletalk_subdomain(rec.get("url", ""))
        if sub:
            return f"sub:{sub}"
        code = str(rec.get("code") or "").upper()
        if code and code not in ("JOB", "TELETALK"):
            return f"code:{code}"
        return f"url:{rec.get('url', '').lower()}"

    def upsert_record(rec: Optional[dict]) -> None:
        if not rec:
            return
        if rec.get("code") == "ALLJOBS":
            records_by_key["code:ALLJOBS"] = dict(ALLJOBS_PINNED_RECORD)
            return
        if is_blocked_non_circular_url(str(rec.get("url", ""))) and not rec.get("pinned"):
            return
        dl = parse_iso_date(rec.get("deadline", ""))
        rec_dom = str(rec.get("domain") or "").lower()
        if rec_dom == "alljobs.teletalk.com.bd" and not rec.get("pinned"):
            # Only allow genuine job circulars from alljobs.teletalk.com.bd (must have a deadline or openings > 0)
            if not dl and int(rec.get("posts") or 0) <= 0:
                return
        if dl and is_expired(dl, today_bd):
            return
        sub = extract_teletalk_subdomain(rec.get("url", ""))
        if sub and sub in explicitly_expired_subs and not rec.get("pinned"):
            return
        k = record_key(rec)
        if k in records_by_key:
            records_by_key[k] = merge_two_records(records_by_key[k], rec, today_bd)
        else:
            records_by_key[k] = rec

    # 4a. Pinned AllJobs + pinned-circulars.json
    upsert_record(dict(ALLJOBS_PINNED_RECORD))
    for pc in pinned_cfg.get("pinnedCirculars", []) or []:
        if isinstance(pc, dict):
            pc_copy = dict(pc)
            pc_copy["pinned"] = True
            upsert_record(build_circular_record({
                "enTitle": pc_copy.get("enTitle") or pc_copy.get("bnTitle") or "",
                "bnTitle": pc_copy.get("bnTitle") or pc_copy.get("enTitle") or "",
                "code": pc_copy.get("code") or "",
                "explicitUrl": pc_copy.get("url") or "",
                "posts": pc_copy.get("posts") or 0,
                "startDate": pc_copy.get("startDate") or "",
                "deadline": pc_copy.get("deadline") or "",
                "pinned": True,
            }, "", today_bd))

    # 4b. Preserve existing non-expired circulars (safeguard)
    for old_c in existing.get("circulars", []) or []:
        if not isinstance(old_c, dict) or str(old_c.get("code", "")).upper() == "ALLJOBS":
            continue
        old_url = normalize_url(str(old_c.get("url", "")))
        if not old_url or is_blocked_non_circular_url(old_url):
            continue
        old_dl = parse_iso_date(old_c.get("deadline", ""))
        if old_dl and is_expired(old_dl, today_bd):
            continue
        old_sub = extract_teletalk_subdomain(old_url)
        if old_sub and old_sub in explicitly_expired_subs:
            continue
        old_dom = str(old_c.get("domain") or "").lower()
        if old_dom == "alljobs.teletalk.com.bd" and not old_dl and int(old_c.get("posts") or 0) <= 0:
            continue
        if old_c.get("isLive") or old_dl:
            upsert_record(build_circular_record({
                "enTitle": old_c.get("enTitle") or old_c.get("bnTitle") or "",
                "bnTitle": old_c.get("bnTitle") or old_c.get("enTitle") or "",
                "code": old_c.get("code") or "",
                "explicitUrl": old_url,
                "posts": old_c.get("posts") or 0,
                "startDate": old_c.get("startDate") or "",
                "deadline": old_dl,
                "pinned": bool(old_c.get("pinned", False)),
            }, "", today_bd))

    # 4c. Live AllJobs items (enriched with direct probed URL)
    for item in raw_alljobs:
        if is_expired(item.get("deadline", ""), today_bd):
            continue
        sub_hint = extract_teletalk_subdomain(item.get("explicitUrl", "")) or re.sub(r"[^a-z0-9]", "", str(item.get("code") or "").lower())
        probed = probed_items.get(sub_hint)
        direct_url = probed["explicitUrl"] if probed else ""
        upsert_record(build_circular_record(item, direct_url, today_bd))

    # 4d. Verified live direct Teletalk portals (from crt.sh + watchlist — includes PDF-deadline portals like `msw`!)
    for sub, p_item in probed_items.items():
        if p_item.get("deadline") and not is_expired(p_item["deadline"], today_bd):
            upsert_record(build_circular_record(p_item, p_item["explicitUrl"], today_bd))
        elif p_item.get("hasActiveApplyForm"):
            upsert_record(build_circular_record(p_item, p_item["explicitUrl"], today_bd))

    # Deterministic sort: ALLJOBS #1 -> Pinned -> Live (nearest deadline first) -> Upcoming
    def sort_key(r: dict) -> Tuple[int, int, int, str, str]:
        is_aj = 0 if r.get("code") == "ALLJOBS" else 1
        is_pin = 0 if r.get("pinned") else 1
        status_rank = 0 if r.get("isLive") else 1
        dl = r.get("deadline") or "9999-12-31"
        return (is_aj, is_pin, status_rank, dl, r.get("code", ""))

    merged = sorted(records_by_key.values(), key=sort_key)[:MAX_CIRCULARS]

    # Build In-App Notifications
    notifications: List[dict] = []
    seen_notifs: Set[str] = set()
    for mn in pinned_cfg.get("notifications", []) or []:
        if isinstance(mn, dict) and (mn.get("bnTitle") or mn.get("enTitle")):
            nid = str(mn.get("id") or f"pinned_{len(notifications)}")
            if nid not in seen_notifs:
                seen_notifs.add(nid)
                notifications.append(mn)

    today_bn = format_date_bn(today_iso)
    today_en = format_date_en(today_iso)

    for c in merged:
        if len(notifications) >= MAX_NOTIFICATIONS:
            break
        dl = c.get("deadline", "")
        if not dl or c.get("code") == "ALLJOBS":
            continue
        try:
            days_left = (datetime.date.fromisoformat(dl) - today_bd).days
        except ValueError:
            continue
        if 0 <= days_left <= 3:
            nid = f"dl_{c['code'].lower()}_{dl}"
            if nid in seen_notifs:
                continue
            seen_notifs.add(nid)
            when_bn = "আজই শেষ!" if days_left == 0 else f"মাত্র {to_bn_digits(days_left)} দিন বাকি"
            when_en = "Ends today!" if days_left == 0 else f"{days_left} day(s) left"
            notifications.append({
                "id": nid,
                "category": "deadline",
                "code": c["code"],
                "bnTitle": f"{c['bnTitle']} — সময় শেষের পথে",
                "enTitle": f"{c['enTitle']} — Closing Soon",
                "bnBody": f"আবেদনের শেষ তারিখ: {format_date_bn(dl)} ({when_bn})। সরাসরি আবেদন করতে ট্যাপ করুন।",
                "enBody": f"Application deadline: {format_date_en(dl)} ({when_en}). Tap to apply.",
                "timeBn": when_bn,
                "timeEn": when_en,
                "url": c["url"],
            })

    for c in merged:
        if len(notifications) >= MAX_NOTIFICATIONS:
            break
        if not c.get("isLive") or c.get("code") == "ALLJOBS":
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

    # Detect newly added live circulars & send FCM push
    new_for_push: List[dict] = []
    for c in merged:
        if not c.get("isLive") or c.get("code") == "ALLJOBS":
            continue
        sub = extract_teletalk_subdomain(c.get("url", ""))
        keys_to_check = {c.get("url", "").lower(), c.get("domain", "").lower(), c.get("code", "").lower()}
        if sub:
            keys_to_check.add(sub)
        if not any(k in notified_keys for k in keys_to_check if k):
            new_for_push.append(c)

    if new_for_push:
        if had_history_file and notified_keys:
            send_fcm_push_for_new_circulars(new_for_push)
        else:
            print(f"[INFO] Seeding notified_history.json with {len(new_for_push)} current live circular(s).")
        for c in new_for_push:
            sub = extract_teletalk_subdomain(c.get("url", ""))
            hist_key = sub or c.get("code", "").lower() or c.get("url", "").lower()
            notified_dated[hist_key] = today_iso
            notified_keys.add(hist_key)
        save_notified_history(HISTORY_PATH, notified_dated, today_bd)
    elif not HISTORY_PATH.exists():
        save_notified_history(HISTORY_PATH, notified_dated, today_bd)

    notice = pinned_cfg.get("notice") or existing.get("notice") or {
        "enabled": False,
        "bnText": "টেলিটক সার্ভার ব্যস্ত থাকলে রাত ১২টার পর আবেদন করার চেষ্টা করুন।",
        "enText": "If Teletalk server is busy, try applying after 12:00 AM.",
    }

    payload = {
        "schemaVersion": 2,
        "source": "alljobs.teletalk.com.bd + official *.teletalk.com.bd portals",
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
        print(f"[INFO] No circular changes detected ({len(merged)} active). Skipping circulars.json rewrite.")
        return 0

    OUTPUT_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"[SUCCESS] Wrote {len(merged)} circulars & {len(notifications)} notifications to {OUTPUT_PATH.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
