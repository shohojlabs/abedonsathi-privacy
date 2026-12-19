#!/usr/bin/env python3
"""
AbedonSathi Live Direct Teletalk Circulars Auto-Sync & FCM Push (v9 — Legacy TLS + Direct AllJobs Wait + Existing Detail Resolver)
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
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import requests
    from requests.adapters import HTTPAdapter
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    requests = None  # type: ignore
    HTTPAdapter = object  # type: ignore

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
PROBE_TIMEOUT = 8
PRIORITY_PROBE_TIMEOUT = 11
PROBE_WORKERS = 24
MAX_DISCOVERED_SUBS = 220
MAX_DETAIL_RESOLVES = 30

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
    "bepza": ("বাংলাদেশ রপ্তানি প্রক্রিয়াকরণ এলাকা কর্তৃপক্ষ (BEPZA)", "Bangladesh Export Processing Zones Authority (BEPZA)"),
    "biam": ("বিয়াম ফাউন্ডেশন (BIAM)", "Bangladesh Institute of Administration & Management (BIAM)"),
    "bpc": ("বাংলাদেশ পেট্রোলিয়াম কর্পোরেশন (BPC)", "Bangladesh Petroleum Corporation (BPC)"),
    "tax9": ("কর অঞ্চল-৯, ঢাকা (TAX9)", "Taxes Zone-9, Dhaka (TAX9)"),
    "tax10": ("কর অঞ্চল-১০, ঢাকা (TAX10)", "Taxes Zone-10, Dhaka (TAX10)"),
    "tax24": ("কর অঞ্চল-২৪, ঢাকা (TAX24)", "Taxes Zone-24, Dhaka (TAX24)"),
    "cssylhet": ("সিভিল সার্জনের কার্যালয়, সিলেট", "Civil Surgeon Office, Sylhet (CSSYLHET)"),
    "csjashore": ("সিভিল সার্জনের কার্যালয়, যশোর", "Civil Surgeon Office, Jashore (CSJASHORE)"),
    "dcrangamati": ("জেলা প্রশাসকের কার্যালয়, রাঙ্গামাটি", "DC Office, Rangamati (DCRANGAMATI)"),
    "divcombsl": ("বিভাগীয় কমিশনারের কার্যালয়, বরিশাল", "Divisional Commissioner Office, Barishal"),
    "biwtc": ("বাংলাদেশ অভ্যন্তরীণ নৌ-পরিবহন কর্পোরেশন (BIWTC)", "Bangladesh Inland Water Transport Corporation (BIWTC)"),
    "pmgcc": ("পোস্টমাস্টার জেনারেলের কার্যালয়, কেন্দ্রীয় সার্কেল (PMGCC)", "Office of the Postmaster General, Central Circle (PMGCC)"),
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

TELETALK_BARE_DOMAIN_RE = re.compile(
    r"(?:https?://)?\b([a-z0-9][a-z0-9-]{1,30})\.teletalk\.com\.bd(?:/[^\s\"'<>)\],;]*)?",
    re.IGNORECASE,
)


def _build_legacy_ssl_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try:
        ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
    except Exception:
        pass
    if hasattr(ssl, "OP_LEGACY_SERVER_CONNECT"):
        ctx.options |= ssl.OP_LEGACY_SERVER_CONNECT
    return ctx


SSL_RELAXED = _build_legacy_ssl_context()
_THREAD_LOCAL = threading.local()


class _LegacyTLSAdapter(HTTPAdapter):  # type: ignore[misc]
    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        kwargs["ssl_context"] = _build_legacy_ssl_context()
        return super().init_poolmanager(*args, **kwargs)


def _get_http_session():
    if requests is None:
        return None
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = _LegacyTLSAdapter(pool_connections=16, pool_maxsize=32)
        sess.mount("https://", adapter)
        sess.mount("http://", HTTPAdapter(pool_connections=16, pool_maxsize=32))
        _THREAD_LOCAL.session = sess
    return sess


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
            # Only allow specific job detail pages; root/list/private/auth pages are blocked
            if re.match(r"^/?(?:jobs/(?:government|private)/?)?$", path):
                return True
            if any(bad in path for bad in ("/private", "/blog", "/article", "/course", "/prep", "/study", "/login", "/register", "/about", "/contact", "/faq")):
                return True
            return not bool(re.search(r"/(?:jobs/government|government-jobs|job|circular)/[a-z0-9_-]{2,}", path))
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
    t = re.sub(r"\s*Openings?\s*[:\-]?\s*\d+.*$", "", t, flags=re.I)
    t = re.sub(r"\s*(?:View\s+job|See\s+openings|Apply\s+now|View\s+details)\s*$", "", t, flags=re.I)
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
    cleaned_t = clean_org_title(title or "")
    matches = re.findall(r"\(([A-Za-z0-9\s._-]{2,18})\)", cleaned_t)
    for m in reversed(matches):
        cand = re.sub(r"[^A-Za-z0-9]", "", m).upper()
        if 2 <= len(cand) <= 14 and not cand.isdigit():
            return cand
    m_trail = re.search(r"\b([A-Z][A-Z0-9]{2,11})\s*$", cleaned_t)
    if m_trail and m_trail.group(1) not in ("LTD", "PLC", "GOV", "JOB"):
        return m_trail.group(1)
    words = [
        w for w in re.findall(r"[A-Za-z]+", title or "")
        if w.lower() not in ("of", "the", "and", "for", "in", "office", "ministry", "directorate", "department", "bangladesh")
    ]
    if words:
        return "".join(w[0] for w in words[:4]).upper()[:14]
    return "JOB"


DISTRICT_ALIASES: Dict[str, List[str]] = {
    "chattogram": ["chattogram", "chittagong", "ctg"],
    "chittagong": ["chattogram", "chittagong", "ctg"],
    "cumilla": ["cumilla", "comilla"],
    "comilla": ["cumilla", "comilla"],
    "jashore": ["jashore", "jessore"],
    "jessore": ["jashore", "jessore"],
    "bogura": ["bogura", "bogra"],
    "bogra": ["bogura", "bogra"],
    "barishal": ["barishal", "barisal"],
    "barisal": ["barishal", "barisal"],
    "chapainawabganj": ["chapainawabganj", "nawabganj"],
    "brahmanbaria": ["brahmanbaria", "bbaria"],
    "coxsbazar": ["coxsbazar", "cox"],
    "cox": ["coxsbazar", "cox"],
    "rangamati": ["rangamati"],
    "sylhet": ["sylhet"],
    "dhaka": ["dhaka"],
    "khulna": ["khulna"],
    "rajshahi": ["rajshahi"],
    "rangpur": ["rangpur"],
    "mymensingh": ["mymensingh"],
    "gazipur": ["gazipur"],
    "narayanganj": ["narayanganj"],
    "narsingdi": ["narsingdi"],
    "manikganj": ["manikganj"],
    "munshiganj": ["munshiganj"],
    "tangail": ["tangail"],
    "faridpur": ["faridpur"],
    "madaripur": ["madaripur"],
    "gopalganj": ["gopalganj"],
    "shariatpur": ["shariatpur"],
    "rajbari": ["rajbari"],
    "kishoreganj": ["kishoreganj"],
    "jamalpur": ["jamalpur"],
    "sherpur": ["sherpur"],
    "netrokona": ["netrokona", "netrakona"],
    "dinajpur": ["dinajpur"],
    "gaibandha": ["gaibandha"],
    "kurigram": ["kurigram"],
    "lalmonirhat": ["lalmonirhat"],
    "nilphamari": ["nilphamari"],
    "panchagarh": ["panchagarh"],
    "thakurgaon": ["thakurgaon"],
    "naogaon": ["naogaon"],
    "natore": ["natore"],
    "pabna": ["pabna"],
    "sirajganj": ["sirajganj"],
    "joypurhat": ["joypurhat"],
    "bagerhat": ["bagerhat"],
    "chuadanga": ["chuadanga"],
    "jhenaidah": ["jhenaidah"],
    "kushtia": ["kushtia"],
    "magura": ["magura"],
    "meherpur": ["meherpur"],
    "narail": ["narail"],
    "satkhira": ["satkhira"],
    "barguna": ["barguna"],
    "bhola": ["bhola"],
    "jhalokati": ["jhalokati", "jhalakati"],
    "patuakhali": ["patuakhali"],
    "pirojpur": ["pirojpur"],
    "bandarban": ["bandarban"],
    "chandpur": ["chandpur"],
    "feni": ["feni"],
    "khagrachhari": ["khagrachhari", "khagrachari"],
    "lakshmipur": ["lakshmipur", "laxmipur"],
    "noakhali": ["noakhali"],
    "habiganj": ["habiganj"],
    "moulvibazar": ["moulvibazar", "maulvibazar"],
    "sunamganj": ["sunamganj"],
}


def guess_candidate_subdomains(title_en: str = "", title_bn: str = "", code: str = "", explicit_url: str = "") -> List[str]:
    """
    Predicts likely official *.teletalk.com.bd subdomains from an AllJobs title/code.
    Examples:
      - 'Civil Surgeon Office, Sylhet' -> ['cssylhet']
      - 'DC Office Rangamati' -> ['dcrangamati']
      - 'Taxes Zone-10, Dhaka (TAX10)' -> ['tax10', 'tz10', 'ctax10']
      - 'Ministry of Social Welfare (MSW)' -> ['msw']
    """
    out: List[str] = []

    def add(cand: str) -> None:
        c = re.sub(r"[^a-z0-9-]", "", (cand or "").lower()).strip("-")
        if 2 <= len(c) <= 28 and c not in IGNORED_SUBDOMAINS and c not in out:
            out.append(c)

    if explicit_url:
        sub = extract_teletalk_subdomain(explicit_url)
        if sub:
            add(sub)

    if code:
        c_low = re.sub(r"[^a-z0-9]", "", code.lower())
        if c_low and c_low not in ("cs", "dc", "job", "govt"):
            add(c_low)

    cleaned_en = clean_org_title(title_en or "")
    combined = f"{cleaned_en} {clean_org_title(title_bn or '')}"
    for m in re.findall(r"\(([A-Za-z0-9._-]{2,18})\)", combined):
        add(m)
    for m in re.findall(r"\b([A-Z][A-Z0-9]{2,11})\b", cleaned_en):
        if m not in ("LTD", "PLC", "GOV", "JOB", "OFFICE", "ZONE", "DHAKA"):
            add(m)

    low = (title_en or "").lower()
    low_clean = re.sub(r"['’`]", "", low)

    # Detect district name in title
    matched_districts: List[str] = []
    for dkey, variants in DISTRICT_ALIASES.items():
        if re.search(rf"\b{re.escape(dkey)}\b", low_clean):
            for v in variants:
                if v not in matched_districts:
                    matched_districts.append(v)

    # Civil Surgeon Office -> cs<district>
    if "civil surgeon" in low_clean or re.search(r"\bcs\s+office\b", low_clean):
        for d in matched_districts:
            add(f"cs{d}")

    # Deputy Commissioner / DC Office -> dc<district>
    if "deputy commissioner" in low_clean or re.search(r"\bdc\s+office\b", low_clean):
        for d in matched_districts:
            add(f"dc{d}")

    # Taxes Zone / Tax Appeal Zone -> tax<n>, tz<n>, ctax<n>
    m_tax = re.search(r"tax(?:es)?\s*(?:zone)?[\s-]*(\d{1,2})\b", low_clean)
    if m_tax:
        num = m_tax.group(1)
        add(f"tax{num}")
        add(f"tz{num}")
        add(f"ctax{num}")

    # District Judge Court -> judge<district> / dj<district>
    if "district judge" in low_clean or "sessions judge" in low_clean:
        for d in matched_districts:
            add(f"dj{d}")
            add(f"judge{d}")

    # Full English acronym INCLUDING 'Bangladesh' (e.g. BEPZA, BIAM, BPC, BIWTA)
    stop_w = {"of", "the", "and", "for", "in", "on", "to", "at", "foundation", "ltd", "limited", "plc", "office", "openings", "view", "job"}
    words_full = [w for w in re.findall(r"[A-Za-z]+", cleaned_en) if w.lower() not in stop_w]
    if 2 <= len(words_full) <= 8:
        add("".join(w[0] for w in words_full))
        if len(words_full) >= 4:
            add("".join(w[0] for w in words_full[:4]))
        if len(words_full) >= 5:
            add("".join(w[0] for w in words_full[:5]))

    return out[:8]


def normalize_org_key(title: str) -> str:
    s = (title or "").lower()
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"\s*[-–|]\s*[a-z0-9]{2,14}\s*$", "", s)
    s = re.sub(r"[^a-z0-9\u0980-\u09ff]+", "", s)
    return s[:48]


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
        r"(?:\b(?:deadline|last\s*date|closing\s*date|application\s*end|submission\s*end|ends?\s+on|end\s+date)\b|"
        r"আবেদনের\s*শেষ\s*(?:তারিখ|সময়|সময়)|শেষ\s*তারিখ)\s*[:ঃ\-–]?\s*([^\n;|]{4,44})",
        re.I,
    )
    for m in dl_re.finditer(s):
        d = parse_iso_date(m.group(1))
        if d:
            deadline = d
            break

    st_re = re.compile(
        r"(?:\b(?:start\s*date|application\s*start|starts?\s+(?:on|from))\b|"
        r"আবেদন\s*শুরু|শুরুর\s*তারিখ)\s*[:ঃ\-–]?\s*([^\n;|]{4,44})",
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
            sess = _get_http_session()
            if sess is not None:
                resp = sess.get(url, headers=headers, timeout=timeout, verify=False, allow_redirects=True)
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
def _extract_detail_fields_from_json(data: Any, today_bd: datetime.date) -> Tuple[str, str, str, int]:
    """Scans a detail-page JSON response for (direct_url, start_date, deadline, posts)."""
    direct_url = ""
    start_date = ""
    deadline = ""
    posts = 0
    try:
        blob = json.dumps(data, ensure_ascii=False)
    except Exception:
        return "", "", "", 0

    for m in TELETALK_URL_RE.finditer(blob):
        cand = normalize_url(m.group(0))
        if cand and extract_teletalk_subdomain(cand) and not is_blocked_non_circular_url(cand):
            direct_url = cand
            break

    # Also check nested dicts for applyUrl / deadline / openings
    stack = [data]
    visited = 0
    while stack and visited < 150:
        cur = stack.pop()
        visited += 1
        if isinstance(cur, dict):
            if not direct_url:
                for k in ("applyUrl", "apply_url", "applicationUrl", "application_url", "portalUrl", "portal_url", "applyLink", "websiteUrl", "website"):
                    cand = normalize_url(str(cur.get(k) or ""))
                    if cand and not is_blocked_non_circular_url(cand):
                        direct_url = cand
                        break
            if not deadline:
                for dk in ("applicationEndDate", "application_end_date", "applyEndDate", "endDate", "end_date", "deadline", "lastDate", "closingDate"):
                    d = parse_iso_date(cur.get(dk))
                    if d:
                        deadline = d
                        break
            if not start_date:
                for sk in ("applicationStartDate", "application_start_date", "startDate", "start_date", "applyStartDate"):
                    sd = parse_iso_date(cur.get(sk))
                    if sd:
                        start_date = sd
                        break
            for pk in ("openings", "totalOpenings", "total_openings", "postCount", "vacancies", "totalVacancy", "noOfPost", "posts"):
                v = cur.get(pk)
                if v is not None and not isinstance(v, (dict, list, bool)):
                    m_n = re.search(r"\d+", to_en_digits(str(v)))
                    if m_n:
                        posts = max(posts, int(m_n.group(0)))
            for v in cur.values():
                if isinstance(v, (dict, list)):
                    stack.append(v)
        elif isinstance(cur, list):
            for v in cur[:20]:
                if isinstance(v, (dict, list)):
                    stack.append(v)

    if deadline and is_expired(deadline, today_bd):
        return direct_url, start_date, deadline, posts
    return direct_url, start_date, deadline, posts


def fetch_alljobs_with_playwright(
    today_bd: datetime.date,
    resolved_cache: Optional[Dict[str, dict]] = None,
    existing_unresolved: Optional[List[dict]] = None,
) -> List[dict]:
    """
    Launches headless Chromium via Playwright on AllJobs Teletalk:
    1. Opens https://alljobs.teletalk.com.bd/jobs/government directly and waits explicitly for
       job links to render (with homepage GOVERNMENT JOBS fallback if needed).
    2. Intercepts live JSON XHR/Fetch responses and parses rendered DOM cards across all pages.
    3. Smart-Cached Detail-Page Resolver: visits EVERY unresolved AllJobs detail URL (both
       freshly scraped AND existing ones from circulars.json) to extract the direct
       *.teletalk.com.bd apply link (full URL OR bare domain) + exact deadline + post count!
    """
    try:
        from playwright.sync_api import sync_playwright
    except Exception:
        print("[INFO] Playwright not installed — falling back to HTTP API probe.")
        return []

    if resolved_cache is None:
        resolved_cache = {}
    if existing_unresolved is None:
        existing_unresolved = []

    today_iso = today_bd.isoformat()
    collected: List[dict] = []
    seen_keys: Set[Tuple[str, str]] = set()
    intercepted_json_urls: List[str] = []
    detail_capture_box: Dict[str, Any] = {"active": False, "url": "", "startDate": "", "deadline": "", "posts": 0}

    SKIP_XHR_HOSTS = (
        "google-analytics.com", "googletagmanager.com", "doubleclick.net",
        "facebook.net", "clarity.ms", "fonts.googleapis.com",
        "adtrafficquality.google", "googlesyndication.com", "googleadservices.com", "gstatic.com",
    )
    SKIP_XHR_PATHS = (
        "blog", "article", "course", "prep", "study", "quiz", "mcq", "model-test",
        "career", "tip", "news", "video", "book", "syllabus", "subject", "topic",
        "chapter", "lesson", "faq", "banner", "slider", "testimonial", "private", "sodar",
    )

    def add_items(items: List[dict]) -> None:
        for it in items:
            dl = it.get("deadline", "")
            if dl and is_expired(dl, today_bd):
                continue
            k = (it.get("code", "").upper(), clean_org_title(it.get("enTitle", "")).lower()[:50])
            if k not in seen_keys:
                seen_keys.add(k)
                collected.append(it)

    def extract_dom_cards_now(page) -> List[dict]:
        dom_cards = page.evaluate(r"""() => {
            const out = [];
            const seen = new Set();
            const anchors = Array.from(document.querySelectorAll('a[href]'));
            for (const a of anchors) {
                if (a.closest('footer, header, nav')) continue;
                const href = a.href || '';
                if (!href || seen.has(href)) continue;
                if (/^https?:\/\/(?:www\.|my\.|vas\.|care\.|corporate\.|selfcare\.)?teletalk\.com\.bd(?:\/|$)/i.test(href)) continue;
                const isJob = /\/(?:jobs\/government|government-jobs|job|circular)\/[a-z0-9_-]{2,}/i.test(href) ||
                    (/^https?:\/\/[a-z0-9-]+\.teletalk\.com\.bd/i.test(href) && !/(?:alljobs|www)\.teletalk\.com\.bd/i.test(href));
                if (!isJob) continue;
                if (/\/(?:login|register|signup|profile|about|contact|faq|privacy|terms|private)/i.test(href)) continue;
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
        return dom_items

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
                u_low = route.request.url.lower()
                if route.request.resource_type in ("image", "media", "font") or any(h in u_low for h in SKIP_XHR_HOSTS):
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

                    if detail_capture_box["active"]:
                        d_url, d_st, d_dl, d_posts = _extract_detail_fields_from_json(data, today_bd)
                        if d_url and not detail_capture_box["url"]:
                            detail_capture_box["url"] = d_url
                        if d_st and not detail_capture_box["startDate"]:
                            detail_capture_box["startDate"] = d_st
                        if d_dl and (not detail_capture_box["deadline"] or d_dl > detail_capture_box["deadline"]):
                            detail_capture_box["deadline"] = d_dl
                        if d_posts > detail_capture_box["posts"]:
                            detail_capture_box["posts"] = d_posts
                        return

                    if len(intercepted_json_urls) < 12:
                        intercepted_json_urls.append(u[:120])
                    pu = urllib.parse.urlparse(u)
                    items = extract_jobs_from_json_payload(data, f"playwright_xhr:{pu.netloc}{pu.path}")
                    if items:
                        add_items(items)
                except Exception:
                    pass

            page.on("response", on_response)

            # Step 1: Go directly to /jobs/government and wait explicitly for job cards to render
            print(f"[INFO] Layer 1 (Playwright): Opening {ALLJOBS_GOVT_URL} ...")
            got_dom_cards = False
            try:
                page.goto(ALLJOBS_GOVT_URL, wait_until="domcontentloaded", timeout=30000)
                try:
                    page.wait_for_selector('a[href*="/jobs/government/"]', timeout=16000)
                    got_dom_cards = True
                except Exception:
                    page.wait_for_timeout(3500)
            except Exception as nav_exc:
                print(f"[WARN] Playwright direct /jobs/government note: {nav_exc}")

            # Step 2: If direct route didn't render job links, open homepage & click GOVERNMENT JOBS
            if not got_dom_cards and len(collected) < 3:
                print("[INFO] Trying AllJobs homepage -> GOVERNMENT JOBS navigation...")
                try:
                    page.goto("https://alljobs.teletalk.com.bd/", wait_until="domcontentloaded", timeout=28000)
                    page.wait_for_timeout(3000)
                    clicked_govt = page.evaluate(r"""() => {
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
                        try:
                            page.wait_for_selector('a[href*="/jobs/government/"]', timeout=16000)
                        except Exception:
                            page.wait_for_timeout(4500)
                except Exception as home_exc:
                    print(f"[WARN] Playwright homepage fallback note: {home_exc}")

            # Step 3: Extract DOM cards on Page 1, then step through pagination up to 8 pages
            for page_idx in range(8):
                try:
                    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                    page.wait_for_timeout(900)
                    dom_batch = extract_dom_cards_now(page)
                    if dom_batch:
                        add_items(dom_batch)
                        if page_idx == 0:
                            print(f"[OK] Playwright DOM pass captured {len(dom_batch)} job link(s) on page 1 ({page.url}).")
                    clicked = page.evaluate(r"""() => {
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

            # Step 4: Merge any existing unresolved alljobs detail URLs from circulars.json into Detail Resolver queue
            collected_aj_urls = {normalize_url(x.get("alljobsUrl") or "").lower() for x in collected if x.get("alljobsUrl")}
            existing_detail_targets: List[dict] = []
            for ex in existing_unresolved:
                ex_url = normalize_url(str(ex.get("url") or ""))
                if not ex_url or "alljobs.teletalk.com.bd/" not in ex_url.lower() or is_blocked_non_circular_url(ex_url):
                    continue
                if ex_url.lower() in collected_aj_urls:
                    continue
                existing_detail_targets.append({
                    "enTitle": clean_org_title(str(ex.get("enTitle") or ex.get("bnTitle") or "")),
                    "bnTitle": clean_org_title(str(ex.get("bnTitle") or ex.get("enTitle") or "")),
                    "postHint": "",
                    "code": str(ex.get("code") or ""),
                    "explicitUrl": "",
                    "alljobsUrl": ex_url,
                    "posts": int(ex.get("posts") or 0),
                    "startDate": str(ex.get("startDate") or ""),
                    "deadline": str(ex.get("deadline") or ""),
                    "source": "existing_detail",
                })

            # Step 5: Smart-Cached AllJobs Detail-Page Resolver (resolves direct *.teletalk.com.bd URL + real deadline)
            detail_targets: List[dict] = []
            cache_hits = 0
            for it in collected + existing_detail_targets:
                aj_url = normalize_url(it.get("alljobsUrl") or "")
                has_direct = bool(extract_teletalk_subdomain(it.get("explicitUrl", "")))
                has_dl = bool(it.get("deadline"))

                if aj_url and aj_url in resolved_cache:
                    cached = resolved_cache[aj_url]
                    c_dl = parse_iso_date(cached.get("deadline", ""))
                    c_url = normalize_url(cached.get("url", ""))
                    c_checked = str(cached.get("checkedAt") or "")
                    cache_fresh = bool(c_checked and c_checked >= (today_bd - datetime.timedelta(days=10)).isoformat())
                    if cache_fresh and (c_url or c_dl) and (not c_dl or not is_expired(c_dl, today_bd)):
                        if c_url and not has_direct and not is_blocked_non_circular_url(c_url):
                            it["explicitUrl"] = c_url
                            has_direct = True
                        if c_dl and not has_dl:
                            it["deadline"] = c_dl
                            has_dl = True
                        if cached.get("startDate") and not it.get("startDate"):
                            it["startDate"] = parse_iso_date(cached.get("startDate"))
                        if int(cached.get("posts") or 0) > int(it.get("posts") or 0):
                            it["posts"] = int(cached["posts"])
                        cache_hits += 1

                if (
                    (not has_direct or not has_dl)
                    and aj_url
                    and "alljobs.teletalk.com.bd/" in aj_url.lower()
                    and not is_blocked_non_circular_url(aj_url)
                ):
                    detail_targets.append(it)

            if cache_hits:
                print(f"[OK] Reused {cache_hits} cached AllJobs detail resolution(s).")

            if detail_targets:
                to_visit = detail_targets[:MAX_DETAIL_RESOLVES]
                print(f"[INFO] Layer 1B (Detail Resolver): Resolving {len(to_visit)} AllJobs detail page(s) for direct links & deadlines...")
                resolved_direct_cnt = 0
                resolved_dl_cnt = 0
                for it in to_visit:
                    aj_url = normalize_url(it.get("alljobsUrl") or "")
                    if not aj_url:
                        continue
                    detail_capture_box.update({"active": True, "url": "", "startDate": "", "deadline": "", "posts": 0})
                    try:
                        page.goto(aj_url, wait_until="domcontentloaded", timeout=18000)
                        try:
                            page.wait_for_load_state("networkidle", timeout=7000)
                        except Exception:
                            page.wait_for_timeout(2500)
                        page.wait_for_timeout(1200)

                        dom_detail = page.evaluate(r"""() => {
                            const links = [];
                            for (const a of Array.from(document.querySelectorAll('a[href], iframe[src]'))) {
                                if (a.closest('footer, header, nav')) continue;
                                const u = a.href || a.src || '';
                                if (u) links.push(u);
                            }
                            for (const el of Array.from(document.querySelectorAll('[onclick], button'))) {
                                if (el.closest('footer, header, nav')) continue;
                                const oc = el.getAttribute('onclick') || '';
                                if (oc) links.push(oc);
                            }
                            const htmlSnippet = (document.body ? (document.body.innerHTML || '') : '').slice(0, 25000);
                            const bodyTxt = (document.body ? (document.body.innerText || '') : '').slice(0, 8000);
                            return { links, bodyTxt, htmlSnippet };
                        }""") or {}

                        d_url = detail_capture_box["url"]
                        if not d_url:
                            for raw_l in dom_detail.get("links") or []:
                                for m_b in TELETALK_BARE_DOMAIN_RE.finditer(str(raw_l)):
                                    nl = normalize_url(m_b.group(0))
                                    if nl and extract_teletalk_subdomain(nl) and not is_blocked_non_circular_url(nl):
                                        d_url = nl
                                        break
                                if d_url:
                                    break
                        if not d_url:
                            for blob in (dom_detail.get("bodyTxt") or "", dom_detail.get("htmlSnippet") or ""):
                                for m_b in TELETALK_BARE_DOMAIN_RE.finditer(blob):
                                    nl = normalize_url(m_b.group(0))
                                    if nl and extract_teletalk_subdomain(nl) and not is_blocked_non_circular_url(nl):
                                        d_url = nl
                                        break
                                if d_url:
                                    break

                        dom_st, dom_dl = extract_dates_from_text(dom_detail.get("bodyTxt") or "", today_bd)
                        d_dl = detail_capture_box["deadline"] or dom_dl
                        d_st = detail_capture_box["startDate"] or dom_st
                        d_posts = max(detail_capture_box["posts"], extract_post_count(dom_detail.get("bodyTxt") or ""))

                        if d_url and not extract_teletalk_subdomain(it.get("explicitUrl", "")):
                            it["explicitUrl"] = d_url
                            resolved_direct_cnt += 1
                        if d_dl and not it.get("deadline"):
                            it["deadline"] = d_dl
                            resolved_dl_cnt += 1
                        if d_st and not it.get("startDate"):
                            it["startDate"] = d_st
                        if d_posts > int(it.get("posts") or 0):
                            it["posts"] = d_posts

                        if it.get("explicitUrl") or it.get("deadline"):
                            resolved_cache[aj_url] = {
                                "url": it.get("explicitUrl") or "",
                                "deadline": it.get("deadline") or "",
                                "startDate": it.get("startDate") or "",
                                "posts": int(it.get("posts") or 0),
                                "checkedAt": today_iso,
                            }
                            if it.get("source") == "existing_detail":
                                add_items([it])
                    except Exception:
                        pass
                    finally:
                        detail_capture_box["active"] = False

                print(f"[OK] Layer 1B resolved {resolved_direct_cnt} direct portal link(s) & {resolved_dl_cnt} deadline(s).")

            browser.close()
    except Exception as exc:
        print(f"[WARN] Playwright AllJobs pass failed: {exc}")

    collected = [it for it in collected if not (it.get("deadline") and is_expired(it["deadline"], today_bd))]
    if intercepted_json_urls:
        print(f"[DEBUG] Playwright JSON endpoints seen: {intercepted_json_urls[:6]}")
    print(f"[INFO] Layer 1 (Playwright) intercepted {len(intercepted_json_urls)} JSON resp(s), total active candidates: {len(collected)}")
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


def _find_ongoing_circular_suburl(body: str, base_url: str, sub: str) -> str:
    """
    Many official Teletalk portals (MSW, BIAM, BEPZA, BPC, TAX24, CSSYLHET, DCRANGAMATI, BIWTA)
    show a multi-circular landing page with an 'Ongoing Circular' or 'Current Circular' link
    pointing to the active campaign subfolder (e.g. /biam2026/, /msw2026/, /biwtaV3/).
    Extracts that active campaign URL while ignoring 'Previous Circular', PDF, admitcard & nav links.
    """
    if not body:
        return ""
    prev_m = re.search(r"(?:previous|old|archived|earlier)\s+circulars?", body, re.I)
    active_html = body[: prev_m.start()] if prev_m else body

    ongoing_m = re.search(r"(?:ongoing|current)\s+circulars?", active_html, re.I)
    if ongoing_m:
        zone_start = active_html.rfind("<a", 0, ongoing_m.start())
        if zone_start == -1 or (ongoing_m.start() - zone_start) > 250:
            zone_start = max(0, ongoing_m.start() - 120)
        search_zone = active_html[zone_start:]
    else:
        search_zone = active_html

    candidates: List[Tuple[int, str]] = []
    for m in re.finditer(r'<a[^>]+href\s*=\s*["\']([^"\'#]+)["\'][^>]*>(.*?)</a>', search_zone, re.I | re.S):
        raw_href = m.group(1).strip()
        link_txt = clean_text(m.group(2))
        low_href = raw_href.lower()
        low_txt = link_txt.lower()
        if not raw_href or low_href.startswith(("javascript:", "mailto:", "tel:")):
            continue
        if any(bad in low_href for bad in (".pdf", ".doc", ".jpg", ".png", "admit", "payment", "recover", "contact", "faq", "login", "index.php")):
            continue
        if any(bad in low_txt for bad in ("previous", "admit", "payment", "recover", "home", "result", "contact", "alljobs")):
            continue
        full = urllib.parse.urljoin(base_url, raw_href)
        parsed_full = urllib.parse.urlparse(full)
        parsed_base = urllib.parse.urlparse(base_url)
        if (parsed_full.hostname or "").lower() != (parsed_base.hostname or "").lower():
            continue
        if parsed_full.path.rstrip("/") == parsed_base.path.rstrip("/"):
            continue

        score = 0
        if ongoing_m:
            score += 40
        if any(k in low_txt for k in ("current circular", "ongoing circular", "new", "2026", "2027", "circular ref", "dated")):
            score += 50
        if any(k in low_href for k in ("2026", "2027", sub.lower(), "apply", "home.php", "circular")):
            score += 30
        if score >= 50:
            candidates.append((score, full))

    if not candidates:
        return ""
    candidates.sort(key=lambda x: x[0], reverse=True)
    return candidates[0][1]


def probe_teletalk_portal(
    sub: str,
    today_bd: datetime.date,
    from_alljobs: bool = False,
) -> Tuple[str, Optional[dict], bool]:
    sub = re.sub(r"[^a-z0-9-]", "", (sub or "").lower())
    if not sub or len(sub) < 2 or len(sub) > 30 or sub in IGNORED_SUBDOMAINS:
        return sub, None, False

    t_out = PRIORITY_PROBE_TIMEOUT if from_alljobs else PROBE_TIMEOUT
    r_cnt = 1 if from_alljobs else 0

    base_https = f"https://{sub}.teletalk.com.bd/"
    body, final_url = http_get_with_final_url(base_https, timeout=t_out, retries=r_cnt)
    if body is None:
        body, final_url = http_get_with_final_url(f"http://{sub}.teletalk.com.bd/", timeout=t_out, retries=0)
    if not body or len(body) < 80:
        return sub, None, False

    # 1. Follow 1-hop meta-refresh or JS redirect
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

    # 2. Follow multi-circular "Ongoing Circular" / "Current Circular" subfolder link if landing page has no direct apply.php
    root_bn, root_en = _extract_title_from_html(body)
    if not ACTIVE_APPLY_LINK_RE.search(body):
        ongoing_url = _find_ongoing_circular_suburl(body, final_url, sub)
        if ongoing_url:
            sub_body, sub_final = http_get_with_final_url(ongoing_url, timeout=t_out, retries=0)
            if sub_body and len(sub_body) >= 120:
                body, final_url = sub_body, sub_final

    # Strip "Previous Circular" archive text before extracting deadline so old 2023/2024 deadlines don't cause false expiry
    prev_cut = re.search(r"(?:previous|old|archived|earlier)\s+circulars?", body, re.I)
    active_body_for_dates = body[: prev_cut.start()] if prev_cut else body
    plain = clean_text(active_body_for_dates)

    st, dl = extract_dates_from_text(plain, today_bd)
    if dl and is_expired(dl, today_bd):
        return sub, None, True
    if EXPIRED_PHRASES_RE.search(plain) and not dl:
        return sub, None, True

    posts = extract_post_count(plain)
    bn_title, en_title = _extract_title_from_html(body)
    if not bn_title:
        bn_title = root_bn
    if not en_title:
        en_title = root_en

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

    # If confirmed active by AllJobs and portal responds with a valid non-expired Teletalk page,
    # accept it so PDF-only deadline portals (like msw, tax10, bpc, cssylhet) get direct links!
    if not dl and not has_active_apply_form and not from_alljobs:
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

    known_bn, known_en = KNOWN_ORGS.get(sub or code.lower(), ("", ""))
    en_title = clean_org_title(item.get("enTitle") or "") or known_en or f"{code} Recruitment Portal"
    raw_bn = clean_org_title(item.get("bnTitle") or "")
    if known_bn and not re.search(r"[\u0980-\u09FF]", raw_bn):
        bn_title = known_bn
    else:
        bn_title = raw_bn or known_bn or en_title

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

    new_sub = extract_teletalk_subdomain(new_rec.get("url", ""))
    old_sub = extract_teletalk_subdomain(old_rec.get("url", ""))
    if new_sub and not old_sub:
        merged["url"] = new_rec["url"]
        merged["domain"] = new_rec["domain"]
        merged["code"] = new_sub.upper()[:14]
        merged["badge"] = make_badge(merged["code"], merged.get("enTitle", ""))
    elif new_sub and old_sub == new_sub:
        old_path = urllib.parse.urlparse(old_rec.get("url", "")).path.strip("/")
        new_path = urllib.parse.urlparse(new_rec.get("url", "")).path.strip("/")
        if new_path and not old_path:
            merged["url"] = new_rec["url"]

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


def load_notified_history(path: Path) -> Tuple[Set[str], Dict[str, str], Dict[str, dict]]:
    raw = load_json_safe(path)
    keys: Set[str] = set()
    dated: Dict[str, str] = {}
    resolved_cache: Dict[str, dict] = {}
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
        if isinstance(raw.get("resolvedCache"), dict):
            for rk, rv in raw["resolvedCache"].items():
                if isinstance(rv, dict):
                    resolved_cache[str(rk)] = dict(rv)
        for k, v in raw.items():
            if k in ("notified", "history", "resolvedCache", "updatedAt", "schemaVersion"):
                continue
            sk = str(k).strip().lower()
            if sk and isinstance(v, (str, int, float, bool)):
                keys.add(sk)
                dated[sk] = str(v)[:10] if isinstance(v, str) and re.match(r"20\d{2}-\d{2}-\d{2}", v) else today_iso
    return keys, dated, resolved_cache


def save_notified_history(
    path: Path,
    dated: Dict[str, str],
    today_bd: datetime.date,
    resolved_cache: Optional[Dict[str, dict]] = None,
) -> None:
    cutoff = (today_bd - datetime.timedelta(days=120)).isoformat()
    cache_cutoff = (today_bd - datetime.timedelta(days=45)).isoformat()
    pruned = {
        k: v for k, v in sorted(dated.items())
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v) or v >= cutoff
    }
    pruned_cache: Dict[str, dict] = {}
    for rk, rv in sorted((resolved_cache or {}).items()):
        if not isinstance(rv, dict):
            continue
        c_dl = parse_iso_date(rv.get("deadline", ""))
        if c_dl and is_expired(c_dl, today_bd):
            continue
        c_chk = str(rv.get("checkedAt") or "")
        if c_chk and re.fullmatch(r"\d{4}-\d{2}-\d{2}", c_chk) and c_chk < cache_cutoff:
            continue
        pruned_cache[rk] = rv
    payload = {
        "updatedAt": datetime.datetime.now(BD_TZ).strftime("%Y-%m-%dT%H:%M:%S+06:00"),
        "notified": sorted(pruned.keys()),
        "history": pruned,
        "resolvedCache": pruned_cache,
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
    print(f"[INFO] Starting AbedonSathi Auto-Sync (v9 — Legacy TLS + Direct AllJobs + Existing Resolver) at {now_bd.isoformat()}")

    existing_raw = load_json_safe(OUTPUT_PATH)
    existing = existing_raw if isinstance(existing_raw, dict) else {}
    pinned_raw = load_json_safe(PINNED_PATH)
    pinned_cfg = pinned_raw if isinstance(pinned_raw, dict) else {}

    had_history_file = HISTORY_PATH.exists()
    notified_keys, notified_dated, resolved_cache = load_notified_history(HISTORY_PATH)
    initial_cache_snapshot = json.dumps(resolved_cache, sort_keys=True, ensure_ascii=False)

    existing_unresolved = [
        c for c in (existing.get("circulars") or [])
        if isinstance(c, dict)
        and str(c.get("code") or "").upper() != "ALLJOBS"
        and str(c.get("domain") or "").lower() == "alljobs.teletalk.com.bd"
    ]

    # Layer 1: Playwright Headless Chromium on AllJobs + Smart-Cached Detail-Page Resolver
    raw_alljobs = fetch_alljobs_with_playwright(
        today_bd,
        resolved_cache=resolved_cache,
        existing_unresolved=existing_unresolved,
    )
    if not raw_alljobs:
        raw_alljobs = fetch_alljobs_http_fallback()
    print(f"[INFO] Layer 1 (AllJobs) total active candidates: {len(raw_alljobs)}")

    # Layer 2: Multi-Source Public Subdomain Discovery
    crtsh_subs = discover_subdomains_multi_source(today_bd)

    # Layer 3: Build Priority Probe List (AllJobs direct/guessed subs get priority timeout + PDF-deadline tolerance)
    alljobs_priority_subs: Set[str] = set()
    item_guessed_subs: List[Tuple[dict, List[str]]] = []
    for it in raw_alljobs:
        cands = guess_candidate_subdomains(
            title_en=it.get("enTitle", ""),
            title_bn=it.get("bnTitle", ""),
            code=it.get("code", ""),
            explicit_url=it.get("explicitUrl", ""),
        )
        item_guessed_subs.append((it, cands))
        for c_sub in cands:
            alljobs_priority_subs.add(c_sub)

    for old_c in existing.get("circulars", []) or []:
        if not isinstance(old_c, dict) or str(old_c.get("code", "")).upper() == "ALLJOBS":
            continue
        sub = extract_teletalk_subdomain(str(old_c.get("url", "")))
        if sub:
            alljobs_priority_subs.add(sub)
        elif str(old_c.get("domain") or "").lower() == "alljobs.teletalk.com.bd":
            for g_sub in guess_candidate_subdomains(
                title_en=str(old_c.get("enTitle") or ""),
                title_bn=str(old_c.get("bnTitle") or ""),
                code=str(old_c.get("code") or ""),
            ):
                alljobs_priority_subs.add(g_sub)

    discovered_subs: Set[str] = set(crtsh_subs) | set(WATCHLIST_SUBDOMAINS) | alljobs_priority_subs

    probe_targets = sorted(discovered_subs)
    print(f"[INFO] Layer 3: Deep-probing {len(probe_targets)} official *.teletalk.com.bd portals ({len(alljobs_priority_subs)} priority from AllJobs)...")

    probed_items: Dict[str, dict] = {}
    explicitly_expired_subs: Set[str] = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=PROBE_WORKERS) as pool:
        futs = {
            pool.submit(probe_teletalk_portal, sub, today_bd, sub in alljobs_priority_subs): sub
            for sub in probe_targets
        }
        for fut in concurrent.futures.as_completed(futs):
            try:
                sub, item, is_exp = fut.result()
                if is_exp:
                    explicitly_expired_subs.add(sub)
                elif item:
                    probed_items[sub] = item
            except Exception:
                pass
    missed_priority = sorted(s for s in alljobs_priority_subs if s not in probed_items and s not in explicitly_expired_subs)
    print(f"[OK] Layer 3 live verified portals: {len(probed_items)} | Explicitly expired: {len(explicitly_expired_subs)}")
    if missed_priority:
        print(f"[DEBUG] Priority subs without Layer 3 hit ({len(missed_priority)}): {missed_priority[:15]}")

    # Layer 4: Clean Deduplicated Merge (also merges AllJobs entry with its resolved direct *.teletalk.com.bd portal!)
    records_by_key: Dict[str, dict] = {}
    title_to_key: Dict[str, str] = {}

    def record_key(rec: dict) -> str:
        if rec.get("code") == "ALLJOBS":
            return "code:ALLJOBS"
        sub = extract_teletalk_subdomain(rec.get("url", ""))
        if sub:
            return f"sub:{sub}"
        code = str(rec.get("code") or "").upper()
        if code and code not in ("JOB", "TELETALK", "CS", "DC"):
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
            if not dl and int(rec.get("posts") or 0) <= 0:
                return
        if dl and is_expired(dl, today_bd):
            return
        sub = extract_teletalk_subdomain(rec.get("url", ""))
        if sub and sub in explicitly_expired_subs and not rec.get("pinned"):
            return

        k = record_key(rec)
        org_norm = normalize_org_key(rec.get("enTitle") or rec.get("bnTitle") or "")

        # Cross-dedupe: if an alljobs entry and a direct *.teletalk.com.bd entry represent the same org, merge into the direct key
        existing_key_by_title = title_to_key.get(org_norm) if len(org_norm) >= 10 else None
        if existing_key_by_title and existing_key_by_title != k and existing_key_by_title in records_by_key:
            old_r = records_by_key[existing_key_by_title]
            old_is_direct = bool(extract_teletalk_subdomain(old_r.get("url", "")))
            new_is_direct = bool(sub)
            if new_is_direct and not old_is_direct:
                merged_r = merge_two_records(old_r, rec, today_bd)
                del records_by_key[existing_key_by_title]
                records_by_key[k] = merged_r
                title_to_key[org_norm] = k
                return
            if old_is_direct and not new_is_direct:
                records_by_key[existing_key_by_title] = merge_two_records(old_r, rec, today_bd)
                return

        if k in records_by_key:
            records_by_key[k] = merge_two_records(records_by_key[k], rec, today_bd)
        else:
            records_by_key[k] = rec
        if len(org_norm) >= 10:
            title_to_key[org_norm] = k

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

    # Track live AllJobs URLs/titles from this run so stale removed deadline-less AllJobs items auto-expire!
    live_alljobs_urls = {normalize_url(x.get("alljobsUrl") or "").lower() for x in raw_alljobs if x.get("alljobsUrl")}
    live_alljobs_titles = {normalize_org_key(x.get("enTitle") or x.get("bnTitle") or "") for x in raw_alljobs}
    alljobs_succeeded = len(raw_alljobs) >= 5

    # 4b. Preserve existing non-expired circulars (safeguard on outages; auto-drop stale removed AllJobs items)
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
        old_posts = int(old_c.get("posts") or 0)
        old_start = str(old_c.get("startDate") or "")
        if old_dom == "alljobs.teletalk.com.bd":
            # First try direct upgrade from newly verified Layer 3 probed_items
            upgraded_direct = False
            for g_sub in guess_candidate_subdomains(
                title_en=str(old_c.get("enTitle") or ""),
                title_bn=str(old_c.get("bnTitle") or ""),
                code=str(old_c.get("code") or ""),
            ):
                if g_sub in probed_items:
                    p_hit = probed_items[g_sub]
                    old_url = p_hit["explicitUrl"]
                    if not old_dl and p_hit.get("deadline"):
                        old_dl = parse_iso_date(p_hit["deadline"])
                    if not old_start and p_hit.get("startDate"):
                        old_start = parse_iso_date(p_hit["startDate"])
                    old_posts = max(old_posts, int(p_hit.get("posts") or 0))
                    upgraded_direct = True
                    break
            if not upgraded_direct:
                cached = resolved_cache.get(old_url)
                if cached and normalize_url(cached.get("url", "")) and not is_blocked_non_circular_url(cached.get("url", "")):
                    old_url = normalize_url(cached["url"])
                    if not old_dl and cached.get("deadline"):
                        old_dl = parse_iso_date(cached["deadline"])
                else:
                    if not old_dl and old_posts <= 0:
                        continue
                    old_title_norm = normalize_org_key(old_c.get("enTitle") or old_c.get("bnTitle") or "")
                    if alljobs_succeeded and not old_dl and old_url.lower() not in live_alljobs_urls and old_title_norm not in live_alljobs_titles:
                        continue
        if old_c.get("isLive") or old_dl:
            upsert_record(build_circular_record({
                "enTitle": old_c.get("enTitle") or old_c.get("bnTitle") or "",
                "bnTitle": old_c.get("bnTitle") or old_c.get("enTitle") or "",
                "code": old_c.get("code") or "",
                "explicitUrl": old_url,
                "posts": old_posts,
                "startDate": old_start,
                "deadline": old_dl,
                "pinned": bool(old_c.get("pinned", False)),
            }, "", today_bd))

    # 4c. Live AllJobs items (enriched with direct probed portal URL + portal-extracted deadline/posts)
    upgraded_from_probe = 0
    for item, cands in item_guessed_subs:
        if is_expired(item.get("deadline", ""), today_bd):
            continue
        matched_probe = None
        for c_sub in cands:
            if c_sub in probed_items:
                matched_probe = probed_items[c_sub]
                break
        if matched_probe:
            enriched = dict(item)
            if not extract_teletalk_subdomain(enriched.get("explicitUrl", "")):
                enriched["explicitUrl"] = matched_probe["explicitUrl"]
                upgraded_from_probe += 1
            if not enriched.get("deadline") and matched_probe.get("deadline"):
                enriched["deadline"] = matched_probe["deadline"]
            if not enriched.get("startDate") and matched_probe.get("startDate"):
                enriched["startDate"] = matched_probe["startDate"]
            if int(matched_probe.get("posts") or 0) > int(enriched.get("posts") or 0):
                enriched["posts"] = int(matched_probe["posts"])
            # Save discovered direct URL into resolvedCache for instant reuse next run
            aj_u = normalize_url(item.get("alljobsUrl") or "")
            if aj_u and "alljobs.teletalk.com.bd/jobs/" in aj_u.lower():
                resolved_cache[aj_u] = {
                    "url": enriched["explicitUrl"],
                    "deadline": enriched.get("deadline") or "",
                    "startDate": enriched.get("startDate") or "",
                    "posts": int(enriched.get("posts") or 0),
                    "checkedAt": today_iso,
                }
            upsert_record(build_circular_record(enriched, matched_probe["explicitUrl"], today_bd))
        else:
            upsert_record(build_circular_record(item, "", today_bd))

    if upgraded_from_probe:
        print(f"[OK] Upgraded {upgraded_from_probe} AllJobs item(s) to direct *.teletalk.com.bd portal links via Layer 3.")

    # 4d. Verified live direct Teletalk portals (from crt.sh + watchlist + direct probes)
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
    direct_cnt = sum(1 for r in merged if extract_teletalk_subdomain(r.get("url", "")))
    print(f"[INFO] Final merged count: {len(merged)} total ({direct_cnt} direct *.teletalk.com.bd portals)")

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

    # Detect truly brand-new live circulars & send FCM push (avoid re-pushing URL upgrades via normalized title key)
    new_for_push: List[dict] = []
    for c in merged:
        if not c.get("isLive") or c.get("code") == "ALLJOBS":
            continue
        sub = extract_teletalk_subdomain(c.get("url", ""))
        title_key = "t:" + normalize_org_key(c.get("enTitle") or c.get("bnTitle") or "")
        keys_to_check = {
            c.get("url", "").lower(),
            c.get("domain", "").lower(),
            c.get("code", "").lower(),
        }
        if sub:
            keys_to_check.add(sub)
        if len(title_key) > 10:
            keys_to_check.add(title_key)
        if not any(k in notified_keys for k in keys_to_check if k):
            new_for_push.append(c)

    cache_changed = json.dumps(resolved_cache, sort_keys=True, ensure_ascii=False) != initial_cache_snapshot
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
            t_key = "t:" + normalize_org_key(c.get("enTitle") or c.get("bnTitle") or "")
            if len(t_key) > 10:
                notified_dated[t_key] = today_iso
                notified_keys.add(t_key)
        save_notified_history(HISTORY_PATH, notified_dated, today_bd, resolved_cache=resolved_cache)
    elif cache_changed or not HISTORY_PATH.exists():
        save_notified_history(HISTORY_PATH, notified_dated, today_bd, resolved_cache=resolved_cache)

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
