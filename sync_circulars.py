#!/usr/bin/env python3
"""
AbedonSathi Multi-Source Direct Teletalk Circulars Auto-Sync & FCM Push (v4)
============================================================================
Designed to run in the ROOT of `abedonsathi-privacy` via `.github/workflows/sync-circulars.yml`
(`python sync_circulars.py`).

What it does every 3 hours automatically:
  1. Multi-Source Discovery:
     - Official AllJobs Teletalk Search API (empty + keyword sweep), extra govt APIs,
       Next.js __NEXT_DATA__, App Router RSC chunks, HTML links & JS bundle API discovery.
     - Public BD Govt Job RSS/Atom feeds (discovers brand-new `*.teletalk.com.bd` portals
       like `katax`, `msw`, `ndr`, `dgfood`, `dpe` immediately even if AllJobs API lags).
     - Curated 60+ Official BD Teletalk agency subdomain watchlist.
     - Preserves existing non-expired circulars and `pinned-circulars.json` overrides.
  2. Parallel Official Portal Verification:
     - Concurrently probes `https://<sub>.teletalk.com.bd/` (SSL-tolerant for Teletalk certs)
       to verify live status, resolve direct 1-tap Apply URLs, and extract org titles,
       start dates, deadlines & post counts.
  3. Safe Merge & BDT (UTC+6) Expiry Guard:
     - Removes expired circulars automatically, never wipes valid circulars on server outages,
       supports up to 120 active circulars & 25 in-app notifications.
  4. Firebase Cloud Messaging (FCM HTTP v1) Push Alerts:
     - Sends a single clean Bangla push notification to topic `abedonsathi_circulars`
       (channel `abedon_circulars`, `targetTab: "circulars"`) when brand-new live circulars
       are detected, tracked cleanly in `notified_history.json` (no duplicate spam).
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
import xml.etree.ElementTree as ET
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
# Works cleanly whether placed in repo root OR inside scripts/
ROOT_DIR = SCRIPT_PATH.parent.parent if SCRIPT_PATH.parent.name == "scripts" else SCRIPT_PATH.parent
OUTPUT_PATH = ROOT_DIR / "circulars.json"
PINNED_PATH = ROOT_DIR / "pinned-circulars.json"
HISTORY_PATH = ROOT_DIR / "notified_history.json"

BD_TZ = datetime.timezone(datetime.timedelta(hours=6))
MAX_CIRCULARS = 120
MAX_NOTIFICATIONS = 25
REQUEST_TIMEOUT = 15
PROBE_TIMEOUT = 8
PROBE_WORKERS = 12

FCM_TOPIC = "abedonsathi_circulars"
FCM_CHANNEL_ID = "abedon_circulars"

USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
)

SEARCH_API_BASE = "https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword="
FALLBACK_SEARCH_KEYWORDS = [
    "a", "e", "o", "i", "u",
    "Department", "Directorate", "Ministry", "Bangladesh", "Office", "Board", "Authority", "Commission", "Tax",
]
EXTRA_API_ENDPOINTS = [
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/government",
    "https://alljobs.teletalk.com.bd/api/v1/published-jobs/govt",
    "https://alljobs.teletalk.com.bd/api/v1/government-jobs",
    "https://alljobs.teletalk.com.bd/api/v1/jobs/government",
    "https://alljobs.teletalk.com.bd/api/v1/jobs?type=govt&limit=100",
]
HTML_LIST_URLS = [
    "https://alljobs.teletalk.com.bd/jobs/government",
    "https://alljobs.teletalk.com.bd/",
]

# Public BD Govt Job RSS / Feed URLs that publish newly launched *.teletalk.com.bd links
DISCOVERY_FEEDS = [
    "https://bdgovtjob.net/feed/",
    "https://www.bdgovtjob.net/feed/",
    "https://jobscircularbd.com/feed/",
    "https://alljobsbd.com/feed/",
    "https://teletalkalljobs.com/feed/",
    "https://bdjobstoday.info/feed/",
    "https://chakrirbazar.com/feed/",
    "https://govtjobsbd.net/feed/",
    "https://bd-career.org/feed/",
    "https://ejobscircular.com/feed/",
]

IGNORED_SUBDOMAINS = {
    "alljobs", "www", "mail", "webmail", "smtp", "ftp", "ns1", "ns2", "cpanel",
    "vas", "my", "care", "support", "help", "portal", "login", "api", "cdn",
    "static", "assets", "media", "img", "images", "files", "download", "test",
    "dev", "staging", "demo", "old", "backup", "teletalk", "corporate", "eshop",
    "selfcare", "recharge", "pay", "payment", "sms", "otp", "career", "job", "govt", "bd",
}

# Known official Bangla & English org names for recurring Teletalk portals
KNOWN_ORGS: Dict[str, Tuple[str, str]] = {
    "katax": ("কর কমিশনারের কার্যালয়, কর আপিল অঞ্চল-খুলনা (KATAX)", "Taxes Appeal Zone, Khulna (KATAX)"),
    "msw": ("সমাজকল্যাণ মন্ত্রণালয় (MSW)", "Ministry of Social Welfare (MSW)"),
    "ndr": ("জাতীয় উন্নয়ন ও নিয়োগ পোর্টাল (NDR)", "NDR Teletalk Portal"),
    "dpe": ("প্রাথমিক শিক্ষা অধিদপ্তর (DPE)", "Directorate of Primary Education (DPE)"),
    "dgfood": ("খাদ্য অধিদপ্তর (DGFOOD)", "Directorate General of Food (DGFOOD)"),
    "nsi": ("জাতীয় নিরাপত্তা গোয়েন্দা অধিদপ্তর (NSI)", "National Security Intelligence (NSI)"),
    "acc": ("দুর্নীতি দমন কমিশন (দুদক / ACC)", "Anti-Corruption Commission (ACC)"),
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
    "dc": ("জেলা প্রশাসকের কার্যালয় (DC Office)", "Deputy Commissioner Office"),
    "dip": ("ইমিগ্রেশন ও পাসপোর্ট অধিদপ্তর (DIP)", "Department of Immigration & Passports (DIP)"),
    "dnc": ("মাদকদ্রব্য নিয়ন্ত্রণ অধিদপ্তর (DNC)", "Department of Narcotics Control (DNC)"),
    "mopa": ("জনপ্রশাসন মন্ত্রণালয় (MOPA)", "Ministry of Public Administration (MOPA)"),
    "mod": ("প্রতিরক্ষা মন্ত্রণালয় (MOD)", "Ministry of Defence (MOD)"),
    "mof": ("অর্থ মন্ত্রণালয় (MOF)", "Ministry of Finance (MOF)"),
    "mol": ("ভূমি মন্ত্রণালয় (MOL)", "Ministry of Land (MOL)"),
    "moa": ("কৃষি মন্ত্রণালয় (MOA)", "Ministry of Agriculture (MOA)"),
    "cga": ("হিসাব মহানিয়ন্ত্রকের কার্যালয় (CGA)", "Controller General of Accounts (CGA)"),
    "barc": ("বাংলাদেশ কৃষি গবেষণা কাউন্সিল (BARC)", "Bangladesh Agricultural Research Council (BARC)"),
    "bari": ("বাংলাদেশ কৃষি গবেষণা ইনস্টিটিউট (BARI)", "Bangladesh Agricultural Research Institute (BARI)"),
    "bcsir": ("বাংলাদেশ বিজ্ঞান ও শিল্প গবেষণা পরিষদ (BCSIR)", "BCSIR Recruitment"),
    "badc": ("বাংলাদেশ কৃষি উন্নয়ন কর্পোরেশন (BADC)", "Bangladesh Agricultural Development Corp (BADC)"),
}

WATCHLIST_SUBDOMAINS = sorted(KNOWN_ORGS.keys())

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
        "startDate": "",
        "deadline": "",
        "posts": 0,
        "pinned": True,
        "isUpcoming": False,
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
        "startDate": "",
        "deadline": "",
        "posts": 0,
        "pinned": False,
        "isUpcoming": False,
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
        "startDate": "",
        "deadline": "",
        "posts": 0,
        "pinned": False,
        "isUpcoming": False,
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
        "startDate": "",
        "deadline": "",
        "posts": 0,
        "pinned": False,
        "isUpcoming": False,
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
        "startDate": "",
        "deadline": "",
        "posts": 0,
        "pinned": False,
        "isUpcoming": False,
        "isLive": False,
    },
]

# ==================== DATE, TEXT & URL HELPERS ====================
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


def clean_text(val: Any) -> str:
    if val is None or isinstance(val, (dict, list, bool)):
        return ""
    s = html_lib.unescape(str(val))
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", s).strip()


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
    """Parses ISO, DD/MM/YYYY, DD-MM-YYYY, DD Month YYYY, Month DD YYYY in English & Bangla."""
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
    """Extracts (startDate, deadline) ISO strings from Bangla/English circular text."""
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


def http_get_text(
    url: str,
    accept: str = "application/json, text/plain, */*",
    timeout: int = REQUEST_TIMEOUT,
    retries: int = 1,
) -> Optional[str]:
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
                    return None
                resp.encoding = resp.encoding or "utf-8"
                return resp.text[:2_500_000]
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_RELAXED) as resp:
                status = getattr(resp, "status", 200)
                if status and status >= 400:
                    return None
                raw = resp.read(2_500_000)
                charset = resp.headers.get_content_charset() or "utf-8"
                return raw.decode(charset, errors="replace")
        except Exception:
            if attempt < retries:
                time.sleep(0.6 * (attempt + 1))
    return None


# ==================== SOURCE 1: OFFICIAL ALLJOBS API & HTML ====================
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
    title_en = org_en or post_en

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

    subtitle_hint = post_en if (org_en and post_en and post_en.lower() != org_en.lower()) else ""

    return {
        "enTitle": title_en,
        "bnTitle": title_bn,
        "postHint": subtitle_hint[:80],
        "code": code,
        "explicitUrl": explicit_url,
        "alljobsUrl": alljobs_url or HTML_LIST_URLS[0],
        "posts": posts,
        "startDate": start_date,
        "deadline": deadline,
        "source": "alljobs",
    }


def extract_jobs_from_json_payload(data: Any, source_label: str) -> list:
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
            print(f"[OK] Extracted {len(parsed)} circulars from {source_label} (path={path}, score={score}).")
            return parsed
    return []


def fetch_from_endpoints(endpoints: list, merge_all: bool = False) -> list:
    seen_eps: Set[str] = set()
    collected: list = []
    seen_keys: Set[Tuple[str, str]] = set()

    for ep in endpoints:
        if not ep or ep in seen_eps:
            continue
        seen_eps.add(ep)
        body = http_get_text(ep, accept="application/json, text/plain, */*", timeout=REQUEST_TIMEOUT, retries=1)
        if not body:
            continue
        stripped = body.lstrip()
        if not stripped or stripped[0] not in ("{", "["):
            continue
        try:
            data = json.loads(body)
        except Exception:
            continue
        parsed = extract_jobs_from_json_payload(data, ep)
        if parsed:
            for it in parsed:
                k = (it.get("code", ""), it.get("enTitle", "").lower())
                if k not in seen_keys:
                    seen_keys.add(k)
                    collected.append(it)
            if not merge_all and len(collected) >= 12:
                return collected
    return collected


def fetch_alljobs_search_api() -> list:
    primary = fetch_from_endpoints([SEARCH_API_BASE], merge_all=False)
    if len(primary) >= 12:
        return primary
    print(f"[INFO] Primary AllJobs search returned {len(primary)} item(s); running keyword sweep...")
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
    pushes = re.findall(r'self\.__next_f\.push\(\[\s*\d+\s*,\s*"((?:[^"\\]|\\.)*)"\s*\]\)', page, re.S)
    if not pushes:
        return []
    combined = []
    for raw_str in pushes:
        try:
            combined.append(json.loads('"' + raw_str + '"'))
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
                return items
        except Exception:
            continue
    return []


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
        low = u.lower()
        prio = 2 if any(k in low for k in ("government", "jobs", "page", "index", "main", "app")) else (1 if "/_next/static/chunks/" in low else 0)
        candidates.append((prio, u))

    candidates.sort(key=lambda x: x[0], reverse=True)
    for _, js_url in candidates[:6]:
        js_text = http_get_text(js_url, accept="application/javascript, text/javascript, */*", timeout=10, retries=0)
        if not js_text:
            continue
        for p in re.findall(r'["\']((?:https://alljobs\.teletalk\.com\.bd)?/api/(?:v\d+/)?[a-zA-Z0-9/_-]{3,90}(?:\?[a-zA-Z0-9_=&%-]{0,60})?)["\']', js_text):
            if any(k in p.lower() for k in ("job", "gov", "circ", "org", "comp", "publish")):
                found_paths.append(p)

    discovered_urls = []
    seen: Set[str] = set()
    for p in found_paths:
        if "${" in p or any(skip in p.lower() for skip in ("auth", "login", "register", "profile", "apply/", "payment", "user")):
            continue
        full = p if p.startswith("http") else ("https://alljobs.teletalk.com.bd" + p)
        if full not in seen:
            seen.add(full)
            discovered_urls.append(full)
    return discovered_urls[:8]


def fetch_from_alljobs_html() -> list:
    for list_url in HTML_LIST_URLS:
        page = http_get_text(list_url, accept="text/html,application/xhtml+xml,*/*", timeout=REQUEST_TIMEOUT, retries=1)
        if not page:
            continue

        m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', page, re.S | re.I)
        if m_next:
            try:
                parsed = extract_jobs_from_json_payload(json.loads(m_next.group(1)), "__NEXT_DATA__")
                if parsed:
                    return parsed
            except Exception:
                pass

        rsc_items = extract_rsc_json_chunks(page)
        if rsc_items:
            return rsc_items

        parsed = []
        seen_urls: Set[str] = set()
        link_pat = re.compile(
            r'<a[^>]+href=["\']((?:/jobs/government/[^"\']+|https?://[a-z0-9-]+\.teletalk\.com\.bd/?[^"\']*))["\'][^>]*>(.*?)</a>',
            re.S | re.I,
        )
        for m in link_pat.finditer(page):
            full_url = normalize_url(m.group(1))
            if not full_url or full_url in seen_urls:
                continue
            if re.match(r"^https?://(?:www\.|alljobs\.)?teletalk\.com\.bd/?(?:jobs/government/?)?$", full_url, re.I):
                continue
            ctx_chunk = clean_text(page[max(0, m.start() - 500) : m.end() + 140])
            link_text = clean_text(m.group(2))
            title_cand = link_text
            if not title_cand or title_cand.lower() in ("view job", "see openings", "apply now", "details", "apply", "view"):
                m_org = re.search(r"([A-Za-z0-9,.\-&'\u0980-\u09FF ]{6,140}\([A-Za-z0-9\s_-]{2,18}\))", ctx_chunk)
                if m_org:
                    title_cand = clean_text(m_org.group(1))
                else:
                    continue
            code = extract_code(title_cand, "", full_url)
            seen_urls.add(full_url)
            parsed.append({
                "enTitle": title_cand,
                "bnTitle": title_cand,
                "postHint": "",
                "code": code,
                "explicitUrl": full_url if extract_teletalk_subdomain(full_url) else "",
                "alljobsUrl": full_url,
                "posts": extract_post_count(ctx_chunk),
                "startDate": "",
                "deadline": "",
                "source": "alljobs_html",
            })
        if parsed:
            print(f"[OK] Parsed {len(parsed)} circulars from AllJobs HTML cards.")
            return parsed

        discovered = discover_api_endpoints_from_html(page)
        if discovered:
            disc_items = fetch_from_endpoints(discovered, merge_all=False)
            if disc_items:
                return disc_items
    return []


# ==================== SOURCE 2: PUBLIC BD GOVT JOB RSS / WEB FEEDS ====================
def parse_rss_feed_xml(xml_text: str, today_bd: datetime.date) -> List[dict]:
    results: List[dict] = []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return results

    items = root.findall(".//item") + root.findall(".//{http://www.w3.org/2005/Atom}entry")
    for item in items[:65]:
        parts: List[str] = []
        title_txt = ""
        for child in item:
            tag = child.tag.split("}")[-1].lower()
            val = "".join(child.itertext())
            if tag == "title" and not title_txt:
                title_txt = clean_text(val)
            if val:
                parts.append(val)
        full_blob = "\n".join(parts)
        matches = list(TELETALK_URL_RE.finditer(full_blob))
        if not matches:
            continue

        seen_subs: Set[str] = set()
        for m in matches:
            sub = extract_teletalk_subdomain(m.group(0))
            if not sub or sub in seen_subs:
                continue
            seen_subs.add(sub)
            st, dl = extract_dates_from_text(title_txt + "\n" + full_blob, today_bd)
            if dl and is_expired(dl, today_bd):
                continue

            cleaned_title = re.sub(r"\s*[-–|•]\s*[০-৯0-9]{1,2}/[০-৯0-9]{1,2}\s*$", "", title_txt).strip()
            cleaned_title = re.sub(
                r"\s*(?:Job Circular\s*20\d{2}|নিয়োগ বিজ্ঞপ্তি\s*[২০0-9]{2,4}|নিয়োগ বিজ্ঞপ্তি\s*[২০0-9]{2,4}).*$",
                "",
                cleaned_title,
                flags=re.I,
            ).strip()
            known_bn, known_en = KNOWN_ORGS.get(sub, ("", ""))
            has_bn = bool(re.search(r"[\u0980-\u09FF]", cleaned_title))
            bn_title = cleaned_title if (has_bn and len(cleaned_title) >= 5) else (known_bn or cleaned_title)
            en_title = (cleaned_title if (not has_bn and len(cleaned_title) >= 5) else "") or known_en or bn_title or f"{sub.upper()} Recruitment Portal"

            results.append({
                "enTitle": en_title[:125],
                "bnTitle": (bn_title or en_title)[:125],
                "postHint": "",
                "code": sub.upper()[:14],
                "explicitUrl": f"https://{sub}.teletalk.com.bd/",
                "alljobsUrl": f"https://{sub}.teletalk.com.bd/",
                "posts": extract_post_count(title_txt + " " + full_blob),
                "startDate": st,
                "deadline": dl,
                "source": "bd_rss",
            })
    return results


def discover_from_rss_feeds(today_bd: datetime.date) -> List[dict]:
    collected: List[dict] = []

    def fetch_one(feed_url: str) -> List[dict]:
        txt = http_get_text(feed_url, accept="application/rss+xml, application/xml, text/xml, */*", timeout=11, retries=1)
        if not txt:
            return []
        head = txt[:600].lower()
        if "<rss" in head or "<feed" in head or "<?xml" in head:
            return parse_rss_feed_xml(txt, today_bd)
        out: List[dict] = []
        seen_subs: Set[str] = set()
        for m in TELETALK_URL_RE.finditer(txt):
            sub = extract_teletalk_subdomain(m.group(0))
            if not sub or sub in seen_subs:
                continue
            seen_subs.add(sub)
            snippet = txt[max(0, m.start() - 320) : min(len(txt), m.end() + 420)]
            st, dl = extract_dates_from_text(snippet, today_bd)
            if dl and is_expired(dl, today_bd):
                continue
            known_bn, known_en = KNOWN_ORGS.get(sub, ("", ""))
            out.append({
                "enTitle": known_en or f"{sub.upper()} Recruitment Portal",
                "bnTitle": known_bn or known_en or f"{sub.upper()} নিয়োগ পোর্টাল",
                "postHint": "",
                "code": sub.upper()[:14],
                "explicitUrl": f"https://{sub}.teletalk.com.bd/",
                "alljobsUrl": f"https://{sub}.teletalk.com.bd/",
                "posts": extract_post_count(snippet),
                "startDate": st,
                "deadline": dl,
                "source": "bd_html",
            })
        return out

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for batch in pool.map(fetch_one, DISCOVERY_FEEDS):
            collected.extend(batch)

    print(f"[INFO] Discovered {len(collected)} Teletalk candidate(s) from BD govt job RSS feeds.")
    return collected


# ==================== SOURCE 3: DIRECT OFFICIAL TELETALK PORTAL PROBE ====================
EXPIRED_PHRASES_RE = re.compile(
    r"(?:application\s*(?:date|time|period)\s*(?:has\s*been\s*)?(?:expired|over|closed)|"
    r"submission\s*(?:date|time)\s*(?:is\s*)?(?:over|closed|expired)|"
    r"no\s*active\s*circular|circular\s*not\s*found|under\s*construction)",
    re.I,
)
ACTIVE_FORM_RE = re.compile(
    r"(?:apply\.php|online\s*application\s*form|application\s*form|download\s*circular|applicant.?s\s*copy|advertisement)",
    re.I,
)


def probe_teletalk_portal(sub: str, today_bd: datetime.date) -> Tuple[str, Optional[dict], bool]:
    """
    Directly probes https://<sub>.teletalk.com.bd/ (and http fallback).
    Returns (sub, extracted_item_or_None, explicitly_expired).
    """
    sub = re.sub(r"[^a-z0-9-]", "", (sub or "").lower())
    if not sub or len(sub) < 2 or len(sub) > 30 or sub in IGNORED_SUBDOMAINS:
        return sub, None, False

    body = http_get_text(f"https://{sub}.teletalk.com.bd/", accept="text/html,*/*", timeout=PROBE_TIMEOUT, retries=0)
    if body is None:
        body = http_get_text(f"http://{sub}.teletalk.com.bd/", accept="text/html,*/*", timeout=PROBE_TIMEOUT, retries=0)
    if not body or len(body) < 120:
        return sub, None, False

    plain = clean_text(body)
    low_body = body.lower()
    if not any(k in low_body for k in ("teletalk", "application", "admit", "circular", "apply", "online", "bangladesh")):
        return sub, None, False

    st, dl = extract_dates_from_text(plain, today_bd)
    if dl and is_expired(dl, today_bd):
        return sub, None, True

    has_apply = bool(ACTIVE_FORM_RE.search(body))
    if EXPIRED_PHRASES_RE.search(plain) and not dl:
        return sub, None, True

    en_title = ""
    bn_title = ""
    if BeautifulSoup is not None:
        try:
            soup = BeautifulSoup(body, "html.parser")
            t_tag = soup.title.string if soup.title and soup.title.string else ""
            t_clean = re.sub(r"\s*[-|:]\s*(?:teletalk|home|online application).*$", "", clean_text(t_tag), flags=re.I).strip()
            if len(t_clean) >= 4 and t_clean.lower() not in ("teletalk", "home", "index", "welcome", "404 not found", "403 forbidden"):
                if re.search(r"[\u0980-\u09FF]", t_clean):
                    bn_title = t_clean
                else:
                    en_title = t_clean
            if not en_title and not bn_title:
                for htag in soup.find_all(["h1", "h2", "h3", "h4"], limit=6):
                    ht = clean_text(htag.get_text(" ", strip=True))
                    if 5 <= len(ht) <= 115 and "teletalk" not in ht.lower():
                        if re.search(r"[\u0980-\u09FF]", ht):
                            bn_title = ht
                        else:
                            en_title = ht
                        break
        except Exception:
            pass
    else:
        tm = re.search(r"<title[^>]*>(.*?)</title>", body, re.I | re.S)
        if tm:
            t_clean = re.sub(r"\s*[-|:]\s*(?:teletalk|home|online application).*$", "", clean_text(tm.group(1)), flags=re.I).strip()
            if len(t_clean) >= 4 and t_clean.lower() not in ("teletalk", "home", "index", "welcome"):
                if re.search(r"[\u0980-\u09FF]", t_clean):
                    bn_title = t_clean
                else:
                    en_title = t_clean

    if not dl and not has_apply:
        return sub, None, False

    known_bn, known_en = KNOWN_ORGS.get(sub, ("", ""))
    final_en = en_title or known_en or f"{sub.upper()} Recruitment Portal"
    final_bn = bn_title or known_bn or final_en

    portal_url = f"https://{sub}.teletalk.com.bd/"
    return sub, {
        "enTitle": final_en[:125],
        "bnTitle": final_bn[:125],
        "postHint": "",
        "code": sub.upper()[:14],
        "explicitUrl": portal_url,
        "alljobsUrl": portal_url,
        "posts": extract_post_count(plain),
        "startDate": st,
        "deadline": dl,
        "verifiedLive": True,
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
    en_title = clean_text(item.get("enTitle") or "") or known_en or f"{code} Recruitment Portal"
    bn_title = clean_text(item.get("bnTitle") or "") or known_bn or en_title

    is_upcoming = bool(start_date and start_date > today_bd.isoformat())
    is_live = not is_upcoming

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
    """Combines richer title, direct portal URL, deadline, startDate & post count."""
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

    bn_parts: List[str] = []
    en_parts: List[str] = []
    posts = int(merged.get("posts") or 0)
    st = merged.get("startDate", "")
    dl = merged.get("deadline", "")
    dom = merged.get("domain", "")
    is_up = bool(st and st > today_bd.isoformat())
    merged["isUpcoming"] = is_up
    merged["isLive"] = False if merged.get("code") == "ALLJOBS" else (not is_up)

    if merged.get("code") != "ALLJOBS":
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
    """
    Loads `notified_history.json` regardless of whether previous version stored a list,
    dict of {key: date}, or dict with `notified`/`history`/`keys` list.
    Returns (known_keys_lowercase, key_to_date_map).
    """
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
    """
    Sends a single clean Bangla FCM HTTP v1 push notification to topic `abedonsathi_circulars`
    when `FIREBASE_SERVICE_ACCOUNT_JSON` secret is configured in GitHub Actions.
    """
    sa_raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
    if not sa_raw or not new_circulars:
        return False
    if requests is None:
        print("[WARN] `requests` not installed — skipping FCM push.")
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
            print("[WARN] FIREBASE_SERVICE_ACCOUNT_JSON missing project_id.")
            return False

        creds = service_account.Credentials.from_service_account_info(
            sa_info,
            scopes=["https://www.googleapis.com/auth/firebase.messaging"],
        )
        creds.refresh(GoogleAuthRequest())
        token = creds.token
        if not token:
            print("[WARN] Failed to obtain FCM OAuth2 token.")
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
                "notification": {
                    "title": title,
                    "body": body,
                },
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
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json; charset=UTF-8",
            },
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
    print(f"[INFO] Starting AbedonSathi Multi-Source Circular Sync (v4) at {now_bd.isoformat()}")

    existing_raw = load_json_safe(OUTPUT_PATH)
    existing = existing_raw if isinstance(existing_raw, dict) else {}
    pinned_raw = load_json_safe(PINNED_PATH)
    pinned_cfg = pinned_raw if isinstance(pinned_raw, dict) else {}

    had_history_file = HISTORY_PATH.exists()
    notified_keys, notified_dated = load_notified_history(HISTORY_PATH)

    # 1. Layer 1: Official AllJobs Teletalk API & HTML
    raw_alljobs = fetch_alljobs_search_api()
    if not raw_alljobs:
        raw_alljobs = fetch_from_endpoints(EXTRA_API_ENDPOINTS, merge_all=False)
    if not raw_alljobs:
        raw_alljobs = fetch_from_alljobs_html()
    print(f"[INFO] Layer 1 (AllJobs) candidates: {len(raw_alljobs)}")

    # 2. Layer 2: Multi-Source BD Govt Job RSS Feeds (discovers katax, msw, etc.)
    raw_rss = discover_from_rss_feeds(today_bd)
    print(f"[INFO] Layer 2 (BD RSS Feeds) candidates: {len(raw_rss)}")

    # 3. Build unified probe target list (discovered subdomains + existing + watchlist)
    discovered_subs: Set[str] = set()
    for it in raw_alljobs + raw_rss:
        sub = extract_teletalk_subdomain(it.get("explicitUrl", ""))
        if not sub:
            c = re.sub(r"[^a-z0-9]", "", str(it.get("code") or "").lower())
            if 2 <= len(c) <= 20 and c not in IGNORED_SUBDOMAINS:
                sub = c
        if sub:
            discovered_subs.add(sub)

    existing_subs: Set[str] = set()
    for old_c in existing.get("circulars", []) or []:
        if isinstance(old_c, dict):
            sub = extract_teletalk_subdomain(str(old_c.get("url", "")))
            if sub:
                existing_subs.add(sub)

    probe_targets = sorted(discovered_subs | existing_subs | set(WATCHLIST_SUBDOMAINS))
    print(f"[INFO] Layer 3: Probing {len(probe_targets)} official *.teletalk.com.bd portals in parallel...")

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
    print(f"[OK] Direct portal verification live hits: {len(probed_items)} | Explicitly expired: {len(explicitly_expired_subs)}")

    # 4. Merge all records cleanly (deduplicated by code/subdomain/URL)
    records_by_key: Dict[str, dict] = {}

    def record_key(rec: dict) -> str:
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
        dl = parse_iso_date(rec.get("deadline", ""))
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

    # 4a. Pinned circulars from pinned-circulars.json + always pin ALLJOBS #1
    for pc in pinned_cfg.get("pinnedCirculars", []) or []:
        if isinstance(pc, dict):
            pc_copy = dict(pc)
            pc_copy["pinned"] = True
            rec = build_circular_record(
                {
                    "enTitle": pc_copy.get("enTitle") or pc_copy.get("bnTitle") or "",
                    "bnTitle": pc_copy.get("bnTitle") or pc_copy.get("enTitle") or "",
                    "code": pc_copy.get("code") or "",
                    "explicitUrl": pc_copy.get("url") or "",
                    "posts": pc_copy.get("posts") or 0,
                    "startDate": pc_copy.get("startDate") or "",
                    "deadline": pc_copy.get("deadline") or "",
                    "pinned": True,
                },
                "",
                today_bd,
            )
            upsert_record(rec)
    upsert_record(dict(FALLBACK_PORTALS[0]))

    # 4b. Existing non-expired circulars (safeguard against temporary Teletalk/RSS downtime)
    for old_c in existing.get("circulars", []) or []:
        if not isinstance(old_c, dict):
            continue
        if str(old_c.get("code", "")).upper() == "ALLJOBS":
            continue
        old_url = normalize_url(str(old_c.get("url", "")))
        if not old_url:
            continue
        old_dl = parse_iso_date(old_c.get("deadline", ""))
        if old_dl and is_expired(old_dl, today_bd):
            continue
        old_sub = extract_teletalk_subdomain(old_url)
        if old_sub and old_sub in explicitly_expired_subs:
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

    # 4c. Live AllJobs items (enriched with direct probed portal URLs)
    for item in raw_alljobs:
        if is_expired(item.get("deadline", ""), today_bd):
            continue
        sub_hint = extract_teletalk_subdomain(item.get("explicitUrl", "")) or re.sub(r"[^a-z0-9]", "", str(item.get("code") or "").lower())
        probed = probed_items.get(sub_hint)
        direct_url = probed["explicitUrl"] if probed else ""
        rec = build_circular_record(item, direct_url, today_bd)
        upsert_record(rec)

    # 4d. Live BD RSS Feed items (katax, msw, etc.)
    for item in raw_rss:
        if is_expired(item.get("deadline", ""), today_bd):
            continue
        sub = extract_teletalk_subdomain(item.get("explicitUrl", ""))
        probed = probed_items.get(sub)
        if not item.get("deadline") and not probed:
            continue
        rec = build_circular_record(item, probed["explicitUrl"] if probed else "", today_bd)
        upsert_record(rec)

    # 4e. Direct Watchlist Portal Hits (only add watchlist-only portals if verified with active future deadline)
    for sub, p_item in probed_items.items():
        k = f"sub:{sub}"
        if k in records_by_key:
            upsert_record(build_circular_record(p_item, p_item["explicitUrl"], today_bd))
        elif p_item.get("deadline") and not is_expired(p_item["deadline"], today_bd):
            upsert_record(build_circular_record(p_item, p_item["explicitUrl"], today_bd))

    # 4f. Emergency fallback only if zero live circulars exist at all
    non_aj = [r for r in records_by_key.values() if r.get("code") != "ALLJOBS"]
    if not non_aj:
        for fb in FALLBACK_PORTALS[1:]:
            upsert_record(dict(fb))

    # 5. Deterministic clean sort: ALLJOBS #1 -> Pinned -> Live (nearest deadline first) -> Upcoming
    def sort_key(r: dict) -> Tuple[int, int, int, str, str]:
        is_aj = 0 if r.get("code") == "ALLJOBS" else 1
        is_pin = 0 if r.get("pinned") else 1
        status_rank = 0 if r.get("isLive") else 1
        dl = r.get("deadline") or "9999-12-31"
        return (is_aj, is_pin, status_rank, dl, r.get("code", ""))

    merged = sorted(records_by_key.values(), key=sort_key)[:MAX_CIRCULARS]

    # 6. Build In-App Notifications (Pinned + Closing Soon + Active Live Circulars)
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

    # 7. Detect brand-new live circulars & trigger FCM push via notified_history.json
    new_for_push: List[dict] = []
    for c in merged:
        if not c.get("isLive") or c.get("code") == "ALLJOBS":
            continue
        sub = extract_teletalk_subdomain(c.get("url", ""))
        keys_to_check = {
            c.get("url", "").lower(),
            c.get("domain", "").lower(),
            c.get("code", "").lower(),
        }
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
