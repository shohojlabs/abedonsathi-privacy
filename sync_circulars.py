#!/usr/bin/env python3
"""
AbedonSathi — 100% Automated Official Teletalk Circulars Sync & Firebase FCM Push (v2)
--------------------------------------------------------------------------------------
Zero manual editing required!
1. Fetches LIVE government jobs directly from the official AllJobs JSON API
   (https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword=)
   — fixes the JS-SPA issue where scraping raw HTML returned 0 cards!
   Groups individual posts (e.g. 437 live posts) cleanly by organization so each
   ministry/department appears as 1 clean card with total vacancies & deadline.
2. Auto-scans 65+ major official Bangladesh govt *.teletalk.com.bd portals in parallel
   to detect BOTH active AND upcoming (e.g. "Starts Dec 21") recruitments early.
3. Diffs newly discovered circulars against notified_history.json and sends a single
   clean, zero-spam Firebase Cloud Messaging (FCM HTTP v1) push alert to topic
   "abedonsathi_circulars" (100% free tier).
"""

import concurrent.futures
import datetime
import json
import os
import re
import sys
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from bs4 import BeautifulSoup

# Suppress noisy warnings when official BD Teletalk subdomains have incomplete TLS chains
requests.packages.urllib3.disable_warnings()  # type: ignore

ROOT_DIR = Path(__file__).resolve().parent
CIRCULARS_PATH = ROOT_DIR / "circulars.json"
HISTORY_PATH = ROOT_DIR / "notified_history.json"
FCM_TOPIC = "abedonsathi_circulars"

BD_TZ = datetime.timezone(datetime.timedelta(hours=6))
NOW_BD = datetime.datetime.now(BD_TZ)
TODAY_BD = NOW_BD.date()
TODAY_ISO = TODAY_BD.isoformat()

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Linux; Android 14; Mobile) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
    ),
    "Accept": "application/json, text/html, */*;q=0.8",
    "Accept-Language": "bn-BD,bn;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://alljobs.teletalk.com.bd/jobs/government",
    "Origin": "https://alljobs.teletalk.com.bd",
}

HTTPS_KNOWN_SUBS = {"bpsc", "dpe", "dgfood", "br", "alljobs"}

# Curated major official Bangladesh govt Teletalk portals (also provides clean Bangla titles)
MAJOR_TELETALK_PORTALS: List[Tuple[str, str, str]] = [
    ("dpe", "প্রাথমিক শিক্ষা অধিদপ্তর (DPE)", "Directorate of Primary Education (DPE)"),
    ("br", "বাংলাদেশ রেলওয়ে (BR)", "Bangladesh Railway (BR)"),
    ("lged", "স্থানীয় সরকার প্রকৌশল অধিদপ্তর (LGED)", "Local Government Engineering Dept (LGED)"),
    ("acc", "দুর্নীতি দমন কমিশন (ACC)", "Anti-Corruption Commission (ACC)"),
    ("bpsc", "বাংলাদেশ সরকারি কর্ম কমিশন (BPSC)", "Bangladesh Public Service Commission (BPSC)"),
    ("dgfood", "খাদ্য অধিদপ্তর (DGFOOD)", "Directorate General of Food (DGFOOD)"),
    ("ntrca", "এনটিআরসিএ (NTRCA)", "NTRCA Teacher Recruitment"),
    ("dghs", "স্বাস্থ্য অধিদপ্তর (DGHS)", "Directorate General of Health Services (DGHS)"),
    ("hed", "স্বাস্থ্য প্রকৌশল অধিদপ্তর (HED)", "Health Engineering Department (HED)"),
    ("breb", "বাংলাদেশ পল্লী বিদ্যুতায়ন বোর্ড (BREB)", "Bangladesh Rural Electrification Board (BREB)"),
    ("dae", "কৃষি সম্প্রসারণ অধিদপ্তর (DAE)", "Department of Agricultural Extension (DAE)"),
    ("nbr", "জাতীয় রাজস্ব বোর্ড (NBR)", "National Board of Revenue (NBR)"),
    ("caab", "বেসামরিক বিমান চলাচল কর্তৃপক্ষ (CAAB)", "Civil Aviation Authority of Bangladesh (CAAB)"),
    ("bpdb", "বাংলাদেশ বিদ্যুৎ উন্নয়ন বোর্ড (BPDB)", "Bangladesh Power Development Board (BPDB)"),
    ("dshe", "মাধ্যমিক ও উচ্চশিক্ষা অধিদপ্তর (DSHE)", "Directorate of Secondary & Higher Ed (DSHE)"),
    ("dyd", "যুব উন্নয়ন অধিদপ্তর (DYD)", "Department of Youth Development (DYD)"),
    ("dwa", "মহিলা বিষয়ক অধিদপ্তর (DWA)", "Department of Women Affairs (DWA)"),
    ("dss", "সমাজসেবা অধিদপ্তর (DSS)", "Department of Social Services (DSS)"),
    ("bmet", "জনশক্তি কর্মসংস্থান ও প্রশিক্ষণ ব্যুরো (BMET)", "BMET Manpower & Training"),
    ("fscd", "ফায়ার সার্ভিস ও সিভিল ডিফেন্স (FSCD)", "Fire Service & Civil Defence (FSCD)"),
    ("bforest", "বন অধিদপ্তর (BForest)", "Bangladesh Forest Department"),
    ("bcic", "বিসিআইসি (BCIC)", "Bangladesh Chemical Industries Corp (BCIC)"),
    ("bbs", "বাংলাদেশ পরিসংখ্যান ব্যুরো (BBS)", "Bangladesh Bureau of Statistics (BBS)"),
    ("dnc", "মাদকদ্রব্য নিয়ন্ত্রণ অধিদপ্তর (DNC)", "Department of Narcotics Control (DNC)"),
    ("dls", "প্রাণিসম্পদ অধিদপ্তর (DLS)", "Department of Livestock Services (DLS)"),
    ("dof", "মৎস্য অধিদপ্তর (DOF)", "Department of Fisheries (DOF)"),
    ("dme", "মাদ্রাসা শিক্ষা অধিদপ্তর (DME)", "Directorate of Madrasah Education (DME)"),
    ("dte", "কারিগরি শিক্ষা অধিদপ্তর (DTE)", "Directorate of Technical Education (DTE)"),
    ("rhd", "সড়ক ও জনপথ অধিদপ্তর (RHD)", "Roads and Highways Department (RHD)"),
    ("pwd", "গণপূর্ত অধিদপ্তর (PWD)", "Public Works Department (PWD)"),
    ("bwdb", "বাংলাদেশ পানি উন্নয়ন বোর্ড (BWDB)", "Bangladesh Water Development Board (BWDB)"),
    ("dphe", "জনস্বাস্থ্য প্রকৌশল অধিদপ্তর (DPHE)", "Dept of Public Health Engineering (DPHE)"),
    ("post", "বাংলাদেশ ডাক বিভাগ (Post)", "Bangladesh Post Office"),
    ("dgbpo", "বাংলাদেশ ডাক বিভাগ (DGBPO)", "Directorate General of Post Office (DGBPO)"),
    ("btcl", "বিটিসিএল (BTCL)", "Bangladesh Telecommunications Co (BTCL)"),
    ("biman", "বিমান বাংলাদেশ এয়ারলাইন্স", "Biman Bangladesh Airlines"),
    ("biwta", "বিআইডব্লিউটিএ (BIWTA)", "Bangladesh Inland Water Transport (BIWTA)"),
    ("cpa", "চট্টগ্রাম বন্দর কর্তৃপক্ষ (CPA)", "Chittagong Port Authority (CPA)"),
    ("mpa", "মোংলা বন্দর কর্তৃপক্ষ (MPA)", "Mongla Port Authority (MPA)"),
    ("cga", "হিসাব মহানিয়ন্ত্রক কার্যালয় (CGA)", "Controller General of Accounts (CGA)"),
    ("cag", "মহা হিসাব-নিরীক্ষক কার্যালয় (CAG)", "Comptroller & Auditor General (CAG)"),
    ("mopa", "জনপ্রশাসন মন্ত্রণালয় (MOPA)", "Ministry of Public Administration (MOPA)"),
    ("mora", "ধর্ম বিষয়ক মন্ত্রণালয় (MORA)", "Ministry of Religious Affairs (MORA)"),
    ("mofl", "মৎস্য ও প্রাণিসম্পদ মন্ত্রণালয় (MOFL)", "Ministry of Fisheries & Livestock (MOFL)"),
    ("moa", "কৃষি মন্ত্রণালয় (MOA)", "Ministry of Agriculture (MOA)"),
    ("lgd", "স্থানীয় সরকার বিভাগ (LGD)", "Local Government Division (LGD)"),
    ("minlandir", "ভূমি মন্ত্রণালয় (MINLANDIR)", "Ministry of Land (MINLANDIR)"),
    ("gsb", "বাংলাদেশ ভূতাত্ত্বিক জরিপ অধিদপ্তর (GSB)", "Geological Survey of Bangladesh (GSB)"),
    ("tphq", "ট্যুরিস্ট পুলিশ হেডকোয়ার্টার্স (TPHQ)", "Tourist Police Headquarters (TPHQ)"),
    ("ndr", "জাতীয় নিরাপত্তা গোয়েন্দা (NSI)", "National Security Intelligence (NSI)"),
    ("sainik", "বাংলাদেশ সেনাবাহিনী (সৈনিক)", "Bangladesh Army (Sainik)"),
    ("bepza", "বেপজা (BEPZA)", "Bangladesh Export Processing Zones Authority (BEPZA)"),
    ("sbc", "সাধারণ বীমা কর্পোরেশন (SBC)", "Sadharan Bima Corporation (SBC)"),
    ("brri", "বাংলাদেশ ধান গবেষণা ইনস্টিটিউট (BRRI)", "Bangladesh Rice Research Institute (BRRI)"),
    ("bitac", "বিটাক (BITAC)", "Bangladesh Industrial Technical Assistance Center (BITAC)"),
    ("erlb", "ইস্টার্ন রিফাইনারি লিমিটেড (ERLB)", "Eastern Refinery Limited (ERLB)"),
    ("tgtdplc", "তিতাস গ্যাস (TGTDPLC)", "Titas Gas Transmission & Distribution (TGTDPLC)"),
    ("bkkb", "বাংলাদেশ কর্মচারী কল্যাণ বোর্ড (BKKB)", "Bangladesh Karmachari Kallyan Board (BKKB)"),
    ("baec", "বাংলাদেশ পরমাণু শক্তি কমিশন (BAEC)", "Bangladesh Atomic Energy Commission (BAEC)"),
    ("bpc", "বাংলাদেশ পেট্রোলিয়াম কর্পোরেশন (BPC)", "Bangladesh Petroleum Corporation (BPC)"),
    ("petrobangla", "পেট্রোবাংলা (Petrobangla)", "Petrobangla"),
    ("police", "বাংলাদেশ পুলিশ (Police)", "Bangladesh Police"),
    ("ansarvdp", "বাংলাদেশ আনসার ও ভিডিপি", "Bangladesh Ansar & VDP"),
    ("bgb", "বর্ডার গার্ড বাংলাদেশ (BGB)", "Border Guard Bangladesh (BGB)"),
    ("jail", "কারা অধিদপ্তর (Prison)", "Department of Prisons"),
]

MAJOR_NAME_MAP: Dict[str, Tuple[str, str]] = {
    sub: (bn, en) for sub, bn, en in MAJOR_TELETALK_PORTALS
}

BN_DIGITS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
TO_BN_DIGITS = str.maketrans("0123456789", "০১২৩৪৫৬৭৮৯")
BN_MONTHS_SHORT = [
    "", "জানু", "ফেব্রু", "মার্চ", "এপ্রি", "মে", "জুন",
    "জুলা", "আগস্ট", "সেপ্টে", "অক্টো", "নভে", "ডিসে"
]
EN_MONTHS_SHORT = [
    "", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
]

MONTH_MAP = {
    "jan": 1, "january": 1, "জানু": 1, "জানুয়ারি": 1, "জানুয়ারি": 1,
    "feb": 2, "february": 2, "ফেব্রু": 2, "ফেব্রুয়ারি": 2, "ফেব্রুয়ারি": 2,
    "mar": 3, "march": 3, "মার্চ": 3,
    "apr": 4, "april": 4, "এপ্রিল": 4,
    "may": 5, "মে": 5,
    "jun": 6, "june": 6, "জুন": 6,
    "jul": 7, "july": 7, "জুলাই": 7,
    "aug": 8, "august": 8, "আগস্ট": 8,
    "sep": 9, "sept": 9, "september": 9, "সেপ্টেম্বর": 9,
    "oct": 10, "october": 10, "অক্টোবর": 10,
    "nov": 11, "november": 11, "নভেম্বর": 11,
    "dec": 12, "december": 12, "ডিসেম্বর": 12,
}

TELETALK_URL_RE = re.compile(
    r"(https?)://([a-z0-9-]+)\.teletalk\.com\.bd(?:/[^\s\"'<>),]*)?",
    re.IGNORECASE,
)
SKIP_SUBDOMAINS = {"alljobs", "www", "mail", "webmail", "vas", "sms", "billing", "my", "career"}


def fmt_bn_date(iso_str: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_str)
        day_bn = str(dt.day).translate(TO_BN_DIGITS)
        return f"{day_bn} {BN_MONTHS_SHORT[dt.month]}"
    except Exception:
        return iso_str


def fmt_en_date(iso_str: str) -> str:
    try:
        dt = datetime.date.fromisoformat(iso_str)
        return f"{EN_MONTHS_SHORT[dt.month]} {dt.day}"
    except Exception:
        return iso_str


def parse_any_date(text: Any) -> Optional[datetime.date]:
    if not text:
        return None
    s = str(text).translate(BN_DIGITS).strip()
    m = re.search(r"\b(202[4-9]|203\d)[-/.](\d{1,2})[-/.](\d{1,2})\b", s)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            pass
    m = re.search(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](202[4-9]|203\d)\b", s)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d)
        except ValueError:
            pass
    m = re.search(
        r"\b(\d{1,2})(?:st|nd|rd|th)?[\s,.-]+([A-Za-z\u0980-\u09FF]+)[\s,.-]+(202[4-9]|203\d)\b",
        s,
    )
    if m:
        mo = MONTH_MAP.get(m.group(2).lower().strip("."))
        if mo:
            try:
                return datetime.date(int(m.group(3)), mo, int(m.group(1)))
            except ValueError:
                pass
    m = re.search(
        r"\b([A-Za-z\u0980-\u09FF]+)[\s.-]+(\d{1,2})(?:st|nd|rd|th)?[\s,.-]+(202[4-9]|203\d)\b",
        s,
    )
    if m:
        mo = MONTH_MAP.get(m.group(1).lower().strip("."))
        if mo:
            try:
                return datetime.date(int(m.group(3)), mo, int(m.group(2)))
            except ValueError:
                pass
    return None


def extract_all_dates(text: str) -> List[datetime.date]:
    if not text:
        return []
    s = text.translate(BN_DIGITS)
    found: List[datetime.date] = []
    patterns = [
        r"\b(?:202[4-9]|203\d)[-/.]\d{1,2}[-/.]\d{1,2}\b",
        r"\b\d{1,2}[-/.]\d{1,2}[-/.](?:202[4-9]|203\d)\b",
        r"\b\d{1,2}(?:st|nd|rd|th)?[\s,.-]+[A-Za-z\u0980-\u09FF]+[\s,.-]+(?:202[4-9]|203\d)\b",
        r"\b[A-Za-z\u0980-\u09FF]+[\s.-]+\d{1,2}(?:st|nd|rd|th)?[\s,.-]+(?:202[4-9]|203\d)\b",
    ]
    for pat in patterns:
        for match in re.finditer(pat, s):
            dt = parse_any_date(match.group(0))
            if dt and dt not in found:
                found.append(dt)
    return found


def preferred_portal_url(sub: str, raw_url: str = "") -> str:
    sub = sub.lower().strip()
    scheme = "https" if sub in HTTPS_KNOWN_SUBS else "http"
    if raw_url:
        try:
            u = urllib.parse.urlparse(raw_url.strip())
            if u.hostname and u.hostname.lower() == f"{sub}.teletalk.com.bd":
                path = u.path or "/"
                if not re.search(r"\.(pdf|jpg|jpeg|png|webp|doc|docx)$", path, re.IGNORECASE):
                    use_scheme = "https" if sub in HTTPS_KNOWN_SUBS else (u.scheme or scheme)
                    clean_path = path if path.startswith("/") else "/" + path
                    return f"{use_scheme}://{sub}.teletalk.com.bd{clean_path}"
        except Exception:
            pass
    return f"{scheme}://{sub}.teletalk.com.bd/"


def extract_direct_teletalk_url(text: str) -> Optional[Tuple[str, str]]:
    if not text:
        return None
    for m in TELETALK_URL_RE.finditer(text):
        sub = m.group(2).lower()
        if sub in SKIP_SUBDOMAINS or len(sub) < 2 or len(sub) > 28:
            continue
        raw = m.group(0).rstrip(".,;:")
        return (preferred_portal_url(sub, raw), sub)
    bare_re = re.compile(r"\b([a-z0-9-]+)\.teletalk\.com\.bd\b", re.IGNORECASE)
    for m in bare_re.finditer(text):
        sub = m.group(1).lower()
        if sub in SKIP_SUBDOMAINS or len(sub) < 2 or len(sub) > 28:
            continue
        return (preferred_portal_url(sub), sub)
    return None


def clean_text(s: Any) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip()


def make_badge(code: str, title: str) -> str:
    c = re.sub(r"[^A-Za-z0-9]", "", code or "").upper()
    if 2 <= len(c) <= 3:
        return c
    if len(c) > 3:
        return c[:3]
    words = [w for w in re.findall(r"[A-Za-z]+", title or "") if len(w) > 1]
    if len(words) >= 2:
        return (words[0][0] + words[1][0]).upper()
    return (c or "JOB")[:3]


def build_circular_obj(
    sub: str,
    url: str,
    bn_title: str,
    en_title: str,
    start_date: Optional[datetime.date],
    deadline: Optional[datetime.date],
    posts: int = 0,
    job_count: int = 0,
    domain_override: str = "",
) -> Dict:
    sub_clean = re.sub(r"[^a-z0-9-]", "", (sub or "").lower()) or "job"
    code = sub_clean.upper()[:14]
    domain = domain_override or f"{sub_clean}.teletalk.com.bd"

    if sub_clean in MAJOR_NAME_MAP:
        cur_bn, cur_en = MAJOR_NAME_MAP[sub_clean]
        if not any("\u0980" <= ch <= "\u09FF" for ch in (bn_title or "")):
            bn_title = cur_bn
        if not en_title:
            en_title = cur_en

    start_iso = start_date.isoformat() if start_date else ""
    dl_iso = deadline.isoformat() if deadline else ""

    is_upcoming = bool(start_date and start_date > TODAY_BD)
    is_live = not is_upcoming

    bn_parts = []
    en_parts = []
    if job_count > 1:
        bn_parts.append(f"{str(job_count).translate(TO_BN_DIGITS)}টি ক্যাটাগরি")
        en_parts.append(f"{job_count} job posts")
    if posts > 0:
        bn_parts.append(f"{str(posts).translate(TO_BN_DIGITS)}টি শূন্যপদ")
        en_parts.append(f"{posts} vacancies")
    if is_upcoming and start_iso:
        bn_parts.append(f"শুরু {fmt_bn_date(start_iso)}")
        en_parts.append(f"Starts {fmt_en_date(start_iso)}")
    if dl_iso:
        bn_parts.append(f"শেষ {fmt_bn_date(dl_iso)}")
        en_parts.append(f"Ends {fmt_en_date(dl_iso)}")
    if not bn_parts:
        bn_parts.append(domain)
        en_parts.append(domain)

    return {
        "badge": make_badge(code, en_title or bn_title),
        "domain": domain,
        "url": url,
        "code": code,
        "bnTitle": clean_text(bn_title)[:110] or f"{code} নিয়োগ বিজ্ঞপ্তি",
        "enTitle": clean_text(en_title)[:110] or f"{code} Recruitment",
        "bnSub": " • ".join(bn_parts)[:120],
        "enSub": " • ".join(en_parts)[:120],
        "startDate": start_iso,
        "deadline": dl_iso,
        "posts": max(0, int(posts or 0)),
        "pinned": False,
        "isLive": is_live,
        "isUpcoming": is_upcoming,
    }


def deep_get_first(obj: Any, keys: List[str]) -> Any:
    if not isinstance(obj, dict):
        return None
    low_map = {str(k).lower(): v for k, v in obj.items()}
    for k in keys:
        val = low_map.get(k.lower())
        if val not in (None, "", [], {}):
            return val
    for container_key in ("organization", "company", "org", "employer", "job", "details"):
        nested = low_map.get(container_key)
        if isinstance(nested, dict):
            n_map = {str(k).lower(): v for k, v in nested.items()}
            for k in keys:
                val = n_map.get(k.lower())
                if val not in (None, "", [], {}):
                    return val
    return None


def parse_int_safe(val: Any) -> int:
    if val is None or isinstance(val, bool):
        return 0
    if isinstance(val, (int, float)):
        return max(0, int(val))
    m = re.search(r"(\d+)", str(val).translate(BN_DIGITS))
    return int(m.group(1)) if m else 0


def find_jobs_list_in_payload(payload: Any) -> List[Dict]:
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]
    if not isinstance(payload, dict):
        return []
    for key in ("govtJobs", "govt_jobs", "governmentJobs", "jobs", "items", "results", "data"):
        val = payload.get(key)
        if isinstance(val, list) and val and isinstance(val[0], dict):
            return val
        if isinstance(val, dict):
            inner = find_jobs_list_in_payload(val)
            if inner:
                return inner
    best: List[Dict] = []
    for v in payload.values():
        if isinstance(v, list) and len(v) > len(best) and v and isinstance(v[0], dict):
            best = v
    return best


def parse_alljobs_api_jobs(raw_jobs: List[Dict]) -> List[Dict]:
    grouped: Dict[str, Dict[str, Any]] = {}

    for job in raw_jobs:
        if not isinstance(job, dict):
            continue

        status = clean_text(deep_get_first(job, ["status", "jobStatus", "state"])).lower()
        if status in ("expired", "closed", "inactive", "archived", "draft"):
            continue

        dl_raw = deep_get_first(job, [
            "deadline", "applicationDeadline", "application_deadline",
            "endDate", "end_date", "lastDate", "last_date",
            "expireDate", "expire_date", "closingDate", "closing_date",
        ])
        start_raw = deep_get_first(job, [
            "startDate", "start_date", "applicationStartDate", "application_start_date",
            "publishDate", "publish_date", "publishedDate", "published_at", "createdAt",
        ])
        end_dt = parse_any_date(dl_raw)
        start_dt = parse_any_date(start_raw)
        if end_dt and end_dt < TODAY_BD:
            continue
        if start_dt and end_dt and start_dt > end_dt:
            start_dt = None

        org_name_raw = deep_get_first(job, [
            "organizationName", "organization_name", "companyName", "company_name",
            "orgName", "org_name", "employerName", "ministryName", "departmentName",
            "organization", "company",
        ])
        if isinstance(org_name_raw, dict):
            org_name_raw = deep_get_first(org_name_raw, ["name", "title", "enName", "bnName", "fullName"])
        post_title = clean_text(deep_get_first(job, ["title", "jobTitle", "job_title", "postName", "post_name", "designation", "name"]))
        org_name = clean_text(org_name_raw) or post_title

        short_code_raw = clean_text(deep_get_first(job, [
            "shortName", "short_name", "shortCode", "short_code",
            "organizationShortName", "companyShortName", "orgCode", "code",
        ]))
        if not short_code_raw and org_name:
            paren = re.search(r"\(([A-Za-z0-9_-]{2,18})\)", org_name)
            if paren:
                short_code_raw = paren.group(1)

        vacancies = parse_int_safe(deep_get_first(job, [
            "vacancy", "vacancies", "noOfVacancy", "no_of_vacancy",
            "numberOfVacancy", "totalVacancy", "posts", "openings",
        ]))

        apply_fields = " ".join(
            str(deep_get_first(job, [k]) or "")
            for k in (
                "applyLink", "apply_link", "applyUrl", "apply_url",
                "applicationLink", "application_link", "applicationUrl",
                "url", "link", "website", "portalUrl", "externalLink",
            )
        )
        tt = extract_direct_teletalk_url(apply_fields) or extract_direct_teletalk_url(json.dumps(job, ensure_ascii=False))

        if tt:
            url, sub = tt
            group_key = f"{sub}.teletalk.com.bd"
            domain_override = group_key
        else:
            org_id = deep_get_first(job, ["organizationId", "organization_id", "companyId", "company_id", "orgId"])
            job_id = deep_get_first(job, ["id", "jobId", "job_id", "_id", "slug"])
            if not (org_id or job_id):
                continue
            sub = re.sub(r"[^a-z0-9]", "", short_code_raw.lower()) or f"gov{org_id or job_id}"
            if org_id:
                url = f"https://alljobs.teletalk.com.bd/jobs/government/{org_id}" + (f"?jobId={job_id}" if job_id else "")
                group_key = f"alljobs_org_{org_id}"
            else:
                url = f"https://alljobs.teletalk.com.bd/jobs/government/{job_id}"
                group_key = f"alljobs_job_{job_id}"
            domain_override = "alljobs.teletalk.com.bd"

        if group_key not in grouped:
            grouped[group_key] = {
                "sub": sub,
                "url": url,
                "domain_override": domain_override,
                "bn_title": org_name,
                "en_title": org_name,
                "start_dt": start_dt,
                "end_dt": end_dt,
                "posts": vacancies,
                "job_count": 1,
            }
        else:
            g = grouped[group_key]
            g["posts"] += vacancies
            g["job_count"] += 1
            if end_dt and (not g["end_dt"] or end_dt > g["end_dt"]):
                g["end_dt"] = end_dt
            if start_dt and (not g["start_dt"] or start_dt < g["start_dt"]):
                g["start_dt"] = start_dt
            if len(org_name) > len(g["en_title"]) and len(org_name) <= 100:
                g["en_title"] = org_name
                g["bn_title"] = org_name

    built: List[Dict] = []
    for g in grouped.values():
        built.append(
            build_circular_obj(
                sub=g["sub"],
                url=g["url"],
                bn_title=g["bn_title"],
                en_title=g["en_title"],
                start_date=g["start_dt"],
                deadline=g["end_dt"],
                posts=g["posts"],
                job_count=g["job_count"],
                domain_override=g["domain_override"],
            )
        )
    return built


def fetch_alljobs_api() -> List[Dict]:
    api_endpoints = [
        "https://alljobs.teletalk.com.bd/api/v1/published-jobs/search?searchKeyword=",
        "https://alljobs.teletalk.com.bd/api/v1/published-jobs/",
        "https://alljobs.teletalk.com.bd/api/v1/published-jobs/government",
    ]
    for endpoint in api_endpoints:
        try:
            r = requests.get(endpoint, headers=HEADERS, timeout=20, verify=False)
            if r.status_code != 200 or not r.text.strip():
                print(f"[AllJobs API] {endpoint} -> HTTP {r.status_code}")
                continue
            data = r.json()
            raw_jobs = find_jobs_list_in_payload(data)
            print(f"[AllJobs API] {endpoint} -> found {len(raw_jobs)} raw live job posts.")
            if raw_jobs:
                sample_keys = sorted(list(raw_jobs[0].keys()))[:20]
                print(f"[AllJobs API] Sample keys: {sample_keys}")
                parsed = parse_alljobs_api_jobs(raw_jobs)
                print(f"[AllJobs API] Grouped into {len(parsed)} unique organization circulars.")
                if parsed:
                    return parsed
        except Exception as e:
            print(f"[AllJobs API] Warning ({endpoint}): {e}")
    return []


def probe_major_teletalk_portal(entry: Tuple[str, str, str]) -> Optional[Dict]:
    sub, bn_name, en_name = entry
    base_url = preferred_portal_url(sub)
    for path in ("home.php", ""):
        url = base_url + path
        try:
            r = requests.get(url, headers=HEADERS, timeout=6, verify=False, allow_redirects=True)
            if r.status_code != 200 or len(r.text) < 250:
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            text = soup.get_text(" ", strip=True)
            low = text.lower()

            if not any(k in low for k in ("application", "apply", "admit", "circular", "teletalk", "recruitment", "নিয়োগ", "আবেদন")):
                continue

            dates = sorted(extract_all_dates(text))
            valid_future = [
                d for d in dates
                if TODAY_BD <= d <= (TODAY_BD + datetime.timedelta(days=150))
            ]
            if not valid_future:
                continue

            start_dt: Optional[datetime.date] = None
            end_dt: Optional[datetime.date] = None

            sm = re.search(
                r"(?:start(?:s|ing)?\s*(?:date|time|of)?|begin(?:s)?|আবেদন\s*শুরু)[^0-9A-Za-z\u0980-\u09FF]{0,20}([^\n|]{6,36})",
                text,
                re.IGNORECASE,
            )
            if sm:
                start_dt = parse_any_date(sm.group(1))

            em = re.search(
                r"(?:last\s*date|end\s*date|deadline|closing\s*date|আবেদনের\s*শেষ)[^0-9A-Za-z\u0980-\u09FF]{0,20}([^\n|]{6,36})",
                text,
                re.IGNORECASE,
            )
            if em:
                end_dt = parse_any_date(em.group(1))

            if not end_dt:
                if len(valid_future) >= 2:
                    start_dt = start_dt or valid_future[0]
                    end_dt = valid_future[-1]
                else:
                    end_dt = valid_future[0]

            if not end_dt or end_dt < TODAY_BD:
                continue
            if start_dt and start_dt > end_dt:
                start_dt = None

            has_apply_cue = bool(
                re.search(r"apply\.php|online\s*application|application\s*form|application\s*start|last\s*date|circular", r.text, re.IGNORECASE)
            )
            if not has_apply_cue:
                continue

            return build_circular_obj(
                sub=sub,
                url=base_url,
                bn_title=bn_name,
                en_title=en_name,
                start_date=start_dt,
                deadline=end_dt,
                posts=0,
            )
        except Exception:
            continue
    return None


def scan_major_teletalk_portals() -> List[Dict]:
    found: List[Dict] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(probe_major_teletalk_portal, e) for e in MAJOR_TELETALK_PORTALS]
        for fut in concurrent.futures.as_completed(futs):
            item = fut.result()
            if item:
                found.append(item)
    print(f"[DirectScanner] Detected {len(found)} active/upcoming major Teletalk portals.")
    return found


def send_fcm_push_for_new_circulars(new_items: List[Dict]) -> bool:
    if not new_items:
        return False
    sa_raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
    if not sa_raw:
        print("[FCM] FIREBASE_SERVICE_ACCOUNT_JSON secret not set yet — skipping push (feed still updated).")
        return False

    try:
        from google.auth.transport.requests import Request as GoogleAuthRequest
        from google.oauth2 import service_account
    except ImportError:
        print("[FCM] google-auth not installed — run 'pip install google-auth requests'.")
        return False

    try:
        sa_info = json.loads(sa_raw)
        project_id = sa_info.get("project_id", "").strip()
        if not project_id:
            print("[FCM] Missing project_id in FIREBASE_SERVICE_ACCOUNT_JSON.")
            return False

        creds = service_account.Credentials.from_service_account_info(
            sa_info,
            scopes=["https://www.googleapis.com/auth/firebase.messaging"],
        )
        creds.refresh(GoogleAuthRequest())
        access_token = creds.token

        if len(new_items) == 1:
            c = new_items[0]
            if c.get("isUpcoming") and c.get("startDate"):
                title = f"আগাম নিয়োগ: {c['bnTitle'][:55]}"
                body = f"আবেদন শুরু {fmt_bn_date(c['startDate'])} • সরাসরি টেলিটক লিংক অ্যাপে দেখুন"
            else:
                title = f"নতুন নিয়োগ: {c['bnTitle'][:55]}"
                dl_txt = f" • শেষ {fmt_bn_date(c['deadline'])}" if c.get("deadline") else ""
                body = f"সরকারি নিয়োগ আবেদন চলছে{dl_txt}"
            first_url = c["url"]
        else:
            first = new_items[0]
            cnt_bn = str(len(new_items)).translate(TO_BN_DIGITS)
            rem_bn = str(len(new_items) - 1).translate(TO_BN_DIGITS)
            title = f"{cnt_bn}টি নতুন সরকারি নিয়োগ বিজ্ঞপ্তি"
            body = f"{first['bnTitle'][:45]} সহ আরও {rem_bn}টি নিয়োগ — এখনই দেখুন"
            first_url = first["url"]

        payload = {
            "message": {
                "topic": FCM_TOPIC,
                "notification": {
                    "title": title,
                    "body": body,
                },
                "data": {
                    "targetTab": "circulars",
                    "extra_target_tab": "circulars",
                    "title": title,
                    "body": body,
                    "url": first_url,
                },
                "android": {
                    "priority": "high",
                    "notification": {
                        "channel_id": "abedon_circulars",
                        "sound": "default",
                        "click_action": "FLUTTER_NOTIFICATION_CLICK",
                    },
                },
            }
        }

        endpoint = f"https://fcm.googleapis.com/v1/projects/{project_id}/messages:send"
        resp = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json; charset=UTF-8",
            },
            json=payload,
            timeout=15,
        )
        if 200 <= resp.status_code < 300:
            print(f"[FCM] Push sent to topic '{FCM_TOPIC}': {title} | {body}")
            return True
        else:
            print(f"[FCM] Push failed ({resp.status_code}): {resp.text[:300]}")
            return False
    except Exception as e:
        print(f"[FCM] Error sending push: {e}")
        return False


def load_json_safe(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def main() -> int:
    print(f"=== AbedonSathi Auto-Sync v2 ({NOW_BD.isoformat()}) ===")

    prev_feed = load_json_safe(CIRCULARS_PATH, {})
    prev_history = load_json_safe(HISTORY_PATH, {"notifiedKeys": []})
    notified_set = set(prev_history.get("notifiedKeys", []))

    if not notified_set and isinstance(prev_feed.get("circulars"), list):
        for c in prev_feed["circulars"]:
            dom = str(c.get("domain", "")).lower()
            code = str(c.get("code", "")).lower()
            dl = str(c.get("deadline", ""))
            if dom:
                notified_set.add(f"{dom}|{code}|{dl}")

    api_items = fetch_alljobs_api()
    direct_items = scan_major_teletalk_portals()

    merged: Dict[str, Dict] = {}
    for item in api_items + direct_items:
        dom = item["domain"].lower()
        is_direct = dom.endswith(".teletalk.com.bd") and dom not in ("alljobs.teletalk.com.bd", "www.teletalk.com.bd")
        dedup_key = dom if is_direct else item["url"].lower()

        if dedup_key not in merged:
            merged[dedup_key] = item
        else:
            cur = merged[dedup_key]
            if not cur.get("startDate") and item.get("startDate"):
                cur["startDate"] = item["startDate"]
                cur["isUpcoming"] = item["isUpcoming"]
                cur["isLive"] = item["isLive"]
            if not cur.get("deadline") and item.get("deadline"):
                cur["deadline"] = item["deadline"]
            if item.get("posts", 0) > cur.get("posts", 0):
                cur["posts"] = item["posts"]
            if any("\u0980" <= ch <= "\u09FF" for ch in item["bnTitle"]) and not any("\u0980" <= ch <= "\u09FF" for ch in cur["bnTitle"]):
                cur["bnTitle"] = item["bnTitle"]

    def sort_key(c: Dict):
        dom = c.get("domain", "").lower()
        is_direct = dom.endswith(".teletalk.com.bd") and dom not in ("alljobs.teletalk.com.bd", "www.teletalk.com.bd")
        direct_rank = 0 if is_direct else 1
        upcoming_rank = 1 if c.get("isUpcoming") else 0
        dl = c.get("deadline") or "9999-12-31"
        st = c.get("startDate") or "9999-12-31"
        return (direct_rank, upcoming_rank, st if upcoming_rank else dl, c.get("code", ""))

    final_list = sorted(merged.values(), key=sort_key)[:50]

    if not final_list and isinstance(prev_feed.get("circulars"), list):
        kept = [
            c for c in prev_feed["circulars"]
            if not c.get("deadline") or str(c.get("deadline")) >= TODAY_ISO
        ]
        if kept:
            print(f"[Fallback] Keeping {len(kept)} unexpired circulars from previous feed.")
            final_list = kept[:50]

    new_for_push: List[Dict] = []
    for c in final_list:
        key = f"{c['domain'].lower()}|{c.get('code', '').lower()}|{c.get('deadline', '')}"
        if key not in notified_set:
            new_for_push.append(c)
            notified_set.add(key)

    in_app_notifs: List[Dict] = []
    for c in final_list[:15]:
        is_up = bool(c.get("isUpcoming") and c.get("startDate"))
        if is_up:
            bn_t = f"আগাম নিয়োগ: {c['bnTitle']}"
            en_t = f"Upcoming: {c['enTitle']}"
            bn_b = f"আবেদন শুরু {fmt_bn_date(c['startDate'])}" + (f" • শেষ {fmt_bn_date(c['deadline'])}" if c.get("deadline") else "")
            en_b = f"Starts {fmt_en_date(c['startDate'])}" + (f" • Ends {fmt_en_date(c['deadline'])}" if c.get("deadline") else "")
        else:
            bn_t = c["bnTitle"]
            en_t = c["enTitle"]
            bn_b = c["bnSub"]
            en_b = c["enSub"]
        in_app_notifs.append({
            "id": f"tt_{c['code'].lower()}_{c.get('deadline', 'live')}",
            "category": "circular",
            "code": c["code"],
            "bnTitle": bn_t,
            "enTitle": en_t,
            "bnBody": bn_b,
            "enBody": en_b,
            "timeBn": f"শুরু {fmt_bn_date(c['startDate'])}" if is_up else "চলমান",
            "timeEn": f"Starts {fmt_en_date(c['startDate'])}" if is_up else "Active",
            "url": c["url"],
        })

    output_feed = {
        "schemaVersion": 3,
        "lastSyncedAt": NOW_BD.isoformat(),
        "notice": prev_feed.get("notice", {"enabled": False, "id": "", "bn": "", "en": ""}),
        "ads": prev_feed.get("ads", {"enabled": False}),
        "circulars": final_list,
        "notifications": in_app_notifs,
    }

    CIRCULARS_PATH.write_text(
        json.dumps(output_feed, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    trimmed_history = sorted(list(notified_set))[-300:]
    HISTORY_PATH.write_text(
        json.dumps({"updatedAt": NOW_BD.isoformat(), "notifiedKeys": trimmed_history}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    print(f"[Done] Saved {len(final_list)} live circulars ({len(new_for_push)} new).")
    if new_for_push:
        send_fcm_push_for_new_circulars(new_for_push)

    return 0


if __name__ == "__main__":
    sys.exit(main())
