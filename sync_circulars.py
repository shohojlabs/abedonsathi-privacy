#!/usr/bin/env python3
"""
AbedonSathi — 100% Automated Official Teletalk Circulars Sync & Firebase FCM Push
---------------------------------------------------------------------------------
Zero manual editing required!
1. Scrapes official AllJobs (alljobs.teletalk.com.bd) government circulars and visits
   each detail page to extract ONLY direct official *.teletalk.com.bd apply links
   (filters out generic *.gov.bd homepages like cs.jessore.gov.bd / www.gsb.gov.bd).
2. Auto-scans 45+ major official Bangladesh govt *.teletalk.com.bd portals in parallel
   to detect BOTH active AND upcoming (e.g. "Starts Dec 21") recruitments early.
3. Diffs newly discovered direct Teletalk circulars against notified_history.json and
   sends a single clean, zero-spam Firebase Cloud Messaging (FCM HTTP v1) push alert
   to topic "abedonsathi_circulars" (100% free tier).
"""

import concurrent.futures
import datetime
import json
import os
import re
import ssl
import sys
import urllib.parse
from pathlib import Path
from typing import Dict, List, Optional, Tuple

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
    "Accept-Language": "bn-BD,bn;q=0.9,en-US;q=0.8,en;q=0.7",
}

# Curated major official Bangladesh govt Teletalk portals for early live & upcoming discovery
MAJOR_TELETALK_PORTALS: List[Tuple[str, str, str]] = [
    ("dpe", "প্রাথমিক শিক্ষা অধিদপ্তর (DPE)", "Directorate of Primary Education (DPE)"),
    ("br", "বাংলাদেশ রেলওয়ে (BR)", "Bangladesh Railway (BR)"),
    ("lged", "স্থানীয় সরকার প্রকৌশল অধিদপ্তর (LGED)", "Local Government Engineering Dept (LGED)"),
    ("acc", "দুর্নীতি দমন কমিশন (ACC)", "Anti-Corruption Commission (ACC)"),
    ("bpsc", "বাংলাদেশ সরকারি কর্ম কমিশন (BPSC)", "Bangladesh Public Service Commission (BPSC)"),
    ("dgfood", "খাদ্য অধিদপ্তর (DGFOOD)", "Directorate General of Food (DGFOOD)"),
    ("ntrca", "এনটিআরসিএ (NTRCA)", "NTRCA Teacher Recruitment"),
    ("dghs", "স্বাস্থ্য অধিদপ্তর (DGHS)", "Directorate General of Health Services (DGHS)"),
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
]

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
    r"https?://([a-z0-9-]+)\.teletalk\.com\.bd(?:/[^\s\"'<>)]*)?",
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


def parse_any_date(text: str) -> Optional[datetime.date]:
    if not text:
        return None
    s = text.translate(BN_DIGITS).strip()
    # YYYY-MM-DD
    m = re.search(r"\b(202[4-9]|203\d)[-/.](\d{1,2})[-/.](\d{1,2})\b", s)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            pass
    # DD-MM-YYYY or DD/MM/YYYY
    m = re.search(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](202[4-9]|203\d)\b", s)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d)
        except ValueError:
            pass
    # DD Month YYYY (e.g. 21 December 2026, 21 Dec 2026)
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
    # Month DD, YYYY (e.g. December 21, 2026)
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


def extract_direct_teletalk_url(text: str) -> Optional[Tuple[str, str]]:
    """Return (normalized_https_url, subdomain_code) ONLY if a valid direct *.teletalk.com.bd portal is found."""
    if not text:
        return None
    for m in TELETALK_URL_RE.finditer(text):
        sub = m.group(1).lower()
        if sub in SKIP_SUBDOMAINS or len(sub) < 2 or len(sub) > 22:
            continue
        return (f"https://{sub}.teletalk.com.bd/", sub)
    # Also check bare domain mentions without http(s)://
    bare_re = re.compile(r"\b([a-z0-9-]+)\.teletalk\.com\.bd\b", re.IGNORECASE)
    for m in bare_re.finditer(text):
        sub = m.group(1).lower()
        if sub in SKIP_SUBDOMAINS or len(sub) < 2 or len(sub) > 22:
            continue
        return (f"https://{sub}.teletalk.com.bd/", sub)
    return None


def clean_text(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "")).strip()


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
    post_hint: str = "",
) -> Dict:
    code = sub.upper()[:14]
    domain = f"{sub}.teletalk.com.bd"
    start_iso = start_date.isoformat() if start_date else ""
    dl_iso = deadline.isoformat() if deadline else ""

    is_upcoming = bool(start_date and start_date > TODAY_BD)
    is_live = not is_upcoming

    bn_parts = []
    en_parts = []
    if post_hint:
        bn_parts.append(post_hint)
        en_parts.append(post_hint)
    if posts > 0:
        bn_parts.append(f"{str(posts).translate(TO_BN_DIGITS)}টি পদ")
        en_parts.append(f"{posts} posts")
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


# ==================== SOURCE 1: ALLJOBS OFFICIAL GOVERNMENT FEED ====================
def fetch_alljobs_detail(job_url: str, fallback_title: str) -> Optional[Dict]:
    try:
        r = requests.get(job_url, headers=HEADERS, timeout=10, verify=False)
        if r.status_code != 200 or not r.text:
            return None
        html = r.text
        soup = BeautifulSoup(html, "html.parser")
        full_text = soup.get_text(" ", strip=True)

        # Strictly require a direct *.teletalk.com.bd application link!
        href_blob = " ".join(a.get("href", "") for a in soup.find_all("a", href=True))
        tt = extract_direct_teletalk_url(href_blob) or extract_direct_teletalk_url(full_text)
        if not tt:
            return None
        tt_url, sub = tt

        # Extract start date & deadline from labeled contexts first
        start_dt: Optional[datetime.date] = None
        end_dt: Optional[datetime.date] = None

        start_m = re.search(
            r"(?:application\s*start|start\s*date|online\s*application\s*starts?|আবেদন\s*শুরু)[^0-9A-Za-z\u0980-\u09FF]{0,20}([^\n|]{6,40})",
            full_text,
            re.IGNORECASE,
        )
        if start_m:
            start_dt = parse_any_date(start_m.group(1))

        end_m = re.search(
            r"(?:application\s*deadline|last\s*date|end\s*date|deadline|আবেদনের\s*শেষ)[^0-9A-Za-z\u0980-\u09FF]{0,20}([^\n|]{6,40})",
            full_text,
            re.IGNORECASE,
        )
        if end_m:
            end_dt = parse_any_date(end_m.group(1))

        if not end_dt:
            all_dts = sorted(extract_all_dates(full_text))
            future_dts = [d for d in all_dts if d >= TODAY_BD and d <= TODAY_BD + datetime.timedelta(days=180)]
            if len(future_dts) >= 2:
                start_dt = start_dt or future_dts[0]
                end_dt = future_dts[-1]
            elif len(future_dts) == 1:
                end_dt = future_dts[0]

        if end_dt and end_dt < TODAY_BD:
            return None
        if start_dt and end_dt and start_dt > end_dt:
            start_dt = None

        # Extract organization / post title cleanly
        title = fallback_title
        for tag in ("h1", "h2", "h3", "h4"):
            h = soup.find(tag)
            if h:
                cand = clean_text(h.get_text(" ", strip=True))
                if 4 <= len(cand) <= 110 and "alljobs" not in cand.lower():
                    title = cand
                    break

        posts = 0
        pm = re.search(r"(?:vacanc(?:y|ies)|total\s*posts?|পদ\s*সংখ্যা)[^0-9\u09E6-\u09EF]{0,15}([0-9\u09E6-\u09EF]{1,5})", full_text, re.IGNORECASE)
        if pm:
            try:
                posts = int(pm.group(1).translate(BN_DIGITS))
            except ValueError:
                posts = 0

        return build_circular_obj(
            sub=sub,
            url=tt_url,
            bn_title=title,
            en_title=title,
            start_date=start_dt,
            deadline=end_dt,
            posts=posts,
        )
    except Exception:
        return None


def scrape_alljobs_direct_teletalk() -> List[Dict]:
    results: List[Dict] = []
    candidate_links: List[Tuple[str, str]] = []
    seen_hrefs = set()

    listing_urls = [
        "https://alljobs.teletalk.com.bd/jobs/government",
        "https://alljobs.teletalk.com.bd/jobs/government?page=2",
    ]
    for list_url in listing_urls:
        try:
            r = requests.get(list_url, headers=HEADERS, timeout=12, verify=False)
            if r.status_code != 200:
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                abs_url = urllib.parse.urljoin(list_url, href)
                # Match AllJobs government job detail URLs
                if re.search(r"alljobs\.teletalk\.com\.bd/jobs/government/[^/?#]+", abs_url, re.IGNORECASE):
                    if abs_url not in seen_hrefs:
                        seen_hrefs.add(abs_url)
                        txt = clean_text(a.get_text(" ", strip=True))
                        candidate_links.append((abs_url, txt))
                else:
                    # Sometimes direct *.teletalk.com.bd links are directly in the listing card!
                    tt = extract_direct_teletalk_url(abs_url)
                    if tt:
                        tt_url, sub = tt
                        if tt_url not in seen_hrefs:
                            seen_hrefs.add(tt_url)
                            txt = clean_text(a.get_text(" ", strip=True)) or f"{sub.upper()} Recruitment"
                            results.append(build_circular_obj(sub, tt_url, txt, txt, None, None))
        except Exception as e:
            print(f"[AllJobs] listing fetch warning ({list_url}): {e}")

    print(f"[AllJobs] Found {len(candidate_links)} detail pages to inspect for direct Teletalk links...")
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(fetch_alljobs_detail, u, t) for u, t in candidate_links[:45]]
        for fut in concurrent.futures.as_completed(futs):
            item = fut.result()
            if item:
                results.append(item)

    print(f"[AllJobs] Extracted {len(results)} direct *.teletalk.com.bd circulars.")
    return results


# ==================== SOURCE 2: MAJOR OFFICIAL TELETALK SUBDOMAIN AUTO-SCANNER ====================
def probe_major_teletalk_portal(entry: Tuple[str, str, str]) -> Optional[Dict]:
    sub, bn_name, en_name = entry
    base_url = f"https://{sub}.teletalk.com.bd/"
    for path in ("home.php", ""):
        url = base_url + path
        try:
            r = requests.get(url, headers=HEADERS, timeout=6, verify=False, allow_redirects=True)
            if r.status_code != 200 or len(r.text) < 250:
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            text = soup.get_text(" ", strip=True)
            low = text.lower()

            # Must look like a Teletalk recruitment portal page
            if not any(k in low for k in ("application", "apply", "admit", "circular", "teletalk", "recruitment", "নিয়োগ", "আবেদন")):
                continue

            # Reject explicitly closed/expired portals unless an upcoming future date exists
            dates = sorted(extract_all_dates(text))
            valid_future = [
                d for d in dates
                if TODAY_BD <= d <= (TODAY_BD + datetime.timedelta(days=150))
            ]
            if not valid_future:
                continue

            # Try labeled start & end dates first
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

            # Confirm application context exists (avoid matching unrelated footer copyright dates)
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
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(probe_major_teletalk_portal, e) for e in MAJOR_TELETALK_PORTALS]
        for fut in concurrent.futures.as_completed(futs):
            item = fut.result()
            if item:
                found.append(item)
    print(f"[DirectScanner] Detected {len(found)} active/upcoming major Teletalk portals.")
    return found


# ==================== FREE FIREBASE FCM HTTP v1 INSTANT PUSH ====================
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
                body = f"সরাসরি টেলিটক আবেদন চলছে{dl_txt}"
            first_url = c["url"]
        else:
            first = new_items[0]
            cnt_bn = str(len(new_items)).translate(TO_BN_DIGITS)
            rem_bn = str(len(new_items) - 1).translate(TO_BN_DIGITS)
            title = f"{cnt_bn}টি নতুন টেলিটক নিয়োগ বিজ্ঞপ্তি"
            body = f"{first['bnTitle'][:45]} সহ আরও {rem_bn}টি সরকারি নিয়োগ — এখনই দেখুন"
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
    print(f"=== AbedonSathi Auto-Sync ({NOW_BD.isoformat()}) ===")

    prev_feed = load_json_safe(CIRCULARS_PATH, {})
    prev_history = load_json_safe(HISTORY_PATH, {"notifiedKeys": []})
    notified_set = set(prev_history.get("notifiedKeys", []))

    # Seed baseline from previous circulars.json if history file doesn't exist yet
    if not notified_set and isinstance(prev_feed.get("circulars"), list):
        for c in prev_feed["circulars"]:
            dom = str(c.get("domain", "")).lower()
            dl = str(c.get("deadline", ""))
            if dom.endswith(".teletalk.com.bd") and dom != "alljobs.teletalk.com.bd":
                notified_set.add(f"{dom}|{dl}")

    alljobs_items = scrape_alljobs_direct_teletalk()
    direct_items = scan_major_teletalk_portals()

    # Merge & deduplicate strictly by official *.teletalk.com.bd domain
    merged: Dict[str, Dict] = {}
    for item in alljobs_items + direct_items:
        dom = item["domain"].lower()
        if not dom.endswith(".teletalk.com.bd") or dom in ("alljobs.teletalk.com.bd", "www.teletalk.com.bd"):
            continue
        if dom not in merged:
            merged[dom] = item
        else:
            # Prefer entry with richer Bangla title / deadline / startDate
            cur = merged[dom]
            if not cur.get("startDate") and item.get("startDate"):
                cur["startDate"] = item["startDate"]
                cur["isUpcoming"] = item["isUpcoming"]
                cur["isLive"] = item["isLive"]
            if not cur.get("deadline") and item.get("deadline"):
                cur["deadline"] = item["deadline"]
            if item.get("posts", 0) > cur.get("posts", 0):
                cur["posts"] = item["posts"]
            # Prefer clean curated Bangla title from direct scanner if AllJobs title was English-only
            if any("\u0980" <= ch <= "\u09FF" for ch in item["bnTitle"]) and not any("\u0980" <= ch <= "\u09FF" for ch in cur["bnTitle"]):
                cur["bnTitle"] = item["bnTitle"]

    # Sort: Live circulars with soonest deadline first, then Upcoming circulars by startDate
    def sort_key(c: Dict):
        upcoming_rank = 1 if c.get("isUpcoming") else 0
        dl = c.get("deadline") or "9999-12-31"
        st = c.get("startDate") or "9999-12-31"
        return (upcoming_rank, st if upcoming_rank else dl, c.get("code", ""))

    final_list = sorted(merged.values(), key=sort_key)[:45]

    # Safety guard: if network hiccupped and returned 0 items, keep previous unexpired direct Teletalk circulars
    if not final_list and isinstance(prev_feed.get("circulars"), list):
        kept = []
        for c in prev_feed["circulars"]:
            dom = str(c.get("domain", "")).lower()
            dl = str(c.get("deadline", ""))
            if dom.endswith(".teletalk.com.bd") and dom != "alljobs.teletalk.com.bd":
                if not dl or dl >= TODAY_ISO:
                    kept.append(c)
        if kept:
            print(f"[Fallback] Keeping {len(kept)} unexpired direct Teletalk circulars from previous feed.")
            final_list = kept

    # Detect genuinely NEW circulars for instant FCM push
    new_for_push: List[Dict] = []
    for c in final_list:
        key = f"{c['domain'].lower()}|{c.get('deadline', '')}"
        if key not in notified_set:
            new_for_push.append(c)
            notified_set.add(key)

    # Build in-app notification feed (top 12 latest/upcoming direct Teletalk circulars)
    in_app_notifs: List[Dict] = []
    for idx, c in enumerate(final_list[:12]):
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

    # Keep history compact (max 250 entries)
    trimmed_history = sorted(list(notified_set))[-250:]
    HISTORY_PATH.write_text(
        json.dumps({"updatedAt": NOW_BD.isoformat(), "notifiedKeys": trimmed_history}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    print(f"[Done] Saved {len(final_list)} direct *.teletalk.com.bd circulars ({len(new_for_push)} new).")
    if new_for_push:
        send_fcm_push_for_new_circulars(new_for_push)

    return 0


if __name__ == "__main__":
    sys.exit(main())
