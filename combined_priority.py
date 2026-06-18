"""
eBay Store Lead Scraper — Combined
====================================
Phase 1: Scrape eBay categories/subcategories for store links
Phase 2: Visit each store's About tab to extract business details

When both phases run (default), they execute in parallel — Phase 2
processes store links as Phase 1 discovers them instead of waiting
for the full category crawl to finish.
"""

import asyncio
import csv
import json
import os
import random
import re
import signal
import sys
import threading
import time
from html import unescape
from urllib.parse import unquote, urlparse, parse_qs, parse_qsl, urlencode, urlunparse
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from itertools import islice
from typing import Optional

import aiohttp
from bs4 import BeautifulSoup
from curl_cffi.requests import AsyncSession

try:
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
    HAS_OPENPYXL = True
except ImportError:
    HAS_OPENPYXL = False
    print("openpyxl not installed — CSV output only.")

if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

# ═══════════════════════════════════════════════════════════════════
# CONFIG — PHASE 1 (Store Link Discovery)
# ═══════════════════════════════════════════════════════════════════

NUM_WORKERS_P1           = int(os.getenv("NUM_WORKERS_P1",            "20"))
STORE_DELAY_MIN          = float(os.getenv("STORE_DELAY_MIN",         "0.1"))
STORE_DELAY_MAX          = float(os.getenv("STORE_DELAY_MAX",         "0.4"))
RETRY_DELAY              = float(os.getenv("RETRY_DELAY",             "30"))
MAX_RETRIES_P1           = int(os.getenv("MAX_RETRIES_P1",            "3"))
MAX_PRODUCT_RETRIES      = int(os.getenv("MAX_PRODUCT_RETRIES",       "2"))
REQUEST_TIMEOUT_P1       = int(os.getenv("REQUEST_TIMEOUT_P1",        "20"))
WORKER_STAGGER_P1        = float(os.getenv("WORKER_STAGGER_P1",       "0.3"))
MAX_PAGES_PER_SUB        = int(os.getenv("MAX_PAGES_PER_SUB",         "0"))
SAVE_EVERY_P1            = int(os.getenv("SAVE_EVERY_P1",             "100"))

MAX_CONCURRENT_REQUESTS  = int(os.getenv("MAX_CONCURRENT_REQS",       "50"))
REQUEST_DELAY_MIN        = float(os.getenv("REQUEST_DELAY_MIN",       "0.1"))
REQUEST_DELAY_MAX        = float(os.getenv("REQUEST_DELAY_MAX",       "0.4"))
POST_DISCOVERY_COOLDOWN_MIN = float(os.getenv("POST_DISCOVERY_COOLDOWN_MIN","10"))
POST_DISCOVERY_COOLDOWN_MAX = float(os.getenv("POST_DISCOVERY_COOLDOWN_MAX","30"))
DISCOVERY_DELAY_MIN      = float(os.getenv("DISCOVERY_DELAY_MIN",     "1.5"))
DISCOVERY_DELAY_MAX      = float(os.getenv("DISCOVERY_DELAY_MAX",     "3.0"))
BOT_BACKOFF_CAP          = int(os.getenv("BOT_BACKOFF_CAP",           "3"))

MAX_SEEN_STORES          = int(os.getenv("MAX_SEEN_STORES",           "50000"))
MAX_STORES_TO_COLLECT    = int(os.getenv("MAX_STORES_TO_COLLECT",     "1000"))

# ═══════════════════════════════════════════════════════════════════
# CONFIG — PHASE 2 (Lead Extraction)
# ═══════════════════════════════════════════════════════════════════

NUM_WORKERS_P2     = int(os.getenv("NUM_WORKERS_P2",      "3"))
REQUEST_TIMEOUT_P2 = int(os.getenv("REQUEST_TIMEOUT_P2",  "25"))
MAX_RETRIES_P2     = int(os.getenv("MAX_RETRIES_P2",      "4"))
DELAY_MIN          = float(os.getenv("DELAY_MIN",         "30.0"))
DELAY_MAX          = float(os.getenv("DELAY_MAX",         "60.0"))
INTRA_MIN          = float(os.getenv("INTRA_MIN",         "6.0"))
INTRA_MAX          = float(os.getenv("INTRA_MAX",         "15.0"))
WORKER_STAGGER_P2  = float(os.getenv("WORKER_STAGGER_P2", "15.0"))
PROXY_COOLDOWN     = float(os.getenv("PROXY_COOLDOWN",    "300.0"))
PROXY_MAX_FAILS    = int(os.getenv("PROXY_MAX_FAILS",     "3"))

SAVE_EVERY_P2      = int(os.getenv("SAVE_EVERY_P2",       "10"))
P2_QUEUE_POLL_SEC  = float(os.getenv("P2_QUEUE_POLL_SEC", "3.0"))
P2_MAX_CONCURRENT  = int(os.getenv("P2_MAX_CONCURRENT",   "2"))
P2_WAIT_DISCOVERY  = os.getenv("P2_WAIT_DISCOVERY", "1") != "0"
WARMUP_RETRIES     = int(os.getenv("WARMUP_RETRIES",      "3"))
P2_BOT_BACKOFF_MIN = float(os.getenv("P2_BOT_BACKOFF_MIN","20.0"))
P2_BOT_BACKOFF_MAX = float(os.getenv("P2_BOT_BACKOFF_MAX","50.0"))

EBAY_HOME          = "https://www.ebay.co.uk/"

IMPERSONATIONS     = ["chrome120","chrome123","chrome124","chrome131"]

ACCEPT_LANGS       = [
    "en-GB,en;q=0.9",
    "en-GB,en-US;q=0.9,en;q=0.8",
    "en-US,en;q=0.9,en-GB;q=0.8",
]

# ═══════════════════════════════════════════════════════════════════
# FILE PATHS
# ═══════════════════════════════════════════════════════════════════

STORE_LINKS_CSV  = os.getenv("STORE_LINKS_CSV",  "ebayStoreLinks.csv")
STORE_LINKS_XLSX = os.getenv("STORE_LINKS_XLSX", "ebayStoreLinks.xlsx")
LEADS_CSV        = os.getenv("LEADS_CSV",        "ebayLeads.csv")
LEADS_XLSX       = os.getenv("LEADS_XLSX",       "ebayLeads.xlsx")
USEFUL_LEADS_CSV = os.getenv("USEFUL_LEADS_CSV", "useful_leads.csv")
NOT_USEFUL_LEADS_CSV = os.getenv("NOT_USEFUL_LEADS_CSV", "not_useful_leads.csv")
SCRAPER_LOG_FILE = os.getenv("SCRAPER_LOG_FILE", "scraper_logs.txt")
CLASSIFICATION_THRESHOLD = int(os.getenv("CLASSIFICATION_THRESHOLD", "60"))
MAX_ACTIVITY_PRODUCT_PAGES = int(os.getenv("MAX_ACTIVITY_PRODUCT_PAGES", "2"))

SCORING_WEIGHTS = {
    "activity": float(os.getenv("WEIGHT_ACTIVITY", "35")),
    "sales_feedback": float(os.getenv("WEIGHT_SALES_FEEDBACK", "25")),
    "business_details": float(os.getenv("WEIGHT_BUSINESS_DETAILS", "25")),
    "followers": float(os.getenv("WEIGHT_FOLLOWERS", "10")),
    "url_quality": float(os.getenv("WEIGHT_URL_QUALITY", "5")),
}

BASE_URL     = "https://www.ebay.co.uk"
ALL_CATS_URL = "https://www.ebay.co.uk/n/all-categories"

_BOT_SENTINEL = "__BOT__"

# ═══════════════════════════════════════════════════════════════════
# SHARED PATTERNS / CONSTANTS
# ═══════════════════════════════════════════════════════════════════

_ITM_ID_RE     = re.compile(r"/itm/(\d+)", re.I)
_STR_SLUG_RE   = re.compile(r"/str/([a-zA-Z0-9][a-zA-Z0-9_-]*)", re.I)
_STR_URL_RE    = re.compile(
    r"https?://(?:www\.)?ebay\.co\.uk/str/([a-zA-Z0-9][a-zA-Z0-9_-]*)", re.I
)
_INVALID_STR_SLUGS = frozenset({"about", "feedback", "policy", "help", "contact"})

_BOT_PAGE_INDICATORS = [
    "security measure", "captcha", "verify you are human",
    "verify yourself", "pardon the interruption",
    "pardon our interruption", "checking your browser before you access",
    "challengeget", "access denied", "robot check", "are you a robot",
    "please verify", "suspicious activity", "error page | ebay",
    "something went wrong on our end", "please go back and try again",
    "g-recaptcha", "cf-browser-verification",
    "_px", "pxi.pub",
]

_BROWSER_PROFILES = [
    {
        "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36",
        "sec_ch_ua":  '"Chromium";v="135", "Google Chrome";v="135", "Not-A.Brand";v="8"',
        "platform":   "Windows",
    },
    {
        "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
        "sec_ch_ua":  '"Chromium";v="134", "Google Chrome";v="134", "Not-A.Brand";v="8"',
        "platform":   "Windows",
    },
    {
        "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36",
        "sec_ch_ua":  '"Chromium";v="135", "Google Chrome";v="135", "Not-A.Brand";v="8"',
        "platform":   "macOS",
    },
    {
        "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36 Edg/135.0.0.0",
        "sec_ch_ua":  '"Chromium";v="135", "Microsoft Edge";v="135", "Not-A.Brand";v="8"',
        "platform":   "Windows",
    },
    {
        "user_agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
        "sec_ch_ua":  '"Chromium";v="134", "Google Chrome";v="134", "Not-A.Brand";v="8"',
        "platform":   "Linux",
    },
]

# ═══════════════════════════════════════════════════════════════════
# PROXIES
# ═══════════════════════════════════════════════════════════════════

_HARDCODED_PROXIES = """
104.143.224.30:5891:pbbvryxm:21lhfz6oa1oy
104.252.136.182:7099:pbbvryxm:21lhfz6oa1oy
31.58.22.25:6605:pbbvryxm:21lhfz6oa1oy
104.249.29.199:5892:pbbvryxm:21lhfz6oa1oy
31.59.15.229:6496:pbbvryxm:21lhfz6oa1oy
216.173.111.96:6806:pbbvryxm:21lhfz6oa1oy
31.58.22.119:6699:pbbvryxm:21lhfz6oa1oy
104.252.136.64:6981:pbbvryxm:21lhfz6oa1oy
155.254.34.205:6185:pbbvryxm:21lhfz6oa1oy
151.245.205.137:5332:pbbvryxm:21lhfz6oa1oy
107.181.148.201:6061:pbbvryxm:21lhfz6oa1oy
104.252.136.71:6988:pbbvryxm:21lhfz6oa1oy
45.43.83.147:6430:pbbvryxm:21lhfz6oa1oy
198.105.100.166:6417:pbbvryxm:21lhfz6oa1oy
37.44.218.138:5821:pbbvryxm:21lhfz6oa1oy
104.252.136.183:7100:pbbvryxm:21lhfz6oa1oy
45.43.95.189:6938:pbbvryxm:21lhfz6oa1oy
107.181.148.25:5885:pbbvryxm:21lhfz6oa1oy
151.245.207.62:8357:pbbvryxm:21lhfz6oa1oy
31.59.15.95:6362:pbbvryxm:21lhfz6oa1oy
198.105.121.79:6341:pbbvryxm:21lhfz6oa1oy
155.254.39.45:6003:pbbvryxm:21lhfz6oa1oy
151.245.205.110:5305:pbbvryxm:21lhfz6oa1oy
104.143.224.153:6014:pbbvryxm:21lhfz6oa1oy
45.43.70.87:6374:pbbvryxm:21lhfz6oa1oy
89.116.78.8:5619:pbbvryxm:21lhfz6oa1oy
31.59.33.204:6780:pbbvryxm:21lhfz6oa1oy
86.38.236.191:6475:pbbvryxm:21lhfz6oa1oy
107.181.154.1:5679:pbbvryxm:21lhfz6oa1oy
155.254.38.17:5693:pbbvryxm:21lhfz6oa1oy
217.69.127.36:6657:pbbvryxm:21lhfz6oa1oy
107.181.148.189:6049:pbbvryxm:21lhfz6oa1oy
31.59.33.229:6805:pbbvryxm:21lhfz6oa1oy
45.39.50.181:6599:pbbvryxm:21lhfz6oa1oy
31.58.18.191:6460:pbbvryxm:21lhfz6oa1oy
86.38.26.66:6231:pbbvryxm:21lhfz6oa1oy
""".strip()


def _normalise_proxy(raw: str) -> Optional[dict]:
    raw = raw.strip()
    if not raw or raw.startswith("#"):
        return None
    parts = raw.split(":")
    if len(parts) == 4:
        host, port, user, pwd = parts
        return {
            "aiohttp_url": f"http://{user}:{pwd}@{host}:{port}",
            "display":     f"{host}:{port}",
        }
    if len(parts) == 2:
        host, port = parts
        return {
            "aiohttp_url": f"http://{host}:{port}",
            "display":     f"{host}:{port}",
        }
    if raw.startswith(("http://", "https://", "socks5://")):
        return {
            "aiohttp_url": raw,
            "display":     raw.split("@")[-1],
        }
    return None


def _build_proxy_list() -> list[dict]:
    raw: list[str] = list(_HARDCODED_PROXIES.splitlines())
    fp = os.getenv("PROXIES_FILE")
    if fp and os.path.exists(fp):
        with open(fp) as f:
            raw += f.readlines()
    for p in os.getenv("PROXY_LIST", "").split(","):
        if p.strip():
            raw.append(p.strip())
    seen: set[str] = set()
    result: list[dict] = []
    for p in (_normalise_proxy(ln) for ln in raw):
        if p and p["aiohttp_url"] not in seen:
            seen.add(p["aiohttp_url"])
            result.append(p)
    return result


_PROXIES: list[dict] = _build_proxy_list()


def _random_proxy_url() -> Optional[str]:
    if not _PROXIES:
        return None
    return random.choice(_PROXIES)["aiohttp_url"]


def _proxy_for_worker(worker_id: int) -> Optional[dict]:
    if not _PROXIES:
        return None
    return _PROXIES[worker_id % len(_PROXIES)]


# ═══════════════════════════════════════════════════════════════════
# HEADERS
# ═══════════════════════════════════════════════════════════════════

def _headers(referer: str = "") -> dict:
    profile = random.choice(_BROWSER_PROFILES)
    h = {
        "User-Agent":                profile["user_agent"],
        "Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language":           "en-GB,en-US;q=0.9,en;q=0.8",
        "Accept-Encoding":           "gzip, deflate, br",
        "Connection":                "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest":            "document",
        "Sec-Fetch-Mode":            "navigate",
        "Sec-Fetch-Site":            "same-origin" if referer else "none",
        "Sec-Fetch-User":            "?1",
        "sec-ch-ua":                 profile["sec_ch_ua"],
        "sec-ch-ua-mobile":          "?0",
        "sec-ch-ua-platform":        f'"{profile["platform"]}"',
        "Cache-Control":             "no-cache",
        "Pragma":                    "no-cache",
    }
    if referer:
        h["Referer"] = referer
    return h

# ═══════════════════════════════════════════════════════════════════
# COMMON HELPERS
# ═══════════════════════════════════════════════════════════════════

def _is_bot_page(html: str) -> bool:
    if not html:
        return False
    low = html.lower()
    return any(ind in low for ind in _BOT_PAGE_INDICATORS)


def _is_bot_page_url(html: str, url: str) -> bool:
    low = html.lower()
    if any(sig in low for sig in _BOT_PAGE_INDICATORS):
        return True
    return "challenge" in url.lower() or "captcha" in url.lower()


# ═══════════════════════════════════════════════════════════════════
# PRIORITY SCORING / LOGGING HELPERS
# ═══════════════════════════════════════════════════════════════════

_log_lock = threading.Lock()


def log_event(event: str, store_id: str = "", **data) -> None:
    ts = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    payload = " | ".join(f"{k}={v}" for k, v in data.items() if v not in (None, ""))
    line = f"[{ts}] {event}"
    if store_id:
        line += f" | store={store_id}"
    if payload:
        line += f" | {payload}"
    with _log_lock:
        with open(SCRAPER_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def normalize_ebay_url(url: str) -> str:
    if not url:
        return ""
    url = unquote(unescape(url.strip()))
    if url.startswith("//"):
        url = "https:" + url
    elif url.startswith("/"):
        url = BASE_URL + url
    parsed = urlparse(url)
    keep = []
    allowed = {"_ssn", "store_name"}
    for k, v in parse_qsl(parsed.query, keep_blank_values=False):
        if k in allowed:
            keep.append((k, v))
    return urlunparse((parsed.scheme or "https", parsed.netloc or "www.ebay.co.uk", parsed.path.rstrip("/"), "", urlencode(keep), ""))


def extract_seller_id_from_url(url: str) -> str:
    parsed = urlparse(url)
    m = _STR_SLUG_RE.search(parsed.path)
    if m:
        return m.group(1).strip().lower()
    qs = parse_qs(parsed.query)
    for key in ("_ssn", "store_name"):
        val = qs.get(key, [""])[0].strip().lower()
        if val:
            return val
    parts = [p for p in parsed.path.split("/") if p]
    if "sch" in parts:
        idx = parts.index("sch")
        if idx + 1 < len(parts):
            return parts[idx + 1].lower()
    return ""


def add_or_replace_query_param(url: str, key: str, value: str) -> str:
    parsed = urlparse(url)
    q = dict(parse_qsl(parsed.query, keep_blank_values=True))
    q[key] = value
    return urlunparse((parsed.scheme, parsed.netloc, parsed.path, parsed.params, urlencode(q), parsed.fragment))


def build_newly_listed_url(url: str) -> tuple[str, str, str]:
    cleaned = normalize_ebay_url(url)
    seller_id = extract_seller_id_from_url(cleaned)
    if not seller_id:
        return cleaned, "", ""
    search_url = f"{BASE_URL}/sch/i.html?_ssn={seller_id}"
    return cleaned, seller_id, add_or_replace_query_param(search_url, "_sop", "10")


def parse_human_count(text: str) -> int:
    if not text:
        return 0
    t = text.lower().replace(",", "").strip()
    m = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*([km])?", t)
    if not m:
        return 0
    n = float(m.group(1))
    mult = 1000 if m.group(2) == "k" else 1000000 if m.group(2) == "m" else 1
    return int(n * mult)


def extract_store_metrics(html: str, source_url: str = "") -> StoreMetrics:
    metrics = StoreMetrics()
    if not html:
        return metrics
    text = BeautifulSoup(html, "html.parser").get_text(" ", strip=True)
    low = text.lower()

    fm = re.search(r"([0-9][0-9.,]*)\s*%\s*positive\s*feedback", text, re.I)
    if fm:
        try:
            metrics.feedback_percent = float(fm.group(1).replace(",", ""))
        except ValueError:
            pass

    for pat in (r"([0-9][0-9,.]*\s*[km]?)\s+followers?", r"followers?\s*[:\-]?\s*([0-9][0-9,.]*\s*[km]?)"):
        m = re.search(pat, text, re.I)
        if m:
            metrics.followers = max(metrics.followers, parse_human_count(m.group(1)))

    for pat in (r"([0-9][0-9,.]*\s*[km]?)\s+(?:items?\s+)?sold", r"sold\s*[:\-]?\s*([0-9][0-9,.]*\s*[km]?)"):
        m = re.search(pat, text, re.I)
        if m:
            metrics.sold_count = max(metrics.sold_count, parse_human_count(m.group(1)))

    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select("li.s-item, .s-item, [data-view*='mi:1686'], li.brwrvr__item-card")
    metrics.active_listing_count = len(cards)
    metrics.has_more_than_one_page = bool(_parse_next_page(html))

    if any(sig in low for sig in ("listed in the last 24 hours", "new listing", "newly listed")):
        metrics.recent_activity = "last_30_days"
        metrics.activity_score = 1.0
    elif re.search(r"listed\s+(?:on\s+)?(?:today|yesterday|\d+\s+days?\s+ago|\d+\s+weeks?\s+ago)", text, re.I):
        metrics.recent_activity = "last_30_days"
        metrics.activity_score = 1.0
    elif re.search(r"listed\s+(?:on\s+)?(?:\d+\s+months?\s+ago)", text, re.I):
        metrics.recent_activity = "last_90_days"
        metrics.activity_score = 0.65
    elif metrics.has_more_than_one_page:
        metrics.recent_activity = "fallback_multi_page_active"
        metrics.activity_score = 0.55
    elif metrics.active_listing_count >= 20:
        metrics.recent_activity = "fallback_many_active_listings"
        metrics.activity_score = 0.45
    elif metrics.active_listing_count > 0:
        metrics.recent_activity = "fallback_active_listings"
        metrics.activity_score = 0.30
    else:
        metrics.recent_activity = "no_recent_evidence"
        metrics.activity_score = 0.05
    return metrics


def _merge_metrics(base: StoreMetrics, extra: StoreMetrics) -> StoreMetrics:
    base.generated_url_ok = base.generated_url_ok or extra.generated_url_ok
    base.bot_detected = base.bot_detected or extra.bot_detected
    base.active_listing_count = max(base.active_listing_count, extra.active_listing_count)
    base.has_more_than_one_page = base.has_more_than_one_page or extra.has_more_than_one_page
    base.followers = max(base.followers, extra.followers)
    base.feedback_percent = max(base.feedback_percent, extra.feedback_percent)
    base.sold_count = max(base.sold_count, extra.sold_count)
    if extra.activity_score > base.activity_score:
        base.activity_score = extra.activity_score
        base.recent_activity = extra.recent_activity
    return base


def calculate_priority_score(lead: LeadRecord, metrics: StoreMetrics) -> tuple[int, list[str]]:
    reasons = []
    total_weight = sum(SCORING_WEIGHTS.values()) or 1.0

    if metrics.feedback_percent <= 0:
        feedback_quality = 0.30
    else:
        feedback_quality = max(0.0, min(1.0, (metrics.feedback_percent - 90.0) / 10.0))
    sales_volume = min(1.0, (metrics.sold_count / 1000.0) ** 0.5) if metrics.sold_count > 0 else 0.0
    metrics.sales_feedback_score = (0.35 * feedback_quality) + (0.65 * sales_volume)

    metrics.followers_score = min(1.0, (metrics.followers / 5000.0) ** 0.5) if metrics.followers > 0 else 0.0

    detail_points = 0.0
    if lead.biz_name or lead.first_name or lead.surname:
        detail_points += 0.35
    if lead.address:
        detail_points += 0.25
    if lead.phone:
        detail_points += 0.15
    if lead.email:
        detail_points += 0.15
    if lead.vat:
        detail_points += 0.15
    if lead.crn:
        detail_points += 0.15
    metrics.business_details_score = min(1.0, detail_points)
    metrics.url_quality_score = 1.0 if metrics.seller_id and metrics.newly_listed_url else 0.35

    raw = (
        metrics.activity_score * SCORING_WEIGHTS["activity"] +
        metrics.sales_feedback_score * SCORING_WEIGHTS["sales_feedback"] +
        metrics.business_details_score * SCORING_WEIGHTS["business_details"] +
        metrics.followers_score * SCORING_WEIGHTS["followers"] +
        metrics.url_quality_score * SCORING_WEIGHTS["url_quality"]
    ) / total_weight
    percent = int(round(max(0.0, min(1.0, raw)) * 100))

    reasons.append(f"activity={metrics.recent_activity} ({metrics.activity_score:.2f})")
    reasons.append(f"sales={metrics.sold_count}, feedback={metrics.feedback_percent:.1f}% ({metrics.sales_feedback_score:.2f})")
    reasons.append(f"followers={metrics.followers} ({metrics.followers_score:.2f})")
    reasons.append(f"business_details={metrics.business_details_score:.2f}")
    if metrics.has_more_than_one_page:
        reasons.append("more_than_one_active_listing_page")
    if metrics.bot_detected:
        reasons.append("bot_or_error_seen_on_activity_check")
    return percent, reasons


def classify_lead(lead: LeadRecord, threshold: int = CLASSIFICATION_THRESHOLD) -> str:
    return "useful" if lead.priority_percent >= threshold else "not_useful"


def _new_session() -> aiohttp.ClientSession:
    connector = aiohttp.TCPConnector(ssl=False, limit=2, ttl_dns_cache=0, force_close=True)
    return aiohttp.ClientSession(connector=connector, trust_env=True,
                                 cookie_jar=aiohttp.CookieJar())


async def _reset_session(session: aiohttp.ClientSession) -> aiohttp.ClientSession:
    try:
        session.cookie_jar.clear()
    except Exception:
        pass
    try:
        await session.close()
    except Exception:
        pass
    return _new_session()

# ═══════════════════════════════════════════════════════════════════
# MODELS — Phase 1
# ═══════════════════════════════════════════════════════════════════

@dataclass
class StoreLink:
    store_id:    str
    store_url:   str
    category:    str
    subcategory: str
    source_url:  str

@dataclass
class SubcatEntry:
    cat_name:    str
    subcat_name: str
    url:         str
    subsub_name: str = ""
    done:        bool = False

# ═══════════════════════════════════════════════════════════════════
# MODELS — Phase 2
# ═══════════════════════════════════════════════════════════════════

LEADS_HEADERS = [
    "Store ID", "eBay Store URL", "Category", "Subcategory", "Status",
    "Priority %", "Classification", "Priority Reasons",
    "Followers", "Feedback %", "Sold Count", "Active Listings",
    "Recent Activity", "Newly Listed URL",
    "Business Name", "First Name", "Surname", "Address",
    "Phone Number", "Email", "VAT Number", "CRN",
]
LEADS_COL_WIDTHS = [24, 45, 22, 28, 18, 12, 18, 70, 12, 12, 12, 14, 26, 60, 32, 16, 16, 52, 18, 28, 18, 14]


@dataclass
class StoreMetrics:
    cleaned_url: str = ""
    seller_id: str = ""
    newly_listed_url: str = ""
    generated_url_ok: bool = False
    bot_detected: bool = False
    active_listing_count: int = 0
    has_more_than_one_page: bool = False
    followers: int = 0
    feedback_percent: float = 0.0
    sold_count: int = 0
    recent_activity: str = "unknown"
    activity_score: float = 0.0
    sales_feedback_score: float = 0.0
    followers_score: float = 0.0
    business_details_score: float = 0.0
    url_quality_score: float = 0.0
    reasons: list[str] = field(default_factory=list)


class LeadRecord:
    __slots__ = (
        "store_id", "store_url", "category", "subcategory", "status",
        "biz_name", "first_name", "surname", "address",
        "phone", "email", "vat", "crn",
        "priority_percent", "priority_reasons", "classification",
        "followers", "feedback_percent", "sold_count", "active_listing_count",
        "recent_activity", "newly_listed_url",
    )

    def __init__(self, store_id, store_url, category, subcategory):
        self.store_id    = store_id
        self.store_url   = store_url
        self.category    = category
        self.subcategory = subcategory
        self.status      = "Pending"
        self.biz_name    = ""
        self.first_name  = ""
        self.surname     = ""
        self.address     = ""
        self.phone       = ""
        self.email       = ""
        self.vat         = ""
        self.crn         = ""
        self.priority_percent = 0
        self.priority_reasons = ""
        self.classification = "not_useful"
        self.followers = 0
        self.feedback_percent = 0.0
        self.sold_count = 0
        self.active_listing_count = 0
        self.recent_activity = "unknown"
        self.newly_listed_url = ""

    def to_row(self) -> list:
        return [
            self.store_id, self.store_url, self.category, self.subcategory,
            self.status, self.priority_percent, self.classification, self.priority_reasons,
            self.followers, self.feedback_percent, self.sold_count, self.active_listing_count,
            self.recent_activity, self.newly_listed_url,
            self.biz_name, self.first_name, self.surname, self.address,
            self.phone, self.email, self.vat, self.crn,
        ]

# ═══════════════════════════════════════════════════════════════════
# SHARED STATE — Phase 1
# ═══════════════════════════════════════════════════════════════════

_subcat_list:    list[SubcatEntry] = []
_subcat_index:   int = 0
_subcat_lock:    asyncio.Lock
_discovery_done: Optional[asyncio.Event] = None
_store_links:    list[StoreLink] = []
_links_lock:     asyncio.Lock
_total_flushed:  int = 0
_seen_stores:    set[str] = set()
_seen_lock:      asyncio.Lock
_stats_lock:     asyncio.Lock
_total_products: int = 0
_total_stores:   int = 0
_total_errors:   int = 0
_start_time:     float = 0.0
_shutdown_flag:  bool = False
_phase1_stop:    bool = False

_store_queue:    Optional[asyncio.Queue] = None
_phase1_done:    Optional[asyncio.Event] = None
_p2_visit_sem:   Optional[asyncio.Semaphore] = None

_print_lock = threading.Lock()

def _safe_print(*args, **kwargs) -> None:
    with _print_lock:
        print(*args, **kwargs)

_req_semaphore:  asyncio.Semaphore
_last_req_time:  dict[str, float] = {}
_req_lock:       asyncio.Lock

# ═══════════════════════════════════════════════════════════════════
# MISC HELPERS — Phase 1
# ═══════════════════════════════════════════════════════════════════

def _maybe_prune_seen_stores() -> None:
    global _seen_stores
    if len(_seen_stores) < MAX_SEEN_STORES:
        return
    keep = MAX_SEEN_STORES // 2
    _seen_stores = set(islice(iter(_seen_stores), keep))
    print(f"   [RAM] Pruned _seen_stores -> {len(_seen_stores)} entries")

# ═══════════════════════════════════════════════════════════════════
# EXPORT — Phase 1
# ═══════════════════════════════════════════════════════════════════

STORE_LINKS_HEADERS    = ["Store ID", "eBay Store URL", "Category", "Subcategory", "Found On (Product URL)"]
STORE_LINKS_COL_WIDTHS = [32, 58, 24, 36, 82]

def _row(s: StoreLink) -> list:
    return [s.store_id, s.store_url, s.category, s.subcategory, s.source_url]

def export_store_links_csv(path: str = STORE_LINKS_CSV) -> None:
    if not _store_links:
        return
    file_exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not file_exists:
            w.writerow(STORE_LINKS_HEADERS)
        for s in _store_links:
            w.writerow(_row(s))

def export_store_links_excel(path: str = STORE_LINKS_XLSX) -> None:
    if not _store_links:
        return
    if not HAS_OPENPYXL:
        export_store_links_csv()
        return

    hf    = Font(name="Arial", bold=True, color="FFFFFF", size=11)
    hfill = PatternFill("solid", fgColor="1F4E79")
    ha    = Alignment(horizontal="center", vertical="center", wrap_text=True)
    df    = Font(name="Arial", size=10)
    fe    = PatternFill("solid", fgColor="DCE6F1")
    fo    = PatternFill("solid", fgColor="FFFFFF")
    da    = Alignment(vertical="center", wrap_text=False)
    tb    = Border(bottom=Side(style="thin", color="CCCCCC"))

    if not os.path.exists(path):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "eBay Store Links"
        for ci, (h, w) in enumerate(zip(STORE_LINKS_HEADERS, STORE_LINKS_COL_WIDTHS), 1):
            c = ws.cell(row=1, column=ci, value=h)
            c.font = hf; c.fill = hfill; c.alignment = ha
            ws.column_dimensions[get_column_letter(ci)].width = w
        ws.row_dimensions[1].height = 30
        start_row = 2
    else:
        wb = openpyxl.load_workbook(path)
        ws = wb.active
        start_row = ws.max_row + 1

    for ri, s in enumerate(_store_links, start_row):
        fill = fe if ri % 2 == 0 else fo
        for ci, val in enumerate(_row(s), 1):
            c = ws.cell(row=ri, column=ci, value=val)
            c.font = df; c.fill = fill; c.alignment = da; c.border = tb

    ws.freeze_panes = "A2"
    last_row = start_row + len(_store_links) - 1
    ws.auto_filter.ref = f"A1:{get_column_letter(len(STORE_LINKS_HEADERS))}{last_row}"
    wb.save(path)

def _flush_store_links() -> None:
    global _total_flushed
    if not _store_links:
        return
    export_store_links_excel()
    export_store_links_csv()
    _total_flushed += len(_store_links)
    _store_links.clear()

def _print_stats() -> None:
    elapsed = time.monotonic() - _start_time
    mins    = max(elapsed / 60, 0.001)
    done    = sum(1 for s in _subcat_list if s.done)
    total   = len(_subcat_list)
    print(
        f"\n   products={_total_products} | stores_saved={_total_stores} | "
        f"errors={_total_errors} | {_total_stores/mins:.1f} stores/min | "
        f"subcats={done}/{total} | {mins:.1f} min elapsed | "
        f"seen={len(_seen_stores)}\n"
    )

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — HTTP FETCH (aiohttp-based)
# ═══════════════════════════════════════════════════════════════════

async def _fetch_p1(
    session:    aiohttp.ClientSession,
    url:        str,
    label:      str,
    referer:    str = "",
    cache_bust: bool = False,
    proxy:      Optional[str] = None,
) -> Optional[str]:
    if "/str/" in url:
        return None

    fetch_url = url
    if cache_bust:
        sep = "&" if "?" in url else "?"
        fetch_url = f"{url}{sep}_cb={int(time.time()*1000)}&_r={random.randint(1000,9999)}"

    for attempt in range(MAX_RETRIES_P1):
        active_proxy = proxy if attempt == 0 else _random_proxy_url()

        async with _req_lock:
            last     = _last_req_time.get(label, 0.0)
            elapsed  = time.monotonic() - last
            required = random.uniform(REQUEST_DELAY_MIN, REQUEST_DELAY_MAX)
            if elapsed < required:
                await asyncio.sleep(required - elapsed)
            _last_req_time[label] = time.monotonic()

        pdisplay = (active_proxy.split("@")[-1] if active_proxy and "@" in active_proxy
                    else active_proxy or "direct")

        try:
            async with _req_semaphore:
                kw: dict = {
                    "headers":         _headers(referer),
                    "timeout":         aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_P1),
                    "allow_redirects": True,
                    "ssl":             False,
                }
                if active_proxy:
                    kw["proxy"] = active_proxy

                async with session.get(fetch_url, **kw) as resp:
                    if resp.status == 200:
                        html = await resp.text(encoding="utf-8", errors="replace")
                        if _is_bot_page(html):
                            wait = RETRY_DELAY * (attempt + 1) + random.uniform(10, 30)
                            await asyncio.sleep(wait)
                            if attempt == MAX_RETRIES_P1 - 1:
                                return _BOT_SENTINEL
                            continue
                        return html
                    elif resp.status == 403:
                        wait = RETRY_DELAY * (attempt + 1) + random.uniform(10, 30)
                        await asyncio.sleep(wait)
                        if attempt == MAX_RETRIES_P1 - 1:
                            return _BOT_SENTINEL
                        continue
                    elif resp.status in (429, 503):
                        wait = RETRY_DELAY * (attempt + 1)
                        await asyncio.sleep(wait)
                        if attempt == MAX_RETRIES_P1 - 1:
                            return _BOT_SENTINEL
                        continue
                    elif resp.status == 404:
                        return None
                    else:
                        await asyncio.sleep(3 * (attempt + 1))
        except asyncio.TimeoutError:
            await asyncio.sleep(2 * (attempt + 1))
        except aiohttp.ClientError as e:
            await asyncio.sleep(2 * (attempt + 1))
        except Exception as e:
            await asyncio.sleep(2 * (attempt + 1))

    return None

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — PARSERS
# ═══════════════════════════════════════════════════════════════════

def _parse_categories(html: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    cats: list[dict] = []
    seen: set[str]   = set()
    for a in soup.select("ul.top-level-cats li a.nav-l0[href]"):
        for span in a.select(".clipped"):
            span.decompose()
        href = a.get("href", "").strip()
        name = a.get_text(strip=True)
        if not href or not name: continue
        if not href.startswith("http"): href = BASE_URL + href
        if "ebay.co.uk" not in href or href in seen: continue
        seen.add(href)
        cats.append({"name": name, "url": href})
    return cats


def _parse_subcategories(html: str, cat_id: str = "") -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    subs: list[dict] = []
    seen: set[str]   = set()
    container = soup.find("div", {"id": cat_id.lstrip("#")}) if cat_id else None
    if not container: container = soup
    for wrapper in container.select(".sub-cat-container .cat-wrapper"):
        h3 = wrapper.select_one("h3.cat-title a.cat-url[href]")
        if not h3:
            h3 = wrapper.select_one("h3.cat-title")
            if not h3: continue
            href = ""; name = h3.get_text(strip=True)
        else:
            href = h3.get("href", "").strip(); name = h3.get_text(strip=True)
        if not name: continue
        if href:
            if not href.startswith("http"): href = BASE_URL + href
            if "ebay.co.uk" not in href or href in seen: continue
            seen.add(href)
        children: list[dict] = []
        child_seen: set[str] = set()
        for a in wrapper.select("ul.sub-cats li:not(.view-more-link) a[href]"):
            ch_href = a.get("href", "").strip()
            ch_name = re.split(r'\s*-\s+', a.get_text(strip=True))[0].strip()
            if not ch_href or not ch_name: continue
            if not ch_href.startswith("http"): ch_href = BASE_URL + ch_href
            if "ebay.co.uk" not in ch_href or ch_href in child_seen: continue
            child_seen.add(ch_href)
            children.append({"name": ch_name, "url": ch_href})
        subs.append({"name": name, "url": href, "children": children})
    return subs


def _parse_sub_subcategories(html: str, current_url: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    subs: list[dict] = []
    seen: set[str]   = set()
    for a in soup.select("ul.sub-cats li:not(.view-more-link) a[href]"):
        href = a.get("href", "").strip()
        name = re.split(r'\s*-\s+', a.get_text(strip=True))[0].strip()
        if not href or not name or href == current_url: continue
        if not href.startswith("http"): href = BASE_URL + href
        if "ebay.co.uk" not in href or href in seen: continue
        seen.add(href); subs.append({"name": name, "url": href})
    if subs: return subs
    for sel in ["section.brw-events a[href]", "section.seo-gallery-view a[href]",
                "div.brw-events a[href]",     "div.seo-gallery a[href]"]:
        for a in soup.select(sel):
            href = a.get("href", "").strip()
            name = a.get_text(strip=True)
            if not href or not name or href == current_url: continue
            if not any(p in href for p in ("/b/", "/e/", "/itm/", "/n/")): continue
            if not href.startswith("http"): href = BASE_URL + href
            if "ebay.co.uk" not in href or href in seen: continue
            seen.add(href); subs.append({"name": name, "url": href})
        if subs: break
    return subs


def _parse_product_links(html: str) -> list[str]:
    soup  = BeautifulSoup(html, "html.parser")
    links: list[str] = []
    seen:  set[str]  = set()
    for sel in [
        "ul.brwrvr__item-results li.brwrvr__item-card a[href*='/itm/']",
        "ol.dp-grid-collection-module__gallery-grid li a[href*='/itm/']",
        "ol.gp-grid-collection-module__gallery-grid li a[href*='/itm/']",
        "a.dp-grid-item-module__link[href*='/itm/']",
        "a.bsig__title__wrapper[href*='/itm/']",
        "li.s-item a.s-item__link[href*='/itm/']",
        "ul.srp-results li a[href*='/itm/']",
        "div#srp-river-results li a[href*='/itm/']",
        "section.brw-river a[href*='/itm/']",
        "a[href*='/itm/']",
    ]:
        for a in soup.select(sel):
            href = a.get("href", "").strip()
            if not href or "/itm/" not in href: continue
            if not href.startswith("http"): href = BASE_URL + href
            m = _ITM_ID_RE.search(href)
            if not m: continue
            clean = f"{BASE_URL}/itm/{m.group(1)}"
            if clean in seen: continue
            seen.add(clean)
            links.append(href)
        if links: break
    return links


def _parse_next_page(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "html.parser")
    for sel in [
        "a.pagination__next[href]", "a[type='next'][href]",
        "nav.pagination a[aria-label*='next'][href]",
        "a.pagination__item[href*='_pgn=']",
        "a[aria-label='Go to next search page'][href]",
        "a[rel='next'][href]", ".srp-pagination__next a[href]",
        "a.x-pagination__control--next[href]", "link[rel='next']",
    ]:
        el = soup.select_one(sel)
        if el:
            href = el.get("href", "").strip()
            if href:
                if not href.startswith("http"): href = BASE_URL + href
                return href
    return None


def _store_url_from_slug(slug: str) -> Optional[str]:
    slug = unquote(unescape(slug)).strip().lower().split("?")[0].strip("/")
    if not slug or slug in _INVALID_STR_SLUGS: return None
    return f"{BASE_URL}/str/{slug}"


def _store_url_from_href(href: str) -> Optional[str]:
    if not href or "/str/" not in href: return None
    href = unquote(unescape(href.strip()))
    if href.startswith("//"): href = "https:" + href
    elif href.startswith("/"): href = BASE_URL + href
    elif not href.startswith("http"): href = BASE_URL + "/" + href.lstrip("/")
    m = _STR_SLUG_RE.search(href)
    return _store_url_from_slug(m.group(1)) if m else None


def _store_url_from_sch_href(href: str) -> Optional[str]:
    if not href: return None
    href = unquote(unescape(href.strip()))
    if not href.startswith("http"):
        href = BASE_URL + href if href.startswith("/") else BASE_URL + "/" + href.lstrip("/")
    parsed = urlparse(href)
    if not any(seg in parsed.path for seg in ("/sch/", "/cnt/")): return None
    qs = parse_qs(parsed.query)
    for key in ("store_name", "_ssn"):
        vals = qs.get(key, [])
        if vals:
            slug = vals[0].strip()
            if slug and " " not in slug:
                url = _store_url_from_slug(slug)
                if url: return url
    return None


def _extract_store_from_product(html: str) -> Optional[str]:
    if not html: return None
    soup = BeautifulSoup(html, "html.parser")
    for a in soup.select("a.str-store-link[href]"):
        url = _store_url_from_href(a["href"])
        if url: return url
    for root_sel in (".x-sellercard-atf", ".x-sellercard-atf__info__about-seller",
                     ".ux-seller-section", ".str-seller-card"):
        root = soup.select_one(root_sel)
        if not root: continue
        for a in root.find_all("a", href=True):
            url = _store_url_from_href(a["href"])
            if url: return url
        for a in root.find_all("a", href=True):
            url = _store_url_from_sch_href(a["href"])
            if url: return url
    for a in soup.find_all("a", href=True):
        url = _store_url_from_href(a["href"])
        if url: return url
    for a in soup.find_all("a", href=True):
        url = _store_url_from_sch_href(a["href"])
        if url: return url
    for m in _STR_URL_RE.finditer(html):
        url = _store_url_from_slug(m.group(1))
        if url: return url
    for m in re.finditer(
        r'"(?:storeUrl|sellerStoreUrl|storeHomeUrl)"\s*:\s*"(https?://[^"]+/str/[^"]+)"', html, re.I
    ):
        url = _store_url_from_href(m.group(1))
        if url: return url
    for el in soup.select("[data-clientpresentationmetadata]"):
        raw = unescape(el.get("data-clientpresentationmetadata", ""))
        try: meta = json.loads(raw)
        except json.JSONDecodeError: continue
        ssn = meta.get("_ssn", "")
        if isinstance(ssn, str) and ssn and " " not in ssn:
            url = _store_url_from_slug(ssn)
            if url: return url
    for sel in ("[data-testid='str-title']", ".str-store-link", ".mbg-id"):
        el = soup.select_one(sel)
        if el:
            text = el.get_text(strip=True)
            if text and 2 < len(text) < 60 and " " not in text:
                return _store_url_from_slug(text)
    return None

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — SAVE STORE LINK
# ═══════════════════════════════════════════════════════════════════

async def _save_store_link(
    store_url:   str,
    store_id:    str,
    cat_name:    str,
    subcat_name: str,
    subsub_name: str,
    source_url:  str,
    label:       str,
) -> None:
    global _total_stores

    async with _seen_lock:
        if store_id in _seen_stores:
            return
        _seen_stores.add(store_id)
        _maybe_prune_seen_stores()

    link = StoreLink(
        store_id    = store_id,
        store_url   = store_url,
        category    = cat_name,
        subcategory = f"{subcat_name} > {subsub_name}" if subsub_name else subcat_name,
        source_url  = source_url,
    )

    async with _links_lock:
        _store_links.append(link)

    async with _stats_lock:
        _total_stores += 1
        count = _total_stores

    if _store_queue is not None:
        subcategory = f"{subcat_name} > {subsub_name}" if subsub_name else subcat_name
        _store_queue.put_nowait(
            LeadRecord(store_id, store_url, cat_name, subcategory)
        )

    if count % SAVE_EVERY_P1 == 0:
        async with _links_lock:
            _flush_store_links()

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — DISCOVERY
# ═══════════════════════════════════════════════════════════════════

async def _phase1_discovery(session: aiohttp.ClientSession, proxy: Optional[str] = None) -> None:
    global _subcat_list, _subcat_index
    label = "w00-DISCOVERY"
    print(f"\n{'='*65}")
    print(f"   [{label}] PHASE 1: Building category/subcategory map...")
    print(f"{'='*65}\n")

    html = await _fetch_p1(session, ALL_CATS_URL, label, cache_bust=True, proxy=proxy)
    if not html or html == _BOT_SENTINEL:
        print(f"   [{label}] Homepage failed — cannot continue")
        _discovery_done.set(); return

    categories = _parse_categories(html)
    print(f"   [{label}] Found {len(categories)} top-level categories")
    if not categories:
        print(f"   [{label}] No categories found — aborting discovery")
        _discovery_done.set(); return

    total_entries = 0
    for cat_idx, cat in enumerate(categories, 1):
        if _shutdown_flag: break
        print(f"   [{label}] [{cat_idx:02d}/{len(categories)}] {cat['name']}")
        subs = _parse_subcategories(html, cat_id=cat["url"].split("#")[-1])
        if not subs:
            _subcat_list.append(SubcatEntry(
                cat_name=cat["name"], subcat_name=cat["name"], url=cat["url"]
            ))
            total_entries += 1
            await asyncio.sleep(random.uniform(DISCOVERY_DELAY_MIN, DISCOVERY_DELAY_MAX))
            continue
        for sub in subs:
            if _shutdown_flag: break
            children = sub.get("children", [])
            if children:
                for ch in children:
                    _subcat_list.append(SubcatEntry(
                        cat_name=cat["name"], subcat_name=sub["name"],
                        subsub_name=ch["name"], url=ch["url"]
                    ))
                    total_entries += 1
            else:
                sub_html = None
                if sub["url"]:
                    sub_html = await _fetch_p1(session, sub["url"], label,
                                               referer=ALL_CATS_URL, proxy=proxy)
                    if sub_html == _BOT_SENTINEL:
                        _subcat_list.append(SubcatEntry(
                            cat_name=cat["name"], subcat_name=sub["name"],
                            url=sub["url"] or cat["url"]
                        ))
                        total_entries += 1
                        await asyncio.sleep(random.uniform(DISCOVERY_DELAY_MIN, DISCOVERY_DELAY_MAX))
                        continue
                subsubs = _parse_sub_subcategories(sub_html, sub["url"]) if sub_html else []
                if subsubs:
                    for subsub in subsubs:
                        _subcat_list.append(SubcatEntry(
                            cat_name=cat["name"], subcat_name=sub["name"],
                            subsub_name=subsub["name"], url=subsub["url"]
                        ))
                        total_entries += 1
                else:
                    _subcat_list.append(SubcatEntry(
                        cat_name=cat["name"], subcat_name=sub["name"],
                        url=sub["url"] or cat["url"]
                    ))
                    total_entries += 1
            await asyncio.sleep(random.uniform(DISCOVERY_DELAY_MIN, DISCOVERY_DELAY_MAX))
        await asyncio.sleep(random.uniform(DISCOVERY_DELAY_MIN, DISCOVERY_DELAY_MAX))

    random.shuffle(_subcat_list)
    _subcat_index = 0
    print(f"\n   [{label}] PHASE 1 complete — {len(categories)} cats | {total_entries} entries (shuffled)")
    _discovery_done.set()

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — CLAIM NEXT SUBCAT
# ═══════════════════════════════════════════════════════════════════

async def _claim_next_subcat(label: str) -> SubcatEntry:
    global _subcat_index
    async with _subcat_lock:
        for idx in range(_subcat_index, len(_subcat_list)):
            if not _subcat_list[idx].done:
                _subcat_list[idx].done = True
                _subcat_index = idx + 1
                return _subcat_list[idx]
        for e in _subcat_list:
            e.done = False
        random.shuffle(_subcat_list)
        _subcat_index = 1
        _subcat_list[0].done = True
        return _subcat_list[0]

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — PROCESS ONE PRODUCT
# ═══════════════════════════════════════════════════════════════════

async def _process_product(
    session:     aiohttp.ClientSession,
    product_url: str,
    cat_name:    str,
    subcat_name: str,
    subsub_name: str,
    label:       str,
    proxy:       Optional[str],
) -> str:
    global _total_products, _total_errors

    if "/str/" in product_url:
        store_id = product_url.rstrip("/").split("/str/")[-1].split("?")[0].lower()
        if store_id:
            async with _stats_lock:
                _total_products += 1
            await _save_store_link(
                store_url=f"{BASE_URL}/str/{store_id}", store_id=store_id,
                cat_name=cat_name, subcat_name=subcat_name,
                subsub_name=subsub_name, source_url=product_url, label=label,
            )
        return "ok"

    html = await _fetch_p1(session, product_url, label,
                           referer=BASE_URL + "/", proxy=proxy)

    async with _stats_lock:
        _total_products += 1

    if html == _BOT_SENTINEL:
        async with _stats_lock: _total_errors += 1
        return "bot"
    if not html:
        async with _stats_lock: _total_errors += 1
        return "fail"

    store_url = _extract_store_from_product(html)
    if not store_url:
        return "ok"

    store_id = store_url.rstrip("/").split("/str/")[-1].split("?")[0].lower()
    if not store_id:
        return "ok"

    await _save_store_link(
        store_url=store_url, store_id=store_id,
        cat_name=cat_name, subcat_name=subcat_name,
        subsub_name=subsub_name, source_url=product_url, label=label,
    )

    if _total_products % 100 == 0:
        _print_stats()

    return "ok"

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — WORKER
# ═══════════════════════════════════════════════════════════════════

async def _worker_p1(worker_id: int) -> None:
    global _shutdown_flag, _phase1_stop

    label = f"w{worker_id:02d}"

    proxy_idx         = worker_id % max(len(_PROXIES), 1)
    proxy_rotate_time = time.monotonic()
    consecutive_bots  = 0

    def _current_proxy_url() -> Optional[str]:
        nonlocal proxy_idx, proxy_rotate_time
        if not _PROXIES: return None
        if time.monotonic() - proxy_rotate_time > 600:
            proxy_idx = (proxy_idx + 1) % len(_PROXIES)
            proxy_rotate_time = time.monotonic()
        return _PROXIES[proxy_idx]["aiohttp_url"]

    def _rotate_proxy(reason: str = "") -> str:
        nonlocal proxy_idx, proxy_rotate_time
        if not _PROXIES: return None
        proxy_idx = (proxy_idx + 1) % len(_PROXIES)
        proxy_rotate_time = time.monotonic()
        return _PROXIES[proxy_idx]["aiohttp_url"]

    await asyncio.sleep(worker_id * WORKER_STAGGER_P1)

    session = _new_session()

    try:
        if worker_id == 0:
            await _phase1_discovery(session, proxy=_current_proxy_url())
            cooldown = random.uniform(POST_DISCOVERY_COOLDOWN_MIN, POST_DISCOVERY_COOLDOWN_MAX)
            print(f"   [{label}] Post-discovery cooldown {cooldown:.0f}s...")
            await asyncio.sleep(cooldown)
        else:
            await _discovery_done.wait()

        if not _subcat_list:
            return

        while not _shutdown_flag and not _phase1_stop:
            async with _stats_lock:
                if _total_stores >= MAX_STORES_TO_COLLECT:
                    print(f"   [{label}] Reached MAX_STORES_TO_COLLECT ({MAX_STORES_TO_COLLECT}). Stopping Phase 1.")
                    _phase1_stop = True
                    break

            proxy = _current_proxy_url()

            entry = await _claim_next_subcat(label)

            if "/str/" in entry.url:
                store_id = entry.url.rstrip("/").split("/str/")[-1].split("?")[0].lower()
                if store_id:
                    await _save_store_link(
                        store_url=f"{BASE_URL}/str/{store_id}", store_id=store_id,
                        cat_name=entry.cat_name, subcat_name=entry.subcat_name,
                        subsub_name=entry.subsub_name, source_url=entry.url, label=label,
                    )
                continue

            listing_url = entry.url
            referer     = BASE_URL + "/"
            page_num    = 0
            seen_items: set[str] = set()

            while listing_url and not _shutdown_flag:
                if MAX_PAGES_PER_SUB > 0 and page_num >= MAX_PAGES_PER_SUB:
                    break
                page_num += 1

                listing_html = await _fetch_p1(session, listing_url, label,
                                               referer=referer, proxy=proxy)

                if listing_html == _BOT_SENTINEL:
                    consecutive_bots += 1
                    proxy = _rotate_proxy(f"bot on listing p{page_num}")
                    session = await _reset_session(session)
                    capped  = min(consecutive_bots, BOT_BACKOFF_CAP)
                    backoff = random.uniform(15, 45) * capped
                    await asyncio.sleep(backoff)
                    break

                if not listing_html:
                    break

                consecutive_bots = 0

                product_links = _parse_product_links(listing_html)
                random.shuffle(product_links)

                for purl in product_links:
                    if _shutdown_flag: break

                    m = _ITM_ID_RE.search(purl)
                    key = m.group(1) if m else purl
                    if key in seen_items:
                        continue
                    seen_items.add(key)

                    result = await _process_product(
                        session, purl,
                        entry.cat_name, entry.subcat_name, entry.subsub_name,
                        label, proxy,
                    )

                    if result == "bot":
                        consecutive_bots += 1
                        proxy   = _rotate_proxy(f"bot on product (streak={consecutive_bots})")
                        session = await _reset_session(session)
                        capped  = min(consecutive_bots, BOT_BACKOFF_CAP)
                        backoff = random.uniform(15, 45) * capped
                        await asyncio.sleep(backoff)

                        if consecutive_bots <= MAX_PRODUCT_RETRIES:
                            result = await _process_product(
                                session, purl,
                                entry.cat_name, entry.subcat_name, entry.subsub_name,
                                label, proxy,
                            )
                            if result != "bot":
                                consecutive_bots = 0

                    elif result == "ok":
                        consecutive_bots = 0

                    await asyncio.sleep(random.uniform(STORE_DELAY_MIN, STORE_DELAY_MAX))

                next_url = _parse_next_page(listing_html)
                referer  = listing_url
                listing_url = next_url
                if next_url:
                    await asyncio.sleep(random.uniform(0.3, 0.8))

    finally:
        await session.close()

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — Proxy Pool (curl_cffi compatible)
# ═══════════════════════════════════════════════════════════════════

@dataclass
class _ProxyEntry:
    url: str
    fail_count: int   = 0
    cooldown_until: float = 0.0
    successes: int    = 0
    requests: int     = 0

    @property
    def available(self) -> bool:
        return (
            self.fail_count < PROXY_MAX_FAILS
            and time.monotonic() >= self.cooldown_until
        )

    def on_success(self) -> None:
        self.requests  += 1
        self.successes += 1
        self.fail_count = max(0, self.fail_count - 1)

    def on_failure(self) -> None:
        self.requests   += 1
        self.fail_count += 1
        base = PROXY_COOLDOWN if self.fail_count < PROXY_MAX_FAILS else PROXY_COOLDOWN * 3
        self.cooldown_until = time.monotonic() + base


class ProxyPool:
    def __init__(self, raw: list[Optional[str]]):
        self._entries: list[_ProxyEntry] = [
            _ProxyEntry(url=p) for p in raw if p is not None
        ]
        self._lock = asyncio.Lock()

    async def get(self, exclude: Optional[str] = None) -> Optional[str]:
        async with self._lock:
            pool = [e for e in self._entries if e.available and e.url != exclude]
            if pool:
                return random.choice(pool).url
            if self._entries:
                soonest = min(self._entries, key=lambda e: e.cooldown_until)
                wait = soonest.cooldown_until - time.monotonic()
                if wait > 0:
                    print(f"[POOL] All proxies cooling — waiting {wait:.0f}s")
                    await asyncio.sleep(wait + 1.0)
                return soonest.url
            return None

    async def success(self, url: Optional[str]) -> None:
        if url is None:
            return
        async with self._lock:
            for e in self._entries:
                if e.url == url:
                    e.on_success()
                    return

    async def failure(self, url: Optional[str]) -> None:
        if url is None:
            return
        async with self._lock:
            for e in self._entries:
                if e.url == url:
                    e.on_failure()
                    return

    def stats(self) -> dict:
        avail   = sum(1 for e in self._entries if e.available)
        cooling = sum(1 for e in self._entries
                      if not e.available and e.fail_count < PROXY_MAX_FAILS)
        retired = sum(1 for e in self._entries if e.fail_count >= PROXY_MAX_FAILS)
        return {"total": len(self._entries), "avail": avail,
                "cool": cooling, "retired": retired}


def _load_proxies(split_for_p2: bool = False) -> list[Optional[str]]:
    if _PROXIES:
        urls = [p["aiohttp_url"] for p in _PROXIES]
        if split_for_p2 and len(urls) >= 4:
            half = len(urls) // 2
            p2_urls = urls[half:]
            _safe_print(
                f"[PROXY P2] Using {len(p2_urls)} proxies "
                f"(second half — Phase 1 uses the first {half})"
            )
            return p2_urls
        _safe_print(f"[PROXY P2] Using {len(urls)} proxies (shared pool).")
        return urls

    path = os.getenv("PROXY_FILE", "proxies.txt")
    proxies: list[Optional[str]] = []

    if not os.path.exists(path):
        _safe_print("[PROXY] No proxies.txt — running direct (high ban risk).")
        return [None]

    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split(":")
            if len(parts) == 4:
                host, port, user, pwd = parts
                proxies.append(f"http://{user}:{pwd}@{host}:{port}")
            elif len(parts) == 2:
                proxies.append(f"http://{parts[0]}:{parts[1]}")
            elif line.startswith("http"):
                proxies.append(line)

    if not proxies:
        _safe_print("[PROXY] proxies.txt empty — running direct.")
        return [None]

    if split_for_p2 and len(proxies) >= 4:
        half = len(proxies) // 2
        p2_proxies = proxies[half:]
        _safe_print(
            f"[PROXY P2] Using {len(p2_proxies)} proxies "
            f"(second half of proxies.txt)"
        )
        return p2_proxies

    _safe_print(f"[PROXY] Loaded {len(proxies)} proxies.")
    return proxies

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — PARSING
# ═══════════════════════════════════════════════════════════════════

def parse_business_details(html: str, lead: LeadRecord) -> bool:
    soup    = BeautifulSoup(html, "html.parser")
    section = soup.select_one(".str-business-details")
    if not section:
        return False

    found = False
    for span in section.select(".str-business-details__seller-info span"):
        label_el = span.select_one(".SECONDARY")
        value_el = span.select_one(".BOLD")
        if not (label_el and value_el):
            continue
        label = label_el.get_text(strip=True).lower().rstrip(":").strip()
        value = value_el.get_text(strip=True)
        if   "business name" in label: lead.biz_name   = value; found = True
        elif "first name"    in label: lead.first_name  = value; found = True
        elif "surname"       in label: lead.surname     = value; found = True
        elif "address"       in label: lead.address     = value; found = True
        elif "phone"         in label: lead.phone       = value; found = True
        elif "email"         in label: lead.email       = value; found = True
        elif "vat"           in label: lead.vat         = value; found = True
        elif "crn" in label or "company reg" in label:
            lead.crn = value; found = True

    return found

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — VISIT STORE (curl_cffi)
# ═══════════════════════════════════════════════════════════════════

async def _warmup_ebay(
    session: AsyncSession,
    proxies: dict,
    accept_lang: str,
) -> bool:
    for attempt in range(1, WARMUP_RETRIES + 1):
        await asyncio.sleep(random.uniform(2.0, 5.0))
        try:
            r = await session.get(
                EBAY_HOME,
                proxies=proxies,
                timeout=REQUEST_TIMEOUT_P2,
                headers={"Accept-Language": accept_lang},
            )
            if not _is_bot_page_url(r.text, str(r.url)):
                return True
        except Exception:
            pass
        if attempt < WARMUP_RETRIES:
            await asyncio.sleep(random.uniform(10.0, 25.0))
    return False


async def visit_store(
    lead: LeadRecord,
    proxy: Optional[str],
    worker_lbl: str,
) -> tuple[str, str, StoreMetrics]:
    impersonate = random.choice(IMPERSONATIONS)
    accept_lang = random.choice(ACCEPT_LANGS)
    proxies     = {"http": proxy, "https": proxy} if proxy else {}
    metrics     = StoreMetrics()

    cleaned_url, seller_id, newly_listed_url = build_newly_listed_url(lead.store_url)
    metrics.cleaned_url = cleaned_url
    metrics.seller_id = seller_id or lead.store_id
    metrics.newly_listed_url = newly_listed_url
    if cleaned_url:
        lead.store_url = cleaned_url
    if newly_listed_url:
        lead.newly_listed_url = newly_listed_url

    log_event("store_discovered", lead.store_id, url=lead.store_url)
    log_event("cleaned_url", lead.store_id, cleaned_url=cleaned_url)
    log_event("generated_sop10_url", lead.store_id, sop10_url=newly_listed_url)

    async with AsyncSession(impersonate=impersonate) as session:

        if not await _warmup_ebay(session, proxies, accept_lang):
            log_event("bot_captcha_detected", lead.store_id, stage="warmup")
            return "", "Bot page on warm-up", metrics

        await asyncio.sleep(random.uniform(3.0, 7.0))

        try:
            r = await session.get(
                lead.store_url,
                proxies=proxies,
                timeout=REQUEST_TIMEOUT_P2,
                headers={
                    "Accept-Language": accept_lang,
                    "Referer": EBAY_HOME,
                },
            )
            if _is_bot_page_url(r.text, str(r.url)):
                metrics.bot_detected = True
                log_event("bot_captcha_detected", lead.store_id, stage="storefront", url=str(r.url))
                return "", "Bot page on storefront", metrics
            _merge_metrics(metrics, extract_store_metrics(r.text, str(r.url)))
            log_event("request_success", lead.store_id, stage="storefront", url=str(r.url))
        except Exception as e:
            log_event("request_failure", lead.store_id, stage="storefront", error=e)
            return "", f"Storefront error: {e}", metrics

        store_final_url = str(r.url)

        if newly_listed_url:
            await asyncio.sleep(random.uniform(1.5, 4.0))
            try:
                nr = await session.get(
                    newly_listed_url,
                    proxies=proxies,
                    timeout=REQUEST_TIMEOUT_P2,
                    headers={
                        "Accept-Language": accept_lang,
                        "Referer": store_final_url,
                    },
                )
                if _is_bot_page_url(nr.text, str(nr.url)):
                    metrics.bot_detected = True
                    log_event("bot_captcha_detected", lead.store_id, stage="newly_listed", url=str(nr.url))
                else:
                    metrics.generated_url_ok = True
                    _merge_metrics(metrics, extract_store_metrics(nr.text, str(nr.url)))
                    log_event("request_success", lead.store_id, stage="newly_listed", url=str(nr.url))
            except Exception as e:
                log_event("request_failure", lead.store_id, stage="newly_listed", error=e)

        await asyncio.sleep(random.uniform(INTRA_MIN, INTRA_MAX))

        sep       = "&" if "?" in lead.store_url else "?"
        about_url = f"{lead.store_url}{sep}_tab=about"
        try:
            r = await session.get(
                about_url,
                proxies=proxies,
                timeout=REQUEST_TIMEOUT_P2,
                headers={
                    "Accept-Language": accept_lang,
                    "Referer": store_final_url,
                },
            )
            if _is_bot_page_url(r.text, str(r.url)):
                metrics.bot_detected = True
                log_event("bot_captcha_detected", lead.store_id, stage="about", url=str(r.url))
                return "", "Bot page on about tab", metrics
            _merge_metrics(metrics, extract_store_metrics(r.text, str(r.url)))
            log_event("request_success", lead.store_id, stage="about", url=str(r.url))
        except Exception as e:
            log_event("request_failure", lead.store_id, stage="about", error=e)
            return "", f"About tab error: {e}", metrics

        log_event("extracted_followers", lead.store_id, followers=metrics.followers)
        log_event("extracted_feedback", lead.store_id, feedback_percent=metrics.feedback_percent)
        log_event("extracted_sold_count", lead.store_id, sold_count=metrics.sold_count)
        log_event("extracted_listing_activity", lead.store_id, activity=metrics.recent_activity, active_listings=metrics.active_listing_count, multi_page=metrics.has_more_than_one_page)
        return r.text, "ok", metrics

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — SCRAPE TASK
# ═══════════════════════════════════════════════════════════════════

async def scrape_store_p2(
    lead: LeadRecord,
    worker_lbl: str,
    pool: ProxyPool,
    stats: dict,
    results_lock: asyncio.Lock,
    print_lock: asyncio.Lock,
) -> None:
    last_proxy: Optional[str] = None

    for attempt in range(1, MAX_RETRIES_P2 + 1):
        proxy = await pool.get(exclude=last_proxy)
        async with print_lock:
            _safe_print(
                f"[{worker_lbl}] [{lead.store_id}] "
                f"Attempt {attempt}/{MAX_RETRIES_P2} via {proxy or 'direct'}"
            )

        if _p2_visit_sem is not None:
            async with _p2_visit_sem:
                about_html, result, metrics = await visit_store(lead, proxy, worker_lbl)
        else:
            about_html, result, metrics = await visit_store(lead, proxy, worker_lbl)
        last_proxy = proxy

        if result == "ok":
            await pool.success(proxy)
            found = parse_business_details(about_html, lead)
            async with results_lock:
                if found:
                    lead.status = "Business Seller"
                    stats["business_sellers"] += 1
                else:
                    lead.status = "Private Seller / No details"
                    stats["private_sellers"] += 1

                lead.followers = metrics.followers
                lead.feedback_percent = round(metrics.feedback_percent, 2)
                lead.sold_count = metrics.sold_count
                lead.active_listing_count = metrics.active_listing_count
                lead.recent_activity = metrics.recent_activity
                lead.newly_listed_url = metrics.newly_listed_url
                lead.priority_percent, reasons = calculate_priority_score(lead, metrics)
                lead.priority_reasons = "; ".join(reasons)
                lead.classification = classify_lead(lead)
                stats.setdefault("useful", 0)
                stats.setdefault("not_useful", 0)
                stats[lead.classification] += 1
                log_event("final_priority_score", lead.store_id, priority=lead.priority_percent, reasons=lead.priority_reasons)
                log_event("classification_result", lead.store_id, classification=lead.classification, threshold=CLASSIFICATION_THRESHOLD)
            return

        await pool.failure(proxy)
        async with results_lock:
            stats["bot_pages"] += 1

        ps = pool.stats()
        async with print_lock:
            _safe_print(
                f"[{worker_lbl}] [{lead.store_id}] {result} | "
                f"pool {ps['avail']} avail / {ps['cool']} cool / {ps['retired']} retired"
            )

        await asyncio.sleep(random.uniform(P2_BOT_BACKOFF_MIN, P2_BOT_BACKOFF_MAX))

    lead.status = f"Failed after {MAX_RETRIES_P2} attempts"
    lead.priority_percent = 0
    lead.priority_reasons = "failed_after_retries"
    lead.classification = "not_useful"
    log_event("classification_result", lead.store_id, classification=lead.classification, reason="failed_after_retries")
    async with results_lock:
        stats["errors"] += 1

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — FILE I/O
# ═══════════════════════════════════════════════════════════════════

def clean_csv_exclude_private_sellers() -> None:
    if not os.path.exists(LEADS_CSV):
        return

    rows_to_keep = []
    with open(LEADS_CSV, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header:
            rows_to_keep.append(header)

        for row in reader:
            if row and len(row) > 4:
                status = row[4].strip()
                if "Private Seller" not in status and "No details" not in status:
                    rows_to_keep.append(row)

    with open(LEADS_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerows(rows_to_keep)


def load_processed_ids() -> set[str]:
    ids: set[str] = set()
    for path in (LEADS_CSV, USEFUL_LEADS_CSV, NOT_USEFUL_LEADS_CSV):
        if not os.path.exists(path):
            continue
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                if row:
                    ids.add(row[0].strip().lower())
    return ids


def _load_pending_stores(processed_ids: set[str]) -> list[LeadRecord]:
    stores: list[LeadRecord] = []
    if not os.path.exists(STORE_LINKS_CSV):
        return stores
    with open(STORE_LINKS_CSV, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if not row:
                continue
            store_id  = row[0].strip()
            store_url = row[1].strip()
            category  = row[2].strip() if len(row) > 2 else ""
            subcat    = row[3].strip() if len(row) > 3 else ""
            if store_id.lower() not in processed_ids:
                stores.append(LeadRecord(store_id, store_url, category, subcat))
    return stores


def _append_row(path: str, lead: LeadRecord) -> None:
    exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(LEADS_HEADERS)
        w.writerow(lead.to_row())


def append_to_csv(lead: LeadRecord) -> None:
    # Keep the legacy combined file, but also split into useful/not-useful files.
    _append_row(LEADS_CSV, lead)
    if classify_lead(lead) == "useful":
        _append_row(USEFUL_LEADS_CSV, lead)
    else:
        _append_row(NOT_USEFUL_LEADS_CSV, lead)


def save_excel() -> None:
    if not HAS_OPENPYXL or not os.path.exists(LEADS_CSV):
        return
    try:
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "eBay Leads"

        hf    = Font(name="Arial", bold=True, color="FFFFFF", size=11)
        hfill = PatternFill("solid", fgColor="1F4E79")
        ha    = Alignment(horizontal="center", vertical="center", wrap_text=True)
        df    = Font(name="Arial", size=10)
        fe    = PatternFill("solid", fgColor="F2F4F8")
        fo    = PatternFill("solid", fgColor="FFFFFF")
        da    = Alignment(vertical="center", wrap_text=False)
        tb    = Border(
            bottom=Side(style="thin", color="E0E0E0"),
            left=Side(style="thin",   color="E0E0E0"),
            right=Side(style="thin",  color="E0E0E0"),
        )

        for ci, (h, w) in enumerate(zip(LEADS_HEADERS, LEADS_COL_WIDTHS), 1):
            c = ws.cell(row=1, column=ci, value=h)
            c.font, c.fill, c.alignment = hf, hfill, ha
            ws.column_dimensions[get_column_letter(ci)].width = w
        ws.row_dimensions[1].height = 28

        with open(LEADS_CSV, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            next(reader, None)
            for ri, row_data in enumerate(reader, 2):
                fill = fe if ri % 2 == 0 else fo
                ws.row_dimensions[ri].height = 20
                for ci, val in enumerate(row_data, 1):
                    c = ws.cell(row=ri, column=ci, value=val)
                    c.font, c.fill, c.alignment, c.border = df, fill, da, tb

        ws.freeze_panes = "A2"
        if ws.max_row > 1:
            ws.auto_filter.ref = (
                f"A1:{get_column_letter(len(LEADS_HEADERS))}{ws.max_row}"
            )
        tmp = LEADS_XLSX + ".tmp"
        wb.save(tmp)
        os.replace(tmp, LEADS_XLSX)
    except Exception as e:
        print(f"[EXCEL] Save error: {e}")

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — WORKER
# ═══════════════════════════════════════════════════════════════════

async def worker_p2(
    queue: asyncio.Queue,
    worker_id: int,
    pool: ProxyPool,
    stats: dict,
    results_lock: asyncio.Lock,
    excel_lock: asyncio.Lock,
    print_lock: asyncio.Lock,
    streaming: bool = False,
    phase1_done: Optional[asyncio.Event] = None,
    processed_ids: Optional[set[str]] = None,
) -> None:
    label = f"P2-W{worker_id+1:02d}"
    await asyncio.sleep(worker_id * WORKER_STAGGER_P2)

    while True:
        if _shutdown_flag:
            break

        if streaming:
            try:
                lead: LeadRecord = await asyncio.wait_for(
                    queue.get(), timeout=P2_QUEUE_POLL_SEC
                )
            except asyncio.TimeoutError:
                if phase1_done and phase1_done.is_set() and queue.empty():
                    break
                continue
        else:
            try:
                lead = queue.get_nowait()
            except asyncio.QueueEmpty:
                break

        if processed_ids is not None and lead.store_id.lower() in processed_ids:
            queue.task_done()
            continue

        try:
            await scrape_store_p2(lead, label, pool, stats, results_lock, print_lock)

            if processed_ids is not None:
                processed_ids.add(lead.store_id.lower())

            async with results_lock:
                append_to_csv(lead)
                stats["processed"] += 1
                done    = stats["processed"]
                total   = stats["total"]
                elapsed = time.monotonic() - stats["start_time"]
                rate    = done / (elapsed / 60) if elapsed > 0 else 0.0
            ps = pool.stats()

            progress = f"{done}/{total}" if not streaming else f"{done} live"
            async with print_lock:
                _safe_print(
                    f"[{label}] [{lead.store_id}] {lead.status} "
                    f"({progress} | {rate:.1f}/min | "
                    f"biz={stats['business_sellers']} "
                    f"priv={stats['private_sellers']} "
                    f"useful={stats.get('useful', 0)} "
                    f"not_useful={stats.get('not_useful', 0)} "
                    f"err={stats['errors']} bot={stats['bot_pages']} | "
                    f"pool {ps['avail']}/{ps['total']} avail)"
                )

            if done % SAVE_EVERY_P2 == 0:
                async with excel_lock:
                    save_excel()

            delay = random.uniform(DELAY_MIN, DELAY_MAX)
            await asyncio.sleep(delay)

        except Exception as e:
            async with print_lock:
                _safe_print(f"[{label}] Unexpected error on {lead.store_id}: {e}")
        finally:
            queue.task_done()

# ═══════════════════════════════════════════════════════════════════
# SIGNAL HANDLER
# ═══════════════════════════════════════════════════════════════════

def _install_signals(loop: asyncio.AbstractEventLoop, parallel: bool = False) -> None:
    def _handle(sig, frame):
        global _shutdown_flag
        sig_name = signal.Signals(sig).name if hasattr(signal, "Signals") else str(sig)
        _safe_print(f"\n{sig_name} — saving and shutting down...")
        _shutdown_flag = True
        try:
            _flush_store_links()
        except Exception as e:
            _safe_print(f"Export error: {e}")
        if _phase1_done is not None and not _phase1_done.is_set():
            _phase1_done.set()
        if not parallel:
            loop.call_soon_threadsafe(loop.stop)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handle)
        except Exception:
            pass

# ═══════════════════════════════════════════════════════════════════
# PHASE 1 — RUN
# ═══════════════════════════════════════════════════════════════════

async def run_phase1(install_signals: bool = True, parallel: bool = False) -> None:
    global _links_lock, _seen_lock, _stats_lock, _subcat_lock
    global _discovery_done, _shutdown_flag, _start_time
    global _req_semaphore, _req_lock

    _links_lock     = asyncio.Lock()
    _seen_lock      = asyncio.Lock()
    _stats_lock     = asyncio.Lock()
    _subcat_lock    = asyncio.Lock()
    _req_lock       = asyncio.Lock()
    _req_semaphore  = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
    if _discovery_done is None:
        _discovery_done = asyncio.Event()
    _start_time     = time.monotonic()

    print("=" * 65)
    print(f" PHASE 1: eBay Store Link Collector")
    print(f" {NUM_WORKERS_P1} workers | proxies={len(_PROXIES)}")
    print(f" pages/subcat={'unlimited' if MAX_PAGES_PER_SUB == 0 else MAX_PAGES_PER_SUB}")
    print(f" request_delay={REQUEST_DELAY_MIN}-{REQUEST_DELAY_MAX}s | timeout={REQUEST_TIMEOUT_P1}s | retries={MAX_RETRIES_P1}")
    print(f" save_every={SAVE_EVERY_P1}")
    print("=" * 65)

    loop = asyncio.get_running_loop()
    if install_signals:
        _install_signals(loop, parallel=parallel)

    tasks = [asyncio.create_task(_worker_p1(i)) for i in range(NUM_WORKERS_P1)]
    print(f"{NUM_WORKERS_P1} workers launched\n")

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        pass
    finally:
        for t in tasks:
            t.cancel()
        _flush_store_links()
        if _phase1_done is not None:
            _phase1_done.set()
        if not parallel:
            _shutdown_flag = True
        elapsed = time.monotonic() - _start_time
        mins    = max(elapsed / 60, 0.001)
        print(
            f"\nPhase 1 Done | products_visited={_total_products} | "
            f"stores_saved={_total_stores} | "
            f"time={mins:.1f} min | rate={_total_stores/mins:.1f} stores/min"
        )

# ═══════════════════════════════════════════════════════════════════
# PHASE 2 — RUN
# ═══════════════════════════════════════════════════════════════════

async def run_phase2(streaming: bool = False) -> None:
    global _p2_visit_sem

    print(f"\n{'='*65}")
    print(f" PHASE 2: eBay Store Lead Extraction")
    print(f" {NUM_WORKERS_P2} workers | timeout={REQUEST_TIMEOUT_P2}s | retries={MAX_RETRIES_P2}")
    print(f" Inter-store delay: {DELAY_MIN}-{DELAY_MAX}s")
    if streaming:
        print(f" Mode: live (processing stores as Phase 1 discovers them)")
        print(f" Concurrency cap: {P2_MAX_CONCURRENT} simultaneous visits")
    print(f"{'='*65}\n")

    if streaming and P2_WAIT_DISCOVERY and _discovery_done is not None:
        print("Phase 2 waiting for Phase 1 category discovery to finish...")
        await _discovery_done.wait()
        print("Phase 1 discovery complete — starting lead extraction\n")

    if streaming:
        _p2_visit_sem = asyncio.Semaphore(P2_MAX_CONCURRENT)

    stats = {
        "total": 0, "processed": 0,
        "business_sellers": 0, "private_sellers": 0,
        "errors": 0, "bot_pages": 0,
        "start_time": time.monotonic(),
    }

    results_lock = asyncio.Lock()
    excel_lock   = asyncio.Lock()
    print_lock   = asyncio.Lock()

    pool = ProxyPool(_load_proxies(split_for_p2=streaming))

    clean_csv_exclude_private_sellers()
    processed_ids = load_processed_ids()
    print(f"Already processed: {len(processed_ids)} stores.")

    queue: asyncio.Queue = _store_queue if streaming and _store_queue is not None else asyncio.Queue()

    if streaming:
        backlog = _load_pending_stores(processed_ids)
        random.shuffle(backlog)
        for s in backlog:
            queue.put_nowait(s)
        stats["total"] = len(backlog)
        print(
            f"Backlog from CSV: {len(backlog)} | "
            f"waiting for new stores from Phase 1..."
        )
    else:
        if not os.path.exists(STORE_LINKS_CSV):
            print(f"Input file '{STORE_LINKS_CSV}' not found. Run Phase 1 first.")
            return

        stores: list[LeadRecord] = []
        with open(STORE_LINKS_CSV, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                if not row:
                    continue
                store_id  = row[0].strip()
                store_url = row[1].strip()
                category  = row[2].strip() if len(row) > 2 else ""
                subcat    = row[3].strip() if len(row) > 3 else ""
                if store_id.lower() not in processed_ids:
                    stores.append(LeadRecord(store_id, store_url, category, subcat))

        stats["total"] = len(stores)
        print(f"Stores to scrape: {len(stores)}")

        if not stores:
            print("Nothing to do.")
            save_excel()
            return

        random.shuffle(stores)
        for s in stores:
            queue.put_nowait(s)

    tasks = []
    try:
        tasks = [
            asyncio.create_task(
                worker_p2(
                    queue, i, pool, stats, results_lock, excel_lock, print_lock,
                    streaming=streaming,
                    phase1_done=_phase1_done,
                    processed_ids=processed_ids,
                )
            )
            for i in range(NUM_WORKERS_P2)
        ]
        if streaming:
            await asyncio.gather(*tasks, return_exceptions=True)
        else:
            await queue.join()
    except asyncio.CancelledError:
        print("Shutdown requested.")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        _p2_visit_sem = None

    print("\nFinalising outputs...")
    save_excel()

    elapsed = time.monotonic() - stats["start_time"]
    ps      = pool.stats()
    print(f"\n{'─'*55}")
    print(f"Phase 2 Finished in       : {elapsed/60:.1f} minutes")
    print(f"Processed         : {stats['processed']}")
    print(f"Business sellers  : {stats['business_sellers']}")
    print(f"Private / no data : {stats['private_sellers']}")
    print(f"Useful leads      : {stats.get('useful', 0)}")
    print(f"Not useful leads  : {stats.get('not_useful', 0)}")
    print(f"Threshold         : {CLASSIFICATION_THRESHOLD}%")
    print(f"Errors            : {stats['errors']}")
    print(f"Bot pages hit     : {stats['bot_pages']}")
    print(f"Proxies retired   : {ps['retired']} / {ps['total']}")
    print(f"{'─'*55}")

# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════

async def run_both_phases() -> None:
    global _store_queue, _phase1_done, _shutdown_flag, _phase1_stop, _discovery_done

    print("=" * 65)
    print(" eBay Store Lead Scraper — Combined Pipeline (parallel)")
    print(" Phase 1 discovers store links while Phase 2 extracts leads")
    print("=" * 65)

    _shutdown_flag   = False
    _phase1_stop     = False
    _discovery_done  = asyncio.Event()
    _store_queue     = asyncio.Queue()
    _phase1_done     = asyncio.Event()

    loop = asyncio.get_running_loop()
    _install_signals(loop, parallel=True)

    try:
        await asyncio.gather(
            run_phase1(install_signals=False, parallel=True),
            run_phase2(streaming=True),
            return_exceptions=True,
        )
    except asyncio.CancelledError:
        pass
    finally:
        _store_queue = None
        _phase1_done = None
        _discovery_done = None
        print("\nAll phases complete.")


async def main() -> None:
    phase = os.getenv("PHASE", "both").lower()

    if phase in ("1", "phase1"):
        await run_phase1()
    elif phase in ("2", "phase2"):
        await run_phase2()
    else:
        if os.getenv("SKIP_P1") == "1":
            print("\nPhase 1 skipped (SKIP_P1=1)")
            if os.getenv("SKIP_P2") != "1":
                await run_phase2()
            else:
                print("\nPhase 2 skipped (SKIP_P2=1)")
        elif os.getenv("SKIP_P2") == "1":
            print("\nPhase 2 skipped (SKIP_P2=1)")
            await run_phase1()
        else:
            await run_both_phases()


if __name__ == "__main__":
    missing = []
    try:
        import aiohttp
    except ImportError:
        missing.append("aiohttp")
    try:
        import bs4
    except ImportError:
        missing.append("beautifulsoup4")
    if missing:
        print(f"Missing: pip install {' '.join(missing)}")
        sys.exit(1)
    asyncio.run(main())
