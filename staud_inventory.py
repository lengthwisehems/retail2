#!/usr/bin/env python3
"""STAUD denim inventory scraper.

Run from Windows Command Prompt with one command (paste the file path):

    python "C:\\path\\to\\staud_inventory.py" --dry-run    -> does everything, prints a
                                                              preview, writes NO CSV
    python "C:\\path\\to\\staud_inventory.py"              -> normal run, writes the CSV

Run the dry run first. Every log line starts with a US Central timestamp; the
product-page step shows progress and an ETA.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import requests
from bs4 import BeautifulSoup

try:  # Windows Python has no time-zone database unless the tzdata package is installed
    from zoneinfo import ZoneInfo
    CENTRAL_TZ: Any = ZoneInfo("America/Chicago")
except Exception:  # noqa: BLE001
    CENTRAL_TZ = None

BRAND = "STAUD"
BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = BASE_DIR / "Output"
LOG_PATH = BASE_DIR / f"{BRAND}_run.log"

# Product pages and collection .json. www.staud.clothing and
# staud-clothing.myshopify.com both redirect here, so all three addresses share
# one rate limiter: trying another address after a 429 only adds blocked
# requests (same finding as Good American and AYR). One address only.
SITE_HOST = "https://staud.clothing"

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
# Which headers to send. False = simple headers (default, as in AYR: a full fake
# set of Chrome headers drew a hard 403 there where simple ones drew a softer
# 429). True = the full Chrome set Good American sends.
USE_FULL_BROWSER_HEADERS = False
SIMPLE_HEADERS = {"User-Agent": USER_AGENT, "Accept": "application/json,text/html,*/*"}
BROWSER_HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "sec-ch-ua": '"Chromium";v="120", "Not(A:Brand";v="24", "Google Chrome";v="120"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}
HEADERS = BROWSER_HEADERS if USE_FULL_BROWSER_HEADERS else SIMPLE_HEADERS

# Site pacing - the Good American / AYR method. A 429 from staud.clothing is
# Cloudflare, and waiting does not clear it. So every site request waits its
# turn at a shared pace; a block slows the pace, clean responses speed it back
# up; a wait is capped; a page gets at most 2 tries in the main pass and one
# more at the end of the run.
PDP_MIN_INTERVAL = 0.5      # floor: seconds between any two site requests
PDP_MAX_INTERVAL = 6.0      # ceiling once blocks have forced the pace down
PDP_INTERVAL_STEP = 0.75    # added to the interval after each block
PDP_INTERVAL_DECAY = 0.9    # multiplier applied after each clean response
PDP_BLOCK_MAX_WAIT = 15.0   # cap: a challenge outlasts any wait worth making
PDP_BLOCK_SLEEP = 5.0       # wait when the server gives no Retry-After
PDP_GETS_PER_TRY = 2        # HTTP GETs per try
PDP_TRIES_PER_PAGE = 2      # tries per page across the whole run
BLOCK_STATUSES = {403, 429}
TRANSIENT_STATUSES = {500, 502, 503, 504}

# Real-browser fallback (same as AYR). When the site blocks plain requests from
# this computer, a real Chrome reads the pages instead. It starts hidden; if that
# is blocked too it reopens in a VISIBLE Chrome window - if a "verify you are
# human" box shows there, click it (the run waits up to 60s).
BROWSER_FALLBACK_ENABLED = True
BLOCKS_BEFORE_BROWSER = 2       # blocked pages in a row before switching to the browser
BROWSER_HEADLESS = True
BROWSER_RETRY_VISIBLE = True
BROWSER_CHALLENGE_WAIT_MS = 20000
BROWSER_VISIBLE_WAIT_MS = 60000
BROWSER_RENDER_TIMEOUT_MS = 45000
# Only needed when Chrome / Playwright's Chromium can't be found (left blank normally).
BROWSER_EXECUTABLE_PATH = os.environ.get("STAUD_BROWSER_EXECUTABLE", "")
# Backup: every product page read successfully is saved here. If a page can't be
# read today, the last saved copy is used for Description / Rise / Inseam.
# Quantities come from GraphQL, never from these pages.
PDP_SAVE_DIR = OUTPUT_DIR / "STAUD_saved_product_pages"

COLLECTION_HANDLES = ["staud-jeans", "sale","denim"]
GRAPHQL_ENDPOINT = "https://staud-clothing.myshopify.com/api/unstable/graphql.json"
GRAPHQL_TOKEN_ENV_VARS = [
    "X_SHOPIFY_STOREFRONT_ACCESS_TOKEN",
    "SHOPIFY_STOREFRONT_ACCESS_TOKEN",
    "STAUD_STOREFRONT_TOKEN",
    "x-shopify-storefront-access-token",
]
# Tried in order; the first one Shopify accepts is used for the whole run.
# 1fd95522... sees the most denim (15 more jeans than 17902caa...), so it goes first.
# ff6b0274... stopped working (401) on 2026-11-19 and was removed.
HARDCODED_TOKENS = [
    "1fd9552249820c33f49d877c0d68e87c",
    "17902caa8051c3291a095a5d505d7811",
]

# Store inventory (Quantity Available (Instore / Online Inventory), Daily Purchase).
# Only 17902caa... may read stock by location (Shopify's storeAvailability);
# 1fd95522... gets "Access denied". 17902caa... cannot see every jean (15 of
# 55 on 2026-12-05); those sizes get blank store columns.
STORE_TOKEN_ENV_VAR = "STAUD_STORE_INVENTORY_TOKEN"
STORE_TOKEN = "17902caa8051c3291a095a5d505d7811"
# The Fontana warehouse (9988 Redwood Avenue) = online inventory. Matched by
# location id, so a renamed location still counts; every other location is a store.
ONLINE_LOCATION_ID = "11254091"
STORE_BATCH_SIZE = 50

GRAPHQL_STORE_QUERY = """
query StoreAvailability($ids: [ID!]!) {
  nodes(ids: $ids) {
    ... on ProductVariant {
      id
      quantityAvailable
      storeAvailability(first: 50) {
        nodes { quantityAvailable location { id name } }
      }
    }
  }
}
"""

FILTER_HANDLE_SUBSTRINGS = [
    "dress", "sweater", "jacket", "shoe", "heel", "sandal", "ankle-boot",
    "over-the-knee-boot", "platform", "pump", "wedge", "sling-back", "pullover",
    "romper", "bag", "blazer", "bodysuit", "capri", "carryall", "carry-all", "coat",
    "combat-boot", "skirt", "accessories", "rompers", "shorts", "ballet-flat", "hat",
    "scarf", "scrunchie", "tank", "tee", "thong", "unitard", "culotte","short","vest","shirt",
    "Bermuda", "Bermudas", "Blazer", "Blazers", "Blouse", "Blouses", "Bodysuit", "Bodysuits",
    "Button-Up", "Capri", "Cardigan", "Cardigans", "Coat", "Coats", "Corset", "Corsets", "Crop-Top", 
    "Crop-Tops", "croptop", "Denim-Short", "Denimshort", "Donation", "Dress", "Dresses",
    "Handbag", "Heel", "Heels", "Hoodie", "Hoodies", "Jacket", "Jackets", "Jogger-Short", "Joggershort", "Jort", 
    "Jumpsuit", "Jumpsuits", "Neck", "Onepiece", "One-Piece", "One-Pieces", "Outerwear", "Pant-Suit", "Pantsuits", 
    "Purse", "Romper", "Rompers", "Sandel", "Sandle", "Shacket", "Shipping", "Shipping-Protection", "Shirt", "Shirts", 
    "Shoe", "Shoes", "Short", "Shorts", "Skirt", "Skirts", "Sleeve", "Sleeves", "Suit", "Suits", "Sweater", "Sweaters", "Sweatpant", 
    "Sweatpants", "Sweatshirt", "Sweatshirts", "Swim", "TShirt", "T-Shirts", "Tank", "Tank-Tops", "Tee", "Tees", "Tops", "Tote",
]
FILTER_TITLE_WORDS = {"short", "skirt", "capri", "romper", "jacket", "culotte","shirt","vest"}
ALLOWED_PRODUCT_TYPE = "denim"
FILTER_PRODUCT_TYPE_WORDS = {
    "Accessories", "Accessory", "Bermuda", "Bermudas", "Blazer", "Blazers", "Blouse", "Blouses", "Bodysuit", "Bodysuits", 
    "Button Up", "Button-Up", "Capri", "Cardigan", "Cardigans", "Clothing Top", "Clothing Tops", "Coat", "Coats", "Coats & Jackets", 
    "Core Handbags", "Corset", "Corsets", "Crop Top", "Crop Tops", "Denim Short", "Denim Shorts", "Donation", "Dress", "Dresses", 
    "Fashion Core Handbag", "Fashion Core Handbags", "Fashion Handbag", "Fashion Handbags", "Gift Wrap", "Goodies Accessories", 
    "Goodies Accessory", "Handbag", "Heel", "Heels", "Hoodie", "Hoodies", "Jacket", "Jackets", "Jogger Short", "Jogger Shorts", "Jort", 
    "Jumpsuit", "Jumpsuits", "Neck", "One Piece", "One Pieces", "One-Piece", "One-Pieces", "Outerwear", "Pant Suit", "Pant Suits", 
    "Purse", "Romper", "Rompers", "Sandel", "Sandle", "Shacket", "Shipping", "Shipping Protection", "Shirt", "Shirts", "Shirts & Tops", 
    "Shoe", "Shoes", "Short", "Shorts", "Skirt", "Skirts", "Sleeve", "Sleeves", "Suit", "Suits", "Sweat", "Sweater", "Sweaters", "Sweatpant", 
    "Sweatpants", "Sweats", "Sweatshirt", "Sweatshirts", "Swim", "T Shirt", "T Shirts", "Tank", "Tank Tops", "Tee", "Tees", "Top", "Tops", "Tote"
}

CSV_HEADERS = [
    "Style Id", "Handle", "Published At", "Created At", "Updated At", "Product", "Product Title Alt", "Style Name",
    "Product Type", "Tags", "Vendor", "Description", "Variant Title", "Color", "Size", "Rise", "Inseam", "Price",
    "Compare at Price", "Available for Sale", "Quantity Available", "Quantity Available (Instore Inventory)",
    "Quantity Available (Online Inventory)", "Quantity of style", "Daily Purchase", "SKU - Shopify",
    "SKU - Brand", "Barcode", "Image URL", "SKU URL", "Jean Style", "Inseam Style", "Inseam Label",
    "Inseam Label Multi", "Rise Label", "Color - Standardized", "Stretch",
]

GRAPHQL_COLLECTION_QUERY = """
query CollectionProducts($handle: String!, $cursor: String) {
  collection(handle: $handle) {
    products(first: 100, after: $cursor) {
      nodes {
        id
        handle
        title
        productType
        tags
        vendor
        description
        publishedAt
        createdAt
        updatedAt
        totalInventory
        options { name values }
        onlineStoreUrl
        featuredImage { url }
        colorGroups: metafield(namespace: "filter", key: "color_groups") { value }
        variants(first: 100) {
          nodes {
            id
            title
            sku
            barcode
            availableForSale
            quantityAvailable
            price { amount }
            compareAtPrice { amount }
            selectedOptions { name value }
          }
        }
      }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""

GRAPHQL_PRODUCT_QUERY = """
query ProductByHandle($handle: String!) {
  product(handle: $handle) {
    id
    handle
    title
    productType
    tags
    vendor
    description
    publishedAt
    createdAt
    updatedAt
    totalInventory
    options { name values }
    onlineStoreUrl
    featuredImage { url }
    colorGroups: metafield(namespace: "filter", key: "color_groups") { value }
    variants(first: 100) {
      nodes {
        id
        title
        sku
        barcode
        availableForSale
        quantityAvailable
        price { amount }
        compareAtPrice { amount }
        selectedOptions { name value }
      }
    }
  }
}
"""

SESSION = requests.Session()
SESSION.headers.update(HEADERS)


def central_now(ts: Optional[float] = None) -> datetime:
    """US Central time. Uses the time-zone database when Python has one;
    otherwise applies the US daylight-saving rule itself (2nd Sunday of March
    to 1st Sunday of November, 2am), so Windows without tzdata still logs
    the right time."""
    utc = datetime.fromtimestamp(time.time() if ts is None else ts, tz=timezone.utc)
    if CENTRAL_TZ is not None:
        return utc.astimezone(CENTRAL_TZ)
    year = utc.year
    march = datetime(year, 3, 8, 8, tzinfo=timezone.utc)      # 2am CST = 08:00 UTC
    dst_start = march + timedelta(days=(6 - march.weekday()) % 7)
    nov = datetime(year, 11, 1, 7, tzinfo=timezone.utc)        # 2am CDT = 07:00 UTC
    dst_end = nov + timedelta(days=(6 - nov.weekday()) % 7)
    if dst_start <= utc < dst_end:
        return utc.astimezone(timezone(timedelta(hours=-5), "CDT"))
    return utc.astimezone(timezone(timedelta(hours=-6), "CST"))


class CentralFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):  # noqa: N802 (logging API name)
        return central_now(record.created).strftime("%Y-%m-%d %H:%M:%S %Z")


def configure_logging() -> None:
    # Windows Command Prompt is not UTF-8 by default; never crash on a curly quote.
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")
        except Exception:
            pass
    OUTPUT_DIR.mkdir(exist_ok=True)
    fmt = CentralFormatter("%(asctime)s [%(levelname)s] %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.handlers.clear()
    for handler in (logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler(sys.stdout)):
        handler.setFormatter(fmt)
        root.addHandler(handler)


def log_alert(message: str) -> None:
    """A problem the run worked around, so the CSV still looks normal.
    scrape_alert.py (fallbacks) emails every "[ALERT]" line of this run."""
    logging.warning("[ALERT] %s", message)


_WORKING_TOKEN: Optional[str] = None


def _token_candidates() -> List[str]:
    out: List[str] = []
    for key in GRAPHQL_TOKEN_ENV_VARS:
        value = (os.getenv(key) or "").strip()
        if value and value not in out:
            out.append(value)
    out.extend(t for t in HARDCODED_TOKENS if t not in out)
    return out


def graphql_token() -> str:
    """
    Return the first storefront token Shopify accepts (checked once, then
    cached). Env-var tokens are tried before the hardcoded list. An expired
    token returns 401, so we just move on to the next one.
    """
    global _WORKING_TOKEN
    if _WORKING_TOKEN:
        return _WORKING_TOKEN
    candidates = _token_candidates()
    for tok in candidates:
        try:
            resp = post_with_retry(
                GRAPHQL_ENDPOINT,
                headers={"X-Shopify-Storefront-Access-Token": tok, "Content-Type": "application/json"},
                payload={"query": "{ shop { name } }"},
            )
            if resp.status_code == 200 and ((resp.json().get("data") or {}).get("shop")):
                logging.info("Using storefront token %s...", tok[:8])
                _WORKING_TOKEN = tok
                return tok
            logging.warning("Storefront token %s... rejected (HTTP %s)", tok[:8], resp.status_code)
        except Exception as exc:  # noqa: BLE001
            logging.warning("Storefront token %s... check failed: %s", tok[:8], exc)
    raise RuntimeError(
        "No working Shopify storefront token. All of these were rejected: "
        + ", ".join(t[:8] + "..." for t in candidates)
        + ". Find a new one in the staud.clothing page source and add it to HARDCODED_TOKENS."
    )


def normalize_text(text: str) -> str:
    t = (text or "").lower().replace("-", " ")
    t = re.sub(r"[^a-z0-9\s]", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def contains_any(text: str, phrases: Sequence[str]) -> bool:
    n = normalize_text(text)
    return any(normalize_text(p) in n for p in phrases)


def parse_number_with_fraction(text: str) -> str:
    raw = (text or "").replace("½", " 1/2").replace("¼", " 1/4").replace("¾", " 3/4").replace('"', " ")
    total = 0.0
    for tok in re.split(r"\s+", raw.strip()):
        if not tok:
            continue
        if re.fullmatch(r"\d+/\d+", tok):
            total += float(Fraction(tok))
        else:
            try:
                total += float(tok)
            except Exception:
                pass
    if not total:
        return ""
    rounded = Decimal(str(total)).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
    if rounded == rounded.to_integral():
        return str(int(rounded))
    return format(rounded.normalize(), "f").rstrip("0").rstrip(".")


def normalize_measurement(value: str) -> str:
    parsed = parse_number_with_fraction(value)
    if not parsed:
        return ""
    try:
        numeric = float(parsed)
    except Exception:
        return parsed
    if numeric > 38:
        return f"{numeric / 2.54:.3f}".rstrip("0").rstrip(".")
    return parsed


def to_price(value: Any) -> str:
    if value in (None, ""):
        return ""
    try:
        num = float(str(value).replace(",", "").strip())
    except Exception:
        return ""
    if abs(num - int(num)) < 1e-9:
        return f"${int(num):,}"
    return f"${num:,.2f}"


def format_date(value: Optional[str]) -> str:
    if not value:
        return ""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            # GraphQL dates are UTC; the product .json gives local time with an
            # offset. Convert so both give the same date.
            dt = dt.astimezone(timezone.utc)
        return f"{dt.month}/{dt.day}/{dt.year}"
    except Exception:
        return ""


def format_datetime_central(value: Optional[str]) -> str:
    """ISO timestamp -> 'MM/DD/YYYY HH:MM:SS' (24-hour) in US Central time,
    the database's datetime format (same as Good American's Updated At).
    Central follows daylight saving (CST in winter, CDT in summer)."""
    if not value:
        return ""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return central_now(dt.timestamp()).strftime("%m/%d/%Y %H:%M:%S")


def strip_gid(value: str, prefix: str) -> str:
    if not value:
        return ""
    return value.replace(prefix, "") if value.startswith(prefix) else value.split("/")[-1]


def post_with_retry(url: str, *, headers: dict, payload: dict, max_retries: int = 3, timeout: int = 45) -> requests.Response:
    """GraphQL calls (Good American's request_with_retry): 429/5xx and
    connection errors retried after 1s, 2s, 4s."""
    resp: Optional[requests.Response] = None
    for attempt in range(max_retries):
        try:
            resp = SESSION.post(url, headers=headers, json=payload, timeout=timeout)
        except requests.RequestException as exc:
            if attempt + 1 >= max_retries:
                raise
            logging.warning("Retrying POST %s (%s)", url, exc)
            time.sleep(2 ** attempt)
            continue
        if resp.status_code in {429} | TRANSIENT_STATUSES and attempt + 1 < max_retries:
            logging.warning("Retrying POST %s (HTTP %s)", url, resp.status_code)
            time.sleep(2 ** attempt)
            continue
        break
    return resp


# ---- site fetching (Good American / AYR method) ---------------------------
_PACE: Dict[str, float] = {"interval": PDP_MIN_INTERVAL, "last": 0.0}
_PAGE_CACHE: Dict[str, Optional[str]] = {}
_PAGE_TRIES: Dict[Tuple[str, ...], int] = {}
_PAGES_BLOCKED: Set[str] = set()   # paths never read because of a block / error
_REQUEST_COUNTS: Dict[str, int] = {"http_gets": 0, "blocked": 0, "browser_reads": 0}
_STATE: Dict[str, Any] = {"use_browser": False, "consecutive_blocks": 0, "browser": None}

CHALLENGE_MARKERS = ("verifying your connection", "just a moment", "checking your browser", "cf-chl-")
BLOCK_TITLE_MARKERS = (
    "access denied", "attention required", "you have been blocked", "forbidden",
    "too many requests", "error 1020", "request blocked", "verify you are human",
)


def fmt_duration(seconds: float) -> str:
    seconds = int(round(seconds))
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m {seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m"


def page_title(html: str) -> str:
    match = re.search(r"<title[^>]*>(.*?)</title>", html or "", re.IGNORECASE | re.DOTALL)
    return re.sub(r"\s+", " ", match.group(1)).strip()[:120] if match else ""


def html_looks_blocked(html: str) -> bool:
    head = (html or "")[:5000].lower()
    title = page_title(html).lower()
    return any(m in head for m in CHALLENGE_MARKERS) or any(m in title for m in BLOCK_TITLE_MARKERS)


def _pace_request() -> None:
    """Hold every site request to the current shared interval."""
    wait = _PACE["last"] + _PACE["interval"] - time.monotonic()
    if wait > 0:
        time.sleep(wait)
    _PACE["last"] = time.monotonic()


def _is_bot_challenge(response: requests.Response) -> bool:
    return any(m in (response.text or "")[:5000].lower() for m in CHALLENGE_MARKERS)


def _get_with_backoff(url: str) -> Optional[requests.Response]:
    """Paced GET. A block (403/429) or server error slows the pace for every
    later request and gets ONE capped wait and retry - never a long sleep."""
    response = None
    for attempt in range(PDP_GETS_PER_TRY):
        _pace_request()
        _REQUEST_COUNTS["http_gets"] += 1
        try:
            response = SESSION.get(url, timeout=30)
        except requests.RequestException as exc:
            logging.warning("Request error for %s: %s", url, exc)
            response = None
        status = response.status_code if response is not None else None
        if status is not None and status not in BLOCK_STATUSES and status not in TRANSIENT_STATUSES:
            _PACE["interval"] = max(PDP_MIN_INTERVAL, _PACE["interval"] * PDP_INTERVAL_DECAY)
            return response
        if status in BLOCK_STATUSES:
            _REQUEST_COUNTS["blocked"] += 1
        _PACE["interval"] = min(PDP_MAX_INTERVAL, _PACE["interval"] + PDP_INTERVAL_STEP)
        if attempt + 1 >= PDP_GETS_PER_TRY:
            break
        retry_after = (response.headers.get("Retry-After", "") if response is not None else "").strip()
        wait = float(retry_after) if retry_after.replace(".", "", 1).isdigit() else PDP_BLOCK_SLEEP * (attempt + 1)
        wait = min(wait, PDP_BLOCK_MAX_WAIT)
        kind = ("Bot challenge" if response is not None and _is_bot_challenge(response) else
                "Blocked" if status in BLOCK_STATUSES else "Server error" if status else "Connection error")
        logging.warning("%s (HTTP %s) on %s; waiting %.0fs (pace now %.1fs)", kind, status, url, wait, _PACE["interval"])
        time.sleep(wait)
    return response


def switch_to_browser(reason: str) -> bool:
    """Stop sending plain requests (each blocked one can extend the block) and
    read the remaining pages through a real browser."""
    if _STATE["use_browser"]:
        return True
    if not BROWSER_FALLBACK_ENABLED:
        return False
    logging.warning("%s Switching to a real browser for the rest of the run (no more plain requests).", reason)
    _STATE["use_browser"] = True
    if _STATE["browser"] is None:
        _STATE["browser"] = BrowserSession()
    return True


def fetch_page(path: str, kind: str) -> Optional[str]:
    """A site path (product page "html" or collection "json"), fetched once and
    cached. A blocked or failed page is NOT cached, so a later pass can try
    again; a page that was really answered (200, 404...) is cached for the
    whole run. Plain requests first; after BLOCKS_BEFORE_BROWSER blocked pages
    in a row the run switches to the real browser."""
    if path in _PAGE_CACHE:
        return _PAGE_CACHE[path]
    url = f"{SITE_HOST}{path}"

    if _STATE["use_browser"]:
        browser = _STATE["browser"]
        tries_key = ("browser", path)
        if browser is None or browser.unavailable or _PAGE_TRIES.get(tries_key, 0) >= 1:
            # Not read (browser could not start, or already tried): it still
            # counts as unread, so its saved copy is used at the end.
            _PAGES_BLOCKED.add(path)
            return None
        _PAGE_TRIES[tries_key] = 1
        text, status = browser.fetch_text(url, f"{SITE_HOST}/")
        _REQUEST_COUNTS["browser_reads"] += 1
    else:
        if _PAGE_TRIES.get((path,), 0) >= PDP_TRIES_PER_PAGE:
            _PAGES_BLOCKED.add(path)
            return None
        _PAGE_TRIES[(path,)] = _PAGE_TRIES.get((path,), 0) + 1
        response = _get_with_backoff(url)
        status = response.status_code if response is not None else None
        text = response.text if response is not None else None

    blocked = status is None or status in BLOCK_STATUSES or status in TRANSIENT_STATUSES
    if status == 200 and kind == "html" and html_looks_blocked(text or ""):
        blocked = True
    if blocked:
        _PAGES_BLOCKED.add(path)
        logging.warning("Could not read %s (HTTP %s)%s", path, status,
                        "" if _STATE["use_browser"] else "; will try again later")
        if not _STATE["use_browser"]:
            _STATE["consecutive_blocks"] += 1
            if _STATE["consecutive_blocks"] >= BLOCKS_BEFORE_BROWSER:
                switch_to_browser(f"STAUD blocked {_STATE['consecutive_blocks']} pages in a row from this computer.")
        return None
    _STATE["consecutive_blocks"] = 0
    _PAGES_BLOCKED.discard(path)
    if status != 200:
        if status != 404:
            logging.warning("%s returned HTTP %s", path, status)
        text = None
    _PAGE_CACHE[path] = text
    return text


def product_path(handle: str) -> str:
    return f"/products/{handle}"


def save_product_page(handle: str, html: str) -> None:
    try:
        PDP_SAVE_DIR.mkdir(parents=True, exist_ok=True)
        (PDP_SAVE_DIR / f"{handle}.html").write_text(html, encoding="utf-8")
    except Exception as exc:  # noqa: BLE001
        logging.info("Could not save product page for %s: %s", handle, exc)


def load_saved_product_page(handle: str) -> Tuple[str, str]:
    """(html, saved date) of the last good copy of a product page, or ("", "")."""
    path = PDP_SAVE_DIR / f"{handle}.html"
    try:
        html = path.read_text(encoding="utf-8")
        saved = datetime.fromtimestamp(path.stat().st_mtime).strftime("%Y-%m-%d %H:%M")
        return html, saved
    except Exception:  # noqa: BLE001
        return "", ""


# ---- real browser (from AYR / retail_PDP_probe.py) -------------------------
def load_sync_playwright():
    try:
        from playwright.sync_api import sync_playwright
    except Exception as exc:  # noqa: BLE001
        logging.warning(
            "Playwright is not installed, so the browser fallback is unavailable (%s). "
            "Install it with: pip install playwright  then: playwright install chromium", exc)
        return None
    return sync_playwright


class BrowserSession:
    """One real browser shared by the whole run (same as AYR).

    A bot check passed once stays passed (its cookies carry over). Pages and
    .json are read with fetch() from inside an open STAUD page, so every
    request carries the browser's cookies. Starts hidden; if the hidden browser
    is blocked it reopens visibly so a person can click "verify you are human".
    """

    def __init__(self) -> None:
        self._playwright = None
        self._browser = None
        self.context = None
        self.visible = False
        self.force_visible = not BROWSER_HEADLESS
        self.unavailable = False
        self.anchor = None

    def _launch(self, visible: bool) -> bool:
        if self.context is not None and self.visible == visible:
            return True
        self._shutdown()
        sync_playwright = load_sync_playwright()
        if sync_playwright is None:
            self.unavailable = True
            return False
        self._playwright = sync_playwright().start()
        mode = "visible window" if visible else "headless"
        attempts = ([("custom", BROWSER_EXECUTABLE_PATH)] if BROWSER_EXECUTABLE_PATH else []) + [("chrome", None), (None, None)]
        for channel, exe in attempts:
            name = "Chrome at STAUD_BROWSER_EXECUTABLE" if exe else ("Google Chrome" if channel else "Playwright Chromium")
            kwargs: Dict[str, Any] = {"headless": not visible, "args": ["--disable-blink-features=AutomationControlled"]}
            if exe:
                kwargs["executable_path"] = exe
            elif channel:
                kwargs["channel"] = channel
            try:
                self._browser = self._playwright.chromium.launch(**kwargs)
            except Exception as exc:  # noqa: BLE001
                logging.info("Could not start %s (%s): %s", name, mode, str(exc).strip().splitlines()[0])
                continue
            logging.info("Browser started: %s (%s)", name, mode)
            break
        if self._browser is None:
            self._shutdown()
            self.unavailable = True
            return False
        major = (self._browser.version or "124").split(".")[0]
        user_agent = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36")
        extra_headers = {
            "sec-ch-ua": f'"Google Chrome";v="{major}", "Chromium";v="{major}", "Not_A Brand";v="24"',
            "sec-ch-ua-platform": '"Windows"',
        }
        self.context = self._browser.new_context(user_agent=user_agent, locale="en-US",
                                                 viewport={"width": 1366, "height": 900},
                                                 extra_http_headers=extra_headers)
        self.context.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
        self.visible = visible
        return True

    def _shutdown(self) -> None:
        for closer in (self._browser, self._playwright):
            if closer is None:
                continue
            try:
                closer.close() if closer is self._browser else closer.stop()
            except Exception:  # noqa: BLE001
                pass
        self._browser = None
        self._playwright = None
        self.context = None
        self.anchor = None

    def close(self) -> None:
        self._shutdown()

    def _wait_until_clear(self, page, nav_status: Dict[str, Optional[int]], label: str, wait_ms: int) -> bool:
        deadline = time.monotonic() + wait_ms / 1000
        announced = False
        while True:
            try:
                html = page.content()
            except Exception:  # noqa: BLE001
                html = ""
            status = nav_status.get("status")
            blocked = not html or html_looks_blocked(html) or (status is not None and status in BLOCK_STATUSES)
            if not blocked:
                if announced:
                    logging.info("Browser got past the block for %s", label)
                return True
            if time.monotonic() > deadline:
                logging.warning("Browser still blocked after %.0fs (HTTP %s, page title: '%s'): %s",
                                wait_ms / 1000, status, page_title(html), label)
                return False
            if not announced:
                logging.info("Browser is blocked for %s (HTTP %s, page title: '%s'); waiting up to %.0fs for it to clear",
                             label, status, page_title(html), wait_ms / 1000)
                announced = True
            page.wait_for_timeout(1000)

    def open_page(self, url: str):
        """Open url and wait out any block. Returns the page, or None if still blocked."""
        if self.unavailable:
            return None
        modes = [True] if self.force_visible else ([False, True] if BROWSER_RETRY_VISIBLE else [False])
        for visible in modes:
            if not self._launch(visible):
                if self.unavailable:
                    return None
                continue
            page = self.context.new_page()
            nav_status: Dict[str, Optional[int]] = {"status": None}

            def on_response(response, page=page, nav_status=nav_status) -> None:
                try:
                    if response.request.is_navigation_request() and response.frame == page.main_frame:
                        nav_status["status"] = response.status
                except Exception:  # noqa: BLE001
                    pass

            page.on("response", on_response)
            try:
                _pace_request()
                page.goto(url, wait_until="domcontentloaded", timeout=BROWSER_RENDER_TIMEOUT_MS)
                wait_ms = BROWSER_VISIBLE_WAIT_MS if visible else BROWSER_CHALLENGE_WAIT_MS
                if self._wait_until_clear(page, nav_status, url, wait_ms):
                    return page
            except Exception as exc:  # noqa: BLE001
                logging.warning("Browser could not load %s: %s", url, str(exc).strip().splitlines()[0])
            try:
                page.close()
            except Exception:  # noqa: BLE001
                pass
            if not visible and True in modes:
                logging.warning("The hidden browser was blocked; reopening in a visible Chrome window. "
                                "If a 'verify you are human' box appears there, click it.")
                self.force_visible = True
        return None

    def _fetch_in_page(self, url: str) -> Tuple[Optional[str], Optional[int]]:
        _pace_request()
        try:
            result = self.anchor.evaluate(
                """async (url) => {
                    const r = await fetch(url, {credentials: 'same-origin'});
                    return {status: r.status, text: await r.text()};
                }""", url)
            return result.get("text"), result.get("status")
        except Exception as exc:  # noqa: BLE001
            logging.warning("Browser fetch failed for %s: %s", url, str(exc).strip().splitlines()[0])
            return None, None

    def fetch_text(self, url: str, anchor_url: str) -> Tuple[Optional[str], Optional[int]]:
        """(text, HTTP status) of url read through the browser. On a block the
        STAUD page is reopened once (waiting out the check, visibly if needed)."""
        text, status = None, None
        for attempt in range(2):
            if self.anchor is None:
                self.anchor = self.open_page(anchor_url)
                if self.anchor is None:
                    return None, None
            text, status = self._fetch_in_page(url)
            blocked = status is None or status in BLOCK_STATUSES or status in TRANSIENT_STATUSES or \
                (status == 200 and ".json" not in url and html_looks_blocked(text or ""))
            if not blocked:
                _PACE["interval"] = max(PDP_MIN_INTERVAL, _PACE["interval"] * PDP_INTERVAL_DECAY)
                return text, status
            _PACE["interval"] = min(PDP_MAX_INTERVAL, _PACE["interval"] + PDP_INTERVAL_STEP)
            logging.warning("Browser read of %s was blocked (HTTP %s)%s", url, status,
                            "; reopening the STAUD page" if attempt == 0 else "")
            try:
                self.anchor.close()
            except Exception:  # noqa: BLE001
                pass
            self.anchor = None
        return text, status


def close_browser() -> None:
    if _STATE["browser"] is not None:
        _STATE["browser"].close()
        _STATE["browser"] = None


def fetch_all_product_pages(handles: List[str], use_browser: bool = False) -> Dict[str, str]:
    """Product page HTML for every handle (AYR's fetch_all_pages, pages only -
    STAUD quantities come from GraphQL, not the product .json).

    1. Plain requests, Good American pacing. After BLOCKS_BEFORE_BROWSER blocked
       pages in a row, the rest of the run uses a real browser.
    2. Anything still unread gets one more try (through the browser if the run
       has switched, otherwise plain requests once the pace has backed off; if
       that still fails, through the browser).
    3. A product page that still can't be read uses its last saved copy.
    The run never stops over a product page.
    """
    pages: Dict[str, str] = {}
    if use_browser:
        switch_to_browser("--browser was given.")

    def run_pass(todo: List[str], label: str) -> None:
        start = time.monotonic()
        for i, handle in enumerate(todo, start=1):
            if not pages.get(handle):
                html = fetch_page(product_path(handle), "html") or ""
                pages[handle] = html
                if html:
                    save_product_page(handle, html)
            elapsed = time.monotonic() - start
            eta = elapsed / i * (len(todo) - i)
            logging.info("%s %s/%s (%s) - elapsed %s, ETA %s", label, i, len(todo), handle,
                         fmt_duration(elapsed), fmt_duration(eta))

    def unread() -> List[str]:
        return [h for h in handles if product_path(h) in _PAGES_BLOCKED]

    try:
        run_pass(handles, "Product pages")
        for attempt in (1, 2):
            todo = unread()
            if not todo:
                break
            if attempt == 2 and not _STATE["use_browser"]:
                if not switch_to_browser("Some pages are still blocked after the second try."):
                    break
            logging.info("Retrying %s product page(s) the site blocked%s", len(todo),
                         " (real browser)" if _STATE["use_browser"] else "")
            run_pass(todo, "Retry product pages")
    finally:
        close_browser()

    logging.info("Site requests: %s plain (%s blocked), %s read through the browser; final pace %.1fs",
                 _REQUEST_COUNTS["http_gets"], _REQUEST_COUNTS["blocked"], _REQUEST_COUNTS["browser_reads"],
                 _PACE["interval"])

    for handle in unread():
        html, saved = load_saved_product_page(handle)
        if html:
            pages[handle] = html
            logging.warning("Product page for %s could not be read today; using the copy saved %s "
                            "(Description / Rise / Inseam only - quantities always come fresh from GraphQL)",
                            handle, saved)
        else:
            logging.warning("Product page for %s could not be read and there is no saved copy: its Description "
                            "falls back to GraphQL and its Rise / Inseam come from the description only", handle)
    return pages


def fetch_collection_handles_json(collection: str) -> List[str]:
    """Backup list of a collection's handles from /collections/<c>/products.json
    (catches anything GraphQL misses). Paced like every site request. The old
    /collections/<c>.json returns the collection, not its products, so this
    step used to find nothing. Blocked pages are skipped, never fatal."""
    out: List[str] = []
    page = 1
    while True:
        path = f"/collections/{collection}/products.json?limit=250&page={page}"
        text = fetch_page(path, "json")
        if not text:
            if path in _PAGES_BLOCKED:
                logging.warning("Skipping the rest of the %s backup list (blocked); GraphQL still has its products",
                                collection)
            break
        try:
            products = (json.loads(text) or {}).get("products") or []
        except ValueError:
            logging.warning("%s was not JSON", path)
            break
        if not products:
            break
        out.extend([str(p.get("handle") or "") for p in products if p.get("handle")])
        page += 1
    return out


def fetch_collection_products_graphql(collection: str) -> List[dict]:
    headers = {"X-Shopify-Storefront-Access-Token": graphql_token(), "Content-Type": "application/json"}
    cursor: Optional[str] = None
    out: List[dict] = []
    while True:
        resp = post_with_retry(
            GRAPHQL_ENDPOINT, headers=headers,
            payload={"query": GRAPHQL_COLLECTION_QUERY, "variables": {"handle": collection, "cursor": cursor}},
        )
        resp.raise_for_status()
        data = resp.json()
        if data.get("errors"):
            raise RuntimeError(data["errors"])
        node = (((data.get("data") or {}).get("collection") or {}).get("products") or {})
        batch = node.get("nodes") or []
        out.extend(batch)
        info = node.get("pageInfo") or {}
        if not info.get("hasNextPage"):
            break
        cursor = info.get("endCursor")
        if not cursor:
            break
    return out


def fetch_product_by_handle(handle: str) -> Optional[dict]:
    headers = {"X-Shopify-Storefront-Access-Token": graphql_token(), "Content-Type": "application/json"}
    resp = post_with_retry(
        GRAPHQL_ENDPOINT, headers=headers,
        payload={"query": GRAPHQL_PRODUCT_QUERY, "variables": {"handle": handle}},
    )
    resp.raise_for_status()
    data = resp.json()
    return ((data.get("data") or {}).get("product") or None)


def option_value(variant: dict, keys: Sequence[str]) -> str:
    for opt in variant.get("selectedOptions") or []:
        name = normalize_text(str(opt.get("name") or ""))
        if name in {normalize_text(k) for k in keys}:
            return str(opt.get("value") or "")
    return ""


# Description tabs on the product page. The template number in the id
# changes when STAUD edits the theme (28509057908909, 28652983386285, ...), so
# match the stable start and end of the id rather than the whole id.
PDP_TABS_SELECTOR = "[id^='product__tabs-group--template--'][id$='__main']"
PDP_TABS_SKIP = ("shipping",)   # the "Shipping & returns" tab is not product text


def _block_texts(block: Any) -> List[str]:
    """One tab's text as a list of lines: each <li>/<p>/<br>-separated line."""
    lis = block.find_all("li")
    if lis:
        return [li.get_text(" ", strip=True) for li in lis if li.get_text(" ", strip=True)]
    for br in block.find_all("br"):
        br.replace_with("\n")
    paras = block.find_all("p")
    texts = [p.get_text(" ", strip=True) for p in paras] if paras else [block.get_text(" ", strip=True)]
    lines: List[str] = []
    for t in texts:
        lines.extend(x.strip() for x in t.split("\n") if x.strip())
    return lines


def pdp_description(soup: BeautifulSoup) -> str:
    """Full description from the product page's tab group: the Description
    tab plus the Fit & Fabric tab (and any other product tab), but not
    Shipping & returns. Lines are joined with ". " like the check file."""
    group = soup.select_one(PDP_TABS_SELECTOR)
    parts: List[str] = []
    if group is not None:
        names = [b.get_text(" ", strip=True).lower() for b in group.select(".product__tab--trigger")]
        contents = group.select(".product__tab-content")
        for i, block in enumerate(contents):
            name = names[i] if i < len(names) else ""
            if any(word in name for word in PDP_TABS_SKIP):
                continue
            parts.extend(_block_texts(block))
    else:
        # Older theme: details in collapsible blocks.
        for block in soup.select("[id^='Details-Content-content_block_'] > div"):
            parts.extend(_block_texts(block))
    text = ". ".join(parts)
    return re.sub(r"\s+", " ", text).strip()


def parse_pdp_details(handle: str, html: str) -> Dict[str, Any]:
    """Description + Kiwi size-chart Rise/Inseam from a product page already
    fetched by fetch_all_product_pages(). Empty html -> empty results."""
    if not html:
        return {"details_text": "", "rise_map": {}, "inseam_map": {}}
    soup = BeautifulSoup(html, "lxml")
    if not soup.find():
        soup = BeautifulSoup(html, "html.parser")
    txt = pdp_description(soup)
    kiwi_fields = extract_kiwi_fields(html)
    rise_map: Dict[str, str] = {}
    inseam_map: Dict[str, str] = {}
    if kiwi_fields:
        rise_map, inseam_map = fetch_kiwi_measurements(kiwi_fields, handle)
    return {"details_text": txt, "rise_map": rise_map, "inseam_map": inseam_map}


def extract_kiwi_fields(html: str) -> Optional[Dict[str, str]]:
    block = re.search(r"KiwiSizing\.data\s*=\s*\{(.*?)\};\s*</script>", html, flags=re.IGNORECASE | re.DOTALL)
    if not block:
        return None
    section = block.group(1)
    out: Dict[str, str] = {}
    for key in ("collections", "tags", "product", "vendor", "type", "title"):
        match = re.search(rf"{key}:\s*\"(.*?)\"", section, flags=re.IGNORECASE | re.DOTALL)
        if match:
            out[key] = match.group(1).replace("\\/", "/")
    if not out.get("product"):
        return None
    out["shop"] = "staud-clothing.myshopify.com"
    return out


def fetch_kiwi_measurements(kiwi_fields: Dict[str, str], handle: str) -> tuple[Dict[str, str], Dict[str, str]]:
    try:
        resp = None
        for attempt in range(3):
            resp = SESSION.get(
                "https://app.kiwisizing.com/kiwiSizing/api/getSizingChart",
                params={**kiwi_fields, "url": f"https://staud.clothing/products/{handle}"},
                timeout=45,
            )
            if resp.status_code in {429} | TRANSIENT_STATUSES and attempt < 2:
                time.sleep(2 ** attempt)
                continue
            break
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:  # noqa: BLE001
        logging.warning("Kiwi sizing request failed for %s: %s", handle, exc)
        return {}, {}

    first_word = normalize_text(handle).split()[0] if normalize_text(handle) else ""
    rise_by_size: Dict[str, str] = {}
    inseam_by_size: Dict[str, str] = {}
    for sizing in payload.get("sizings") or []:
        for table in (sizing.get("tables") or {}).values():
            rows = table.get("data") or []
            size_cols = find_size_row(rows, first_word)
            if not size_cols:
                continue
            rise_vals = find_measurement_row(rows, "RISE")
            inseam_vals = find_measurement_row(rows, "INSEAM")
            if rise_vals:
                for size, raw in zip(size_cols, rise_vals):
                    value = normalize_measurement(raw)
                    n_size = normalize_size_token(size)
                    if n_size and value and n_size not in rise_by_size:
                        rise_by_size[n_size] = value
            if inseam_vals:
                for size, raw in zip(size_cols, inseam_vals):
                    value = normalize_measurement(raw)
                    n_size = normalize_size_token(size)
                    if n_size and value and n_size not in inseam_by_size:
                        inseam_by_size[n_size] = value
    return rise_by_size, inseam_by_size


ALPHA_SIZE_RE = r"(?:X{0,3}S|M|X{0,3}L|[2-5]XL|[2-5]X|OS)"


def _is_chart_size(value: str, allow_alpha: bool) -> bool:
    v = value.strip().upper()
    if re.fullmatch(r"\d{1,2}", v):
        return True
    return allow_alpha and re.fullmatch(ALPHA_SIZE_RE, v) is not None


def find_size_row(rows: Sequence[Any], first_word: str) -> List[str]:
    """The size header row of a Kiwi size chart. A row whose first cell starts
    with the product's own name (e.g. "NOAH JEAN") may use letter sizes
    (XS-XL); that was missing, so the Noah jean never got a Rise. The
    fallback (a chart not named after the product) still needs number sizes,
    so the generic STAUD apparel guide (XXS-XL) is never mistaken for it."""
    for row in rows:
        values = [str((cell or {}).get("value") or "").strip() for cell in row]
        if not values:
            continue
        header = normalize_text(values[0])
        data = [v.strip() for v in values[1:] if str(v).strip()]
        if not data:
            continue
        named = bool(first_word) and header.split()[:1] == [first_word]
        sizes_like = sum(1 for v in data if _is_chart_size(v, allow_alpha=named))
        if not first_word or named:
            if sizes_like >= max(4, len(data) // 2):
                return data
    for row in rows:
        values = [str((cell or {}).get("value") or "").strip() for cell in row]
        data = [v.strip() for v in values[1:] if str(v).strip()]
        if data and sum(1 for v in data if _is_chart_size(v, allow_alpha=False)) >= max(4, len(data) // 2):
            return data
    return []


def find_measurement_row(rows: Sequence[Any], label: str) -> List[str]:
    for row in rows:
        values = [str((cell or {}).get("value") or "").strip() for cell in row]
        if not values:
            continue
        header = normalize_text(values[0])
        if header == normalize_text(label):
            return [v.strip() for v in values[1:]]
    return []


def normalize_size_token(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    if re.fullmatch(r"\d+\.0+", raw):
        return raw.split(".", 1)[0]
    return raw


def is_filtered(handle: str, title: str, product_type: str) -> bool:
    h = normalize_text(handle)
    if "wally" in h and "boot" in h:
        return True
    if any(normalize_text(x) in h for x in FILTER_HANDLE_SUBSTRINGS):
        return True
    t = normalize_text(title)
    if any(word in t.split() for word in FILTER_TITLE_WORDS):
        return True
    pt = normalize_text(product_type)
    if pt != ALLOWED_PRODUCT_TYPE:
        return True
    if any(bad in pt for bad in FILTER_PRODUCT_TYPE_WORDS):
        return True
    return False


# METHOD 3 keywords, tried in this order (Carrie's list). Each is a regex for
# the keyword itself; the number is looked for right after it, and if there
# is none, right before it ('33" inseam' -> 33).
INSEAM_KEYWORDS = [
    # "inseam " in the list is read as the whole word, so 'a 33" inseam.' (no
    # space after it) is still found.
    r"inseam:\s*", r"inseam options:\s*", r"\binseam\b", r"inleg length:\s*", r"\binleg length\b",
    r"inleg:\s*", r"\binleg\b",
]
_FRACTION_CHARS = {"\u00bc": " 1/4", "\u00bd": " 1/2", "\u00be": " 3/4", "\u215b": " 1/8", "\u215c": " 3/8",
                   "\u215d": " 5/8", "\u215e": " 7/8"}
# A measurement: 27 | 27.5 | 27 1/8 | 27-1/8 | 27½ | 1/2, then an optional unit.
_MEASURE = r"(\d+(?:\.\d+)?(?:[\s-]+\d+/\d+)?|\d+/\d+)\s*-?\s*(cm|centimet(?:er|re)s?|\"|in(?:ch(?:es)?)?\b|\u201d|'')?"


def _clean_measure_text(text: str) -> str:
    t = text or ""
    for ch, rep in _FRACTION_CHARS.items():
        t = t.replace(ch, rep)
    return t.replace("\u2033", '"').replace("\u201c", '"')


def exact_number(token: str) -> str:
    """"27 1/8" -> "27.125", "27" -> "27", "27.50" -> "27.5". Not rounded."""
    total = Fraction(0)
    for part in re.split(r"[\s-]+", (token or "").strip()):
        if not part:
            continue
        try:
            total += Fraction(part)
        except (ValueError, ZeroDivisionError):
            return ""
    if total <= 0:
        return ""
    value = Decimal(total.numerator) / Decimal(total.denominator)
    text = format(value.normalize(), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def cm_to_inches(cm: str) -> str:
    try:
        inches = (Decimal(exact_number(cm)) / Decimal("2.54")).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
    except Exception:  # noqa: BLE001
        return ""
    text = format(inches.normalize(), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _measurement_inches(match: "re.Match[str]", text: str) -> str:
    """Inches from a _MEASURE match. A centimetre value is converted unless
    an inch value follows it ("69cm / 27 1/8"" -> 27.125)."""
    number, unit = match.group(1), (match.group(2) or "").lower()
    if unit.startswith("c"):
        after = re.match(r"\s*/\s*" + _MEASURE, text[match.end():])
        if after and not (after.group(2) or "").lower().startswith("c"):
            return exact_number(after.group(1))
        return cm_to_inches(number)
    return exact_number(number)


def inseam_from_description(desc: str) -> str:
    """METHOD 3: the first keyword (in INSEAM_KEYWORDS order) that has a
    number right after it - or, failing that, right before it."""
    text = _clean_measure_text(desc)
    for kw in INSEAM_KEYWORDS:
        for m in re.finditer(kw, text, flags=re.IGNORECASE):
            after = re.match(r"[\s:\-]*" + _MEASURE, text[m.end():])
            if after:
                rel = re.match(r"[\s:\-]*", text[m.end():]).end()
                inner = re.compile(_MEASURE).match(text, m.end() + rel)
                value = _measurement_inches(inner, text) if inner else ""
                if value:
                    return value
            before = re.search(_MEASURE + r"\s*$", text[:m.start()])
            if before:
                value = _measurement_inches(before, text[:m.start()])
                if value:
                    return value
    return ""


def inseam_from_handle(handle: str) -> str:
    """A whole-number inseam written in the handle, e.g. gus-relaxed-jean-33-rose -> 33."""
    m = re.search(r"(?:^|-)(2[4-9]|3[0-7])(?:-|$)", handle or "")
    return m.group(1) if m else ""


def inseam_from_option(value: str) -> str:
    """The variant's own inseam option ("30", "30\"", "76cm")."""
    text = _clean_measure_text(value)
    m = re.search(_MEASURE, text)
    if not m:
        return ""
    inches = _measurement_inches(m, text)
    if inches and not (m.group(2) or "").lower().startswith("c"):
        try:
            if float(inches) > 38:           # a bare centimetre number
                return cm_to_inches(inches)
        except ValueError:
            pass
    return inches


def parse_rise(desc: str) -> str:
    m = re.search(r"rise\s*[:\-]?\s*(?:mid|low|high|ultra high|ultra low)?\s*[,\-(]?\s*([0-9]+(?:\.[0-9]+)?(?:\s+[0-9]+/[0-9]+|/[0-9]+|\s*[¼½¾])?)", desc, flags=re.IGNORECASE)
    return parse_number_with_fraction(m.group(1)) if m else ""


def determine_rise_label(title: str, handle: str, desc: str, tags: str) -> str:
    if contains_any(title, ["super low rise", "ultra low rise", "super low waist", "ultra low waist"]): return "Ultra Low"
    if contains_any(title, ["super high rise", "ultra high rise", "super high waist", "ultra high waist"]): return "Ultra High"
    if contains_any(title, ["mid rise"]): return "Mid"
    if contains_any(title, ["low rise"]): return "Low"
    if contains_any(title, ["high rise"]): return "High"
    if contains_any(handle, ["slr", "ulr", "slw", "ulw", "superlowrise", "ultralowrise"]): return "Ultra Low"
    if contains_any(handle, ["shr", "uhr", "shw", "uhw", "superhighrise", "ultrahighrise"]): return "Ultra High"
    if contains_any(handle, ["-mr-", "-mw-", "mid rise", "mid waist"]): return "Mid"
    if contains_any(handle, ["-lr-", "-lw-", "low rise", "low waist"]): return "Low"
    if contains_any(handle, ["-hr-", "-hw-", "high rise", "high waist"]): return "High"
    if contains_any(desc, ["rise: super low", "rise: ultra low", "super low rise", "ultra low rise"]): return "Ultra Low"
    if contains_any(desc, ["rise: super high", "rise: ultra high", "super high rise", "ultra high rise"]): return "Ultra High"
    if contains_any(desc, ["rise: mid", "mid rise"]): return "Mid"
    if contains_any(desc, ["rise: low", "low rise", "low on the hip", "low on the waist"]): return "Low"
    if contains_any(desc, ["rise: high", "high rise", "high waist", "elevated waistline"]): return "High"
    if contains_any(tags, ["filter_rise_mid"]): return "Mid"
    if contains_any(tags, ["filter_rise_low"]): return "Low"
    if contains_any(tags, ["filter_rise_high"]): return "High"
    t = normalize_text(tags)
    if "mid" in t and "low" not in t and "high" not in t: return "Mid"
    if "low" in t and "mid" not in t and "high" not in t: return "Low"
    if "high" in t and "mid" not in t and "low" not in t: return "High"
    return ""


BARREL_WORDS = ["barrel", "bowed", "bow leg", "stovepipe", "stove-pipe", "horseshoe"]


def jean_style_from_title(title: str, desc: str) -> str:
    """Jean Style ladder, Step 1 - the product title."""
    if contains_any(title, BARREL_WORDS): return "Barrel"
    if contains_any(title, ["tapered", "mom"]): return "Tapered"
    if contains_any(title, ["baggy"]): return "Baggy"
    if contains_any(title, ["flare"]): return "Flare"
    if contains_any(title, ["bootcut", "boot"]): return "Bootcut"
    if contains_any(title, ["skinny"]): return "Skinny"
    if contains_any(title, ["wide leg"]): return "Wide Leg"
    if contains_any(title, ["cigarette"]): return "Straight from Knee"
    if contains_any(title, ["straight"]) and contains_any(
            desc, ["classic straight-leg", "slim straight", "slim-straight", "classic straight fit", "cigarette"]):
        return "Straight from Knee"
    if contains_any(title, ["straight"]) and contains_any(desc, ["relaxed straight-leg", "loose", "relaxed straight"]):
        return "Straight from Thigh"
    return ""


def jean_style_from_description(desc: str) -> str:
    """Jean Style ladder, Step 2 - the description.

    Three lines of the 2026-12 spec were incomplete. Carrie (2026-12-04):
    "if it's matching the check file then it's fine", so they stay out:
      - 'Else if the description contains " straight-meets-barrel'  (no result given)
      - '"relaxed fit with a '90s-inspired" or ___'                 (second phrase missing)
      - '"straight" AND ___ -> Straight from Thigh'                  (second condition missing)
      - '"classic straight-leg", "classic straight fit", "straight" AND ___ -> Straight from
         Knee/Thigh': the two complete phrases are used; the "straight AND ___" part is not.
    """
    # Carrie 2026-12-04: Barrel comes before Taper, so the Leo jean
    # ("straight-meets-barrel ... tapers to a slim ankle") is Barrel. The
    # straight-meets-barrel -> Tapered rule is kept in its place after it.
    if contains_any(desc, BARREL_WORDS): return "Barrel"
    if contains_any(desc, [" straight-meets-barrel "]) and contains_any(desc, ["tapers to a slim ankle"]):
        return "Tapered"
    if contains_any(desc, ["skinny"]): return "Skinny"
    if contains_any(desc, ["flare"]): return "Flare"
    if contains_any(desc, ["bootcut"]): return "Bootcut"
    if contains_any(desc, ["taper", "tapering", "tapered"]): return "Tapered"
    if contains_any(desc, ["wide leg", "wide-leg", "palazzo"]): return "Wide Leg"
    if contains_any(desc, ["slim straight", "slim-straight", "cigarette"]): return "Straight from Knee"
    if contains_any(desc, ["relaxed fit with a \u201890s-inspired"]): return "Straight from Thigh"
    if contains_any(desc, ["classic straight-leg", "classic straight fit"]): return "Straight from Knee/Thigh"
    if contains_any(desc, ["baggy", "relaxed jean", "relaxed fit", "relax fit", "loose fit"]): return "Baggy"
    return ""


def jean_style_from_tags(tags: str) -> str:
    """Jean Style ladder, Step 4 - the tags."""
    if contains_any(tags, ["filter_style_barrel"] + BARREL_WORDS): return "Barrel"
    if contains_any(tags, ["filter_style_skinny", "filter_style_superskinny", "skinny"]): return "Skinny"
    if contains_any(tags, ["filter_style_flare", "flare"]): return "Flare"
    if contains_any(tags, ["filter_style_boot", "bootcut", "boot"]): return "Bootcut"
    if contains_any(tags, ["taper", "tapering", "tapered"]): return "Tapered"
    if contains_any(tags, ["filter_style_wide", "wide leg", "wide-leg", "wide", "palazzo"]): return "Wide Leg"
    if contains_any(tags, ["filter_style_cigarette", "cigarette"]) or (
            contains_any(tags, ["slim"]) and contains_any(tags, ["straight"])):
        return "Straight from Knee"
    if contains_any(tags, ["straight"]) and contains_any(tags, ["baggy", "relaxed", "loose"]):
        return "Straight from Thigh"
    if contains_any(tags, ["baggy", "loose", "relaxed"]): return "Baggy"
    return ""


# Leg openings STAUD does not publish (its size charts have no leg opening).
# Keyed by the first word of the product title. Source noted per entry.
KNOWN_LEG_OPENINGS: Dict[str, float] = {
    "TEDDY": 15.75,   # from another retailer's listing, given by Carrie 2026-12-04
}
STRAIGHT_STYLES = {"Straight from Knee", "Straight from Thigh", "Straight from Knee/Thigh"}


def jean_style_from_leg_opening(title: str, jean_style: str) -> str:
    """A straight jean with a leg opening from 15.5 to 17 inches (inclusive)
    is Straight from Knee/Thigh. Only straight styles are changed."""
    if jean_style not in STRAIGHT_STYLES:
        return ""
    words = normalize_text(title).split(" ")
    opening = KNOWN_LEG_OPENINGS.get(words[0].upper()) if words and words[0] else None
    if opening is not None and 15.5 <= opening <= 17:
        return "Straight from Knee/Thigh"
    return ""


def resolve_jean_styles(products: List[Dict[str, Any]]) -> None:
    """The 7-step Jean Style ladder over every product (one entry per
    product/colour page, keys: title, desc, tags, draft_style_name). Sets
    p["jean_style"] and p["jean_style_step"].

    Steps 1, 2 and 4 read the product itself; 3, 5 and 7 compare products:
      3  same first title word, all agreeing -> copy
      5  same Style Name (the name before the Jean Style slot is filled),
         all agreeing -> copy
      then a straight jean whose leg opening is 15.5-17" -> Straight from Knee/Thigh
      7  within one first title word, the minority Jean Style changes to the
         majority one (counted per product page; a tie changes nothing)."""
    def first_word(p: Dict[str, Any]) -> str:
        return normalize_text(p["title"]).split(" ")[0] if normalize_text(p["title"]) else ""

    for p in products:
        p["jean_style"], p["jean_style_step"] = "", ""
        js = jean_style_from_title(p["title"], p["desc"])
        if js:
            p["jean_style"], p["jean_style_step"] = js, "1 title"
            continue
        js = jean_style_from_description(p["desc"])
        if js:
            p["jean_style"], p["jean_style_step"] = js, "2 description"

    def copy_from_peers(key_fn, step: str) -> None:
        groups: Dict[str, Set[str]] = defaultdict(set)
        for p in products:
            if p["jean_style"] and key_fn(p):
                groups[key_fn(p)].add(p["jean_style"])
        for p in products:
            if not p["jean_style"] and key_fn(p) and len(groups.get(key_fn(p), set())) == 1:
                p["jean_style"], p["jean_style_step"] = next(iter(groups[key_fn(p)])), step

    copy_from_peers(first_word, "3 first word")
    for p in products:
        if not p["jean_style"]:
            js = jean_style_from_tags(p["tags"])
            if js:
                p["jean_style"], p["jean_style_step"] = js, "4 tags"
    copy_from_peers(lambda p: p.get("draft_style_name", ""), "5 style name")

    for p in products:   # leg opening, before the step 7 majority vote
        js = jean_style_from_leg_opening(p["title"], p["jean_style"])
        if js and js != p["jean_style"]:
            p["jean_style"], p["jean_style_step"] = js, "leg opening"

    by_word: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for p in products:
        if p["jean_style"]:
            by_word[first_word(p)].append(p)
    for word, group in by_word.items():
        counts = Counter(p["jean_style"] for p in group).most_common()
        if len(counts) < 2 or counts[0][1] == counts[1][1]:
            continue
        majority = counts[0][0]
        for p in group:
            if p["jean_style"] != majority:
                logging.info("Jean Style step 7: %s %s -> %s (majority of %s)", p["handle"], p["jean_style"],
                             majority, word.upper())
                p["jean_style"], p["jean_style_step"] = majority, "7 majority"


def determine_inseam_style(title: str, handle: str, desc: str, tags: str, jean_style: str, inseam: str) -> str:
    if jean_style in {"Skinny", "Tapered"} and contains_any(title, ["ankle"]): return "Full Length"
    if contains_any(title, ["ankle"]): return "Ankle"
    if contains_any(title, ["crop"]): return "Cropped"
    if jean_style in {"Skinny", "Tapered"} and contains_any(handle, ["ankle"]): return "Full Length"
    if contains_any(handle, ["ankle"]): return "Ankle"
    if contains_any(handle, ["crop"]): return "Cropped"
    if contains_any(handle, ["full length"]): return "Full Length"
    if jean_style in {"Skinny", "Tapered", "Straight from Knee"} and contains_any(desc, ["ankle-grazing", "ankle grazing length", "cropped at the ankle", "drape around the ankle", "hit at the ankle bone", "ankle length", "ankle jean", "tapers to a slim ankle"]): return "Full Length"
    if contains_any(desc, ["ankle-grazing", "ankle grazing length", "cropped at the ankle", "drape around the ankle", "hit at the ankle bone", "ankle length", "ankle jean"]): return "Ankle"
    if contains_any(desc, ["stack stylishly above the ankle", "stack at the ankle", "full length", "full-length", "full length at the ankles", "extended inseam", "stack at the hem", "pooling over"]): return "Full Length"
    if contains_any(desc, ["crop length", "crop-length", "cropped"]): return "Cropped"
    try:
        inseam_num = float(inseam) if inseam else None
    except Exception:
        inseam_num = None
    n = normalize_text(tags)
    if ("full" in n and "ankle" in n) or ("full" in n and "crop" in n and inseam_num and inseam_num >= 30): return "Full Length"
    if "ankle" in n and jean_style in {"Skinny", "Tapered", "Straight from Knee"}: return "Full Length"
    if "full" in n and "ankle" not in n and "crop" not in n: return "Full Length"
    if "ankle" in n and "full" not in n and "crop" not in n: return "Ankle"
    if "crop" in n and "full" not in n and "ankle" not in n: return "Cropped"
    return ""


NON_TAPER_STYLES = {"Straight from Knee/Thigh", "Bootcut", "Wide Leg", "Boyfriend", "Baggy", "Flare",
                    "Straight from Thigh"}
TAPER_STYLES = {"Taper", "Tapered", "Skinny", "Barrel", "Straight from Knee"}


def inseam_style_from_inseam(inseam: str, jean_style: str, petite: bool) -> str:
    """Inseam Style when every other rule left it blank (2026-12 spec).
    A Jean Style in neither list (or blank) gets no Inseam Style."""
    try:
        n = Decimal(inseam)
    except Exception:  # noqa: BLE001
        return ""
    if jean_style in NON_TAPER_STYLES:
        crop, full = (Decimal(25), Decimal(28)) if petite else (Decimal(27), Decimal(30))
        if n <= crop: return "Cropped"
        if n < full: return "Ankle"
        return "Full Length"
    if jean_style in TAPER_STYLES:
        low, high = (Decimal("25.5"), Decimal(27)) if petite else (Decimal(27), Decimal(29))
        if n < low: return "Cropped"
        if n <= high: return "Ankle"
        return "Full Length"
    return ""


# Jean Style groupings used by the Inseam Label rules. "Straight from
# Knee/Thigh" and "Boyfriend" are included per the rule table even though
# determine_jean_style() above doesn't currently produce them (it only
# emits "Straight from Knee" and "Straight from Thigh" separately, and
# never "Boyfriend") -- kept for forward-compatibility, effectively
# unreachable today. "Taper" (table spelling) and "Tapered" (this
# scraper's actual output) are both included defensively.
INSEAM_LABEL_WIDE_STYLES = {
    "Straight from Knee/Thigh", "Bootcut", "Barrel", "Wide Leg",
    "Boyfriend", "Baggy", "Flare", "Straight from Thigh",
}
INSEAM_LABEL_NARROW_STYLES = {"Taper", "Tapered", "Skinny", "Straight from Knee"}


def size_length_suffix(size: str) -> str:
    """
    The trailing LENGTH letter of a size, e.g. "30L" -> "L", "27P" -> "P",
    "33.5 T" -> "T". Returns "" when there is no length suffix.

    A digit is required immediately before the letter: STAUD also sells
    alpha-sized denim (XS/S/M/L/XL), where a trailing "L" is the size
    itself, not a length. Without that guard, size "L" and "XL" read as
    Long -- which mislabelled the alpha-sized NOAH JEAN styles, whose
    sizes all share one inseam.
    """
    m = re.fullmatch(r".*\d\s*([A-Za-z])", (size or "").strip())
    return m.group(1).upper() if m else ""


def determine_inseam_label_single(product_title: str, size: str, jean_style: str, inseam: str) -> str:
    """
    Inseam Label rule for styles with only ONE inseam option (no genuine
    Regular/Long split to detect). Per spec:
      1. Product title contains "Petite", or size ends in "P" -> Petite
      2. Wide-leg-family jean style + inseam >= 33 -> Long
      3. Narrow-family jean style + inseam >= 30 -> Long
      4. Otherwise -> Regular
    Size suffixes are read via size_length_suffix(), so an alpha size like
    "L"/"XL" is not mistaken for a length.
    """
    if contains_any(product_title, ["petite"]) or size_length_suffix(size) == "P":
        return "Petite"

    if contains_any(product_title, ["long"]) or size_length_suffix(size) == "L":
        return "Long"

    if contains_any(product_title, ["Tall"]) or size_length_suffix(size) == "T":
        return "Long"
    try:
        n = float(inseam) if inseam else None
    except (TypeError, ValueError):
        n = None
    if n is not None:
        if jean_style in INSEAM_LABEL_WIDE_STYLES and n >= 33:
            return "Long"
        if jean_style in INSEAM_LABEL_NARROW_STYLES and n >= 30:
            return "Long"
    return "Regular"


def determine_inseam_label_multi(inseam_style: str, jean_style: str, inseam: str) -> str:
    """
    Inseam Label rule for styles with MULTIPLE distinct inseam options
    (a genuine Regular/Long — or Petite/Regular/Long — split exists).
    Returns "" (never guesses) when:
      - inseam is missing/unparseable,
      - jean_style isn't in either defined group, or
      - the (inseam_style, jean_style-group) combination has no rule.
        Narrow styles (Taper/Skinny/Straight from Knee) intentionally have
        no "Ankle" row in the spec -- Carrie confirmed narrow styles should
        only ever resolve to Cropped or Full Length, so this case is
        expected to be unreachable in practice, not a gap to guess around.
    """
    try:
        n = float(inseam) if inseam else None
    except (TypeError, ValueError):
        n = None
    if n is None or not inseam_style:
        return ""

    if jean_style in INSEAM_LABEL_WIDE_STYLES:
        if inseam_style == "Cropped":
            if n <= 25: return "Petite"
            if n <= 27: return "Regular"
            return "Long"
        if inseam_style == "Ankle":
            if 25 < n < 28: return "Petite"
            if 28 <= n < 30: return "Regular"
            if n >= 30: return "Long"
            return ""
        if inseam_style == "Full Length":
            if 28 <= n < 30: return "Petite"
            if 30 <= n < 33: return "Regular"
            if n >= 33: return "Long"
            return ""
        return ""

    if jean_style in INSEAM_LABEL_NARROW_STYLES:
        if inseam_style == "Cropped":
            if n <= 26: return "Petite"
            if n <= 27: return "Regular"
            return "Long"
        if inseam_style == "Full Length":
            if 26 < n <= 27: return "Petite"
            if 27 < n <= 29: return "Regular"
            if n > 29: return "Long"
            return ""
        # Intentionally no "Ankle" rule for narrow styles -- see docstring.
        return ""

    return ""


def _check_sort_key(inseam: str) -> tuple:
    """
    Sort key ranking one style's Multi_inseam_check values smallest ->
    largest. Because every check in a style shares the same Style Id
    prefix, ranking the checks is ranking their inseams -- so we compare
    the inseam itself rather than the concatenated digits. Comparing the
    concatenation numerically would misrank a style mixing whole and
    fractional inseams (e.g. "...34" is 15 digits, "...33.5" is 16, so
    33.5 would sort above 34). Unparseable inseams sort last.
    """
    try:
        return (0, Decimal((inseam or "").strip()))
    except Exception:  # noqa: BLE001
        return (1, Decimal(0), (inseam or "").strip())


# =============================================================================
# Names: Product, Product Title Alt, Style Name, Variant Title
# Built from STAUD_NAMING.xlsx ('Keyword coding' tables, 'KEYWORD MAPPING'
# formulas) with the matching rules of RAMY_BROOK_NAME_GENERATION.md
# (whole-word, case-insensitive, sub-matches dropped, labels joined in
# workbook order).
# =============================================================================
NAME_SEP = " | "            # joins the segments of Product Title Alt / Variant Title
TITLE_COLOR_SEP = "|"       # STAUD titles: "Gus Relaxed Jean | Amethyst"

# Style Name rule. "workbook" = the naming workbook's STYLE NAME formula
# (name + jean-style adjective + Jean Style slot), which is what the check
# file shows ("GUS RELAXED STRAIGHT", "JAMES BOYFRIEND"). "first_words" =
# first word of Product + first word of Jean Style ("GUS STRAIGHT",
# "JAMES TAPERED"). Waiting on Carrie to confirm which one.
STYLE_NAME_RULE = "workbook"

# Product: the Inseam Label goes after the name, before the colour.
# The check file has no " | " in front of it ("GUS RELAXED JEAN LONG | AMETHYST").
PRODUCT_LABEL_SEP = " "

# Generated from STAUD_NAMING.xlsx 'Keyword coding' (keyword -> label), workbook order, trimmed.
KW_ADJ: List[Tuple[str, str]] = [
    ('Slim', 'Slim'), ('Standard', 'Standard'), ('Extreme', 'Extreme'), ('Relaxed', 'Relaxed'),
    ('Curve', 'Curve'), ('Kick', 'Kick'), ('Mini', 'Mini'), ('True', 'True'), ('Micro', 'Micro'),
    ('Oversized', 'Oversized'), ('Low Slung', 'Low Slung'), ('Wide', 'Wide'),
]
KW_JEAN_STYLE: List[Tuple[str, str]] = [
    ('Wide', 'Wide Leg'), ('Palazzo', 'Palazzo'), ('Bootcut', 'Bootcut'), ('Cigarette', 'Cigarette'),
    ('Straight Leg', 'Straight Leg'), ('Flares', 'Flare'), ('Barrel', 'Barrel'), ('Baggy', 'Baggy'),
    ('Boot Cut', 'Bootcut'), ('Skinny', 'Skinny'), ('Wide Leg', 'Wide Leg'), ('Boyfriend', 'Boyfriend'),
    ('Loose', 'Loose'), ('Parachute', 'Parachute'), ('Flare', 'Flare'), ('Straight', 'Straight'),
    ('Tapered', 'Tapered'), ('Taper', 'Tapered'),
]
KW_INSEAM_LABEL: List[Tuple[str, str]] = [
    ('Demi Petite', 'Petite'), ('Demi', 'Petite'), ('Petite', 'Petite'), ('Long', 'Long'),
    ('X27 S', 'Petite'), ('Petite X27 S', 'Petite'), ('Long Inseam', 'Long'), ('Regular', 'Regular'),
    ('Extended', 'Long'),
]
KW_RISE: List[Tuple[str, str]] = [
    ('Super High Waist', 'Ultra High Rise'), ('Super High-Waist', 'Ultra High Rise'),
    ('Ultra High Waist', 'Ultra High Rise'), ('Ultra High-Waist', 'Ultra High Rise'),
    ('Super High Rise', 'Ultra High Rise'), ('Super High-Rise', 'Ultra High Rise'),
    ('Super Low Waist', 'Ultra Low Rise'), ('Super Low-Waist', 'Ultra Low Rise'),
    ('Ultra High Rise', 'Ultra High Rise'), ('Ultra High-Rise', 'Ultra High Rise'),
    ('Ultra Low Waist', 'Ultra Low Rise'), ('Ultra Low-Waist', 'Ultra Low Rise'),
    ('Super Low Rise', 'Ultra Low Rise'), ('Super Low-Rise', 'Ultra Low Rise'),
    ('Ultra Low Rise', 'Ultra Low Rise'), ('Ultra Low-Rise', 'Ultra Low Rise'),
    ('Stacked Waist', 'High Rise'), ('High Waisted', 'High Rise'), ('High-Waisted', 'High Rise'),
    ('Low Waisted', 'Low Rise'), ('Low-Waisted', 'Low Rise'), ('Mid Waisted', 'Mid Rise'),
    ('V-High Rise', 'High Rise'), ('High Waist', 'High Rise'), ('High-Waist', 'High Rise'),
    ('Low Waised', 'Low Rise'), ('Super High', 'Ultra High Rise'), ('Super Low', 'Ultra Low Rise'),
    ('High Rise', 'High Rise'), ('Highrise', 'High Rise'), ('High-Rise', 'High Rise'),
    ('Low Waist', 'Low Rise'), ('Low-Waist', 'Low Rise'), ('Low Rise', 'Low Rise'), ('Low-Rise', 'Low Rise'),
    ('Mid Rise', 'Mid Rise'), ('Mid-Rise', 'Mid Rise'), ('High', 'High Rise'), ('Low', 'Low Rise'),
    ('Mid', 'Mid Rise'), ('Lo', 'Low Rise'),
]
KW_INSEAM_STYLE: List[Tuple[str, str]] = [
    ('Cropped', 'Cropped'), ('Ankle', 'Ankle'), ('Crop', 'Cropped'), ('Sneaker', 'Sneaker'), ('Full', 'Full'),
    ('Length', 'Length'),
]
KW_PRODUCT_LINE: List[Tuple[str, str]] = [
    ('Dolly Joleans', 'Dolly Joleans'), ('Dolly', 'Dolly'), ('Super Compression', 'Super Compression'),
    ('Light Compression', 'Light Compression'), ('Compression', 'Compression'),
    ('Always Fits', 'Always Fits'), ('Soft Tech', 'Soft Tech'), ('Softtech', 'Soft Tech'),
    ('Soft-Tech', 'Soft Tech'), ('Never Fades', 'Never Fade'), ('Never Fade', 'Never Fade'),
    ('Power Stretch', 'Power Stretch'), ('Soft Sculpt', 'Soft Sculpt'), ('Soft Stretch', 'Soft Stretch'),
    ('Better Than Leather', 'Better Than Leather'), ('Better Than Suede', 'Better Than Suede'),
    ('Always Fit', 'Always Fits'), ('Jeanius', 'Jeanius'), ('Weightless', 'Weightless'),
]
KW_PULL_ON: List[Tuple[str, str]] = [
    ('Pull On', 'Pull On'), ('Pullon', 'Pull On'), ('Pull-On', 'Pull On'),
]
KW_FABRIC: List[Tuple[str, str]] = [
    ('Lightweight', 'Light Weight'), ('Light Weight', 'Light Weight'), ('Heavyweight', 'Heavy Weight'),
    ('Heavy Weight', 'Heavy Weight'), ('Middleweight', 'Middle Weight'), ('Middle Weight', 'Middle Weight'),
    ('Stretch', 'Stretch'), ('Vapor', 'Vapor'), ('Vegan', 'Vegan'), ('Faux', 'Faux'), ('Coated', 'Coated'),
    ('Wax', 'Wax'), ('Selvedge', 'Selvage'), ('Selvage', 'Selvage'), ('Striped', 'Striped'),
    ('Checkered', 'Checkered'), ('Plaid', 'Plaid'), ('Flag', 'Flag'), ('Crushed', 'Crushed'),
    ('Krushed', 'Krushed'), ('Floral Print', 'Floral Print'), ('Leopard Print', 'Leopard Print'),
    ('Leopard', 'Leopard'), ('Snake Print', 'Snake Print'), ('Snake', 'Snake'), ('Printed', 'Printed'),
    ('Print', 'Print'), ('Flocked Denim', 'Flocked Denim'), ('Leather', 'Leather'),
    ('Velvet Denim', 'Velvet Denim'), ('Leatherette', 'Leatherette'), ('Canvas', 'Canvas'),
    ('Chiffon', 'Chiffon'), ('Corduroy', 'Corduroy'), ('Crochet', 'Crochet'), ('Flannel', 'Flannel'),
    ('Flocked', 'Flocked'), ('Lite Linen', 'Lite Linen'), ('Linen', 'Linen'), ('Linnen', 'Linen'),
    ('Mesh', 'Mesh'), ('Wool', 'Wool'), ('Ponte', 'Ponte'), ('Poplin', 'Poplin'), ('Velveteen', 'Velveteen'),
    ('Velvet', 'Velvet'), ('Scuba', 'Scuba'), ('Silk', 'Silk'), ('Stone', 'Stone'), ('Lurex', 'Lurex'),
    ('Suede', 'Suede'), ('Terry', 'Terry'), ('Twill', 'Twill'), ('Denim', 'Denim'), ('Rinse', 'Rinse'),
    ('Wash', 'Wash'),
]
KW_TYPE: List[Tuple[str, str]] = [
    ('Jeans', 'Jean'), ('Pants', 'Pants'), ('Pant', 'Pants'), ('Jean', 'Jean'),
]
KW_TYPE2: List[Tuple[str, str]] = [
    ('Leggings', 'Leggings'), ('Trousers', 'Trousers'), ('Sweatpants', 'Sweatpants'), ('Trouser', 'Trousers'),
]
KW_STYLING: List[Tuple[str, str]] = [
    ('With', 'With'), ('W/', 'W'), ('W /', 'W'), ('W', 'W'), ('Stirrup', 'Stirrup'),
    ('Diamond Cut', 'Diamond Cut'), ('W Deep V Yoke', 'W Deep V Yoke'), ('V Waist', 'V Waist'),
    ('Deep V', 'Deep V'), ('Cargo', 'Cargo'), ('Embellished', 'Embellished'), ('Embroidered', 'Embroidered'),
    ('Shine', 'Shine'), ('Shiny', 'Shiny'), ('Paneled', 'Paneled'), ('Panelled', 'Paneled'),
    ('Panneled', 'Paneled'), ('Color Block', 'Color Block'), ('Color Blocked', 'Color Blocked'),
    ('Colorblock', 'Color Block'), ('Colorblocked', 'Color Blocked'), ('Combo', 'Combo'),
    ('Contrast', 'Contrast'), ('Panel', 'Panel'), ('Smooth Matte', 'Smooth Matte'),
    ('Button Front', 'Button Front'), ('Slit Front', 'Slit Front'), ('Side Seam Snaps', 'Side Seam Snaps'),
    ('Twisted Outseam', 'Twisted Outseam'), ('Belted', 'Belted'), ('Drawstring', 'Drawstring'),
    ('Elastic Waist', 'Elastic Waist'), ('Pintucked', 'Pintucked'), ('Vent', 'Vent'), ('Pleated', 'Pleated'),
    ('Darted', 'Darted'), ('Stitched', 'Stitched'), ('Pleaty', 'Pleaty'), ('Seamed', 'Seamed'),
    ('Pressed', 'Pressed'), ('Seam', 'Seam'), ('Seams', 'Seams'), ('Inset', 'Inset'),
    ('Side Zip', 'Side Zip'), ('Zip', 'Zip'), ('Ripped', 'Ripped'), ('Trashed', 'Trashed'),
    ('Patchwork', 'Patchwork'), ('Splatter', 'Splatter'), ('Reworked', 'Reworked'),
    ('Distressed', 'Distressed'), ('Destroyed', 'Destroyed'), ('W Knee Slits', 'W Knee Slits'),
    ('W Knee Rips', 'W Knee Rips'), ('Exposed', 'Exposed'), ('Repair', 'Repair'), ('Cut-Out', 'Cut Out'),
    ('Patch', 'Patch'), ('Knee', 'Knee'), ('Slits', 'Slits'), ('Rip', 'Rip'), ('Rips', 'Rips'),
    ('Braided', 'Braided'), ('Embroidered Floral', 'Floral Embroidery'),
    ('Floral Embroidery', 'Floral Embroidery'), ('Floral', 'Floral'), ('Lace', 'Lace'), ('Beaded', 'Beaded'),
    ('Accent Hardware', 'Accent Hardware'), ('Hardware', 'Hardware'),
    ('W/ Stud Detailing', 'W/ Stud Detailing'), ('Studded', 'Studded'), ('Sequin', 'Sequin'),
    ('Stoned', 'Stoned'), ('Pearl', 'Pearl'), ('Crystal Stars', 'Crystal Stars'), ('Crystal', 'Crystal'),
    ('Krystal', 'Krystal'), ('Sparkle', 'Sparkle'), ('Diamond', 'Diamond'), ('Rhinestone', 'Rhinestone'),
    ('Star', 'Star'), ('Stars', 'Stars'), ('Fringe', 'Fringe'), ('Stripes', 'Stripes'), ('Stripe', 'Stripe'),
    ('Embroidery', 'Embroidery'), ('Embellishment', 'Embellishment'), ('Detail', 'Detail'),
    ('Trimmed', 'Trimmed'), ('Trim', 'Trim'), ('5-Pocket', '5 Pocket'), ('5 Pocket', '5 Pocket'),
    ('W Darted Back Pocket', 'W Darted Back Pocket'), ('W Darted Back Pkt', 'W Darted Back Pkt'),
    ('Split Pockets', 'Split Pockets'), ('Patch Pocket', 'Patch Pocket'), ('Welt Pocket', 'Welt Pocket'),
    ('Back Pocket', 'Back Pocket'), ('Flap', 'Flap'), ('Pocket', 'Pocket'),
    ('W Double Needle Trouser Hem', 'W Double Needle Trouser Hem'), ('Frayed Seams', 'Frayed Seams'),
    ('Frayed Seam', 'Frayed Seam'), ('W Cuffed Hem', 'W Cuffed Hem'), ('Trouser Hem', 'Trouser Hem'),
    ('Chewed', 'Chewed'), ('Cutoff', 'Cutoff'), ('Fray', 'Fray'), ('Rolled Hem', 'Rolled Hem'),
    ('Hover Cuff', 'Hover Cuff'), ('Raw Hem', 'Raw Hem'), ('Raw', 'Raw'), ('Rolled', 'Rolled'),
    ('Slice', 'Slice'), ('Slit', 'Slit'), ('Spliced', 'Spliced'), ('Split', 'Split'),
    ('Step Fray', 'Step Fray'), ('Slit Hem', 'Slit Hem'), ('Wide Cuff', 'Wide Cuff'),
    ('Wide Hem', 'Wide Hem'), ('Cuff', 'Cuff'), ('Cuffed', 'Cuffed'), ('Hem', 'Hem'),
]


LENGTH_WORDS = ("petite", "long", "regular")


def clean_title_text(text: str) -> str:
    """Light cleaning before any keyword table reads the name (naming doc 0.3)."""
    t = unicodedata.normalize("NFKD", text or "")
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    t = t.replace("‘", "'").replace("’", "'").replace("“", '"').replace("”", '"')
    t = re.sub(r"[–—]", " ", t)
    t = re.sub(r"[﻿​‌‍ ]", " ", t)
    t = t.replace("-", " ")
    t = re.sub(r"\bboot\s*cut\b", "Bootcut", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def _kw_pattern(keyword: str) -> "re.Pattern[str]":
    words = clean_title_text(keyword).split()
    body = r"\s+".join(re.escape(w) for w in words)
    return re.compile(r"(?<![A-Za-z0-9])" + body + r"(?![A-Za-z0-9])", re.IGNORECASE)


_KW_CACHE: Dict[str, "re.Pattern[str]"] = {}


def match_category(name: str, table: Sequence[Tuple[str, str]]) -> Tuple[List[str], List[str]]:
    """(labels, matched keywords) for one category. A match lying inside a
    longer match of the same category is dropped (Straight inside Straight
    Leg, Raw inside Raw Hem). Labels keep workbook order, no duplicates."""
    found: List[Tuple[int, str, str, Tuple[int, int]]] = []
    for i, (kw, label) in enumerate(table):
        pat = _KW_CACHE.setdefault(kw, _kw_pattern(kw))
        for m in pat.finditer(name):
            found.append((i, kw, label, m.span()))
    kept = [f for f in found
            if not any(o is not f and o[3][0] <= f[3][0] and f[3][1] <= o[3][1]
                       and (o[3][1] - o[3][0]) > (f[3][1] - f[3][0]) for o in found)]
    labels: List[str] = []
    keywords: List[str] = []
    for _, kw, label, _ in sorted(kept, key=lambda f: f[0]):
        if label.lower() not in (x.lower() for x in labels):
            labels.append(label)
        if kw not in keywords:
            keywords.append(kw)
    return labels, keywords


def split_title(title: str, color_option: str) -> Tuple[str, str]:
    """(name part, colour) of a STAUD title. Colour = text after the "|",
    else the variant's colour option."""
    head, sep, tail = (title or "").partition(TITLE_COLOR_SEP)
    colour = tail.strip() if sep and tail.strip() else (color_option or "").strip()
    return head.strip(), colour


def _covered_by_keywords(words: Sequence[str], tables: Sequence[Sequence[Tuple[str, str]]]) -> bool:
    """True when every word is part of a keyword from one of the tables."""
    text = " ".join(words)
    covered = set()
    for table in tables:
        for kw, _ in table:
            pat = _KW_CACHE.setdefault(kw, _kw_pattern(kw))
            for m in pat.finditer(text):
                covered.update(range(len(text[:m.start()].split()), len(text[:m.end()].split())))
    return bool(words) and covered >= set(range(len(words)))


def split_colour_extras(colour: str, known_colours: Iterable[str]) -> Tuple[str, str]:
    """(colour, words to move into the name) for one title colour.

    A colour sheds words only when BOTH hold:
      * the rest of it is another colour seen in this scrape
        (STONE BLUE STRETCH -> STONE BLUE, STUDDED BLACK -> BLACK), and
      * every word it sheds is a Styling or Fabric naming keyword
        (STRETCH, STUDDED; not JET, so JET BLACK stays; not CREASE, so
        ARCHIVE CREASE stays).
    The longest matching colour wins."""
    words = clean_title_text(colour).upper().split()
    known = {clean_title_text(c).upper() for c in known_colours if c} - {" ".join(words)}
    best: Optional[Tuple[int, int]] = None
    for i in range(len(words)):
        for j in range(i + 1, len(words) + 1):
            if " ".join(words[i:j]) in known and (best is None or j - i > best[1] - best[0]):
                if _covered_by_keywords(words[:i] + words[j:], (KW_STYLING, KW_FABRIC)):
                    best = (i, j)
    if best is None:
        return " ".join(words), ""
    i, j = best
    return " ".join(words[i:j]), " ".join(words[:i] + words[j:])


def name_parts(title: str, color_option: str = "") -> Dict[str, Any]:
    """Every keyword slot of one product title (before Jean Style is known)."""
    raw_name, colour = split_title(title, color_option)
    name = clean_title_text(raw_name)
    slots: Dict[str, str] = {}
    removed: List[str] = []
    for key, table in (("adj", KW_ADJ), ("js_label", KW_JEAN_STYLE), ("length", KW_INSEAM_LABEL),
                       ("rise", KW_RISE), ("inseam_style", KW_INSEAM_STYLE), ("product_line", KW_PRODUCT_LINE),
                       ("pull_on", KW_PULL_ON), ("fabric", KW_FABRIC), ("type", KW_TYPE), ("type2", KW_TYPE2),
                       ("styling", KW_STYLING)):
        labels, kws = match_category(name, table)
        if key == "adj":
            labels = [l for l in labels if l.lower() != "wide"]  # set below once the Jean Style label is known
        slots[key] = " ".join(labels)
        removed.extend(kws + labels)
    # Workbook column D: "Wide" is a jean-style adjective only next to Palazzo.
    if slots["js_label"].lower() == "palazzo" and _kw_pattern("Wide").search(name):
        slots["adj"] = " ".join(x for x in (slots["adj"], "Wide") if x)
    gone = {w.lower() for phrase in removed for w in clean_title_text(phrase).split()}
    slots["whats_left"] = " ".join(w for w in name.split() if w.lower() not in gone)
    slots["colour"] = clean_title_text(colour).replace("KHLOÉ", "KHLOE")
    slots["name"] = name
    return slots


def jean_style_slot(parts: Dict[str, Any], jean_style: str, whole_wide_leg: bool) -> str:
    """Title label if the title has one; else the resolved Jean Style:
    "Wide Leg" whole in the Alt (whole_wide_leg), otherwise its first word."""
    if parts["js_label"]:
        return parts["js_label"]
    if not jean_style:
        return ""
    if whole_wide_leg and jean_style == "Wide Leg":
        return "Wide Leg"
    return jean_style.split(" ")[0]


def _join(*items: str) -> str:
    return " ".join(x.strip() for x in items if x and x.strip())


def _fix_90s(text: str) -> str:
    return re.sub(r"'?90'?S\b", "90s", text, flags=re.IGNORECASE)


def pre_title(parts: Dict[str, Any], jean_style: str) -> str:
    """Workbook 'VARIANT_TITLE_PRE' name segment (four branches)."""
    p = parts
    js = jean_style_slot(p, jean_style, whole_wide_leg=True)
    line = p["product_line"]
    if line.upper() == "ALWAYS FITS" or "DOLLY" in line.upper():
        out = _join(line, p["whats_left"], p["adj"], js, p["pull_on"], p["rise"], p["styling"], p["fabric"],
                    p["inseam_style"], p["type2"], p["type"])
    elif not p["whats_left"] and not line:
        out = _join(p["pull_on"], p["adj"], js, p["rise"], p["styling"], p["fabric"], p["inseam_style"],
                    p["type2"], p["type"])
    elif not p["whats_left"]:
        out = _join(line, p["adj"], js, p["pull_on"], p["rise"], p["styling"], p["fabric"], p["inseam_style"],
                    p["type2"], p["type"])
    else:
        out = _join(p["whats_left"], p["adj"], js, line, p["pull_on"], p["rise"], p["styling"], p["fabric"],
                    p["inseam_style"], p["type2"], p["type"])
    return _fix_90s(out).upper()


def build_alt(parts: Dict[str, Any], jean_style: str, length: str) -> str:
    segs = [pre_title(parts, jean_style), parts["colour"].upper(), (length or "").upper()]
    return NAME_SEP.join(s for s in segs if s)


def build_style_name(parts: Dict[str, Any], jean_style: str, product: str) -> str:
    if STYLE_NAME_RULE == "first_words":
        first = (product or "").split()[:1]
        return _join(first[0] if first else "", (jean_style or "").split(" ")[0]).upper()
    p = parts
    js = jean_style_slot(p, jean_style, whole_wide_leg=False)
    draft = _join(p["whats_left"], p["adj"], js, p["product_line"], p["pull_on"], p["type2"]).upper()
    label = p["js_label"].upper()
    if not draft:
        name = _join(p["styling"], jean_style)
    elif draft == label and not p["fabric"] and not p["styling"]:
        name = _join(draft, p["type"])
    elif draft == label:
        name = _join(p["styling"] or p["fabric"], draft)
    elif " " not in draft:
        name = _join(p["styling"], draft)
    else:
        name = draft
    return _fix_90s(name).upper()


def build_product(title: str, length: str, has_inseam_option: bool) -> str:
    """Product = the title in capitals; when the variant title has two "/"
    (an Inseam option), the Inseam Label goes after the name, before the colour."""
    product = (title or "").upper()
    if not (has_inseam_option and length):
        return product
    head, sep, tail = product.partition(TITLE_COLOR_SEP)
    if _kw_pattern(length).search(head):
        return product
    head = f"{head.strip()}{PRODUCT_LABEL_SEP}{length.upper()}".strip()
    return f"{head} {TITLE_COLOR_SEP} {tail.strip()}".strip() if sep else head


# =============================================================================
# Option columns: which one is Color / Size / Inseam
# =============================================================================
COLOR_OPTION_NAMES = {"color", "colour", "colorway", "wash"}
SIZE_ALPHA = {"XXS", "XS", "S", "M", "L", "XL", "XXL", "XXXL", "1X", "2X", "3X", "4X", "5X",
              "1XL", "2XL", "3XL", "4XL", "5XL", "OS"}
INSEAM_LETTERS = {"S", "R", "L"}


def is_size_value(value: str) -> bool:
    """00, 0, 2...40, 15 Plus...32 Plus, XS-5XL, ranges like 00-4 / 14-18 Plus."""
    v = re.sub(r"\s+", " ", (value or "").strip().upper())
    if v in SIZE_ALPHA:
        return True
    if re.fullmatch(r"00|\d{1,2}(?: PLUS)?", v):
        return v == "00" or int(v.split()[0]) <= 40
    return re.fullmatch(r"\d{1,2}\s*-\s*\d{1,2}(?: PLUS)?", v) is not None


def _num(value: str) -> Optional[float]:
    m = re.match(r"(\d+(?:\.\d+)?)", (value or "").strip())
    return float(m.group(1)) if m else None


def classify_options(option_names: Sequence[str], variant_values: Sequence[Sequence[str]],
                     label: str = "") -> Tuple[Optional[int], Optional[int], Optional[int]]:
    """(color_idx, size_idx, inseam_idx), judged across ALL the product's variants.

    Size = the column with the wider range whose values are sizes. Inseam =
    a column of 2-3 numbers between 24 and 37 (or of S/R/L only). When the
    two number columns have the same count, the later option is Inseam.
    "S"/"L" are sizes only when no other option column contains a number."""
    n = len(option_names)
    columns = [[(vals[i] if i < len(vals) else "") for vals in variant_values] for i in range(n)]
    distinct = [list(dict.fromkeys(v.strip() for v in col if v and v.strip())) for col in columns]

    color_idx = next((i for i, nm in enumerate(option_names) if (nm or "").strip().lower() in COLOR_OPTION_NAMES), None)
    others = [i for i in range(n) if i != color_idx and distinct[i]]
    if color_idx is None:
        non_size = [i for i in others if not all(is_size_value(v) or _num(v) is not None for v in distinct[i])
                    and not {v.upper() for v in distinct[i]} <= INSEAM_LETTERS]
        if non_size:
            color_idx = non_size[0]
            others.remove(color_idx)

    inseam_idx: Optional[int] = None
    for i in others:
        vals = {v.upper() for v in distinct[i]}
        if not vals <= INSEAM_LETTERS:
            continue
        other_numeric = any(_num(v) is not None for j in others if j != i for v in distinct[j])
        if "R" not in vals and not other_numeric:
            continue   # S / L here are sizes
        inseam_idx = i
        break

    numeric_cols = [i for i in others if all(_num(v) is not None for v in distinct[i])]
    if inseam_idx is None and len(numeric_cols) >= 2:
        def inseam_like(i: int) -> bool:
            nums = [_num(v) for v in distinct[i]]
            return 2 <= len(nums) <= 3 and all(x is not None and 24 <= x <= 37 for x in nums)

        a, b = numeric_cols[0], numeric_cols[1]
        if len(distinct[a]) == len(distinct[b]):
            inseam_idx = b if inseam_like(b) else (a if inseam_like(a) else None)
        else:
            fewer = a if len(distinct[a]) < len(distinct[b]) else b
            if inseam_like(fewer):
                inseam_idx = fewer
        if inseam_idx is not None:
            size_col = a if inseam_idx == b else b
            pairs = {(vals[size_col], vals[inseam_idx]) for vals in variant_values
                     if len(vals) > max(size_col, inseam_idx)}
            missing = [(sz, ins) for sz in distinct[size_col] for ins in distinct[inseam_idx] if (sz, ins) not in pairs]
            if missing:
                logging.info("%s: inseam option is not paired with every size (%s missing)", label, len(missing))
    elif inseam_idx is None and len(numeric_cols) == 1 and len(others) >= 2:
        # one number column next to a letter-size column: inseam if it looks like one
        i = numeric_cols[0]
        nums = [_num(v) for v in distinct[i]]
        if 2 <= len(nums) <= 3 and all(x is not None and 24 <= x <= 37 for x in nums) \
                and any(all(is_size_value(v) for v in distinct[j]) for j in others if j != i):
            inseam_idx = i

    remaining = [i for i in others if i != inseam_idx]
    sized = [i for i in remaining if all(is_size_value(v) for v in distinct[i])] or remaining
    size_idx = max(sized, key=lambda i: (len(distinct[i]), -i)) if sized else None
    if color_idx is None:
        rest = [i for i in remaining if i != size_idx]
        color_idx = rest[0] if rest else None
    return color_idx, size_idx, inseam_idx


# =============================================================================
# Quantities when GraphQL is blocked
# =============================================================================
_FALLBACK_QTY: Dict[str, Optional[Dict[str, int]]] = {}


def _qty_key(options: Sequence[Any]) -> str:
    return " / ".join(str(o or "").strip().lower() for o in options if str(o or "").strip())


def _qty_from_variants(variants: Sequence[dict]) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for v in variants or []:
        qty = v.get("inventory_quantity")
        if qty is None:
            continue
        opts = v.get("options") or [v.get("option1"), v.get("option2"), v.get("option3")]
        out[_qty_key(opts)] = int(qty)
        if v.get("id"):
            out[f"id:{v['id']}"] = int(qty)
    return out


def _json_object_after(html: str, marker: str) -> Optional[dict]:
    i = html.find(marker)
    if i < 0:
        return None
    start = html.find("{", i)
    if start < 0:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(html[start:])
        return obj if isinstance(obj, dict) else None
    except ValueError:
        return None


def fallback_quantities(handle: str, pdp_html: str) -> Dict[str, int]:
    """Quantity Available per variant without GraphQL, in Carrie's order:
    the product .json, the product .js, then the product page's
    _BISConfig.product and Subify-config. Keyed by the variant's options
    ("archive / 23 / 31") and by "id:<variant id>"."""
    if handle in _FALLBACK_QTY:
        return _FALLBACK_QTY[handle] or {}
    sources = []
    text = fetch_page(f"/products/{handle}.json", "json")
    if text:
        try:
            sources.append((".json", ((json.loads(text) or {}).get("product") or {}).get("variants") or []))
        except ValueError:
            pass
    text = fetch_page(f"/products/{handle}.js", "json")
    if text:
        try:
            sources.append((".js", (json.loads(text) or {}).get("variants") or []))
        except ValueError:
            pass
    for name, marker in (("_BISConfig.product", "_BISConfig.product ="), ("Subify-config", "SubifyConfig.product =")):
        obj = _json_object_after(pdp_html or "", marker)
        if obj:
            sources.append((name, obj.get("variants") or []))
    for name, variants in sources:
        qty = _qty_from_variants(variants)
        if qty:
            logging.info("Quantity Available for %s read from %s", handle, name)
            _FALLBACK_QTY[handle] = qty
            return qty
    logging.warning("No quantity source worked for %s (.json, .js, _BISConfig, Subify)", handle)
    _FALLBACK_QTY[handle] = None
    return {}


def _strip_html(html: str) -> str:
    return re.sub(r"\s+", " ", BeautifulSoup(html or "", "html.parser").get_text(" ")).strip()


def product_from_json(handle: str) -> Optional[dict]:
    """A product in GraphQL's shape, read from the site's /products/<handle>.json
    (used only when GraphQL is blocked)."""
    text = fetch_page(f"/products/{handle}.json", "json")
    if not text:
        return None
    try:
        p = (json.loads(text) or {}).get("product") or {}
    except ValueError:
        return None
    if not p:
        return None
    option_names = [o.get("name") or "" for o in p.get("options") or []]
    variants = []
    for v in p.get("variants") or []:
        qty = v.get("inventory_quantity")
        compare = v.get("compare_at_price")
        variants.append({
            "id": f"gid://shopify/ProductVariant/{v.get('id')}",
            "title": v.get("title") or "",
            "sku": v.get("sku") or "",
            "barcode": v.get("barcode") or "",
            "availableForSale": bool((qty or 0) > 0 or v.get("inventory_policy") == "continue"),
            "quantityAvailable": qty,
            "price": {"amount": v.get("price")},
            # Same as GraphQL: a 0 compare price stays 0 (GraphQL sends 0.0, not null).
            "compareAtPrice": {"amount": compare if compare not in (None, "") else "0.0"},
            "selectedOptions": [{"name": nm, "value": v.get(f"option{i + 1}") or ""}
                                for i, nm in enumerate(option_names)],
        })
    tags = p.get("tags") or ""
    return {
        "_source": "json",  # read from the site's .json (GraphQL was not used)
        "id": f"gid://shopify/Product/{p.get('id')}",
        "handle": p.get("handle") or handle,
        "title": p.get("title") or "",
        "productType": p.get("product_type") or "",
        "tags": [t.strip() for t in tags.split(",") if t.strip()] if isinstance(tags, str) else list(tags),
        "vendor": p.get("vendor") or "",
        "description": _strip_html(p.get("body_html") or ""),
        "publishedAt": p.get("published_at"),
        "createdAt": p.get("created_at"),
        "updatedAt": p.get("updated_at"),
        "totalInventory": sum(int(v.get("inventory_quantity") or 0) for v in p.get("variants") or []),
        "onlineStoreUrl": f"{SITE_HOST}/products/{p.get('handle') or handle}",
        "featuredImage": {"url": (p.get("image") or {}).get("src") or ""},
        "options": [{"name": o.get("name"), "values": o.get("values") or []} for o in p.get("options") or []],
        "variants": {"nodes": variants},
    }


# =============================================================================
# Inseam Label Multi
# =============================================================================
def fetch_inseam_siblings(html: str) -> Optional[List[str]]:
    """The Inseam choices on a product page (dropdown or radio buttons
    labelled "Inseam"). None = page not readable (not counted as checked);
    [] = page read, no Inseam choice (a single length)."""
    if not html or html_looks_blocked(html):
        return None
    soup = BeautifulSoup(html, "lxml")
    for label in soup.select("label[for^='Option-template--']"):
        if label.get_text(" ", strip=True).lower().startswith("inseam"):
            select = soup.find(id=label.get("for"))
            if select is not None:
                # skip the "Select Your Inseam" placeholder (value="", disabled)
                return [o.get("value") or o.get_text(" ", strip=True) for o in select.find_all("option")
                        if o.get("value") and not o.has_attr("disabled")]
    for fs in soup.find_all("fieldset"):
        legend = fs.find("legend")
        if legend and legend.get_text(" ", strip=True).lower().startswith("inseam"):
            return [inp.get("value") or "" for inp in fs.find_all("input", attrs={"type": "radio"})]
    return []


def _alt_base_and_length(alt: str) -> Tuple[str, str]:
    parts = [p.strip() for p in (alt or "").split(NAME_SEP.strip())]
    if len(parts) > 1:
        last = parts[-1]
        if any(last.lower() == w or last.lower().startswith(w) for w in LENGTH_WORDS):
            return NAME_SEP.join(parts[:-1]), last
    return NAME_SEP.join(parts), ""


def apply_inseam_label_multi(rows: List[Dict[str, Any]], pdp_html: Optional[Dict[str, str]]) -> None:
    """Steps 0-3 of the Inseam Label Multi spec. Promotes to Multi, never demotes."""
    for row in rows:                                   # Step 0
        row["Inseam Label Multi"] = "Single"

    by_base: Dict[str, Set[str]] = defaultdict(set)     # Step 1
    for row in rows:
        base, length = _alt_base_and_length(row["Product Title Alt"])
        by_base[base.upper()].add(length.split(" ")[0].lower())
    for row in rows:
        base, _ = _alt_base_and_length(row["Product Title Alt"])
        if len(by_base[base.upper()]) > 1:
            row["Inseam Label Multi"] = "Multi"
    logging.info("Inseam Label Multi step 1: %s of %s rows Multi", sum(r["Inseam Label Multi"] == "Multi" for r in rows),
                 len(rows))

    if pdp_html is None:                                # early exit: no product pages, step 1 is final
        return
    # Step 2 - ask the product page about rows step 1 could not settle.
    pending = sorted({r["Handle"] for r in rows
                      if r["Inseam Label Multi"] == "Single" and _alt_base_and_length(r["Product Title Alt"])[1]})
    logging.info("Inseam Label Multi step 2: %s handle(s) to check on the product page", len(pending))
    unchecked: List[str] = []
    for handle in pending:
        handle_rows = [r for r in rows if r["Handle"] == handle]
        if handle_rows and handle_rows[0]["Inseam Label Multi"] == "Multi":
            continue
        siblings = fetch_inseam_siblings(pdp_html.get(handle, ""))
        if siblings is None:
            unchecked.append(handle)
            continue
        if not siblings:
            continue
        families = {(r["_title_key"], r["_color_key"]) for r in handle_rows}
        changed = 0
        for r in rows:
            if (r["_title_key"], r["_color_key"]) in families and r["Inseam Label Multi"] != "Multi":
                r["Inseam Label Multi"] = "Multi"
                changed += 1
        logging.info("Inseam Label Multi: %s shows an Inseam choice (%s) -> %s row(s) set to Multi",
                     handle, ", ".join(siblings), changed)
    if unchecked:
        logging.warning("Inseam Label Multi: %s product page(s) could not be read, so were NOT checked: %s",
                        len(unchecked), ", ".join(unchecked))

    for row in rows:                                    # Step 3
        base, length = _alt_base_and_length(row["Product Title Alt"])
        if row["Inseam Label Multi"] == "Multi" and not length:
            row["Product Title Alt"] = f"{row['Product Title Alt']}{NAME_SEP}REGULAR"
            row["Inseam Label"] = "Regular"
        elif row["Inseam Label Multi"] == "Single" and length:
            row["Product Title Alt"] = base



def determine_color_standardized(tags: str, color: str) -> str:
    t = normalize_text(f"{tags} {color}")
    if "animal print" in t or "leopard" in t or "snake" in t: return "Animal Print"
    if "colorgroup blue" in t or "filter color blue" in t or "blue" in t: return "Blue"
    if "colorgroup black" in t or "filter color black" in t or "black" in t: return "Black"
    if "white" in t or "ecru" in t: return "White"
    if "grey" in t or "gray" in t: return "Grey"
    if "green" in t: return "Green"
    if "brown" in t or "tan" in t or "beige" in t or "khaki" in t: return "Tan"
    if "red" in t or "wine" in t or "burgundy" in t: return "Red"
    if "pink" in t: return "Pink"
    if "purple" in t: return "Purple"
    if "yellow" in t: return "Yellow"
    return ""


# The site's colour groups that we name differently (Carrie, 2026-12-05).
COLOR_GROUP_RENAME = {"cream": "White"}


def color_groups_value(product: dict) -> str:
    """The site's Color filter (product metafield filter.color_groups, a list
    such as ["Blue"]) as text; several values are joined with ", ". Blank when
    the product has none or came from the .json fallback (no metafields there)."""
    raw = ((product.get("colorGroups") or {}).get("value") or "").strip()
    if not raw:
        return ""
    try:
        values = json.loads(raw)
    except ValueError:
        values = [raw]
    if isinstance(values, str):
        values = [values]
    names = [COLOR_GROUP_RENAME.get(str(v).strip().lower(), str(v).strip()) for v in values if str(v).strip()]
    return ", ".join(dict.fromkeys(names))


def determine_stretch(desc: str) -> str:
    if contains_any(desc, ["rigid"]): return "Rigid"
    if contains_any(desc, ["super stretch"]): return "High Stretch"
    if contains_any(desc, ["hint of stretch"]): return "Low Stretch"
    if contains_any(desc, ["stretch", "some stretch"]): return "Medium Stretch"
    return ""


def fetch_products(no_graphql: bool) -> Tuple[Dict[str, dict], bool]:
    """Every product in COLLECTION_HANDLES, as GraphQL-shaped dicts, plus
    whether GraphQL was used. If GraphQL is blocked (or --no-graphql), the
    products are read from the site's own .json instead."""
    products_by_handle: Dict[str, dict] = {}
    json_handles: List[str] = []
    graphql_ok = not no_graphql
    if graphql_ok:
        try:
            for c in COLLECTION_HANDLES:
                for prod in fetch_collection_products_graphql(c):
                    if prod.get("handle"):
                        products_by_handle[str(prod["handle"])] = prod
        except Exception as exc:  # noqa: BLE001
            log_alert(f"GraphQL failed ({exc}). Products and Quantity Available were read from the site's "
                      ".json instead; Quantity Available (Instore/Online Inventory) and Daily Purchase may be blank.")
            graphql_ok = False
            products_by_handle.clear()
    for c in COLLECTION_HANDLES:
        json_handles.extend(fetch_collection_handles_json(c))
    json_handles = list(dict.fromkeys(h for h in json_handles if h))

    missing = [h for h in json_handles if h not in products_by_handle]
    if missing:
        logging.info("%s handle(s) from products.json are not in the GraphQL results; reading them one by one",
                     len(missing))
    for i, h in enumerate(missing, start=1):
        prod = None
        if graphql_ok:
            try:
                prod = fetch_product_by_handle(h)
            except Exception as exc:  # noqa: BLE001
                logging.warning("GraphQL lookup failed for %s: %s", h, exc)
        if prod is None and not graphql_ok:
            # Filter by the listing first so we don't read .json for dresses and shoes.
            if is_filtered(h, h.replace("-", " "), ALLOWED_PRODUCT_TYPE):
                continue
            prod = product_from_json(h)
        if prod:
            products_by_handle[h] = prod
        if not graphql_ok and i % 10 == 0:
            logging.info("Product .json %s/%s", i, len(missing))
    return products_by_handle, graphql_ok


def build_rows(kept: List[Tuple[str, dict]], pdp_pages: Dict[str, str]) -> List[Dict[str, Any]]:
    # ---- per product: description, size chart, name parts -------------------
    infos: List[Dict[str, Any]] = []
    for handle, product in kept:
        title = str(product.get("title") or "")
        pdp = parse_pdp_details(handle, pdp_pages.get(handle, ""))
        description = pdp.get("details_text") or str(product.get("description") or "")
        variants = (product.get("variants") or {}).get("nodes") or []
        option_names = [str(o.get("name") or "") for o in product.get("options") or []] or \
            [str(o.get("name") or "") for o in (variants[0].get("selectedOptions") if variants else []) or []]
        values = [[next((str(o.get("value") or "") for o in v.get("selectedOptions") or [] if o.get("name") == nm), "")
                   for nm in option_names] for v in variants]
        color_idx, size_idx, inseam_idx = classify_options(option_names, values, label=handle)
        infos.append({
            "handle": handle, "product": product, "title": title, "desc": description,
            "tags": ", ".join(product.get("tags") or []), "pdp": pdp, "variants": variants, "values": values,
            "color_idx": color_idx, "size_idx": size_idx, "inseam_idx": inseam_idx,
        })

    # ---- colour: the title's colour; keyword words it shares with another
    # colour move into the name (STONE BLUE STRETCH -> STONE BLUE + STRETCH)
    known_colours = set()
    for info in infos:
        known_colours.add(split_title(info["title"], "")[1].upper())
        if info["color_idx"] is not None:
            known_colours.update(v[info["color_idx"]].upper() for v in info["values"] if info["color_idx"] < len(v))
    for info in infos:
        head, title_colour = split_title(info["title"], "")
        name_text = head
        if title_colour:
            title_colour, extras = split_colour_extras(title_colour, known_colours)
            if extras:
                name_text = f"{head} {extras.title()}"
                logging.info("%s: colour %r -> %r, %r moved into the name", info["handle"],
                             split_title(info["title"], "")[1], title_colour, extras)
        info["title_colour"] = title_colour
        info["parts"] = name_parts(f"{name_text} {TITLE_COLOR_SEP} {title_colour}" if title_colour else name_text)
        info["draft_style_name"] = build_style_name(info["parts"], "", info["title"])

    resolve_jean_styles(infos)

    # ---- per variant ----------------------------------------------------------
    rows: List[Dict[str, Any]] = []
    qty_from_backup: Set[str] = set()
    for info in infos:
        handle, product, title, description = info["handle"], info["product"], info["title"], info["desc"]
        tags, jean_style = info["tags"], info["jean_style"]
        rise_by_size = info["pdp"].get("rise_map") or {}
        inseam_by_size = info["pdp"].get("inseam_map") or {}
        kiwi_inseams = {v for v in inseam_by_size.values() if v}
        kiwi_default = next(iter(kiwi_inseams)) if len(kiwi_inseams) == 1 else ""
        desc_inseam = inseam_from_description(description)
        handle_inseam = inseam_from_handle(handle)
        rise = parse_rise(description)
        rise_label = determine_rise_label(title, handle, description, tags)
        style = build_style_name(info["parts"], jean_style, title)
        qty_fallback: Optional[Dict[str, int]] = None
        for variant, vals in zip(info["variants"], info["values"]):
            pick = lambda idx: vals[idx] if idx is not None and idx < len(vals) else ""  # noqa: E731
            color, size, inseam_option = pick(info["color_idx"]), pick(info["size_idx"]), pick(info["inseam_idx"])
            color = info["title_colour"] or color  # Color = the title's colour when the title has one
            size_key = normalize_size_token(size)
            # Inseam: the variant's own option -> size chart -> description (METHOD 3) -> handle
            if inseam_option:
                inseam, inseam_source = inseam_from_option(inseam_option), "option"
            elif size_key in inseam_by_size:
                inseam, inseam_source = inseam_by_size[size_key], "size chart"
            elif kiwi_default:
                inseam, inseam_source = kiwi_default, "size chart"
            elif desc_inseam:
                inseam, inseam_source = desc_inseam, "description"
            else:
                inseam, inseam_source = handle_inseam, "handle" if handle_inseam else ""
            qty = variant.get("quantityAvailable")
            if qty is None:
                if qty_fallback is None:
                    qty_fallback = fallback_quantities(handle, pdp_pages.get(handle, ""))
                    if product.get("_source") != "json":
                        qty_from_backup.add(handle)
                vid = strip_gid(str(variant.get("id") or ""), "gid://shopify/ProductVariant/")
                qty = qty_fallback.get(f"id:{vid}", qty_fallback.get(_qty_key(vals)))
            sku_brand = str(variant.get("sku") or "")
            rows.append({
                "Style Id": strip_gid(str(product.get("id") or ""), "gid://shopify/Product/"),
                "Handle": handle,
                "Published At": format_date(product.get("publishedAt")),
                "Created At": format_date(product.get("createdAt")),
                "Updated At": format_datetime_central(product.get("updatedAt")),
                "Product": "", "Product Title Alt": "", "Style Name": style,
                "Product Type": str(product.get("productType") or "").title(),
                "Tags": tags,
                "Vendor": product.get("vendor") or "",
                "Description": description,
                "Variant Title": "",
                "Color": color,
                "Size": size,
                "Rise": rise_by_size.get(size_key, rise),
                "Inseam": inseam,
                "Price": to_price((variant.get("price") or {}).get("amount")),
                "Compare at Price": to_price((variant.get("compareAtPrice") or {}).get("amount")),
                "Available for Sale": str(bool(variant.get("availableForSale"))).upper(),
                "Quantity Available": qty if qty is not None else "",
                "Quantity of style": "",
                "SKU - Shopify": strip_gid(str(variant.get("id") or ""), "gid://shopify/ProductVariant/"),
                "SKU - Brand": sku_brand,
                "Barcode": variant.get("barcode") or "",
                "Image URL": ((product.get("featuredImage") or {}).get("url") or ""),
                "SKU URL": product.get("onlineStoreUrl") or f"{SITE_HOST}/products/{handle}",
                "Jean Style": jean_style,
                "Inseam Style": determine_inseam_style(title, handle, description, tags, jean_style, inseam),
                "Inseam Label": "",
                "Inseam Label Multi": "",
                "Rise Label": rise_label,
                # Fallback: the site's Color filter, only when the rules above find nothing.
                "Color - Standardized": determine_color_standardized(tags, color) or color_groups_value(product),
                "Stretch": determine_stretch(description),
                # internal (not written)
                "_title": title, "_parts": info["parts"], "_has_inseam_option": bool(inseam_option),
                "_inseam_source": inseam_source, "_title_key": info["parts"]["name"].upper(),
                "_color_key": info["parts"]["colour"].upper(),
            })
    if qty_from_backup:
        log_alert(f"GraphQL gave no Quantity Available for {len(qty_from_backup)} product(s); read from the site's "
                  f"backup sources instead: {', '.join(sorted(qty_from_backup))}")
    return rows


def apply_inseam_labels(rows: List[Dict[str, Any]]) -> None:
    """Inseam Label, then the Inseam Style gaps (which need Petite), then
    the 4+-inseam table (which needs Inseam Style).

      1. A length word in the title (Petite / Long / Regular ...) or a size
         ending in P / L / T.
      2. Two or three inseams on one style + colour (Style Id): 2 -> the
         shorter Regular, the longer Long; 3 -> Petite / Regular / Long.
      3. One inseam: the existing single-inseam rule (it returns Regular
         when nothing else applies, so a Single row is never blank)."""
    inseams_by_style: Dict[str, Set[str]] = defaultdict(set)
    for r in rows:
        if (r["Inseam"] or "").strip():
            inseams_by_style[r["Style Id"]].add(r["Inseam"].strip())
    ranked = {sid: sorted(v, key=_check_sort_key) for sid, v in inseams_by_style.items()}

    for r in rows:
        title_name = r["_parts"]["name"]
        title_length = r["_parts"]["length"]
        suffix = size_length_suffix(r["Size"])
        order = ranked.get(r["Style Id"], [])
        inseam = (r["Inseam"] or "").strip()
        if title_length:
            r["Inseam Label"] = title_length.split(" ")[0]
        elif suffix == "P":
            r["Inseam Label"] = "Petite"
        elif suffix in {"L", "T"}:
            r["Inseam Label"] = "Long"
        elif inseam and len(order) == 2:
            r["Inseam Label"] = "Long" if inseam == order[-1] else "Regular"
        elif inseam and len(order) == 3:
            r["Inseam Label"] = ["Petite", "Regular", "Long"][order.index(inseam)]
        elif len(order) <= 1:
            r["Inseam Label"] = determine_inseam_label_single(title_name, r["Size"], r["Jean Style"], inseam)

    # Inseam Style: same Style Name + same inseam, then the inseam thresholds.
    by_style: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_style[r["Style Name"]].append(r)
    for r in rows:
        if not r["Inseam Style"]:
            peers = [x for x in by_style[r["Style Name"]] if x["Inseam Style"] and x["Inseam"] == r["Inseam"]]
            if peers and len({x["Inseam Style"] for x in peers}) == 1:
                r["Inseam Style"] = peers[0]["Inseam Style"]
    for r in rows:
        if not r["Inseam Style"]:
            petite = r["Inseam Label"] == "Petite" or contains_any(r["_title"], ["petite"])
            r["Inseam Style"] = inseam_style_from_inseam(r["Inseam"], r["Jean Style"], petite)

    for r in rows:   # 4 or more inseams: the Inseam Style + inseam table
        if not r["Inseam Label"]:
            r["Inseam Label"] = determine_inseam_label_multi(r["Inseam Style"], r["Jean Style"], r["Inseam"]) or "Regular"


def apply_names(rows: List[Dict[str, Any]], pdp_pages: Optional[Dict[str, str]]) -> None:
    for r in rows:
        r["Product"] = build_product(r["_title"], r["Inseam Label"], r["_has_inseam_option"])
        # The length goes into the Alt only when the product itself shows one
        # (an Inseam option, or a length word in the title); Inseam Label
        # Multi then adds or removes it.
        has_length = r["_has_inseam_option"] or bool(r["_parts"]["length"])
        r["Product Title Alt"] = build_alt(r["_parts"], r["Jean Style"], r["Inseam Label"] if has_length else "")
    apply_inseam_label_multi(rows, pdp_pages)
    for r in rows:
        r["Variant Title"] = NAME_SEP.join(x for x in (r["Product Title Alt"], (r["Size"] or "").upper()) if x)


def fetch_store_inventory(variant_ids: Sequence[str]) -> Optional[Dict[str, Dict[str, Any]]]:
    """Stock by location for each variant id (numbers, no gid prefix):
    {"online": warehouse units, "instore": all other locations, "total": the
    store token's own quantityAvailable}. A variant the store token cannot
    see is left out. Returns None if the store query fails."""
    token = (os.getenv(STORE_TOKEN_ENV_VAR) or "").strip() or STORE_TOKEN
    headers = {"X-Shopify-Storefront-Access-Token": token, "Content-Type": "application/json"}
    ids = list(dict.fromkeys(v for v in variant_ids if v))
    out: Dict[str, Dict[str, Any]] = {}
    locations: Dict[str, str] = {}
    batches = max(1, (len(ids) + STORE_BATCH_SIZE - 1) // STORE_BATCH_SIZE)
    started = time.monotonic()
    for b, i in enumerate(range(0, len(ids), STORE_BATCH_SIZE), start=1):
        gids = [f"gid://shopify/ProductVariant/{v}" for v in ids[i:i + STORE_BATCH_SIZE]]
        try:
            resp = post_with_retry(GRAPHQL_ENDPOINT, headers=headers,
                                   payload={"query": GRAPHQL_STORE_QUERY, "variables": {"ids": gids}})
            data = resp.json() if resp.status_code == 200 else {}
        except Exception as exc:  # noqa: BLE001
            log_alert(f"Store inventory GraphQL failed ({exc}); Quantity Available (Instore/Online Inventory) "
                      "and Daily Purchase are blank")
            return None
        errors = data.get("errors") or []
        if errors or not data.get("data"):
            msg = errors[0].get("message") if errors else f"HTTP {resp.status_code}"
            log_alert(f"Store inventory GraphQL refused ({msg}); Quantity Available (Instore/Online Inventory) "
                      "and Daily Purchase are blank")
            return None
        for node in data["data"].get("nodes") or []:
            if not node:
                continue
            online = instore = 0
            for sa in (node.get("storeAvailability") or {}).get("nodes") or []:
                loc = sa.get("location") or {}
                loc_id = strip_gid(str(loc.get("id") or ""), "gid://shopify/Location/")
                locations[loc_id] = str(loc.get("name") or "")
                qty = int(sa.get("quantityAvailable") or 0)
                if loc_id == ONLINE_LOCATION_ID:
                    online += qty
                else:
                    instore += qty
            vid = strip_gid(str(node.get("id") or ""), "gid://shopify/ProductVariant/")
            out[vid] = {"online": online, "instore": instore, "total": node.get("quantityAvailable")}
        if b % 5 == 0 or b == batches:
            elapsed = time.monotonic() - started
            logging.info("Store inventory %s/%s batches (ETA %s)", b, batches,
                         fmt_duration(elapsed / b * (batches - b)))
    logging.info("Store inventory locations seen: %s",
                 "; ".join(f"{n} ({i}){' = online' if i == ONLINE_LOCATION_ID else ''}"
                           for i, n in sorted(locations.items(), key=lambda x: x[1])) or "none")
    if locations and ONLINE_LOCATION_ID not in locations:
        log_alert(f"The online warehouse location {ONLINE_LOCATION_ID} was not in the store inventory; every unit "
                  "counted as Instore. Check ONLINE_LOCATION_ID")
    return out


def apply_store_inventory(rows: List[Dict[str, Any]], skip: bool) -> None:
    """Quantity Available (Instore Inventory) = every location except the warehouse;
    Quantity Available (Online Inventory) = the warehouse;
    Daily Purchase = all locations - Quantity Available.
    So Instore + Online - Daily Purchase = Quantity Available on every row.
    Sizes the store token cannot see (15 jeans on 2026-12-05, selling online
    only as far as we can tell): Online = Quantity Available, Instore = 0,
    Daily Purchase = 0. If the store token starts seeing them, the normal
    split above takes over by itself."""
    for r in rows:
        r["Quantity Available (Instore Inventory)"] = ""
        r["Quantity Available (Online Inventory)"] = ""
        r["Daily Purchase"] = ""
    if skip:
        logging.info("Store inventory skipped (--no-graphql); store columns are blank")
        return
    stock = fetch_store_inventory([r["SKU - Shopify"] for r in rows])
    if stock is None:
        return
    if not stock:
        log_alert("The store inventory token could not see any of the jeans (its access may have changed); "
                  "Quantity Available (Instore/Online Inventory) and Daily Purchase are blank")
        return
    unseen: Set[str] = set()
    total_differs = 0
    for r in rows:
        s = stock.get(r["SKU - Shopify"])
        if s is None:
            unseen.add(r["Handle"])
            if r["Quantity Available"] != "":
                r["Quantity Available (Instore Inventory)"] = 0
                r["Quantity Available (Online Inventory)"] = int(r["Quantity Available"])
                r["Daily Purchase"] = 0
            continue
        r["Quantity Available (Instore Inventory)"] = s["instore"]
        r["Quantity Available (Online Inventory)"] = s["online"]
        if r["Quantity Available"] != "":
            r["Daily Purchase"] = s["instore"] + s["online"] - int(r["Quantity Available"])
            if s["total"] is not None and int(s["total"]) != int(r["Quantity Available"]):
                total_differs += 1
    if unseen:
        logging.info("No store inventory for %s handle(s) (the store token cannot see them); "
                     "Online = Quantity Available for them: %s", len(unseen), ", ".join(sorted(unseen)))
    if total_differs:
        logging.warning("%s size(s) changed Quantity Available between the two GraphQL reads "
                        "(stock moved during the run); Daily Purchase uses the main read", total_differs)
    filled = sum(1 for r in rows if r["SKU - Shopify"] in stock)
    logging.info("Store inventory split for %s of %s rows (the rest: Online = Quantity Available)", filled, len(rows))


def apply_quantity_of_style(rows: List[Dict[str, Any]]) -> None:
    """Quantity of style = the sum of Quantity Available over the rows that
    share SKU_BRAND_NO_SIZE (SKU - Brand before its last "-")."""
    def key(r: Dict[str, Any]) -> str:
        sku = (r["SKU - Brand"] or "").strip()
        return sku.rsplit("-", 1)[0] if "-" in sku else sku

    totals: Dict[str, int] = defaultdict(int)
    for r in rows:
        try:
            totals[key(r)] += int(r["Quantity Available"] or 0)
        except (TypeError, ValueError):
            pass
    for r in rows:
        r["Quantity of style"] = totals[key(r)] if key(r) else r["Quantity Available"]


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="STAUD inventory scraper")
    parser.add_argument("--dry-run", action="store_true",
                        help="do everything but write no CSV; print a preview instead")
    parser.add_argument("--browser", action="store_true",
                        help="read product pages through a real browser from the start")
    parser.add_argument("--no-graphql", action="store_true",
                        help="skip GraphQL and read products + quantities from the site's .json (tests the fallback)")
    args = parser.parse_args(argv)
    configure_logging()
    started = time.monotonic()
    logging.info("STAUD scrape started (%s)", "DRY RUN - no CSV will be written" if args.dry_run else "LIVE RUN")

    products_by_handle, graphql_ok = fetch_products(args.no_graphql)
    kept = [
        (handle, product) for handle, product in products_by_handle.items()
        if not is_filtered(handle, str(product.get("title") or ""), str(product.get("productType") or ""))
    ]
    logging.info("%s products found, %s jeans kept after filtering (source: %s)", len(products_by_handle), len(kept),
                 "GraphQL" if graphql_ok else "site .json")
    pdp_pages = fetch_all_product_pages([h for h, _ in kept], use_browser=args.browser)

    rows = build_rows(kept, pdp_pages)
    fill_rise_from_peers(rows)
    apply_inseam_labels(rows)
    apply_names(rows, pdp_pages)
    apply_quantity_of_style(rows)
    apply_store_inventory(rows, skip=args.no_graphql)
    for r in rows:
        # GraphQL sends 0.0 (not null) when there is no compare price; treat it as blank.
        if not r["Compare at Price"] or r["Compare at Price"] in {"$0", "$0.00"}:
            r["Compare at Price"] = r["Price"]

    deduped: List[Dict[str, Any]] = []
    seen = set()
    for r in rows:
        key = (r["Handle"], r["SKU - Shopify"])
        if key not in seen:
            seen.add(key)
            deduped.append(r)
    missing_qty = sorted({r["Handle"] for r in deduped if r["Quantity Available"] == ""})
    if missing_qty:
        logging.warning("Quantity Available is blank for %s handle(s): %s", len(missing_qty), ", ".join(missing_qty))

    if args.dry_run:
        logging.info("DRY RUN preview: %s rows, %s handles", len(deduped), len({r["Handle"] for r in deduped}))
        shown: Set[Tuple[str, str]] = set()
        for r in deduped:
            k = (r["Handle"], r["Inseam Label"])
            if k in shown:
                continue
            shown.add(k)
            logging.info("  %s | %s | %s | inseam %s (%s) | %s | %s", r["Product Title Alt"], r["Style Name"],
                         r["Jean Style"], r["Inseam"], r["_inseam_source"], r["Inseam Style"], r["Inseam Label Multi"])
        logging.info("DRY RUN complete in %s - nothing written. Run again without --dry-run to write the CSV.",
                     fmt_duration(time.monotonic() - started))
        return

    ts = central_now().strftime("%Y-%m-%d_%H-%M-%S")
    out = OUTPUT_DIR / f"{BRAND}_{ts}.csv"
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_HEADERS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(deduped)
    logging.info("Rows written: %s", len(deduped))
    logging.info("CSV written: %s", out)
    logging.info("Finished in %s", fmt_duration(time.monotonic() - started))


def fill_rise_from_peers(rows: List[Dict[str, Any]]) -> None:
    """Blank Rise / Rise Label from rows of the same Style Name (unchanged rules)."""
    by_style: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_style[r["Style Name"]].append(r)
    for r in rows:
        if not r["Rise Label"]:
            peers = [x for x in by_style[r["Style Name"]] if x["Rise Label"] and x["Rise"] == r["Rise"]]
            if peers and len({x["Rise Label"] for x in peers}) == 1:
                r["Rise Label"] = peers[0]["Rise Label"]
    first_rise: Dict[Tuple[str, str], str] = {}
    for r in rows:
        if r["Rise"]:
            first_rise.setdefault((r["Style Name"], r["Size"]), r["Rise"])
    for r in rows:
        if not r["Rise"]:
            r["Rise"] = first_rise.get((r["Style Name"], r["Size"]), "")


if __name__ == "__main__":
    main()