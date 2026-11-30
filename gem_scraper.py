"""
GeM Bid Scraper & Data Layer
============================
Scrapes public bid listings, advance-search results, PDF bid documents,
corrigendums, evaluation results (L1/L2/L3), and directories from
https://bidplus.gem.gov.in and https://mkp.gem.gov.in.

No login required for public bid data.

Optional environment variables:
  MONGODB_URI         MongoDB connection URI
  MONGODB_DB          Database name (default: gem_mcp)
  REQUEST_DELAY_SEC   Delay between paginated requests in seconds (default: 1.0)
  REQUEST_TIMEOUT_SEC HTTP request timeout in seconds (default: 25)
  GEM_PROXY_URL       Optional HTTP/HTTPS/SOCKS5 proxy URL (useful when deployed
                      in cloud regions blocked by GeM's firewall)
"""

from __future__ import annotations

import io
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from pypdf import PdfReader
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import ConnectionFailure

load_dotenv()

# ─── Config ────────────────────────────────────────────────────────────────────

BASE_URL = "https://bidplus.gem.gov.in"
GEM_PORTAL_URL = "https://gem.gov.in"
MKP_URL = "https://mkp.gem.gov.in"

ALL_BIDS_PAGE = f"{BASE_URL}/all-bids"
ALL_BIDS_DATA = f"{BASE_URL}/all-bids-data"
ADVANCE_SEARCH_PAGE = f"{BASE_URL}/advance-search"
SEARCH_BIDS_DATA = f"{BASE_URL}/search-bids"

MINISTRY_LIST_URL = f"{BASE_URL}/ministry-list-adv"
STATE_LIST_URL = f"{BASE_URL}/state-list-adv"
ORG_LIST_URL = f"{BASE_URL}/org-list-adv"
DEPT_LIST_URL = f"{BASE_URL}/dept-list-adv"
CITY_LIST_URL = f"{BASE_URL}/city-list-adv"

BID_DETAIL_URL = f"{BASE_URL}/showbidDocument"
RA_DOC_URL = f"{BASE_URL}/showradocumentPdf"
DIRECT_RA_DOC_URL = f"{BASE_URL}/showdirectradocumentPdf"
RA_SCHEDULES_URL = f"{BASE_URL}/list-ra-schedules"
BID_RESULT_VIEW_URL = f"{BASE_URL}/bidding/bid/getBidResultView"
BID_SINGLE_PACKET_RESULT_URL = f"{BASE_URL}/bidding/bid/getSinglePacketResultView"
BID_SCHEDULE_RESULT_URL = f"{BASE_URL}/bidding/bid/getBidResultViewSchedule"
BID_OTHER_DETAILS = f"{BASE_URL}/public-bid-other-details"
BID_CORRIGENDUM_URL = f"{BASE_URL}/bidding/bid/viewCorrigendum"

REQUEST_DELAY_SEC = float(os.getenv("REQUEST_DELAY_SEC", "0.3"))
REQUEST_TIMEOUT_SEC = float(os.getenv("REQUEST_TIMEOUT_SEC", "20"))
CSRF_TTL_SEC = 900  # GeM csrf_gem_cookie Max-Age is 1200s
DIR_CACHE_TTL_SEC = 1800
DETAIL_CACHE_TTL_SEC = 300

_cache_lock = threading.Lock()
_mem_cache: dict[str, tuple[float, Any]] = {}


def _cache_get(key: str, ttl: float) -> Any | None:
    with _cache_lock:
        entry = _mem_cache.get(key)
        if entry and (time.monotonic() - entry[0]) < ttl:
            return entry[1]
    return None


def _cache_set(key: str, val: Any) -> Any:
    with _cache_lock:
        _mem_cache[key] = (time.monotonic(), val)
    return val


def compact_bid(bid: dict[str, Any]) -> dict[str, Any]:
    """Return a concise, high-signal bid dict for LLM context efficiency."""
    keys = (
        "bid_no", "bid_id", "title", "quantity", "start_date", "end_date",
        "ministry", "buyer_org", "bid_type", "status", "eval_stage",
        "detail_url", "is_relevant", "is_high_value", "is_rc_bid",
    )
    out = {k: bid[k] for k in keys if bid.get(k) not in (None, "", False)}
    if bid.get("boq_title") and bid["boq_title"] != bid.get("title"):
        out["boq_title"] = bid["boq_title"]
    if bid.get("matched_keywords"):
        out["matched_keywords"] = bid["matched_keywords"]
    trk = bid.get("tracking")
    if isinstance(trk, dict) and (trk.get("stage") not in (None, "", "new") or trk.get("notes")):
        out["tracking"] = trk
    return out

# Default drone/UAV keywords (used when no custom watchlists are configured)
VORTEX_KEYWORDS = [
    "drone", "uav", "unmanned aerial", "unmanned aircraft",
    "quadcopter", "hexacopter", "octocopter",
    "surveillance drone", "isr drone", "fpv",
    "loitering munition", "swarm",
    "aerial surveillance", "uas", "rpas",
    "vtol", "fixed wing drone",
]

EVAL_STAGE_MAP = {
    0: "Not Evaluated",
    1: "Technical Evaluation",
    2: "Financial Evaluation",
    3: "Bid Award",
}

PIPELINE_STAGES = [
    "new",
    "reviewing",
    "shortlisted",
    "preparing",
    "submitted",
    "won",
    "lost",
    "archived",
]

# Valid filter enums matching bidplus.gem.gov.in frontend
VALID_BID_STATUS_TYPES = {"ongoing_bids", "bidrastatus", "cancelled_bids", "all_bids"}
VALID_BY_TYPES = {
    "all", "all_type", "product", "service", "bidToRA",
    "custom", "boq", "rcbid", "gt", "lt", "st",
}
VALID_EVAL_STATUSES = {"", "tech_evaluated", "fin_evaluated", "bid_awarded"}
VALID_SORT_OPTIONS = {
    "Bid-End-Date-Oldest",
    "Bid-End-Date-Latest",
    "Bid-Start-Date-Latest",
    "Bid-Start-Date-Oldest",
}

# ─── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("gem")


# ─── Exceptions ────────────────────────────────────────────────────────────────

class GeMConnectionError(RuntimeError):
    """Raised when the GeM portal cannot be reached or refuses connections."""


class GeMAPIError(RuntimeError):
    """Raised when the GeM API returns an unexpected error response."""


# ─── MongoDB ───────────────────────────────────────────────────────────────────

def get_mongo_client() -> MongoClient:
    """Create and return a MongoDB client from env config."""
    uri = os.getenv("MONGODB_URI", "mongodb://localhost:27017")
    client = MongoClient(uri, serverSelectionTimeoutMS=3000)
    try:
        client.admin.command("ping")
        log.info("Connected to MongoDB")
    except ConnectionFailure as e:
        log.error(f"MongoDB connection failed: {e}")
        raise
    return client


def get_db(client: MongoClient = None):
    """Get the GeM database and ensure indexes on bids, watchlists, and profiles."""
    if client is None:
        client = get_mongo_client()
    db_name = os.getenv("MONGODB_DB", "gem_mcp")
    db = client[db_name]

    bids = db.bids
    bids.create_index("bid_no", unique=True)
    bids.create_index("end_date_iso", sparse=True)
    bids.create_index("start_date_iso", sparse=True)
    bids.create_index("status")
    bids.create_index("is_relevant")
    bids.create_index("ministry")
    bids.create_index("buyer_org")
    bids.create_index("scraped_at")
    bids.create_index("tracking.stage", sparse=True)
    try:
        bids.create_index([("title", "text"), ("ministry", "text"), ("buyer_org", "text")])
    except Exception:
        # Text index may already exist with different options in older DBs
        pass

    db.watchlists.create_index("name", unique=True)
    return db


# ─── Thread-Safe HTTP Session + CSRF ───────────────────────────────────────────

_thread_local = threading.local()


def get_proxy_config() -> dict[str, str] | None:
    """Return requests proxies dict if GEM_PROXY_URL is configured."""
    proxy_url = os.getenv("GEM_PROXY_URL", "").strip()
    if not proxy_url:
        return None
    return {"http": proxy_url, "https": proxy_url}


def make_session() -> requests.Session:
    """Return a requests.Session configured with browser headers and optional proxy."""
    s = requests.Session()
    s.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-IN,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Connection": "keep-alive",
        "Referer": BASE_URL,
    })
    proxies = get_proxy_config()
    if proxies:
        s.proxies.update(proxies)
    return s


def get_thread_session() -> requests.Session:
    """Return a thread-local requests.Session so concurrent requests stay isolated."""
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = make_session()
        _thread_local.session = sess
        _thread_local.csrf_token = ""
        _thread_local.csrf_ts = 0.0
    return sess


def _connection_error_hint(exc: Exception) -> str:
    msg = str(exc)
    if "111" in msg or "Connection refused" in msg or "NewConnectionError" in msg:
        return (
            f"Connection to bidplus.gem.gov.in was refused ({exc}). "
            "GeM blocks many non-Indian datacenter IPs (such as Render Singapore). "
            "Fix by setting GEM_PROXY_URL to an Indian HTTP/HTTPS/SOCKS5 proxy, "
            "deploying in India, or pushing local scrapes via gem_runner.py / /api/ingest."
        )
    return f"Network error reaching GeM portal: {exc}"


def refresh_csrf(session: requests.Session, force: bool = False, page_url: str = ALL_BIDS_PAGE) -> str:
    """Visit GeM bids page to obtain/refresh csrf_gem_cookie with TTL caching."""
    now = time.monotonic()
    if not force and session is getattr(_thread_local, "session", None):
        cached = getattr(_thread_local, "csrf_token", "")
        cached_ts = getattr(_thread_local, "csrf_ts", 0.0)
        if cached and (now - cached_ts) < CSRF_TTL_SEC:
            return cached

    try:
        r = session.get(page_url, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        token = session.cookies.get("csrf_gem_cookie", "")
        if not token:
            # Fallback: extract csrf_bd_gem_nk from inline script
            m = re.search(r"csrf_bd_gem_nk['\"]?\s*[:=]\s*['\"]([a-f0-9]{16,64})['\"]", r.text)
            if m:
                token = m.group(1)
        if not token:
            raise GeMAPIError("GeM page loaded but no CSRF token was returned")
        if session is getattr(_thread_local, "session", None):
            _thread_local.csrf_token = token
            _thread_local.csrf_ts = now
        return token
    except requests.RequestException as e:
        log.error(f"Failed to refresh CSRF: {e}")
        raise GeMConnectionError(_connection_error_hint(e)) from e


# ─── Core Solr / AJAX API Calls ────────────────────────────────────────────────

def fetch_bids_api(
    session: requests.Session,
    csrf_token: str,
    page: int | None = None,
    search_keyword: str = "",
    search_type: str = "fullText",
    bid_status: str = "ongoing_bids",
    by_type: str = "all",
    eval_status: str = "",
    high_value_only: bool = False,
    end_date_from: str = "",
    end_date_to: str = "",
    sort: str = "Bid-End-Date-Oldest",
    retries: int = 2,
) -> dict[str, Any]:
    """Call GeM /all-bids-data AJAX endpoint with full filter support."""
    if search_type == "contains":
        search_type = "fullText"
    if bid_status not in VALID_BID_STATUS_TYPES:
        bid_status = "ongoing_bids"
    if by_type not in VALID_BY_TYPES:
        by_type = "all"
    if sort not in VALID_SORT_OPTIONS:
        sort = "Bid-End-Date-Latest" if bid_status == "bidrastatus" else "Bid-End-Date-Oldest"

    postdata: dict[str, Any] = {}
    if page is not None and page > 1:
        postdata["page"] = page

    postdata["param"] = {
        "searchBid": search_keyword,
        "searchType": search_type,
    }
    flt: dict[str, Any] = {
        "sort": sort,
        "bidStatusType": bid_status,
        "byType": by_type,
    }
    if high_value_only:
        flt["highBidValue"] = "highvalue"
    if bid_status == "bidrastatus" and eval_status in VALID_EVAL_STATUSES and eval_status:
        flt["byStatus"] = eval_status
    if end_date_from and end_date_to:
        flt["byEndDate"] = {"from": end_date_from, "to": end_date_to}

    postdata["filter"] = flt

    payload = {
        "payload": json.dumps(postdata),
        "csrf_bd_gem_nk": csrf_token,
    }
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Referer": ALL_BIDS_PAGE,
    }

    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            r = session.post(ALL_BIDS_DATA, data=payload, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
            if r.status_code == 404:
                # GeM returns HTTP 404 when a search or filter matches 0 bids
                return {"numFound": 0, "start": 0, "docs": []}

            if r.status_code == 403:
                log.warning("Got 403 from GeM API, refreshing CSRF token...")
                csrf_token = refresh_csrf(session, force=True)
                payload["csrf_bd_gem_nk"] = csrf_token
                continue

            r.raise_for_status()
            data = r.json()
            if data.get("code") == 200:
                response = data.get("response", {}).get("response", {})
                return {
                    "numFound": response.get("numFound", 0),
                    "start": response.get("start", 0),
                    "docs": response.get("docs", []),
                }
            raise GeMAPIError(f"GeM API returned code {data.get('code')}: {data.get('message', '')}")
        except (requests.ConnectionError, requests.Timeout) as e:
            # Fail fast on connection refused instead of burning retries across keywords
            if "111" in str(e) or "Connection refused" in str(e):
                raise GeMConnectionError(_connection_error_hint(e)) from e
            last_err = e
            log.warning(f"Attempt {attempt}/{retries} failed: {e}")
            if attempt < retries:
                time.sleep(min(REQUEST_DELAY_SEC * attempt, 3.0))
        except requests.RequestException as e:
            last_err = e
            log.warning(f"Attempt {attempt}/{retries} HTTP error: {e}")
            if attempt < retries:
                time.sleep(min(REQUEST_DELAY_SEC * attempt, 3.0))
        except json.JSONDecodeError as e:
            raise GeMAPIError(f"Invalid JSON from GeM API: {e}") from e

    raise GeMConnectionError(_connection_error_hint(last_err or RuntimeError("Unknown GeM request error")))


def fetch_advance_search_api(
    session: requests.Session,
    csrf_token: str,
    search_mode: str,
    params: dict[str, Any],
    page: int = 1,
    retries: int = 2,
) -> dict[str, Any]:
    """Call GeM /search-bids advance search endpoint.

    search_mode: "bidNumber" | "ministry-search" | "con" | "boq"
    """
    payload_obj: dict[str, Any] = {"searchType": search_mode, "page": max(1, page)}
    payload_obj.update(params)

    payload = {
        "payload": json.dumps(payload_obj),
        "csrf_bd_gem_nk": csrf_token,
    }
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Referer": ADVANCE_SEARCH_PAGE,
    }

    for attempt in range(1, retries + 1):
        try:
            r = session.post(SEARCH_BIDS_DATA, data=payload, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
            if r.status_code == 404:
                return {"numFound": 0, "start": 0, "docs": []}
            if r.status_code == 403:
                csrf_token = refresh_csrf(session, force=True, page_url=ADVANCE_SEARCH_PAGE)
                payload["csrf_bd_gem_nk"] = csrf_token
                continue
            r.raise_for_status()
            data = r.json()
            if data.get("code") == 200:
                response = data.get("response", {}).get("response", {})
                return {
                    "numFound": response.get("numFound", 0),
                    "start": response.get("start", 0),
                    "docs": response.get("docs", []),
                }
            raise GeMAPIError(f"GeM advance search returned code {data.get('code')}: {data.get('message', '')}")
        except (requests.ConnectionError, requests.Timeout) as e:
            if "111" in str(e) or "Connection refused" in str(e):
                raise GeMConnectionError(_connection_error_hint(e)) from e
            if attempt >= retries:
                raise GeMConnectionError(_connection_error_hint(e)) from e
            time.sleep(min(REQUEST_DELAY_SEC * attempt, 3.0))
        except json.JSONDecodeError as e:
            raise GeMAPIError(f"Invalid JSON from GeM advance search: {e}") from e

    raise GeMAPIError("GeM advance search failed after retries")


# ─── Solr Document Parser ──────────────────────────────────────────────────────

def _unwrap(val: Any) -> Any:
    """Unwrap Solr single-element arrays."""
    if isinstance(val, list):
        return val[0] if len(val) == 1 else ("" if len(val) == 0 else val)
    return val if val is not None else ""


def _parse_solr_dt(dt_str: str) -> tuple[str, str]:
    """Return (display 'DD-MM-YYYY HH:MM', iso 'YYYY-MM-DDTHH:MM:SSZ')."""
    if not dt_str:
        return "", ""
    try:
        dt = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        return dt.strftime("%d-%m-%Y %H:%M"), dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, AttributeError):
        return str(dt_str), str(dt_str)


def parse_solr_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Convert a Solr document from GeM API into a normalized bid dict."""
    bid_no = str(_unwrap(doc.get("b_bid_number", "")))
    bid_id = str(_unwrap(doc.get("b_id", doc.get("id", ""))))

    # Bid type & document URL matching GeM frontend JS
    bid_type_code = _unwrap(doc.get("b_bid_type", 1))
    b_type = _unwrap(doc.get("b_type", 0))
    b_eval_type = _unwrap(doc.get("b_eval_type", 0)) or 0
    try:
        bid_type_code_int = int(bid_type_code)
    except (TypeError, ValueError):
        bid_type_code_int = 1
    try:
        b_eval_type_int = int(b_eval_type)
    except (TypeError, ValueError):
        b_eval_type_int = 0

    if bid_type_code_int == 5:
        bid_type = "Direct RA"
        detail_url = f"{DIRECT_RA_DOC_URL}/{bid_id}" if bid_id else ""
    elif bid_type_code_int == 2:
        bid_type = "RA"
        if b_eval_type_int > 0:
            detail_url = f"{RA_SCHEDULES_URL}/{bid_id}" if bid_id else ""
        else:
            detail_url = f"{RA_DOC_URL}/{bid_id}" if bid_id else ""
    elif b_type == 1 or bid_type_code_int == 3:
        bid_type = "Service BID"
        detail_url = f"{BID_DETAIL_URL}/{bid_id}" if bid_id else ""
    else:
        bid_type = "BID"
        detail_url = f"{BID_DETAIL_URL}/{bid_id}" if bid_id else ""

    # Dates: GeM uses final_start_date_sort and final_end_date_sort
    end_raw = str(_unwrap(doc.get("final_end_date_sort", "")))
    start_raw = str(_unwrap(doc.get("final_start_date_sort", "")) or _unwrap(doc.get("b_start_date_sort", "")))
    start_display, start_iso = _parse_solr_dt(start_raw)
    end_display, end_iso = _parse_solr_dt(end_raw)

    # Status & evaluation stage matching GeM frontend JS
    b_status_raw = _unwrap(doc.get("b_status", 1))
    buyer_status_raw = _unwrap(doc.get("b_buyer_status", 0))
    ra_buyer_status_raw = _unwrap(doc.get("ra_b_buyer_status", ""))

    try:
        b_status_int = int(b_status_raw) if b_status_raw != "" else 1
    except (TypeError, ValueError):
        b_status_int = 1
    try:
        buyer_status_int = int(buyer_status_raw) if buyer_status_raw != "" else 0
    except (TypeError, ValueError):
        buyer_status_int = 0

    eval_stage = EVAL_STAGE_MAP.get(buyer_status_int, "Not Evaluated")

    now_utc = datetime.now(timezone.utc)
    end_dt = None
    if end_iso:
        try:
            end_dt = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
        except ValueError:
            end_dt = None

    if b_status_int in (3, 5):
        status = "cancelled"
    elif buyer_status_int == 3 or str(ra_buyer_status_raw) == "3":
        status = "awarded"
    elif b_status_int == 2:
        status = "awarded" if buyer_status_int >= 3 else "closed"
    elif end_dt is not None and end_dt <= now_utc:
        status = "closed"
    else:
        status = "open"

    short_title = str(_unwrap(doc.get("b_category_name", "")))
    full_cat = str(_unwrap(doc.get("bd_category_name", "")))
    boq_title = str(_unwrap(doc.get("bbt_title", "")))
    title = short_title or full_cat or boq_title

    is_single_packet = bool(_unwrap(doc.get("ba_is_single_packet", 0)))
    if not bid_id:
        result_url = ""
    elif is_single_packet:
        result_url = f"{BID_SINGLE_PACKET_RESULT_URL}/{bid_id}"
    elif b_eval_type_int > 0:
        result_url = f"{BID_SCHEDULE_RESULT_URL}/{bid_id}"
    else:
        result_url = f"{BID_RESULT_VIEW_URL}/{bid_id}"

    return {
        "bid_no": bid_no,
        "bid_id": bid_id,
        "title": title,
        "full_category": full_cat,
        "boq_title": boq_title,
        "category_id": str(_unwrap(doc.get("b_cat_id", ""))),
        "quantity": str(_unwrap(doc.get("b_total_quantity", ""))),
        "uom": "",
        "start_date": start_display,
        "end_date": end_display,
        "start_date_iso": start_iso,
        "end_date_iso": end_iso,
        "ministry": str(_unwrap(doc.get("ba_official_details_minName", ""))),
        "buyer_org": str(_unwrap(doc.get("ba_official_details_deptName", ""))),
        "bid_type": bid_type,
        "bid_type_code": bid_type_code_int,
        "b_eval_type": b_eval_type_int,
        "is_single_packet": is_single_packet,
        "status": status,
        "eval_stage": eval_stage,
        "buyer_status_code": buyer_status_int,
        "detail_url": detail_url,
        "result_url": result_url,
        "is_bunch": bool(_unwrap(doc.get("b_is_bunch", 0))),
        "is_high_value": bool(_unwrap(doc.get("is_high_value", False))),
        "is_rc_bid": bool(_unwrap(doc.get("is_rc_bid", 0))),
        "is_global_tender": bool(_unwrap(doc.get("ba_is_global_tendering", 0))),
        "is_limited_tender": bool(_unwrap(doc.get("ba_is_limited_tendering", 0))),
        "is_custom_item": bool(_unwrap(doc.get("b_is_custom_item", 0))),
        "bid_to_ra": bool(_unwrap(doc.get("b_bid_to_ra", 0))),
        "parent_bid_no": str(_unwrap(doc.get("b_bid_number_parent", ""))),
        "parent_bid_id": str(_unwrap(doc.get("b_id_parent", ""))),
        "scraped_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── Search & Discovery ────────────────────────────────────────────────────────

def search_bids(
    session: requests.Session,
    keyword: str,
    search_type: str = "fullText",
    max_results: int = 50,
    bid_status: str = "ongoing_bids",
    by_type: str = "all",
    eval_status: str = "",
    high_value_only: bool = False,
    end_date_from: str = "",
    end_date_to: str = "",
    sort: str = "Bid-End-Date-Oldest",
) -> list[dict[str, Any]]:
    """Search bids on GeM /all-bids-data with full filters."""
    log.info(f"Searching GeM for '{keyword}' (status={bid_status}, type={by_type})")
    csrf = refresh_csrf(session)

    all_bids: list[dict[str, Any]] = []
    page = 1
    pages_needed = max(1, (max_results + 9) // 10)

    while len(all_bids) < max_results and page <= pages_needed:
        result = fetch_bids_api(
            session,
            csrf,
            page=page if page > 1 else None,
            search_keyword=keyword,
            search_type=search_type,
            bid_status=bid_status,
            by_type=by_type,
            eval_status=eval_status,
            high_value_only=high_value_only,
            end_date_from=end_date_from,
            end_date_to=end_date_to,
            sort=sort,
        )
        docs = result.get("docs", [])
        if not docs:
            break

        for doc in docs:
            bid = parse_solr_doc(doc)
            if bid["bid_no"]:
                all_bids.append(bid)

        total = result.get("numFound", 0)
        if len(all_bids) >= total or len(all_bids) >= max_results:
            break

        page += 1
        if REQUEST_DELAY_SEC > 0:
            time.sleep(REQUEST_DELAY_SEC)

    return all_bids[:max_results]


def advance_search_bids(
    session: requests.Session,
    bid_no: str = "",
    category: str = "",
    ministry: str = "",
    buyer_state: str = "",
    organization: str = "",
    department: str = "",
    consignee_state: str = "",
    consignee_city: str = "",
    boq_title: str = "",
    bid_value: str = "",
    end_date_from: str = "",
    end_date_to: str = "",
    max_results: int = 30,
) -> dict[str, Any]:
    """Run an advanced multi-attribute search on GeM /search-bids."""
    csrf = refresh_csrf(session, page_url=ADVANCE_SEARCH_PAGE)

    if bid_no or category:
        search_mode = "bidNumber"
        params = {
            "bidNumber": bid_no,
            "category": category,
            "bidEndFrom": end_date_from,
            "bidEndTo": end_date_to,
        }
    elif ministry or buyer_state or organization or department:
        search_mode = "ministry-search"
        params = {
            "ministry": ministry,
            "buyerState": buyer_state,
            "organization": organization,
            "department": department,
            "bidEndFromMin": end_date_from,
            "bidEndToMin": end_date_to,
        }
    elif consignee_state or consignee_city:
        search_mode = "con"
        params = {
            "state_name_con": consignee_state,
            "city_name_con": consignee_city,
            "bidEndFromCon": end_date_from,
            "bidEndToCon": end_date_to,
        }
    elif boq_title:
        search_mode = "boq"
        params = {
            "boqtitle_con": boq_title,
            "bidvalue": bid_value,
            "bidEndFromBoq": end_date_from,
            "bidEndToBoq": end_date_to,
        }
    else:
        raise ValueError(
            "Provide at least one filter: bid_no, category, ministry, buyer_state, "
            "consignee_state, or boq_title."
        )

    all_bids: list[dict[str, Any]] = []
    num_found = 0
    pages_needed = max(1, (max_results + 9) // 10)
    for page in range(1, pages_needed + 1):
        result = fetch_advance_search_api(session, csrf, search_mode, params, page=page)
        num_found = result.get("numFound", 0)
        docs = result.get("docs", [])
        if not docs:
            break
        for doc in docs:
            bid = parse_solr_doc(doc)
            if bid["bid_no"]:
                all_bids.append(bid)
        if len(all_bids) >= num_found or len(all_bids) >= max_results:
            break
        if REQUEST_DELAY_SEC > 0:
            time.sleep(REQUEST_DELAY_SEC)

    return {
        "search_mode": search_mode,
        "total_available": num_found,
        "bids": all_bids[:max_results],
    }


def crawl_all_bids(
    session: requests.Session,
    max_pages: int = 5,
    bid_status: str = "ongoing_bids",
    by_type: str = "all",
) -> list[dict[str, Any]]:
    """Crawl paginated bid listings from GeM /all-bids-data."""
    csrf = refresh_csrf(session)
    all_bids: list[dict[str, Any]] = []

    for page in range(1, max_pages + 1):
        result = fetch_bids_api(
            session,
            csrf,
            page=page if page > 1 else None,
            bid_status=bid_status,
            by_type=by_type,
        )
        docs = result.get("docs", [])
        if not docs:
            break
        for doc in docs:
            bid = parse_solr_doc(doc)
            if bid["bid_no"]:
                all_bids.append(bid)
        if page >= max_pages:
            break
        if REQUEST_DELAY_SEC > 0:
            time.sleep(REQUEST_DELAY_SEC)

    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for b in all_bids:
        if b["bid_no"] not in seen:
            seen.add(b["bid_no"])
            unique.append(b)
    return unique


def crawl_keyword_list(
    session: requests.Session,
    keywords: list[str] | None = None,
    max_per_keyword: int = 20,
    bid_status: str = "ongoing_bids",
) -> list[dict[str, Any]]:
    """Search across a list of keywords concurrently; fails fast on GeMConnectionError."""
    kw_list = keywords or VORTEX_KEYWORDS
    if not kw_list:
        return []

    # Warm CSRF once on caller session so connection blocks fail fast before fanning out
    refresh_csrf(session)

    all_bids: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _search_one(kw: str) -> list[dict[str, Any]]:
        s = get_thread_session()
        return search_bids(s, kw, max_results=max_per_keyword, bid_status=bid_status)

    with ThreadPoolExecutor(max_workers=min(3, len(kw_list))) as pool:
        futures = {pool.submit(_search_one, kw): kw for kw in kw_list}
        for fut in as_completed(futures):
            bids = fut.result()
            for b in bids:
                if b["bid_no"] not in seen:
                    seen.add(b["bid_no"])
                    all_bids.append(b)

    return all_bids


def crawl_vortex_bids(session: requests.Session, max_per_keyword: int = 20) -> list[dict[str, Any]]:
    """Backward-compatible wrapper for drone/UAV keyword crawl."""
    return crawl_keyword_list(session, keywords=VORTEX_KEYWORDS, max_per_keyword=max_per_keyword)


# ─── Directory Lookups (Ministries, States, Orgs, Depts, Cities) ───────────────

def fetch_directory(
    session: requests.Session,
    directory_type: str,
    ministry: str = "",
    buyer_state: str = "",
    organization: str = "",
    state_name: str = "",
) -> Any:
    """Fetch official GeM buyer/location directory values (cached 30 min)."""
    dtype = directory_type.lower().strip()
    cache_key = f"dir:{dtype}:{ministry}:{buyer_state}:{organization}:{state_name}"
    cached = _cache_get(cache_key, DIR_CACHE_TTL_SEC)
    if cached is not None:
        return cached

    csrf = refresh_csrf(session, page_url=ADVANCE_SEARCH_PAGE)
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Referer": ADVANCE_SEARCH_PAGE,
    }
    try:
        if dtype == "ministries":
            r = session.post(MINISTRY_LIST_URL, data={"csrf_bd_gem_nk": csrf}, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
            r.raise_for_status()
            return _cache_set(cache_key, r.json().get("data", {}).get("MinistryList", []))
        if dtype == "states":
            r = session.post(STATE_LIST_URL, data={"csrf_bd_gem_nk": csrf}, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
            r.raise_for_status()
            return _cache_set(cache_key, r.json().get("data", []))
        if dtype == "organizations":
            r = session.post(
                ORG_LIST_URL,
                data={"ministry": ministry, "buyer_state": buyer_state, "csrf_bd_gem_nk": csrf},
                headers=headers,
                timeout=REQUEST_TIMEOUT_SEC,
            )
            r.raise_for_status()
            return _cache_set(cache_key, r.json())
        if dtype == "departments":
            r = session.post(
                DEPT_LIST_URL,
                data={
                    "ministry": ministry,
                    "buyer_state": buyer_state,
                    "organization": organization,
                    "csrf_bd_gem_nk": csrf,
                },
                headers=headers,
                timeout=REQUEST_TIMEOUT_SEC,
            )
            r.raise_for_status()
            return _cache_set(cache_key, r.json())
        if dtype == "cities":
            r = session.post(
                CITY_LIST_URL,
                data={"state_name": state_name, "csrf_bd_gem_nk": csrf},
                headers=headers,
                timeout=REQUEST_TIMEOUT_SEC,
            )
            r.raise_for_status()
            return _cache_set(cache_key, r.json().get("data", []))
        raise ValueError("directory_type must be one of: ministries, states, organizations, departments, cities")
    except requests.RequestException as e:
        raise GeMConnectionError(_connection_error_hint(e)) from e


# ─── PDF Bid Document, Corrigendums, & Results ─────────────────────────────────

def resolve_bid_id(
    session: requests.Session,
    bid_no: str = "",
    detail_url: str = "",
    bid_id: str = "",
    db=None,
) -> tuple[str, str, int]:
    """Resolve (bid_id, detail_url, bid_type_code) from args, DB, or live GeM search."""
    bid_type_code = 1
    if bid_no and db is not None:
        stored = get_bid_by_number(db, bid_no)
        if stored:
            bid_id = bid_id or stored.get("bid_id", "")
            detail_url = detail_url or stored.get("detail_url", "")
            bid_type_code = stored.get("bid_type_code", 1)

    if not bid_id and detail_url:
        m = re.search(r"/(\d+)(?:[/?#]|$)", detail_url)
        if m:
            bid_id = m.group(1)

    if not bid_id and bid_no:
        target_no = bid_no.strip().upper()
        # 1. Primary lookup via /all-bids-data with bid_status="all_bids" (finds ongoing, RA, AND awarded bids)
        try:
            found = search_bids(
                session,
                keyword=bid_no.strip(),
                search_type="exact",
                max_results=5,
                bid_status="all_bids",
            )
            for b in found:
                if b["bid_no"].upper() == target_no or target_no in b["bid_no"].upper():
                    bid_id = b.get("bid_id", "")
                    detail_url = detail_url or b.get("detail_url", "")
                    bid_type_code = b.get("bid_type_code", 1)
                    break
        except Exception as e:
            log.debug(f"Live bid_id lookup via all-bids-data failed: {e}")

        # 2. Fallback to /search-bids advance search
        if not bid_id:
            try:
                adv = advance_search_bids(session, bid_no=bid_no, max_results=3)
                for b in adv.get("bids", []):
                    if b["bid_no"].upper() == target_no or target_no in b["bid_no"].upper():
                        bid_id = b.get("bid_id", "")
                        detail_url = detail_url or b.get("detail_url", "")
                        bid_type_code = b.get("bid_type_code", 1)
                        break
            except Exception as e:
                log.debug(f"Live bid_id lookup via advance_search failed: {e}")

    if not detail_url and bid_id:
        detail_url = f"{BID_DETAIL_URL}/{bid_id}"

    return bid_id, detail_url, bid_type_code


def _clean_pdf_text(raw: str) -> str:
    """Collapse excessive vertical whitespace produced by bilingual GeM PDF glyphs."""
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in raw.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def parse_bid_pdf_bytes(pdf_bytes: bytes, bid_no: str = "", detail_url: str = "") -> dict[str, Any]:
    """Parse a GeM Bid/RA PDF into structured eligibility, commercial, consignee, and ATC fields."""
    reader = PdfReader(io.BytesIO(pdf_bytes))
    page_texts: list[str] = []
    embedded_links: list[dict[str, Any]] = []

    for idx, page in enumerate(reader.pages, 1):
        txt = page.extract_text() or ""
        page_texts.append(_clean_pdf_text(txt))
        annots = page.get("/Annots")
        if annots:
            for a in annots:
                try:
                    obj = a.get_object()
                    uri = obj.get("/A", {}).get("/URI")
                    if uri:
                        embedded_links.append({"page": idx, "url": str(uri)})
                except Exception:
                    continue

    full_text = "\n".join(page_texts)
    flat_text = " ".join(full_text.split())

    def _find(pattern: str, flags: int = re.I) -> str:
        m = re.search(pattern, flat_text, flags)
        if not m:
            return ""
        return next((g.strip() for g in m.groups() if g is not None), "")

    # Identify embedded specification, ATC, and GTC links
    buyer_spec_urls = [l["url"] for l in embedded_links if "SpecificationDocument" in l["url"] or "buyer_documents" in l["url"]]
    gtc_urls = [l["url"] for l in embedded_links if "/gtc/" in l["url"]]
    om_ppd_urls = [l["url"] for l in embedded_links if "downloadOmppdfile" in l["url"]]

    parsed_bid_no = _find(r"Bid\s*Number\s*:\s*(GEM/\d{4}/[BR]/\d+)") or bid_no
    dated = _find(r"Dated\s*:\s*(\d{2}-\d{2}-\d{4})")
    end_dt = _find(r"Bid\s*End\s*Date/Time\s+(\d{2}-\d{2}-\d{4}\s+\d{2}:\d{2}:\d{2})")
    open_dt = _find(r"Bid\s*Opening\s*Date/Time\s+(\d{2}-\d{2}-\d{4}\s+\d{2}:\d{2}:\d{2})")
    offer_validity = _find(r"Bid\s*Offer\s*Validity\s*\(From\s*End\s*Date\)\s+(\d+)\s*\(Days\)")
    ministry = _find(r"Ministry/State\s*Name\s+([A-Za-z0-9 &.,()-]+?)(?=\s*(?:\x01|विभाग|Department\s*Name))")

    dept = _find(r"Department\s*Name\s+([A-Za-z0-9 &.,()-]+?)(?:\s+[^\x00-\x7F]|\s+Organisation\s*Name)")
    org = _find(r"Organisation\s*Name\s+([A-Za-z0-9 &.,()-]+?)(?:\s+[^\x00-\x7F]|\s+Office\s*Name)")
    hod_email = _find(r"HOD\s*Email\s*id\s*:\s*([^\s]+)")
    buyer_email = _find(r"Buyer\s*Email\s*id\s*:\s*([^\s]+)")
    total_qty = _find(r"Total\s*Quantity\s+(\d+)")
    item_cat = _find(r"Item\s*Category\s+(.+?)(?:\s+[^\x00-\x7F]|\s+GeMARPTS|\s+Minimum\s*Average)")

    bidder_turnover = _find(r"(?:Minimum\s*Average\s*Annual\s*Turnover\s*of\s*the\s*bidder|Bidder\s*Turnover)\s*\([^)]+\)\s+(\d+(?:\.\d+)?\s*Lakh(?:\s*\(s\))?)")
    oem_turnover = _find(r"OEM\s*Average\s*Turnover\s*\([^)]+\)\s+(\d+(?:\.\d+)?\s*Lakh(?:\s*\(s\))?)")
    past_exp_years = _find(r"Years\s*of\s*Past\s*Experience\s*Required\s*for\s*same/similar\s*service\s+(\d+\s*Year\s*\(s\))")
    past_perf_pct = _find(r"Past\s*Performance\s+(\d+\s*%)")
    mse_relax = _find(r"MSE\s*Relaxation\s*for\s*Years\s*[Oo]f\s*Experience\s*and\s*Turnover\s+(Yes(?:\s*\|\s*[^/]+?)?|No)\b")
    startup_relax = _find(r"Startup\s*Relaxation\s*for\s*Years\s*[Oo]f\s*Experience\s*and\s*Turnover\s+(Yes(?:\s*\|\s*[^/]+?)?|No)\b")

    docs_raw = _find(r"Document\s*required\s*from\s*seller\s+(.+?)(?:\s*\*In\s*case|\s+[^\x00-\x7F]|\s+Bid\s*to\s*RA)")
    documents_required = [d.strip() for d in docs_raw.split(",") if d.strip()] if docs_raw else []

    bid_to_ra = _find(r"Bid\s*to\s*RA\s*enabled\s+(Yes|No)")
    type_of_bid = _find(r"Type\s*of\s*Bid\s+((?:Two|Single)\s*Packet\s*Bid)")
    tech_clarification = _find(r"Time\s*allowed\s*for\s*Technical\s*Clarifications[^0-9]*(\d+\s*Days?)")

    emd_amount = _find(r"EMD\s*Amount\s+(\d+(?:,\d+)*(?:\.\d+)?)")
    emd_required = "No" if re.search(r"EMD\s*Detail[^/]*Required\s+No", flat_text, re.I) else ("Yes" if emd_amount else _find(r"EMD\s*Detail\s+.*?Required\s+(Yes|No)"))
    advisory_bank = _find(r"Advisory\s*Bank\s+([A-Za-z0-9 &.-]+?)(?:\s+[^\x00-\x7F]|\s+EMD|\s+ePBG)")

    epbg_pct = _find(r"ePBG\s*Percentage\s*\(%\)\s+(\d+(?:\.\d+)?)")
    epbg_months = _find(r"Duration\s*of\s*ePBG\s*required\s*\(Months\)\s+(\d+)")
    epbg_required = "No" if re.search(r"ePBG\s*Detail[^/]*Required\s+No", flat_text, re.I) else ("Yes" if epbg_pct else _find(r"ePBG\s*Detail\s+.*?Required\s+(Yes|No)"))

    mii_pref = _find(r"MII\s*Purchase\s*Preference\s+(Yes|No)") or _find(r"MII\s*Compliance\s+(Yes|No)")
    mse_pref = _find(r"MSE\s*Purchase\s*Preference\s+(Yes|No)")
    eval_method = _find(r"Evaluation\s*Method\s+([A-Za-z0-9 ()-]+?)(?:\s+[^\x00-\x7F]|\s+EMD|\s+Total\s*value)")
    estimated_val = _find(r"Estimated\s*Bid\s*Value\s+(\d+(?:,\d+)*(?:\.\d+)?)")

    # Extract Buyer Added ATC section, excluding GeM's printed Disclaimer boilerplate
    atc_idx = flat_text.find("Buyer Added Bid Specific Terms and Conditions")
    atc_text = ""
    if atc_idx != -1:
        end_candidates = [
            pos for pos in (
                flat_text.find("Disclaimer The Additional Terms and Conditions", atc_idx),
                flat_text.find("/Disclaimer", atc_idx),
                flat_text.find("This Bid is also governed by the General Terms and Conditions", atc_idx),
            )
            if pos != -1
        ]
        end_atc = min(end_candidates) if end_candidates else atc_idx + 6000
        atc_text = flat_text[atc_idx:end_atc].strip()

    # Extract Consignees / Delivery Days rows if present
    consignees: list[dict[str, str]] = []
    cons_idx = flat_text.find("Consignees/Reporting Officer and Quantity")
    if cons_idx != -1:
        cons_end = flat_text.find("Buyer Added Bid Specific Terms and Conditions", cons_idx)
        cons_chunk = flat_text[cons_idx:cons_end if cons_end != -1 else cons_idx + 2000]
        for m_c in re.finditer(r"\b(\d{1,2})\s+(\*{3,}[^0-9]{0,120}?)\s+(\d+)\s+(\d{1,4})\b", cons_chunk):
            consignees.append({
                "sno": m_c.group(1),
                "location": m_c.group(2).strip(),
                "quantity": m_c.group(3),
                "delivery_days": m_c.group(4),
            })

    return {
        "bid_no": parsed_bid_no,
        "detail_url": detail_url,
        "page_count": len(reader.pages),
        "dated": dated,
        "bid_end_datetime": end_dt,
        "bid_opening_datetime": open_dt,
        "offer_validity_days": offer_validity,
        "ministry": ministry,
        "department": dept,
        "organisation": org,
        "hod_email": hod_email,
        "buyer_email": buyer_email,
        "total_quantity": total_qty,
        "item_category": item_cat,
        "estimated_bid_value": estimated_val,
        "evaluation_method": eval_method,
        "type_of_bid": type_of_bid,
        "bid_to_ra_enabled": bid_to_ra,
        "tech_clarification_days": tech_clarification,
        "eligibility": {
            "bidder_turnover": bidder_turnover,
            "oem_turnover": oem_turnover,
            "past_experience_years": past_exp_years,
            "past_performance_pct": past_perf_pct,
            "mse_relaxation": mse_relax,
            "startup_relaxation": startup_relax,
            "documents_required": documents_required,
        },
        "financial": {
            "emd_required": emd_required,
            "emd_amount": emd_amount,
            "advisory_bank": advisory_bank,
            "epbg_required": epbg_required,
            "epbg_percentage": epbg_pct,
            "epbg_duration_months": epbg_months,
        },
        "preferences": {
            "mii_purchase_preference": mii_pref,
            "mse_purchase_preference": mse_pref,
        },
        "links": {
            "buyer_specification_pdfs": buyer_spec_urls,
            "gtc_pdfs": gtc_urls,
            "om_ppd_pdfs": om_ppd_urls,
            "all_embedded_urls": [l["url"] for l in embedded_links],
        },
        "consignees": consignees,
        "atc_section_text": atc_text[:6000],
        "full_text": full_text,
    }


def fetch_bid_corrigendums(session: requests.Session, bid_id: str) -> dict[str, Any]:
    """Fetch corrigendum/representation flags and corrigendum extension details."""
    if not bid_id:
        return {"error": "bid_id is required"}

    other_info: dict[str, Any] = {}
    corrigendums: list[dict[str, str]] = []

    try:
        r_meta = session.get(f"{BID_OTHER_DETAILS}/{bid_id}", timeout=REQUEST_TIMEOUT_SEC)
        if r_meta.status_code == 200:
            data = r_meta.json()
            other_info = data.get("response", {}) or {}
    except (requests.RequestException, ValueError) as e:
        if isinstance(e, requests.ConnectionError) and "111" in str(e):
            raise GeMConnectionError(_connection_error_hint(e)) from e
        log.debug(f"public-bid-other-details failed: {e}")

    try:
        r_corr = session.get(f"{BID_CORRIGENDUM_URL}/{bid_id}", timeout=REQUEST_TIMEOUT_SEC)
        if r_corr.status_code == 200 and r_corr.text.strip():
            soup = BeautifulSoup(r_corr.text, "lxml")
            blocks = soup.select(".border, .panel, .corrigendum, tr, p")
            seen_txt: set[str] = set()
            for blk in blocks:
                txt = " ".join(blk.get_text(" ", strip=True).split())
                if txt and ("Modified On" in txt or "extended" in txt.lower() or "corrigendum" in txt.lower()) and txt not in seen_txt and len(txt) < 1000:
                    seen_txt.add(txt)
                    mod = re.search(r"Modified\s*On:\s*([\d:\-\s]+)", txt)
                    ext = re.search(r"Bid\s*extended\s*to\s*([\d:\-\s]+)", txt, re.I)
                    opn = re.search(r"Bid\s*Opening\s*Date:\s*([\d:\-\s]+)", txt, re.I)
                    corrigendums.append({
                        "modified_on": mod.group(1).strip() if mod else "",
                        "extended_to": ext.group(1).strip() if ext else "",
                        "opening_date": opn.group(1).strip() if opn else "",
                        "summary": txt,
                    })
            if not corrigendums:
                raw_txt = " ".join(soup.get_text(" ", strip=True).split())
                if raw_txt and "No Corrigendum" not in raw_txt:
                    corrigendums.append({"summary": raw_txt[:1500]})
    except requests.RequestException as e:
        if isinstance(e, requests.ConnectionError) and "111" in str(e):
            raise GeMConnectionError(_connection_error_hint(e)) from e
        log.debug(f"viewCorrigendum failed: {e}")

    return {
        "bid_id": bid_id,
        "has_corrigendum": bool(other_info.get("corrigendum") or corrigendums),
        "has_representation": bool(other_info.get("representation")),
        "other_details_raw": other_info,
        "corrigendums": corrigendums,
    }


def fetch_bid_result(session: requests.Session, bid_id: str) -> dict[str, Any]:
    """Scrape Bid/RA evaluation & L1/L2/L3 results (handles two-packet, single-packet, and schedule views)."""
    if not bid_id:
        return {"error": "bid_id is required"}

    candidate_urls = [
        f"{BID_RESULT_VIEW_URL}/{bid_id}",
        f"{BID_SINGLE_PACKET_RESULT_URL}/{bid_id}",
        f"{BID_SCHEDULE_RESULT_URL}/{bid_id}",
    ]
    url = candidate_urls[0]
    html_text = ""
    last_exc: Exception | None = None

    for cand in candidate_urls:
        try:
            r = session.get(cand, timeout=REQUEST_TIMEOUT_SEC)
            if r.status_code == 200 and len(r.text.strip()) > 200:
                url = cand
                html_text = r.text
                break
        except requests.RequestException as e:
            last_exc = e
            if isinstance(e, requests.ConnectionError) and "111" in str(e):
                raise GeMConnectionError(_connection_error_hint(e)) from e

    if not html_text:
        if last_exc is not None:
            raise GeMConnectionError(_connection_error_hint(last_exc)) from last_exc
        return {
            "bid_id": bid_id,
            "result_url": url,
            "bid_status": "",
            "financial_rankings": [],
            "technical_evaluation": [],
            "summary_text": "",
        }

    soup = BeautifulSoup(html_text, "lxml")
    for tag in soup(["header", "footer", "nav", "script", "style"]):
        tag.decompose()

    main_text = " ".join(soup.get_text(" ", strip=True).split())
    bid_status = ""
    m_st = re.search(r"(?:Bid|RA)\s*Status:\s*([A-Za-z ]+?)(?:\s+Quantity:|\s+RA\s+Validity)", main_text)
    if m_st:
        bid_status = m_st.group(1).strip()

    tables_parsed: list[dict[str, Any]] = []
    financial_rankings: list[dict[str, str]] = []
    technical_evaluation: list[dict[str, str]] = []

    for tbl in soup.find_all("table"):
        headers = [c.get_text(" ", strip=True) for c in tbl.find_all("th")]
        rows = []
        for tr in tbl.find_all("tr"):
            cells = [c.get_text(" ", strip=True) for c in tr.find_all("td")]
            if cells:
                rows.append(cells)
        if not rows:
            continue

        tables_parsed.append({"headers": headers, "rows": rows})
        header_joined = " ".join(headers).lower()
        if "rank" in header_joined or "total price" in header_joined:
            for cells in rows:
                row_dict = dict(zip(headers, cells)) if len(headers) == len(cells) else {"cells": cells}
                entry = {
                    "seller_name": row_dict.get("Seller Name", cells[1] if len(cells) > 1 else ""),
                    "offered_item": row_dict.get("Offered Item", cells[2] if len(cells) > 2 else ""),
                    "total_price": row_dict.get("Total Price", cells[3] if len(cells) > 3 else "").replace("`", "INR ").strip(),
                    "rank": row_dict.get("Rank", cells[4] if len(cells) > 4 else ""),
                }
                if "Status" in row_dict:
                    entry["status"] = row_dict["Status"]
                    technical_evaluation.append({
                        "Seller Name": entry["seller_name"],
                        "Status": row_dict["Status"],
                    })
                financial_rankings.append(entry)
        elif "seller" in header_joined or "status" in header_joined or "reason" in header_joined:
            for cells in rows:
                row_dict = dict(zip(headers, cells)) if len(headers) == len(cells) else {"raw": " | ".join(cells)}
                technical_evaluation.append(row_dict)

    out_res: dict[str, Any] = {
        "bid_id": bid_id,
        "result_url": url,
        "bid_status": bid_status,
        "contract_awarded": "View Contract" in main_text,
        "financial_rankings": financial_rankings,
        "technical_evaluation": technical_evaluation,
        "summary_text": main_text[:800],
    }
    if not financial_rankings and not technical_evaluation and tables_parsed:
        out_res["tables"] = tables_parsed[:4]
    return out_res


def fetch_bid_detail(
    session: requests.Session,
    bid_no: str = "",
    detail_url: str = "",
    bid_id: str = "",
    db=None,
    include_full_text: bool = False,
    include_buyer_spec_pdf: bool = False,
) -> dict[str, Any]:
    """Fetch complete bid intelligence in parallel (cached 5 min per bid)."""
    resolved_id, resolved_url, bid_type_code = resolve_bid_id(
        session, bid_no=bid_no, detail_url=detail_url, bid_id=bid_id, db=db
    )
    if not resolved_url and not resolved_id:
        raise ValueError("Provide a valid bid_no, bid_id, or detail_url")

    cache_key = f"detail:{resolved_id}:{resolved_url}:{include_full_text}:{include_buyer_spec_pdf}"
    cached = _cache_get(cache_key, DETAIL_CACHE_TTL_SEC)
    if cached is not None:
        return cached

    def _get_main():
        r_main = get_thread_session().get(resolved_url, timeout=REQUEST_TIMEOUT_SEC)
        r_main.raise_for_status()
        eff_url = resolved_url
        if resolved_id and "list-ra-schedules" in resolved_url and b"%PDF" not in r_main.content[:8]:
            for fallback_url in (f"{RA_DOC_URL}/{resolved_id}", f"{BID_DETAIL_URL}/{resolved_id}"):
                try:
                    r_fb = get_thread_session().get(fallback_url, timeout=REQUEST_TIMEOUT_SEC)
                    if r_fb.status_code == 200 and (
                        "pdf" in r_fb.headers.get("Content-Type", "").lower() or r_fb.content[:4] == b"%PDF"
                    ):
                        return r_fb, fallback_url
                except requests.RequestException:
                    continue
        return r_main, eff_url

    def _get_corr():
        return fetch_bid_corrigendums(get_thread_session(), resolved_id) if resolved_id else None

    def _get_res():
        return fetch_bid_result(get_thread_session(), resolved_id) if resolved_id else None

    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_main = pool.submit(_get_main)
            f_corr = pool.submit(_get_corr)
            f_res = pool.submit(_get_res)
            r, resolved_url = f_main.result()
            corr_res = None
            res_info = None
            try:
                corr_res = f_corr.result()
            except Exception as e:
                corr_res = {"error": str(e)}
            try:
                res_info = f_res.result()
            except Exception as e:
                res_info = {"error": str(e)}
    except requests.RequestException as e:
        raise GeMConnectionError(_connection_error_hint(e)) from e

    content_type = r.headers.get("Content-Type", "").lower()
    result: dict[str, Any] = {
        "bid_no": bid_no,
        "bid_id": resolved_id,
        "detail_url": resolved_url,
        "bid_type_code": bid_type_code,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    if "pdf" in content_type or r.content[:4] == b"%PDF":
        pdf_parsed = parse_bid_pdf_bytes(r.content, bid_no=bid_no, detail_url=resolved_url)
        if not include_full_text:
            pdf_parsed["full_text_excerpt"] = pdf_parsed.pop("full_text", "")[:1500]
            if pdf_parsed.get("atc_section_text"):
                pdf_parsed["atc_section_text"] = pdf_parsed["atc_section_text"][:2500]
        result.update(pdf_parsed)
        if include_buyer_spec_pdf:
            spec_texts: list[dict[str, Any]] = []
            for spec_url in result.get("links", {}).get("buyer_specification_pdfs", [])[:2]:
                try:
                    rs = session.get(spec_url, timeout=REQUEST_TIMEOUT_SEC)
                    if rs.status_code == 200 and (
                        "pdf" in rs.headers.get("Content-Type", "").lower() or rs.content[:4] == b"%PDF"
                    ):
                        sr = PdfReader(io.BytesIO(rs.content))
                        stxt = "\n".join(_clean_pdf_text(p.extract_text() or "") for p in sr.pages)
                        spec_texts.append({"url": spec_url, "page_count": len(sr.pages), "text_excerpt": stxt[:3000]})
                except Exception as e:
                    spec_texts.append({"url": spec_url, "error": str(e)})
            result["buyer_spec_documents"] = spec_texts
    else:
        soup = BeautifulSoup(r.text, "lxml")
        for tag in soup(["header", "footer", "nav", "script", "style"]):
            tag.decompose()
        kv: dict[str, str] = {}
        for tbl in soup.find_all("table"):
            for tr in tbl.find_all("tr"):
                cells = tr.find_all(["td", "th"])
                if len(cells) >= 2:
                    k = cells[0].get_text(strip=True).lower().replace(" ", "_")
                    v = cells[1].get_text(" ", strip=True)
                    if k and v and len(k) < 60:
                        kv[k] = v
        result["html_fields"] = kv
        result["full_text_excerpt"] = " ".join(soup.get_text(" ", strip=True).split())[:2000]

    if corr_res is not None:
        result["corrigendum_info"] = corr_res
    if res_info is not None:
        result["result_info"] = res_info

    return _cache_set(cache_key, result)


# ─── Marketplace Catalog Search ────────────────────────────────────────────────

def search_marketplace_catalog(session: requests.Session, query: str, max_items: int = 20) -> dict[str, Any]:
    """Search GeM Marketplace (mkp.gem.gov.in) matching categories via /home/search.json."""
    try:
        r = session.get(
            f"{MKP_URL}/home/search.json",
            params={"q": query},
            headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json, text/html, */*"},
            timeout=REQUEST_TIMEOUT_SEC,
        )
        r.raise_for_status()
    except requests.RequestException as e:
        raise GeMConnectionError(f"Failed to query GeM Marketplace catalog: {e}") from e

    soup = BeautifulSoup(r.text, "lxml")
    categories: list[dict[str, str]] = []
    seen: set[str] = set()
    for a in soup.find_all("a", href=True):
        href = a["href"]
        text = " ".join(a.get_text(" ", strip=True).split())
        if not text or len(text) < 3:
            continue
        if "/search" in href or "/browse" in href:
            full_href = href if href.startswith("http") else f"{MKP_URL}{href if href.startswith('/') else '/' + href}"
            if full_href not in seen:
                seen.add(full_href)
                categories.append({"name": text, "url": full_href})

    return {
        "query": query,
        "search_url": f"{MKP_URL}/home/search?q={requests.utils.quote(query)}",
        "count": min(len(categories), max_items),
        "categories_and_links": categories[:max_items],
    }


# ─── Database Operations (MongoDB) ─────────────────────────────────────────────

def _get_active_keywords(db) -> list[str]:
    """Collect relevance keywords from saved watchlists + VORTEX_KEYWORDS."""
    kws = list(VORTEX_KEYWORDS)
    if db is not None:
        try:
            for wl in db.watchlists.find({}, {"keywords": 1, "_id": 0}):
                for k in wl.get("keywords", []):
                    if k and k.lower() not in [x.lower() for x in kws]:
                        kws.append(k)
        except Exception:
            pass
    return kws


def upsert_bids(db, bids: list[dict[str, Any]]) -> dict[str, int]:
    """Insert or update bids in MongoDB while preserving user tracking & notes."""
    now = datetime.now(timezone.utc).isoformat()
    inserted = 0
    updated = 0
    collection = db.bids
    active_keywords = _get_active_keywords(db)

    for bid in bids:
        haystack = " ".join([
            bid.get("title", ""),
            bid.get("full_category", ""),
            bid.get("boq_title", ""),
            bid.get("buyer_org", ""),
            bid.get("ministry", ""),
        ]).lower()
        matched = [kw for kw in active_keywords if kw.lower() in haystack]
        is_relevant = len(matched) > 0

        bid_doc = {
            "bid_no": bid["bid_no"],
            "bid_id": bid.get("bid_id", ""),
            "title": bid.get("title", ""),
            "full_category": bid.get("full_category", ""),
            "boq_title": bid.get("boq_title", ""),
            "category_id": bid.get("category_id", ""),
            "quantity": bid.get("quantity", ""),
            "uom": bid.get("uom", ""),
            "start_date": bid.get("start_date", ""),
            "end_date": bid.get("end_date", ""),
            "start_date_iso": bid.get("start_date_iso", ""),
            "end_date_iso": bid.get("end_date_iso", ""),
            "ministry": bid.get("ministry", ""),
            "buyer_org": bid.get("buyer_org", ""),
            "bid_type": bid.get("bid_type", "BID"),
            "bid_type_code": bid.get("bid_type_code", 1),
            "b_eval_type": bid.get("b_eval_type", 0),
            "status": bid.get("status", "open"),
            "eval_stage": bid.get("eval_stage", "Not Evaluated"),
            "detail_url": bid.get("detail_url", ""),
            "result_url": bid.get("result_url", ""),
            "is_relevant": is_relevant,
            "matched_keywords": matched,
            "is_bunch": bid.get("is_bunch", False),
            "is_high_value": bid.get("is_high_value", False),
            "is_rc_bid": bid.get("is_rc_bid", False),
            "is_global_tender": bid.get("is_global_tender", False),
            "is_limited_tender": bid.get("is_limited_tender", False),
            "is_custom_item": bid.get("is_custom_item", False),
            "bid_to_ra": bid.get("bid_to_ra", False),
            "parent_bid_no": bid.get("parent_bid_no", ""),
            "parent_bid_id": bid.get("parent_bid_id", ""),
            "updated_at": now,
        }

        result = collection.update_one(
            {"bid_no": bid["bid_no"]},
            {
                "$set": bid_doc,
                "$setOnInsert": {
                    "scraped_at": bid.get("scraped_at", now),
                    "notes": "",
                    "tracking": {
                        "stage": "new",
                        "notes": "",
                        "tags": [],
                        "assigned_to": "",
                        "updated_at": now,
                    },
                },
            },
            upsert=True,
        )

        if result.upserted_id:
            inserted += 1
        elif result.modified_count > 0:
            updated += 1

    return {"inserted": inserted, "updated": updated, "total": len(bids)}


def query_bids(
    db,
    status: str | None = None,
    relevant_only: bool = False,
    ministry: str | None = None,
    buyer_org: str | None = None,
    keyword: str | None = None,
    bid_type: str | None = None,
    stage: str | None = None,
    high_value_only: bool = False,
    end_after_iso: str | None = None,
    end_before_iso: str | None = None,
    limit: int = 50,
    skip: int = 0,
    sort_by: str = "end_date_iso",
    sort_order: str = "desc",
) -> list[dict[str, Any]]:
    """Query stored bids from MongoDB with chronological date sorting and filters."""
    query: dict[str, Any] = {}
    if status:
        query["status"] = {"$regex": f"^{re.escape(status)}$", "$options": "i"}
    if relevant_only:
        query["is_relevant"] = True
    if high_value_only:
        query["is_high_value"] = True
    if ministry:
        query["ministry"] = {"$regex": re.escape(ministry), "$options": "i"}
    if buyer_org:
        query["buyer_org"] = {"$regex": re.escape(buyer_org), "$options": "i"}
    if bid_type:
        query["bid_type"] = {"$regex": re.escape(bid_type), "$options": "i"}
    if stage:
        query["tracking.stage"] = stage
    if end_after_iso or end_before_iso:
        date_q: dict[str, str] = {}
        if end_after_iso:
            date_q["$gte"] = end_after_iso
        if end_before_iso:
            date_q["$lte"] = end_before_iso
        query["end_date_iso"] = date_q
    if keyword:
        rx = {"$regex": re.escape(keyword), "$options": "i"}
        query["$or"] = [
            {"title": rx},
            {"full_category": rx},
            {"boq_title": rx},
            {"ministry": rx},
            {"buyer_org": rx},
        ]

    # Map legacy sort keys to ISO fields so date ordering is chronological
    sort_field_map = {
        "end_date": "end_date_iso",
        "start_date": "start_date_iso",
    }
    actual_sort = sort_field_map.get(sort_by, sort_by)
    sort_dir = DESCENDING if sort_order == "desc" else ASCENDING
    cursor = db.bids.find(query, {"_id": 0}).sort(actual_sort, sort_dir).skip(skip).limit(limit)
    return list(cursor)


def get_expiring_bids(
    db,
    days: int = 7,
    relevant_only: bool = False,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Return open bids closing between now and `days` days from now, soonest first."""
    now_utc = datetime.now(timezone.utc)
    end_limit = now_utc + timedelta(days=max(1, days))
    return query_bids(
        db,
        status="open",
        relevant_only=relevant_only,
        end_after_iso=now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end_before_iso=end_limit.strftime("%Y-%m-%dT%H:%M:%SZ"),
        limit=limit,
        sort_by="end_date_iso",
        sort_order="asc",
    )


def update_bid_tracking(
    db,
    bid_no: str,
    stage: str | None = None,
    notes: str | None = None,
    tags: list[str] | None = None,
    assigned_to: str | None = None,
) -> dict[str, Any] | None:
    """Update pipeline tracking metadata for a stored bid."""
    existing = get_bid_by_number(db, bid_no)
    if existing is None:
        return None

    now = datetime.now(timezone.utc).isoformat()
    set_fields: dict[str, Any] = {"tracking.updated_at": now, "updated_at": now}
    if stage is not None:
        if stage not in PIPELINE_STAGES:
            raise ValueError(f"Invalid stage '{stage}'. Choose from: {PIPELINE_STAGES}")
        set_fields["tracking.stage"] = stage
    if notes is not None:
        set_fields["tracking.notes"] = notes
        set_fields["notes"] = notes
    if tags is not None:
        set_fields["tracking.tags"] = tags
    if assigned_to is not None:
        set_fields["tracking.assigned_to"] = assigned_to

    db.bids.update_one({"bid_no": bid_no}, {"$set": set_fields})
    return get_bid_by_number(db, bid_no)


def get_vendor_profile(db) -> dict[str, Any]:
    """Retrieve the active vendor eligibility profile (or sensible defaults)."""
    if db is not None:
        doc = db.vendor_profile.find_one({"profile_id": "default"}, {"_id": 0})
        if doc:
            return doc
    return {
        "profile_id": "default",
        "company_name": "",
        "is_mse": False,
        "udyam_registered": False,
        "is_dpiit_startup": False,
        "is_oem": False,
        "mii_class": "Class-I",
        "local_content_pct": 50,
        "annual_turnover_lakhs": 0.0,
        "past_experience_years": 0,
        "land_border_compliant": True,
        "sectors": ["drone", "uav", "autonomous systems"],
    }


def upsert_vendor_profile(db, updates: dict[str, Any]) -> dict[str, Any]:
    """Create or update the default vendor profile in MongoDB."""
    current = get_vendor_profile(db)
    allowed = {
        "company_name", "is_mse", "udyam_registered", "is_dpiit_startup",
        "is_oem", "mii_class", "local_content_pct", "annual_turnover_lakhs",
        "past_experience_years", "land_border_compliant", "sectors",
    }
    for k, v in updates.items():
        if k in allowed and v is not None:
            current[k] = v
    current["profile_id"] = "default"
    current["updated_at"] = datetime.now(timezone.utc).isoformat()
    db.vendor_profile.update_one(
        {"profile_id": "default"},
        {"$set": current},
        upsert=True,
    )
    return current


def list_watchlists(db) -> list[dict[str, Any]]:
    if db is None:
        return []
    return list(db.watchlists.find({}, {"_id": 0}).sort("name", ASCENDING))


def upsert_watchlist(
    db,
    name: str,
    keywords: list[str],
    ministries: list[str] | None = None,
    bid_status: str = "ongoing_bids",
    high_value_only: bool = False,
) -> dict[str, Any]:
    doc = {
        "name": name.strip(),
        "keywords": [k.strip() for k in keywords if k.strip()],
        "ministries": [m.strip() for m in (ministries or []) if m.strip()],
        "bid_status": bid_status if bid_status in VALID_BID_STATUS_TYPES else "ongoing_bids",
        "high_value_only": bool(high_value_only),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    db.watchlists.update_one({"name": doc["name"]}, {"$set": doc}, upsert=True)
    return doc


def delete_watchlist(db, name: str) -> int:
    return db.watchlists.delete_one({"name": name.strip()}).deleted_count


def get_stats(db) -> dict[str, Any]:
    """Get comprehensive database statistics."""
    collection = db.bids
    total = collection.count_documents({})
    relevant = collection.count_documents({"is_relevant": True})
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    soon_iso = (datetime.now(timezone.utc) + timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")

    open_bids = collection.count_documents({"status": "open"})
    expiring_7d = collection.count_documents({
        "status": "open",
        "end_date_iso": {"$gte": now_iso, "$lte": soon_iso},
    })

    latest = collection.find_one({}, {"scraped_at": 1, "_id": 0}, sort=[("scraped_at", DESCENDING)])
    latest_scrape = latest.get("scraped_at", "never") if latest else "never"

    ministry_breakdown = [
        {"ministry": doc["_id"], "count": doc["count"]}
        for doc in collection.aggregate([
            {"$match": {"ministry": {"$ne": ""}}},
            {"$group": {"_id": "$ministry", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 10},
        ])
    ]
    type_breakdown = [
        {"bid_type": doc["_id"], "count": doc["count"]}
        for doc in collection.aggregate([
            {"$group": {"_id": "$bid_type", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ])
    ]
    stage_breakdown = [
        {"stage": doc["_id"] or "new", "count": doc["count"]}
        for doc in collection.aggregate([
            {"$group": {"_id": "$tracking.stage", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ])
    ]

    return {
        "total_bids": total,
        "relevant_bids": relevant,
        "drone_uav_relevant": relevant,
        "open_bids": open_bids,
        "expiring_within_7_days": expiring_7d,
        "watchlists_count": db.watchlists.count_documents({}),
        "latest_scrape": latest_scrape,
        "top_ministries": ministry_breakdown,
        "bid_type_breakdown": type_breakdown,
        "pipeline_stage_breakdown": stage_breakdown,
    }


def get_bid_by_number(db, bid_no: str) -> dict[str, Any] | None:
    """Look up a single bid by its bid number."""
    return db.bids.find_one({"bid_no": bid_no.strip()}, {"_id": 0})


def delete_old_bids(db, days: int = 90) -> int:
    """Delete bids scraped more than N days ago."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    result = db.bids.delete_many({"scraped_at": {"$lt": cutoff}})
    return result.deleted_count


def export_json(db, relevant_only: bool = False) -> list[dict[str, Any]]:
    """Export bids sorted chronologically by end_date_iso."""
    query = {"is_relevant": True} if relevant_only else {}
    return list(db.bids.find(query, {"_id": 0}).sort("end_date_iso", DESCENDING))


# ─── CLI Entry Point ───────────────────────────────────────────────────────────

def run(mode: str = "vortex", max_pages: int = 5, keyword: str = ""):
    """CLI entry point for standalone or cron scraping."""
    client = get_mongo_client()
    db = get_db(client)
    session = make_session()

    if mode == "vortex":
        bids = crawl_vortex_bids(session)
    elif mode == "full":
        bids = crawl_all_bids(session, max_pages=50)
    elif mode == "search":
        kw = keyword or "drone"
        bids = search_bids(session, kw)
    else:
        bids = crawl_all_bids(session, max_pages=max_pages)

    if bids:
        result = upsert_bids(db, bids)
        log.info(f"Database updated: {result}")

    stats = get_stats(db)
    print(json.dumps(stats, indent=2))
    client.close()
    return stats


if __name__ == "__main__":
    import sys
    mode_arg = sys.argv[1] if len(sys.argv) > 1 else "latest"
    kw_arg = sys.argv[2] if len(sys.argv) > 2 else ""
    run(mode=mode_arg, keyword=kw_arg)
