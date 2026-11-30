"""
GeM MCP Server — Complete Government e-Marketplace Workflow & Legal Suite
=========================================================================
A production-ready Model Context Protocol (MCP) server for India's
Government e-Marketplace (GeM): bid discovery, PDF specification/eligibility
extraction, legal framework verification (GFR 2017 / GeM 4.0 GTC / PPP-MII /
MSE Order 2012 / DoE OMs), cross-website & precedent order research, pipeline
tracking, and automated watchlists.

Compatible with Claude, ChatGPT, Google Gemini, Cursor, VS Code, and MCP Inspector:
- Strict flat JSON schemas (zero anyOf/null)
- Explicit MCP ToolAnnotations (readOnlyHint, destructiveHint, idempotentHint, openWorldHint)
- Non-blocking async execution over Streamable HTTP (/mcp & /mcp/)
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Literal

from dotenv import load_dotenv
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import Icon, ToolAnnotations
from pydantic import Field
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.routing import Route

import gem_legal
import gem_scraper

load_dotenv()

# ─── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("gem.mcp")

# ─── Shared State ──────────────────────────────────────────────────────────────

_state: dict[str, Any] = {
    "mongo_client": None,
    "db": None,
}

# Standard ToolAnnotations for cross-client compatibility (Claude, ChatGPT, Gemini, Cursor)
_RO_REMOTE = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True)
_RO_DB = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
_WRITE_DB = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False)
_SCRAPE_WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=True)
_DESTRUCTIVE_DB = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)


def _require_db():
    if _state["db"] is None:
        raise ToolError(
            "Database not connected. Configure MONGODB_URI to enable stored bid "
            "queries, tracking, vendor profiles, and watchlists."
        )
    return _state["db"]


async def _run_gem(fn, *args, **kwargs):
    """Run blocking GeM HTTP/PDF/DB work in a worker thread with clean MCP errors."""
    try:
        return await asyncio.to_thread(fn, *args, **kwargs)
    except (gem_scraper.GeMConnectionError, gem_scraper.GeMAPIError, ValueError) as e:
        raise ToolError(str(e)) from e
    except Exception as e:
        log.exception("Unexpected error inside MCP tool")
        raise ToolError(f"GeM tool error: {e}") from e


def _parse_optional_bool(val: str) -> bool | None:
    v = val.strip().lower()
    if v in ("true", "1", "yes"):
        return True
    if v in ("false", "0", "no"):
        return False
    return None


# ─── MCP Server (mcp 2.x) ─────────────────────────────────────────────────────

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOGO_PATH = os.path.join(BASE_DIR, "static", "logo.png")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "https://gem-mcp-server.onrender.com").rstrip("/")

mcp = MCPServer(
    name="GeM Marketplace Suite",
    title="GeM Marketplace & Legal Workflow MCP",
    version="2.0.0",
    website_url=PUBLIC_BASE_URL,
    icons=[
        Icon(
            src=f"{PUBLIC_BASE_URL}/logo.png",
            mime_type="image/png",
            sizes=["256x256"],
        )
    ],
    instructions="""You are connected to the GeM (Government e-Marketplace) Complete Workflow MCP server.
Capabilities:
1. Live Bid Discovery: search_bids (with status/type/value/date filters), advance_search_bids
   (ministry, state, org, dept, consignee city/state, BOQ, bid_no), get_latest_bids,
   search_drone_bids, list_gem_directories, search_gem_catalog.
2. Deep Bid & PDF Intelligence: get_bid_detail (parses official Bid PDF + embedded Buyer Spec/GTC
   links + consignees + corrigendums + results), get_bid_corrigendums, get_bid_results (L1/L2/L3),
   extract_document_text (read any Buyer Spec PDF, ATC PDF, or Government OM PDF).
3. Legal Framework & Clause Verification: verify_legal_framework (audits bids/ATCs against GFR 2017,
   GeM 4.0 GTC Clause 4(xiii), PPP-MII 2017, MSE Policy 2012, Rule 144(xi)),
   extract_bid_clauses_and_requirements, check_bid_eligibility (against vendor profile),
   check_suspended_sellers.
4. Cross-Website & Precedent Research: research_gem_oms_and_policies (60+ official DoE/DPIIT/GeM OMs
   & buyer/seller guides), search_gem_gtc_and_atc (57-page GTC PDF + 173 standard ATC clauses),
   search_gem_stc (14,000+ category-specific Special Terms & Conditions), search_gem_faqs,
   research_across_websites_and_orders (Indian Kanoon High Court/SC orders, awarded precedent L1
   bids, OMs, GTC, STC, ATC, guides, FAQs, catalog), read_court_order.
5. Pipeline & Automation: get_stored_bids, get_expiring_bids, lookup_bid, update_bid_tracking,
   manage_vendor_profile, manage_watchlists, get_bid_stats, cleanup_old_bids, export_bids.
""",
    log_level="INFO",
)


# ─── 1. Live Bid Discovery & Directory Tools ───────────────────────────────────

@mcp.tool(annotations=_SCRAPE_WRITE)
async def search_bids(
    keyword: str,
    search_type: str = "fullText",
    bid_status: str = "ongoing_bids",
    by_type: str = "all",
    eval_status: str = "",
    high_value_only: bool = False,
    end_date_from: str = "",
    end_date_to: str = "",
    sort: str = "Bid-End-Date-Oldest",
    max_results: int = 20,
    save_to_db: bool = True,
    compact: bool = True,
) -> dict[str, Any]:
    """Search live GeM bids with keyword and native GeM filters.

    Args:
        keyword: Search term (e.g. "drone", "laptop", "manpower", "battery")
        search_type: "fullText" (Contains, default) or "exact"
        bid_status: "ongoing_bids" (default), "bidrastatus" (evaluated/awarded), "cancelled_bids", or "all_bids"
        by_type: "all", "product", "service", "bidToRA", "custom", "boq", "rcbid", "gt", "lt", "st"
        eval_status: When bid_status="bidrastatus": "", "tech_evaluated", "fin_evaluated", "bid_awarded"
        high_value_only: Filter high-value bids (> Rs 2 Cr)
        end_date_from: Optional YYYY-MM-DD lower bound (must pair with end_date_to)
        end_date_to: Optional YYYY-MM-DD upper bound (must pair with end_date_from)
        sort: "Bid-End-Date-Oldest", "Bid-End-Date-Latest", "Bid-Start-Date-Latest", "Bid-Start-Date-Oldest"
        max_results: Max results (1-100, default: 20)
        save_to_db: Persist results to MongoDB (default: true)
        compact: Return concise high-signal fields for context efficiency (default: true)
    """
    max_results = max(1, min(max_results, 100))

    def _work():
        sess = gem_scraper.get_thread_session()
        bids = gem_scraper.search_bids(
            sess,
            keyword=keyword,
            search_type=search_type,
            max_results=max_results,
            bid_status=bid_status,
            by_type=by_type,
            eval_status=eval_status,
            high_value_only=high_value_only,
            end_date_from=end_date_from,
            end_date_to=end_date_to,
            sort=sort,
        )
        db_res = gem_scraper.upsert_bids(_state["db"], bids) if (save_to_db and bids and _state["db"] is not None) else None
        out_bids = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
        return out_bids, db_res

    bids, db_res = await _run_gem(_work)
    return {
        "query": {
            "keyword": keyword,
            "search_type": search_type,
            "bid_status": bid_status,
            "by_type": by_type,
            "eval_status": eval_status,
            "high_value_only": high_value_only,
        },
        "count": len(bids),
        "bids": bids,
        "db_update": db_res,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@mcp.tool(annotations=_SCRAPE_WRITE)
async def advance_search_bids(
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
    max_results: int = 20,
    save_to_db: bool = True,
    compact: bool = True,
) -> dict[str, Any]:
    """Search GeM using /search-bids advance filters (Ministry, State, Org, Consignee location, BOQ, Bid No).

    Provide one group of filters:
    - Bid/Category: bid_no and/or category
    - Buyer Hierarchy: ministry or buyer_state (+ optional organization, department)
    - Consignee Location: consignee_state (+ optional consignee_city)
    - BOQ: boq_title (+ optional bid_value)
    Dates use DD-MM-YYYY format when provided.
    """
    max_results = max(1, min(max_results, 100))

    def _work():
        sess = gem_scraper.get_thread_session()
        res = gem_scraper.advance_search_bids(
            sess,
            bid_no=bid_no,
            category=category,
            ministry=ministry,
            buyer_state=buyer_state,
            organization=organization,
            department=department,
            consignee_state=consignee_state,
            consignee_city=consignee_city,
            boq_title=boq_title,
            bid_value=bid_value,
            end_date_from=end_date_from,
            end_date_to=end_date_to,
            max_results=max_results,
        )
        bids = res.get("bids", [])
        db_res = gem_scraper.upsert_bids(_state["db"], bids) if (save_to_db and bids and _state["db"] is not None) else None
        res["bids"] = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
        res["db_update"] = db_res
        res["count"] = len(bids)
        return res

    return await _run_gem(_work)


@mcp.tool(annotations=_SCRAPE_WRITE)
async def get_latest_bids(
    max_pages: int = 3,
    bid_status: str = "ongoing_bids",
    by_type: str = "all",
    save_to_db: bool = True,
    compact: bool = True,
) -> dict[str, Any]:
    """Crawl the latest paginated bid listings from GeM (~10 bids per page)."""
    max_pages = max(1, min(max_pages, 50))

    def _work():
        sess = gem_scraper.get_thread_session()
        bids = gem_scraper.crawl_all_bids(sess, max_pages=max_pages, bid_status=bid_status, by_type=by_type)
        db_res = gem_scraper.upsert_bids(_state["db"], bids) if (save_to_db and bids and _state["db"] is not None) else None
        out_bids = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
        return out_bids, db_res

    bids, db_res = await _run_gem(_work)
    return {
        "pages_crawled": max_pages,
        "bid_status": bid_status,
        "by_type": by_type,
        "count": len(bids),
        "bids": bids,
        "db_update": db_res,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@mcp.tool(annotations=_SCRAPE_WRITE)
async def search_drone_bids(
    max_per_keyword: int = 10,
    bid_status: str = "ongoing_bids",
    save_to_db: bool = True,
    compact: bool = True,
) -> dict[str, Any]:
    """Search GeM concurrently across all monitored drone/UAV keywords (fails fast if portal unreachable)."""
    max_per_keyword = max(1, min(max_per_keyword, 50))

    def _work():
        sess = gem_scraper.get_thread_session()
        bids = gem_scraper.crawl_keyword_list(
            sess,
            keywords=gem_scraper.VORTEX_KEYWORDS,
            max_per_keyword=max_per_keyword,
            bid_status=bid_status,
        )
        db_res = gem_scraper.upsert_bids(_state["db"], bids) if (save_to_db and bids and _state["db"] is not None) else None
        out_bids = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
        return out_bids, db_res

    bids, db_res = await _run_gem(_work)
    return {
        "keywords_searched": gem_scraper.VORTEX_KEYWORDS,
        "bid_status": bid_status,
        "count": len(bids),
        "bids": bids,
        "db_update": db_res,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@mcp.tool(annotations=_RO_REMOTE)
async def list_gem_directories(
    directory_type: str = "ministries",
    ministry: str = "",
    buyer_state: str = "",
    organization: str = "",
    state_name: str = "",
) -> dict[str, Any]:
    """Fetch official GeM buyer & location directories for exact advance-search filtering.

    Args:
        directory_type: "ministries", "states", "organizations", "departments", or "cities"
        ministry: Filter when listing organizations or departments
        buyer_state: Optional state filter when listing organizations or departments
        organization: Filter when listing departments
        state_name: Required when directory_type="cities" (e.g. "DELHI", "MAHARASHTRA")
    """
    items = await _run_gem(
        gem_scraper.fetch_directory,
        gem_scraper.get_thread_session(),
        directory_type=directory_type,
        ministry=ministry,
        buyer_state=buyer_state,
        organization=organization,
        state_name=state_name,
    )
    return {"directory_type": directory_type, "count": len(items) if isinstance(items, list) else None, "items": items}


@mcp.tool(annotations=_RO_REMOTE)
async def search_gem_catalog(query: str, max_items: int = 20) -> dict[str, Any]:
    """Search GeM Marketplace (mkp.gem.gov.in) product and service categories."""
    max_items = max(1, min(max_items, 50))
    return await _run_gem(
        gem_scraper.search_marketplace_catalog,
        gem_scraper.get_thread_session(),
        query=query,
        max_items=max_items,
    )


# ─── 2. Deep Bid, PDF, Corrigendum & Result Tools ──────────────────────────────

@mcp.tool(annotations=_RO_REMOTE)
async def get_bid_detail(
    bid_no: str = "",
    detail_url: str = "",
    bid_id: str = "",
    include_full_text: bool = False,
    include_buyer_spec_pdf: bool = False,
) -> dict[str, Any]:
    """Fetch and parse a bid's official PDF document, consignees, embedded spec/GTC URLs, corrigendums, and results."""
    if not bid_no and not detail_url and not bid_id:
        raise ToolError("Provide bid_no, bid_id, or detail_url")

    detail = await _run_gem(
        gem_scraper.fetch_bid_detail,
        gem_scraper.get_thread_session(),
        bid_no=bid_no,
        detail_url=detail_url,
        bid_id=bid_id,
        db=_state["db"],
        include_full_text=include_full_text,
        include_buyer_spec_pdf=include_buyer_spec_pdf,
    )
    return {"bid_no": detail.get("bid_no") or bid_no, "detail": detail}


@mcp.tool(annotations=_RO_REMOTE)
async def get_bid_corrigendums(bid_no: str = "", bid_id: str = "") -> dict[str, Any]:
    """Check corrigendums (date extensions, specification changes) and representation flags for a bid."""
    if not bid_no and not bid_id:
        raise ToolError("Provide either bid_no or bid_id")

    def _work():
        sess = gem_scraper.get_thread_session()
        resolved_id, _, _ = gem_scraper.resolve_bid_id(sess, bid_no=bid_no, bid_id=bid_id, db=_state["db"])
        if not resolved_id:
            raise ValueError(f"Could not resolve numeric bid_id for '{bid_no or bid_id}'")
        res = gem_scraper.fetch_bid_corrigendums(sess, resolved_id)
        res["bid_no"] = bid_no
        return res

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def get_bid_results(bid_no: str = "", bid_id: str = "") -> dict[str, Any]:
    """Fetch technical evaluation and financial L1/L2/L3 rankings & prices for a bid or RA."""
    if not bid_no and not bid_id:
        raise ToolError("Provide either bid_no or bid_id")

    def _work():
        sess = gem_scraper.get_thread_session()
        resolved_id, _, _ = gem_scraper.resolve_bid_id(sess, bid_no=bid_no, bid_id=bid_id, db=_state["db"])
        if not resolved_id:
            raise ValueError(f"Could not resolve numeric bid_id for '{bid_no or bid_id}'")
        res = gem_scraper.fetch_bid_result(sess, resolved_id)
        res["bid_no"] = bid_no
        return res

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def extract_document_text(url: str, query: str = "", max_chars: int = 6000) -> dict[str, Any]:
    """Download and extract text from any GeM PDF/HTML URL (Buyer Spec PDF, OM PDF, ATC PDF, GTC PDF)."""
    max_chars = max(500, min(max_chars, 20000))
    return await _run_gem(gem_legal.extract_pdf_from_url, url=url, query=query, max_chars=max_chars)


# ─── 3. Legal Framework Verification, Clauses & Eligibility Tools ──────────────

@mcp.tool(annotations=_RO_REMOTE)
async def verify_legal_framework(
    bid_no: str = "",
    bid_id: str = "",
    raw_text: str = "",
) -> dict[str, Any]:
    """Audit a GeM bid or ATC text against GFR 2017, GeM 4.0 GTC, PPP-MII 2017, MSE Policy 2012, and DoE OMs."""
    if not bid_no and not bid_id and not raw_text:
        raise ToolError("Provide bid_no, bid_id, or raw_text to verify.")

    def _work():
        detail = None
        if bid_no or bid_id:
            sess = gem_scraper.get_thread_session()
            detail = gem_scraper.fetch_bid_detail(
                sess, bid_no=bid_no, bid_id=bid_id, db=_state["db"], include_full_text=True
            )
        return gem_legal.verify_legal_framework(bid_detail=detail, raw_text=raw_text)

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def extract_bid_clauses_and_requirements(
    bid_no: str = "",
    bid_id: str = "",
    raw_text: str = "",
) -> dict[str, Any]:
    """Identify and structure all mandatory clauses, eligibility thresholds, financial terms, and Packet-A docs."""
    if not bid_no and not bid_id and not raw_text:
        raise ToolError("Provide bid_no, bid_id, or raw_text.")

    def _work():
        detail = None
        if bid_no or bid_id:
            sess = gem_scraper.get_thread_session()
            detail = gem_scraper.fetch_bid_detail(
                sess, bid_no=bid_no, bid_id=bid_id, db=_state["db"], include_full_text=True
            )
        return gem_legal.extract_clauses_and_requirements(bid_detail=detail, raw_text=raw_text)

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def check_bid_eligibility(bid_no: str = "", bid_id: str = "") -> dict[str, Any]:
    """Run an automated Go/No-Go eligibility check for a bid against the saved Vendor Profile."""
    if not bid_no and not bid_id:
        raise ToolError("Provide bid_no or bid_id.")

    def _work():
        sess = gem_scraper.get_thread_session()
        detail = gem_scraper.fetch_bid_detail(
            sess, bid_no=bid_no, bid_id=bid_id, db=_state["db"], include_full_text=False
        )
        profile = gem_scraper.get_vendor_profile(_state["db"])
        result = gem_legal.evaluate_bid_eligibility(detail, profile)
        result["vendor_profile_used"] = profile
        return result

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def check_suspended_sellers(query: str = "", limit: int = 25) -> dict[str, Any]:
    """Search GeM's official Non-Compliance Suspended / Delisted Sellers & Brands registry."""
    limit = max(1, min(limit, 100))
    return await _run_gem(gem_legal.check_suspended_sellers, query=query, limit=limit)


# ─── 4. Cross-Website, Official Guides, OMs & Precedent Orders Research ────────

@mcp.tool(annotations=_RO_REMOTE)
async def research_gem_oms_and_policies(
    query: str = "",
    source_type: str = "all",
    limit: int = 20,
) -> dict[str, Any]:
    """Search official Government OMs & Circulars (60+ PDFs), GeM Guides, and matching framework rules."""
    limit = max(1, min(limit, 60))

    def _work():
        out: dict[str, Any] = {"query": query, "source_type": source_type}
        if source_type in ("all", "oms"):
            oms = gem_legal.fetch_gem_oms_circulars(query=query, limit=limit)
            out["government_oms_circulars"] = oms
            if query and oms and oms[0].get("url", "").lower().endswith(".pdf"):
                try:
                    out["top_om_excerpt"] = gem_legal.extract_pdf_from_url(
                        oms[0]["url"], query=query, max_chars=1800
                    )
                except Exception:
                    pass
        if source_type in ("all", "buyers", "sellers", "terms_conditions", "miscellaneous"):
            cat = "all" if source_type == "all" else source_type
            out["guides_and_manuals"] = gem_legal.fetch_gem_guides_and_policies(category=cat, query=query, limit=limit)
        if query and source_type == "all":
            matched_rules = [
                r for r in gem_legal.LEGAL_FRAMEWORK_RULES
                if gem_legal._score_text_match(query, f"{r['title']} {r['summary']} {r['authority']}") > 0
            ]
            if matched_rules:
                out["matching_legal_rules"] = matched_rules[:5]
        return out

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def search_gem_gtc_and_atc(
    query: str = "",
    include_gtc_pdf: bool = True,
    include_atc_library: bool = True,
    gtc_date_yyyymmdd: str = "",
    max_matches: int = 10,
) -> dict[str, Any]:
    """Search the live 57-page GeM 4.0 GTC PDF and GeM's 173 standard Buyer ATC clause templates."""
    max_matches = max(1, min(max_matches, 25))

    def _work():
        res: dict[str, Any] = {"query": query}
        if include_gtc_pdf:
            res["gtc_pdf"] = gem_legal.search_gem_gtc_pdf(
                query=query, date_yyyymmdd=gtc_date_yyyymmdd, max_matches=max_matches
            )
        if include_atc_library:
            res["standard_atc_library"] = gem_legal.fetch_gem_atc_library(query=query, limit=max_matches)
        return res

    return await _run_gem(_work)


@mcp.tool(annotations=_RO_REMOTE)
async def search_gem_stc(
    query: str = "",
    category_code: str = "",
    limit: int = 10,
    fetch_details_count: int = 3,
) -> dict[str, Any]:
    """Search GeM's 14,000+ Category-Specific Special Terms & Conditions (STC) and SLAs."""
    limit = max(1, min(limit, 30))
    fetch_details_count = max(0, min(fetch_details_count, 5))
    return await _run_gem(
        gem_legal.search_gem_stc,
        query=query,
        category_code=category_code,
        limit=limit,
        fetch_details_count=fetch_details_count,
    )


@mcp.tool(annotations=_RO_REMOTE)
async def search_gem_faqs(
    query: str = "",
    section: str = "seller",
    limit: int = 15,
) -> dict[str, Any]:
    """Search official GeM FAQs (seller, buyer, incident, services, forward_auction, vsv, latest_faq)."""
    limit = max(1, min(limit, 50))
    faqs = await _run_gem(gem_legal.fetch_gem_faqs, section=section, query=query, limit=limit)
    return {"section": section, "query": query, "count": len(faqs), "faqs": faqs}


@mcp.tool(annotations=_RO_REMOTE)
async def research_across_websites_and_orders(
    query: str,
    sources: list[str] = Field(default_factory=list),
    include_awarded_l1_details: bool = False,
    max_per_source: int = 5,
) -> dict[str, Any]:
    """Search across external court order sites, official GeM policy archives, guides, and past awarded bids.

    Args:
        query: Research topic or keyword (e.g. "MSE relaxation", "drone", "Rule 144(xi)")
        sources: Optional subset from: indiankanoon, gem_oms, gem_gtc, gem_atc, gem_stc, gem_guides, gem_faqs, gem_precedent_bids, gem_catalog (empty = all)
        include_awarded_l1_details: Fetch L1/L2/L3 winner prices for precedent bids
        max_per_source: Max items per source (1-15)
    """
    max_per_source = max(1, min(max_per_source, 15))
    return await _run_gem(
        gem_legal.search_across_sources,
        query=query,
        sources=sources or None,
        include_awarded_l1_details=include_awarded_l1_details,
        max_per_source=max_per_source,
    )


@mcp.tool(annotations=_RO_REMOTE)
async def read_court_order(doc_id_or_url: str, max_chars: int = 6000) -> dict[str, Any]:
    """Read key paragraphs/holdings of an Indian Kanoon High Court or Supreme Court order."""
    max_chars = max(500, min(max_chars, 20000))
    return await _run_gem(gem_legal.fetch_indiankanoon_doc, doc_id_or_url=doc_id_or_url, max_chars=max_chars)


# ─── 5. Database Querying, Expiring Bids, Pipeline Tracking & Watchlists ───────

@mcp.tool(annotations=_RO_DB)
async def get_stored_bids(
    status: str = "",
    relevant_only: bool = False,
    ministry: str = "",
    buyer_org: str = "",
    keyword: str = "",
    bid_type: str = "",
    stage: str = "",
    high_value_only: bool = False,
    end_after_iso: str = "",
    end_before_iso: str = "",
    limit: int = 20,
    skip: int = 0,
    sort_by: str = "end_date_iso",
    sort_order: str = "desc",
    compact: bool = True,
) -> dict[str, Any]:
    """Query previously scraped bids in MongoDB with chronological date sorting and pipeline stage filters."""
    db = _require_db()
    limit = max(1, min(limit, 200))
    skip = max(0, skip)

    bids = await _run_gem(
        gem_scraper.query_bids,
        db,
        status=status or None,
        relevant_only=relevant_only,
        ministry=ministry or None,
        buyer_org=buyer_org or None,
        keyword=keyword or None,
        bid_type=bid_type or None,
        stage=stage or None,
        high_value_only=high_value_only,
        end_after_iso=end_after_iso or None,
        end_before_iso=end_before_iso or None,
        limit=limit,
        skip=skip,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    out_bids = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
    return {
        "filters": {
            "status": status,
            "relevant_only": relevant_only,
            "ministry": ministry,
            "buyer_org": buyer_org,
            "keyword": keyword,
            "bid_type": bid_type,
            "stage": stage,
            "high_value_only": high_value_only,
        },
        "pagination": {"limit": limit, "skip": skip, "sort_by": sort_by, "sort_order": sort_order},
        "count": len(out_bids),
        "bids": out_bids,
    }


@mcp.tool(annotations=_RO_DB)
async def get_expiring_bids(
    days: int = 7,
    relevant_only: bool = False,
    limit: int = 20,
    compact: bool = True,
) -> dict[str, Any]:
    """Return open stored bids closing within the next N days, sorted soonest-first."""
    db = _require_db()
    days = max(1, min(days, 90))
    limit = max(1, min(limit, 200))
    bids = await _run_gem(gem_scraper.get_expiring_bids, db, days=days, relevant_only=relevant_only, limit=limit)
    out_bids = [gem_scraper.compact_bid(b) for b in bids] if compact else bids
    return {"within_days": days, "relevant_only": relevant_only, "count": len(out_bids), "bids": out_bids}


@mcp.tool(annotations=_RO_DB)
async def lookup_bid(bid_no: str) -> dict[str, Any]:
    """Look up a single bid by exact bid number in MongoDB."""
    db = _require_db()
    bid = await _run_gem(gem_scraper.get_bid_by_number, db, bid_no)
    if bid is None:
        return {
            "error": f"Bid {bid_no} not found in database",
            "suggestion": "Use advance_search_bids(bid_no=...) or get_bid_detail(bid_no=...) to fetch it live from GeM.",
        }
    return {"bid": bid}


@mcp.tool(annotations=_WRITE_DB)
async def update_bid_tracking(
    bid_no: str,
    stage: str = "",
    notes: str = "",
    tags: list[str] = Field(default_factory=list),
    assigned_to: str = "",
) -> dict[str, Any]:
    """Track a bid through your procurement pipeline.

    Args:
        bid_no: Bid number (must exist in DB)
        stage: Optional stage from: new, reviewing, shortlisted, preparing, submitted, won, lost, archived
        notes: Optional evaluation/strategy notes (leave empty to keep existing)
        tags: Optional list of tags (non-empty replaces tags)
        assigned_to: Optional owner name/email
    """
    db = _require_db()
    updated = await _run_gem(
        gem_scraper.update_bid_tracking,
        db,
        bid_no=bid_no,
        stage=stage or None,
        notes=notes if notes != "" else None,
        tags=tags if tags else None,
        assigned_to=assigned_to or None,
    )
    if updated is None:
        raise ToolError(f"Bid '{bid_no}' not found in MongoDB. Scrape/save it first before updating tracking.")
    return {"bid": updated}


@mcp.tool(annotations=_WRITE_DB)
async def manage_vendor_profile(
    action: Literal["get", "set"] = "get",
    company_name: str = "",
    is_mse: Literal["", "true", "false"] = "",
    udyam_registered: Literal["", "true", "false"] = "",
    is_dpiit_startup: Literal["", "true", "false"] = "",
    is_oem: Literal["", "true", "false"] = "",
    mii_class: str = "",
    local_content_pct: float = -1.0,
    annual_turnover_lakhs: float = -1.0,
    past_experience_years: int = -1,
    land_border_compliant: Literal["", "true", "false"] = "",
    sectors: list[str] = Field(default_factory=list),
) -> dict[str, Any]:
    """Get or update the company's Vendor Profile used by check_bid_eligibility.

    Pass empty string "" or -1 for numeric fields you do not wish to modify when action="set".
    """
    db = _require_db()
    if action == "get":
        profile = await _run_gem(gem_scraper.get_vendor_profile, db)
        return {"profile": profile}
    updates = {
        "company_name": company_name or None,
        "is_mse": _parse_optional_bool(is_mse),
        "udyam_registered": _parse_optional_bool(udyam_registered),
        "is_dpiit_startup": _parse_optional_bool(is_dpiit_startup),
        "is_oem": _parse_optional_bool(is_oem),
        "mii_class": mii_class or None,
        "local_content_pct": local_content_pct if local_content_pct >= 0 else None,
        "annual_turnover_lakhs": annual_turnover_lakhs if annual_turnover_lakhs >= 0 else None,
        "past_experience_years": past_experience_years if past_experience_years >= 0 else None,
        "land_border_compliant": _parse_optional_bool(land_border_compliant),
        "sectors": sectors if sectors else None,
    }
    profile = await _run_gem(gem_scraper.upsert_vendor_profile, db, updates)
    return {"updated": True, "profile": profile}


@mcp.tool(annotations=_SCRAPE_WRITE)
async def manage_watchlists(
    action: Literal["list", "upsert", "delete", "run"] = "list",
    name: str = "",
    keywords: list[str] = Field(default_factory=list),
    ministries: list[str] = Field(default_factory=list),
    bid_status: str = "ongoing_bids",
    high_value_only: bool = False,
    max_per_keyword: int = 15,
) -> dict[str, Any]:
    """Manage custom procurement watchlists and run automated live scans."""
    db = _require_db()
    act = action.lower().strip()
    if act == "list":
        wls = await _run_gem(gem_scraper.list_watchlists, db)
        return {"count": len(wls), "watchlists": wls}
    if act == "upsert":
        if not name or not keywords:
            raise ToolError("Provide both name and keywords for upsert.")
        wl = await _run_gem(
            gem_scraper.upsert_watchlist,
            db,
            name=name,
            keywords=keywords,
            ministries=ministries,
            bid_status=bid_status,
            high_value_only=high_value_only,
        )
        return {"watchlist": wl}
    if act == "delete":
        if not name:
            raise ToolError("Provide watchlist name to delete.")
        deleted = await _run_gem(gem_scraper.delete_watchlist, db, name)
        return {"deleted_count": deleted, "name": name}

    if not name:
        raise ToolError("Provide watchlist name to run.")
    wls = await _run_gem(gem_scraper.list_watchlists, db)
    target = next((w for w in wls if w["name"].lower() == name.lower().strip()), None)
    if not target:
        raise ToolError(f"Watchlist '{name}' not found.")

    def _scan():
        sess = gem_scraper.get_thread_session()
        bids = gem_scraper.crawl_keyword_list(
            sess,
            keywords=target["keywords"],
            max_per_keyword=max(1, min(max_per_keyword, 50)),
            bid_status=target.get("bid_status", "ongoing_bids"),
        )
        if target.get("ministries"):
            mins = [m.lower() for m in target["ministries"]]
            bids = [b for b in bids if any(m in b.get("ministry", "").lower() for m in mins)]
        db_res = gem_scraper.upsert_bids(db, bids) if bids else None
        return bids, db_res

    bids, db_res = await _run_gem(_scan)
    return {"watchlist": target, "count": len(bids), "bids": bids, "db_update": db_res}


@mcp.tool(annotations=_RO_DB)
async def get_bid_stats() -> dict[str, Any]:
    """Get comprehensive MongoDB statistics: counts, expiring in 7 days, ministries, types, pipeline stages."""
    db = _require_db()
    return await _run_gem(gem_scraper.get_stats, db)


@mcp.tool(annotations=_DESTRUCTIVE_DB)
async def cleanup_old_bids(days: int = 90) -> dict[str, Any]:
    """Delete stored bids scraped more than N days ago (1-365)."""
    db = _require_db()
    days = max(1, min(days, 365))
    deleted = await _run_gem(gem_scraper.delete_old_bids, db, days=days)
    return {"deleted_count": deleted, "older_than_days": days, "timestamp": datetime.now(timezone.utc).isoformat()}


@mcp.tool(annotations=_RO_DB)
async def export_bids(relevant_only: bool = False) -> dict[str, Any]:
    """Export stored bids from MongoDB as JSON sorted chronologically by end date."""
    db = _require_db()
    bids = await _run_gem(gem_scraper.export_json, db, relevant_only=relevant_only)
    return {"count": len(bids), "relevant_only": relevant_only, "bids": bids}


# ─── MCP Resources ────────────────────────────────────────────────────────────

@mcp.resource("gem://keywords")
def get_keywords() -> str:
    """Default monitored drone/UAV keywords list."""
    return json.dumps({
        "keywords": gem_scraper.VORTEX_KEYWORDS,
        "count": len(gem_scraper.VORTEX_KEYWORDS),
        "description": "Default keywords used to tag drone/UAV bids (augmented by custom watchlists in DB)",
    }, indent=2)


@mcp.resource("gem://config")
def get_config() -> str:
    """Current non-sensitive server configuration."""
    return json.dumps({
        "version": "2.0.0",
        "base_url": gem_scraper.BASE_URL,
        "all_bids_data_url": gem_scraper.ALL_BIDS_DATA,
        "advance_search_url": gem_scraper.SEARCH_BIDS_DATA,
        "bid_detail_url": gem_scraper.BID_DETAIL_URL,
        "request_delay_sec": gem_scraper.REQUEST_DELAY_SEC,
        "request_timeout_sec": gem_scraper.REQUEST_TIMEOUT_SEC,
        "proxy_configured": bool(gem_scraper.get_proxy_config()),
        "mongodb_db": os.getenv("MONGODB_DB", "gem_mcp"),
        "mongodb_connected": _state["db"] is not None,
    }, indent=2)


@mcp.resource("gem://stats")
async def get_stats_resource() -> str:
    """Live MongoDB statistics."""
    if _state["db"] is None:
        return json.dumps({"error": "Database not connected"})
    stats = await asyncio.to_thread(gem_scraper.get_stats, _state["db"])
    return json.dumps(stats, indent=2, default=str)


@mcp.resource("gem://urls")
def get_gem_urls() -> str:
    """Verified GeM portal endpoints used by this MCP suite."""
    return json.dumps({
        "bidplus": {
            "base": gem_scraper.BASE_URL,
            "all_bids_data": gem_scraper.ALL_BIDS_DATA,
            "search_bids": gem_scraper.SEARCH_BIDS_DATA,
            "bid_pdf": gem_scraper.BID_DETAIL_URL,
            "bid_result_view": gem_scraper.BID_RESULT_VIEW_URL,
            "corrigendum": gem_scraper.BID_CORRIGENDUM_URL,
            "other_details": gem_scraper.BID_OTHER_DETAILS,
            "directories": [
                gem_scraper.MINISTRY_LIST_URL,
                gem_scraper.STATE_LIST_URL,
                gem_scraper.ORG_LIST_URL,
                gem_scraper.DEPT_LIST_URL,
                gem_scraper.CITY_LIST_URL,
            ],
        },
        "legal_and_research": {
            "oms_circulars": gem_legal.GEM_OMS_URL,
            "terms_conditions": gem_legal.GEM_TC_URL,
            "atc_library": gem_legal.GEM_ATC_LIBRARY_URL,
            "stc_page": gem_legal.GEM_STC_PAGE_URL,
            "gtc_pdf_api": gem_legal.GEM_GTC_PDF_API,
            "buyers_guides": gem_legal.GEM_BUYERS_GUIDE_URL,
            "sellers_guides": gem_legal.GEM_SELLERS_GUIDE_URL,
            "faqs": gem_legal.GEM_FAQS_BASE_URL,
            "suspended_sellers": gem_legal.GEM_SUSPENDED_SELLERS_PAGE,
            "indiankanoon": gem_legal.INDIANKANOON_SEARCH_URL,
        },
    }, indent=2)


@mcp.resource("gem://legal-framework")
def get_legal_framework_resource() -> str:
    """Summary catalog of Indian Public Procurement & GeM governing rules."""
    return json.dumps(gem_legal.LEGAL_FRAMEWORK_RULES, indent=2)


@mcp.resource("gem://vendor-profile")
async def get_vendor_profile_resource() -> str:
    """Stored vendor eligibility profile."""
    profile = await asyncio.to_thread(gem_scraper.get_vendor_profile, _state["db"])
    return json.dumps(profile, indent=2, default=str)


# ─── MCP Prompts ───────────────────────────────────────────────────────────────

@mcp.prompt()
def analyze_procurement(sector: str = "defence") -> str:
    """Sector-specific procurement analysis workflow."""
    return f"""Analyze the current GeM procurement landscape for the '{sector}' sector:
1. Call search_bids(keyword="{sector}", bid_status="ongoing_bids") and advance_search_bids if targeting a specific ministry/state.
2. Call get_expiring_bids(days=14) and get_bid_stats() to review stored opportunities.
3. For top matches, call get_bid_detail and verify_legal_framework.
4. Also run research_across_websites_and_orders(query="{sector}", include_awarded_l1_details=True) to benchmark past L1 prices and winners."""


@mcp.prompt()
def drone_opportunity_report() -> str:
    """Comprehensive drone/UAV procurement opportunity report."""
    return """Generate a comprehensive drone/UAV GeM opportunity report:
1. Run search_drone_bids() and get_stored_bids(relevant_only=True, status="open", sort_by="end_date_iso", sort_order="asc").
2. For top open bids, run get_bid_detail, check_bid_eligibility, and verify_legal_framework.
3. Summarize deadlines, quantities, EMD/ePBG, MSE/Startup exemptions, MII rules, and legal red flags."""


@mcp.prompt()
def bid_deep_dive(bid_no: str) -> str:
    """Full legal, technical, and commercial deep-dive for a single bid."""
    return f"""Perform an exhaustive deep-dive on bid {bid_no}:
1. Call get_bid_detail(bid_no="{bid_no}", include_buyer_spec_pdf=True) and get_bid_corrigendums(bid_no="{bid_no}").
2. Call extract_bid_clauses_and_requirements(bid_no="{bid_no}") and verify_legal_framework(bid_no="{bid_no}").
3. Call check_bid_eligibility(bid_no="{bid_no}") against the vendor profile.
4. Call research_across_websites_and_orders using the item category to inspect historical awarded L1 bids, STCs, OMs, and court precedents."""


@mcp.prompt()
def bid_go_no_go_checklist(bid_no: str) -> str:
    """Generate a Packet-A submission & Go/No-Go compliance checklist for a bid."""
    return f"""Prepare a Go/No-Go and Packet-A submission checklist for {bid_no}:
1. Run check_bid_eligibility(bid_no="{bid_no}"), verify_legal_framework(bid_no="{bid_no}"), and extract_bid_clauses_and_requirements(bid_no="{bid_no}").
2. Output: (a) Eligibility verdict, (b) Mandatory documents to upload, (c) Statutory declarations (Rule 144(xi), MII, MSE Udyam, OEM MAF), (d) EMD/ePBG requirements, (e) Any unfair ATC clauses to challenge via pre-bid representation."""


@mcp.prompt()
def legal_and_precedent_research(topic: str) -> str:
    """Research GeM legal framework, OMs, GTC/STC/ATC rules, and High Court/Supreme Court orders."""
    return f"""Conduct authoritative legal & policy research on GeM for: "{topic}"
1. Call research_across_websites_and_orders(query="{topic}") across Indian Kanoon, GeM OMs, GTC PDF, standard ATC library, category STCs, guides, and FAQs.
2. For relevant OMs or court orders returned, read deeper using extract_document_text or read_court_order.
3. Cite exact GFR 2017 rules, GeM GTC/STC clauses, DoE/DPIIT OM dates, and court judgments."""


# ─── HTTP Endpoints (/, /logo.png, /favicon.ico, /health, /api/ingest) ────────

async def home_page(request: Request) -> HTMLResponse:
    """Landing page with logo, favicon, and MCP connection info."""
    html = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>GeM Marketplace &amp; Legal Workflow MCP</title>
  <link rel="icon" type="image/png" href="/logo.png" />
  <link rel="shortcut icon" href="/favicon.ico" />
  <link rel="apple-touch-icon" href="/logo.png" />
  <meta property="og:title" content="GeM Marketplace &amp; Legal Workflow MCP" />
  <meta property="og:description" content="Government e-Marketplace tender discovery, PDF parsing, legal framework verification, and precedent research MCP server." />
  <meta property="og:image" content="/logo.png" />
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 48px 20px; }
    .card { max-width: 720px; margin: 0 auto; background: #1e293b; border: 1px solid #334155; border-radius: 16px; padding: 32px; }
    .hdr { display: flex; align-items: center; gap: 18px; margin-bottom: 20px; }
    .hdr img { width: 72px; height: 72px; border-radius: 14px; object-fit: cover; border: 2px solid #475569; }
    h1 { font-size: 1.5rem; margin: 0; color: #f8fafc; }
    .sub { color: #94a3b8; margin-top: 4px; font-size: 0.95rem; }
    code { background: #0f172a; padding: 3px 8px; border-radius: 6px; color: #38bdf8; }
    ul { line-height: 1.8; color: #cbd5e1; }
    a { color: #38bdf8; }
  </style>
</head>
<body>
  <div class="card">
    <div class="hdr">
      <img src="/logo.png" alt="GeM MCP Logo" />
      <div>
        <h1>GeM Marketplace &amp; Legal Workflow MCP</h1>
        <div class="sub">Government e-Marketplace Intelligence, Legal Verification &amp; Research Server (v2.0.0)</div>
      </div>
    </div>
    <p><strong>MCP Streamable HTTP Endpoint:</strong> <code>/mcp</code></p>
    <p><strong>Health Check:</strong> <a href="/health"><code>/health</code></a></p>
    <ul>
      <li><strong>Discovery:</strong> <code>search_bids</code>, <code>advance_search_bids</code>, <code>list_gem_directories</code>, <code>search_gem_catalog</code></li>
      <li><strong>PDF &amp; Results:</strong> <code>get_bid_detail</code>, <code>get_bid_corrigendums</code>, <code>get_bid_results</code>, <code>extract_document_text</code></li>
      <li><strong>Legal Audit:</strong> <code>verify_legal_framework</code>, <code>extract_bid_clauses_and_requirements</code>, <code>check_bid_eligibility</code>, <code>check_suspended_sellers</code></li>
      <li><strong>Cross-Site Research:</strong> <code>research_across_websites_and_orders</code>, <code>research_gem_oms_and_policies</code>, <code>search_gem_gtc_and_atc</code>, <code>search_gem_stc</code>, <code>read_court_order</code></li>
      <li><strong>Pipeline:</strong> <code>get_expiring_bids</code>, <code>update_bid_tracking</code>, <code>manage_vendor_profile</code>, <code>manage_watchlists</code></li>
    </ul>
  </div>
</body>
</html>"""
    return HTMLResponse(html)


async def serve_logo(request: Request) -> FileResponse:
    """Serve the GeM MCP logo and favicon PNG."""
    if not os.path.exists(LOGO_PATH):
        return JSONResponse({"error": "Logo not found"}, status_code=404)
    return FileResponse(
        LOGO_PATH,
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )


async def health_check(request: Request) -> JSONResponse:
    """Non-blocking health check endpoint for Render and monitoring."""
    db_status = "disconnected"
    if _state["mongo_client"] is not None:
        try:
            await asyncio.to_thread(_state["mongo_client"].admin.command, "ping")
            db_status = "connected"
        except Exception:
            db_status = "error"

    status_code = 200 if db_status == "connected" else 503
    return JSONResponse(
        {
            "status": "healthy" if db_status == "connected" else "degraded",
            "service": "gem-mcp-server",
            "version": "2.0.0",
            "database": db_status,
            "proxy_configured": bool(gem_scraper.get_proxy_config()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        status_code=status_code,
    )


async def ingest_bids_endpoint(request: Request) -> JSONResponse:
    """Authenticated endpoint allowing an India-side collector to push scraped bids into MongoDB."""
    expected_key = os.getenv("INGEST_API_KEY", "").strip()
    if not expected_key:
        return JSONResponse({"error": "INGEST_API_KEY not configured on server"}, status_code=403)

    provided_key = request.headers.get("X-Ingest-Key", "").strip()
    if provided_key != expected_key:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    if _state["db"] is None:
        return JSONResponse({"error": "Database not connected"}, status_code=503)

    try:
        body = await request.json()
        bids = body.get("bids", [])
        if not isinstance(bids, list):
            return JSONResponse({"error": "'bids' must be a list"}, status_code=400)
        valid_bids = [b for b in bids if isinstance(b, dict) and b.get("bid_no")]
        result = await asyncio.to_thread(gem_scraper.upsert_bids, _state["db"], valid_bids)
        return JSONResponse({"status": "ok", "db_update": result})
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=400)


# ─── ASGI App (Starlette + MCPServer) ─────────────────────────────────────────

fastmcp_app = mcp.streamable_http_app(
    streamable_http_path="/mcp",
    json_response=True,
    stateless_http=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@contextlib.asynccontextmanager
async def lifespan(app_instance: Starlette):
    """Initialize MongoDB and run MCPServer's session manager lifespan."""
    log.info("Starting GeM MCP Server v2.0.0...")
    try:
        _state["mongo_client"] = await asyncio.to_thread(gem_scraper.get_mongo_client)
        _state["db"] = await asyncio.to_thread(gem_scraper.get_db, _state["mongo_client"])
        log.info("MongoDB connected and indexes ensured")
    except Exception as e:
        log.error(f"MongoDB init failed: {e}")
        log.warning("Server running without database — live scraping & legal research still active")

    async with fastmcp_app.router.lifespan_context(fastmcp_app):
        log.info("MCP session manager started")
        yield

    log.info("Shutting down GeM MCP Server...")
    if _state["mongo_client"] is not None:
        _state["mongo_client"].close()
        log.info("MongoDB connection closed")


class TrailingSlashMCPMiddleware:
    """Normalize /mcp/ -> /mcp so clients never hit a 307 Temporary Redirect."""

    def __init__(self, asgi_app):
        self.asgi_app = asgi_app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope.get("path") == "/mcp/":
            scope = dict(scope, path="/mcp", raw_path=b"/mcp")
        await self.asgi_app(scope, receive, send)


starlette_app = Starlette(
    routes=[
        Route("/", home_page, methods=["GET"]),
        Route("/logo.png", serve_logo, methods=["GET"]),
        Route("/favicon.ico", serve_logo, methods=["GET"]),
        Route("/favicon.png", serve_logo, methods=["GET"]),
        Route("/apple-touch-icon.png", serve_logo, methods=["GET"]),
        Route("/health", health_check, methods=["GET"]),
        Route("/api/ingest", ingest_bids_endpoint, methods=["POST"]),
    ] + fastmcp_app.routes,
    lifespan=lifespan,
)

cors_app = CORSMiddleware(
    starlette_app,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["Mcp-Session-Id"],
)

app = TrailingSlashMCPMiddleware(cors_app)


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    host = os.getenv("HOST", "0.0.0.0")
    log.info(f"Starting server on {host}:{port} (/mcp, /health)")
    uvicorn.run(app, host=host, port=port)
