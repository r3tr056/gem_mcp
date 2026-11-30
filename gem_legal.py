"""
GeM Legal Framework Verification, Clause Extraction & Cross-Source Research
===========================================================================
Provides:
1. Legal framework verification against GFR 2017, GeM 4.0 GTC, PPP-MII Order 2017,
   MSE Policy 2012, DoE OMs (Rule 144(xi), Debarment, EMD/ePBG, Services vs Works).
2. Automated clause & mandatory requirements extraction from GeM Bid PDFs / ATC text.
3. Vendor eligibility verification (turnover, experience, MSE/Startup relaxations, MII, OEM).
4. Live official GeM knowledge fetchers (60+ OMs & Circulars, 57-page GTC PDF,
   173 standard ATC clauses, Buyer/Seller/Vigilance Manuals, FAQs, Suspended Sellers).
5. Cross-website & precedent order research across Indian Kanoon court orders,
   GeM official OMs/GTC/ATC/guides, GeM awarded L1 bids, and GeM Marketplace catalog.
"""

from __future__ import annotations

import io
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

import requests
from bs4 import BeautifulSoup
from pypdf import PdfReader

import gem_scraper

log = logging.getLogger("gem.legal")

# ─── Official GeM Knowledge URLs ───────────────────────────────────────────────

GEM_OMS_URL = "https://gem.gov.in/support/government_oms_circulars"
GEM_TC_URL = "https://gem.gov.in/support/terms_conditions"
GEM_BUYERS_GUIDE_URL = "https://gem.gov.in/support/buyers"
GEM_SELLERS_GUIDE_URL = "https://gem.gov.in/support/sellers"
GEM_MISC_GUIDE_URL = "https://gem.gov.in/support/miscellaneous"
GEM_ATC_LIBRARY_URL = "https://gem.gov.in/additional-terms-and-conditions"
GEM_STC_PAGE_URL = "https://gem.gov.in/page/stc"
GEM_STC_DETAIL_URL = "https://gem.gov.in/page/stc_detail"
GEM_HANDBOOK_URL = "https://gem.gov.in/gem_hand_book"
GEM_FAQS_BASE_URL = "https://gem.gov.in/userFaqs"
GEM_GTC_PDF_API = "https://admin.gem.gov.in/apis/v1/gtc/pdfByDate/"
GEM_SUSPENDED_SELLERS_PAGE = "https://gem.gov.in/incidentmanagement/non-compliance-suspended-sellers"
GEM_SUSPENDED_SELLERS_API = "https://gem.gov.in/defaulter/get_non_compliance_suspended_sellers_data"
INDIANKANOON_SEARCH_URL = "https://indiankanoon.org/search/"
INDIANKANOON_BASE_URL = "https://indiankanoon.org"

REQUEST_TIMEOUT_SEC = float(os.getenv("REQUEST_TIMEOUT_SEC", "25"))
CACHE_TTL_SEC = 1800  # 30 minutes for official static/semi-static GeM portals

_cache_lock = threading.Lock()
_cache: dict[str, tuple[float, Any]] = {}


def _cache_get(key: str) -> Any | None:
    with _cache_lock:
        entry = _cache.get(key)
        if entry and (time.monotonic() - entry[0]) < CACHE_TTL_SEC:
            return entry[1]
    return None


def _cache_set(key: str, val: Any) -> Any:
    with _cache_lock:
        _cache[key] = (time.monotonic(), val)
    return val
    return val


# ─── Core Legal Rules Catalog (GFR 2017 / GeM GTC / DoE / DPIIT) ───────────────

LEGAL_FRAMEWORK_RULES: list[dict[str, str]] = [
    {
        "id": "GFR-149",
        "authority": "General Financial Rules (GFR) 2017 - Rule 149",
        "title": "Mandatory Procurement through GeM",
        "summary": "Procurement of common use goods and services by Ministries/Departments is mandatory on GeM for available categories, using Direct Purchase (up to INR 50,000), L1 comparison, or Bid/RA.",
    },
    {
        "id": "GFR-144-XI",
        "authority": "GFR 2017 Rule 144(xi) & GeM GTC Clause 26",
        "title": "Land Border Sharing Country Restrictions",
        "summary": "Any bidder from a country sharing a land border with India is eligible only if registered with the Competent Authority (DPIIT Registration Committee). False declaration leads to immediate contract termination and legal action.",
    },
    {
        "id": "GEM-GTC-4XIII",
        "authority": "GeM 4.0 GTC Clause 4(xiii) & Bid Document Mandatory Rules",
        "title": "Prohibited / Invalid Buyer Added ATC Clauses",
        "summary": "Buyers cannot use ATC to: (1) demand physical documents before bid opening, (2) procure Works under Goods/Service bids, (3) charge Tender Fee / Bid Participation fee, (4) restrict to specific brand/OEM or specific org/export experience, (5) reference external websites, (6) contravene EMD/ePBG/MII/MSE terms, or (7) require unapproved samples.",
    },
    {
        "id": "PPP-MII-2017",
        "authority": "DPIIT Public Procurement (Preference to Make in India) Order 2017 (Rev. 2020/2024)",
        "title": "Class-I / Class-II Local Supplier & Purchase Preference",
        "summary": "Class-I (>=50% local content) gets 20% purchase preference margin over non-Class-I L1 (up to L1+20%). Class-II (20%-50% local content) cannot get preference. Non-Local (<20%) restricted unless Global Tender Enquiry (GTE) allowed.",
    },
    {
        "id": "MSE-2012",
        "authority": "Public Procurement Policy for MSEs Order, 2012 (Ministry of MSME)",
        "title": "MSE Purchase Preference (L1+15%, 25% Share) & OEM Rule",
        "summary": "Valid Udyam-registered MSEs get price preference within L1+15% for up to 25% of bid quantity and EMD exemption. CRITICAL: Traders/resellers are EXCLUDED — bidder must be the OEM/Manufacturer (for Goods) or Service Provider (for Services).",
    },
    {
        "id": "DOE-RELAX-2016",
        "authority": "DoE OM No. F.20/2/2014-PPD(Pt.) & DPIIT Startup Relaxation",
        "title": "Turnover & Prior Experience Relaxation for MSEs & Startups",
        "summary": "Ministries/CPSUs are expected to relax prior turnover and experience criteria for MSEs and DPIIT-recognized Startups subject to meeting quality and technical specifications, unless public safety/health/critical defence justifies strict norms.",
    },
    {
        "id": "GFR-170-171",
        "authority": "GFR Rule 170-171 & DoE Performance Security OMs",
        "title": "EMD (Bid Security) & ePBG (Performance Security)",
        "summary": "EMD is generally 2%-5% of estimated value (exempt for MSEs, GeM Verified OEMs/Sellers with turnover >=500 Cr, Central/State PSUs). ePBG is typically 3%-5% (up to 10% in specific contracts), valid 60 days beyond contract obligations.",
    },
    {
        "id": "DOE-DEBAR-2021",
        "authority": "DoE OM Guidelines on Debarment of Firms from Bidding (02.11.2021) & GeM Incident Policy",
        "title": "Suspension, Debarment & Show-Cause Safeguards",
        "summary": "Debarment requires show-cause notice and proportionality. GeM Incident Management handles deviation, fake documents, non-delivery, and non-compliance.",
    },
    {
        "id": "DOE-ARB-2024",
        "authority": "DoE OM Guidelines for Arbitration & Mediation in Domestic Public Procurement Contracts (03.06.2024)",
        "title": "Dispute Resolution, Mediation & Vivad se Vishwas",
        "summary": "Arbitration clauses should normally be restricted to disputes under INR 10 Crore; larger disputes favor mediation / institutional resolution or courts.",
    },
]

# Patterns for identifying potentially restrictive/invalid or high-risk clauses in Bid PDFs / ATCs
_ATC_AUDIT_CHECKS: list[dict[str, Any]] = [
    {
        "id": "ATC-PHYSICAL-DOCS",
        "severity": "critical",
        "rule": "GeM GTC Prohibition — Physical Document Submission",
        "pattern": r"(?:hard\s*copy|physical\s*(?:copy|form|documents?|submission)|send\s*(?:by|via)\s*(?:post|courier)).{0,80}(?:before|prior|pre-?requisite|within\s*\d+\s*days\s*of\s*bid)",
        "message": "Clause appears to require physical/hard-copy documents as a prerequisite or before bid evaluation, which GeM GTC prohibits (online portal submission only, except EMD/ePBG instruments where permitted).",
        "representation": "Cite GeM Bid Document ATC Restriction #4: seeking hard copies/physical documents as a pre-requisite to qualify bidders is invalid on GeM.",
    },
    {
        "id": "ATC-TENDER-FEE",
        "severity": "critical",
        "rule": "GeM GTC Prohibition — Tender / Bid Participation Fee",
        "pattern": r"(?:tender\s*fee|bid\s*(?:participation|processing)\s*fee|non[- ]?refundable\s*fee|dd\s*(?:in\s*favour|for\s*tender))",
        "message": "Clause mentions a Tender Fee or Bid Participation Fee, which is strictly prohibited on GeM.",
        "representation": "Cite GeM Bid Document ATC Restriction #11: asking for any Tender Fee or Bid Participation Fee is prohibited on GeM.",
    },
    {
        "id": "ATC-WORKS-PROCUREMENT",
        "severity": "high",
        "rule": "DoE OM 13-01-2023 & GeM GTC — Works vs Goods/Services",
        "pattern": r"(?:civil\s*work|turnkey\s*construction|building\s*construction|execution\s*of\s*works|cpwd\s*manual\s*for\s*works)",
        "message": "Bid text references civil/construction works. Publishing bids on GeM for procurement of 'Works' violates GeM GTC ATC Restriction #5/#6.",
        "representation": "Verify against DoE OM dated 13-01-2023 (Definition of Services and Works) and GeM GTC ATC Restriction #5/#6.",
    },
    {
        "id": "ATC-SPECIFIC-ORG-EXP",
        "severity": "high",
        "rule": "GeM GTC Prohibition — Restrictive Organisation/Export Experience",
        "pattern": r"(?:experience\s*(?:only\s*)?(?:from|with|in)\s*(?:iit|nit|aiims|drdo|isro|army|navy|air\s*force|specific)|foreign\s*/?\s*export\s*experience\s*(?:mandatory|required))",
        "message": "Clause appears to restrict past experience to a specific organisation or require foreign/export experience.",
        "representation": "Cite GeM Bid Document ATC Restriction #8: seeking experience from a specific organisation/institute only or foreign/export experience is prohibited.",
    },
    {
        "id": "ATC-BRAND-RESTRICTION",
        "severity": "high",
        "rule": "GFR Rule 144 / CVC Guidelines — Brand-Specific Restriction",
        "pattern": r"(?:make\s*/?\s*brand\s*:\s*(?!any|reputed)|only\s*(?:make|brand)|strictly\s*(?:dji|ideaforge|asteria|hp|dell|lenovo|cisco|apple)|no\s*equivalent\s*(?:accepted|allowed))",
        "message": "Possible brand/OEM-specific restriction without 'or equivalent'. Under GFR 2017 Rule 144 & CVC guidelines, specs must remain generic unless PAC/proprietary justification applies.",
        "representation": "Request amendment adding 'or equivalent' or publishing Proprietary Article Certificate (PAC) justification per GFR Rule 166.",
    },
    {
        "id": "ATC-EXTERNAL-URL",
        "severity": "medium",
        "rule": "GeM GTC Prohibition — External Website Conditions",
        "pattern": r"(?:refer\s*(?:to)?\s*(?:website|portal|url)|https?://(?!bidplus\.gem\.gov\.in|gem\.gov\.in|mkp\.gem\.gov\.in|admin\.gem\.gov\.in)[a-z0-9.-]+)",
        "message": "Clause references an external URL/site for conditions, which violates GeM ATC Restriction #10 unless it is an official statutory reference.",
        "representation": "Cite GeM Bid Document ATC Restriction #10: buyer conditions cannot incorporate external website terms.",
    },
    {
        "id": "ATC-SAMPLE-PRE-EVAL",
        "severity": "medium",
        "rule": "GeM GTC Prohibition — Pre-Bid Sample / Trial Requirement",
        "pattern": r"(?:sample\s*(?:must|shall|to)\s*be\s*(?:submitted|deposited|provided)\s*(?:before|with\s*bid|prior)|demonstration\s*at\s*buyer\s*premises)",
        "message": "Clause requires sample submission or physical demonstration. Allowed only if explicitly covered by buyer Ministry/HQ published procurement policy.",
        "representation": "Check GeM GTC ATC Restriction #7: seek confirmation of controlling Ministry/HQ policy approval for sample/trial.",
    },
    {
        "id": "ATC-OPTION-CLAUSE",
        "severity": "info",
        "rule": "GeM GTC Option Clause (+/- 25%)",
        "pattern": r"option\s*clause.{0,120}25\s*%",
        "message": "Standard GeM ±25% quantity Option Clause applies at contract placement and during contract currency.",
        "representation": "Factor ±25% volume flexibility into unit pricing and supply-chain capacity.",
    },
    {
        "id": "ATC-LAND-BORDER",
        "severity": "info",
        "rule": "GFR Rule 144(xi) / GeM GTC Clause 26",
        "pattern": r"(?:land\s*border\s*with\s*india|clause\s*26)",
        "message": "Land Border sharing country compliance undertaking (GFR 144(xi)) is mandatory; ensure OEM components and sub-assemblies comply.",
        "representation": "Prepare signed Rule 144(xi) self-declaration / Competent Authority certificate if applicable.",
    },
]


# ─── Official GeM Knowledge Scrapers ───────────────────────────────────────────

# Procurement query synonym map so policy/OM title searches match DoE/DPIIT/GeM naming
_QUERY_SYNONYMS: dict[str, tuple[str, ...]] = {
    "startup": ("relaxsation", "relaxation", "norms", "f.20", "udyam", "mse"),
    "mse": ("msme", "udyam", "relaxsation", "relaxation", "prompt payment"),
    "experience": ("relaxsation", "relaxation", "norms", "f.20", "ppd"),
    "turnover": ("relaxsation", "relaxation", "norms", "f.20", "ppd"),
    "exemption": ("relaxsation", "relaxation", "norms", "bid security", "emd"),
    "relaxation": ("relaxsation", "norms", "f.20", "ppd"),
    "emd": ("bid security", "earnest money"),
    "epbg": ("performance security",),
    "mii": ("ppp-mii", "make in india", "local supplier", "dpiit"),
    "border": ("144", "land border", "neighbouring"),
    "debarment": ("debar", "vigilance", "incident", "suspended"),
    "arbitration": ("mediation", "vivad", "dispute"),
}


def _score_text_match(query: str, text: str) -> int:
    """Score relevance of text against query terms + procurement synonyms."""
    terms = [t for t in re.split(r"[\s,;/()-]+", query.lower().strip()) if len(t) >= 2]
    if not terms:
        return 1
    hay = text.lower()
    score = 0
    for t in terms:
        if t in hay:
            score += 3
        else:
            for syn in _QUERY_SYNONYMS.get(t, ()):
                if syn in hay:
                    score += 1
                    break
    return score


def fetch_gem_oms_circulars(query: str = "", limit: int = 30) -> list[dict[str, str]]:
    """Fetch and filter official Government OMs & Circulars from gem.gov.in."""
    cached = _cache_get("gem_oms")
    if cached is None:
        session = gem_scraper.get_thread_session()
        r = session.get(GEM_OMS_URL, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "lxml")
        tbl = soup.find("table")
        items: list[dict[str, str]] = []
        if tbl:
            for tr in tbl.find_all("tr")[1:]:
                tds = tr.find_all("td")
                if not tds:
                    continue
                title = " ".join(tds[0].get_text(" ", strip=True).split())
                details = " ".join(tds[1].get_text(" ", strip=True).split()) if len(tds) > 1 else ""
                a = tr.find("a", href=True)
                url = a["href"].strip() if a else ""
                if title:
                    items.append({"title": title, "details": details, "url": url})
        cached = _cache_set("gem_oms", items)

    if query:
        scored = [
            (_score_text_match(query, f"{it['title']} {it['details']} {it['url']}"), it)
            for it in cached
        ]
        matched = [it for sc, it in sorted(scored, key=lambda x: x[0], reverse=True) if sc > 0]
        return matched[:limit]
    return cached[:limit]


def fetch_gem_guides_and_policies(category: str = "all", query: str = "", limit: int = 40) -> list[dict[str, str]]:
    """Fetch official GeM Buyer, Seller, Terms/Conditions, and Miscellaneous guides/manuals."""
    sources = {
        "buyers": GEM_BUYERS_GUIDE_URL,
        "sellers": GEM_SELLERS_GUIDE_URL,
        "terms_conditions": GEM_TC_URL,
        "miscellaneous": GEM_MISC_GUIDE_URL,
    }
    cat = category.lower().strip()
    targets = sources if cat in ("", "all") else ({cat: sources[cat]} if cat in sources else sources)

    results: list[dict[str, str]] = []

    def _fetch_one_guide(src_name: str, url: str) -> list[dict[str, str]]:
        cache_key = f"guide_{src_name}"
        items = _cache_get(cache_key)
        if items is not None:
            return items
        sess = gem_scraper.get_thread_session()
        r = sess.get(url, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "lxml")
        tbl = soup.find("table")
        items = []
        if tbl:
            for tr in tbl.find_all("tr")[1:]:
                tds = tr.find_all("td")
                if not tds:
                    continue
                title = " ".join(tds[0].get_text(" ", strip=True).split())
                details = " ".join(tds[1].get_text(" ", strip=True).split()) if len(tds) > 1 else ""
                a = tr.find("a", href=True)
                doc_url = a["href"].split(" target=")[0].strip() if a else ""
                if title:
                    items.append({
                        "category": src_name,
                        "title": title,
                        "details": details,
                        "url": doc_url,
                    })
        return _cache_set(cache_key, items)

    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futs = [pool.submit(_fetch_one_guide, sname, surl) for sname, surl in targets.items()]
        for fut in futs:
            results.extend(fut.result())

    if cat in ("", "all"):
        results.append({
            "category": "handbook",
            "title": "GeM Handbook (Official Complete Procurement Guide PDF)",
            "details": "TYPE : PDF",
            "url": GEM_HANDBOOK_URL,
        })

    if query:
        scored = [
            (_score_text_match(query, f"{it['title']} {it['url']}"), it)
            for it in results
        ]
        matched = [it for sc, it in sorted(scored, key=lambda x: x[0], reverse=True) if sc > 0]
        return matched[:limit]
    return results[:limit]


def fetch_gem_atc_library(query: str = "", limit: int = 25) -> list[dict[str, str]]:
    """Fetch and search GeM's official 173 standard Additional Terms & Conditions (ATC) clauses."""
    cached = _cache_get("gem_atc_lib")
    if cached is None:
        session = gem_scraper.get_thread_session()
        r = session.get(GEM_ATC_LIBRARY_URL, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "lxml")
        clauses: list[dict[str, str]] = []
        for tbl in soup.find_all("table"):
            for tr in tbl.find_all("tr")[1:]:
                cells = [" ".join(c.get_text(" ", strip=True).split()) for c in tr.find_all("td")]
                if len(cells) >= 4:
                    clauses.append({
                        "sno": cells[0],
                        "category": cells[1],
                        "scope": cells[2] if len(cells) > 2 else "",
                        "type": cells[3] if len(cells) > 3 else "",
                        "clause_text": cells[4] if len(cells) > 4 else cells[-1],
                    })
        cached = _cache_set("gem_atc_lib", clauses)

    if query:
        q = query.lower().strip()
        terms = [t for t in re.split(r"\s+", q) if t]
        filtered = [
            c for c in cached
            if all(t in (c["category"] + " " + c["clause_text"]).lower() for t in terms)
        ]
        if not filtered:
            filtered = [
                c for c in cached
                if any(t in (c["category"] + " " + c["clause_text"]).lower() for t in terms)
            ]
        return filtered[:limit]
    return cached[:limit]


def search_gem_stc(
    query: str = "",
    category_code: str = "",
    limit: int = 10,
    fetch_details_count: int = 3,
) -> dict[str, Any]:
    """Search GeM's 14,000+ Category-Specific Special Terms & Conditions (STC) and fetch details."""
    session = gem_scraper.get_thread_session()
    if category_code:
        r_det = session.post(
            GEM_STC_DETAIL_URL,
            data={"category_code": category_code.strip(), "type": "Y"},
            timeout=REQUEST_TIMEOUT_SEC,
        )
        r_det.raise_for_status()
        soup_det = BeautifulSoup(r_det.text, "lxml")
        return {
            "category_code": category_code,
            "stc_text": " ".join(soup_det.get_text(" ", strip=True).split())[:6000],
            "source_url": GEM_STC_PAGE_URL,
        }

    cached = _cache_get("gem_stc_index")
    if cached is None:
        r = session.get(GEM_STC_PAGE_URL, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        matches = re.findall(r"get_detail\('([^']+)','([^']+)','([^']+)'\)", r.text)
        seen_codes: set[str] = set()
        index_items: list[dict[str, str]] = []
        for cat_code, cat_name, typ in matches:
            if cat_code not in seen_codes:
                seen_codes.add(cat_code)
                index_items.append({
                    "category_code": cat_code,
                    "category_name": cat_name,
                    "type": typ,
                })
        cached = _cache_set("gem_stc_index", index_items)

    terms = [t for t in re.split(r"\s+", query.lower().strip()) if t] if query else []
    matched = (
        [it for it in cached if all(t in (it["category_name"] + " " + it["category_code"]).lower() for t in terms)]
        if terms else cached
    )
    if terms and not matched:
        matched = [it for it in cached if any(t in (it["category_name"] + " " + it["category_code"]).lower() for t in terms)]

    selected = [dict(it) for it in matched[:limit]]
    detail_targets = selected[:max(0, min(fetch_details_count, 5))]
    if detail_targets:
        def _fetch_stc(item: dict[str, str]) -> None:
            try:
                r_det = gem_scraper.get_thread_session().post(
                    GEM_STC_DETAIL_URL,
                    data={"category_code": item["category_code"], "type": item["type"]},
                    timeout=REQUEST_TIMEOUT_SEC,
                )
                if r_det.status_code == 200:
                    item["stc_text"] = " ".join(BeautifulSoup(r_det.text, "lxml").get_text(" ", strip=True).split())[:1500]
            except Exception as e:
                item["stc_error"] = str(e)

        with ThreadPoolExecutor(max_workers=len(detail_targets)) as pool:
            list(pool.map(_fetch_stc, detail_targets))

    return {
        "query": query,
        "total_stc_categories": len(cached),
        "matched_count": len(matched),
        "results": selected,
        "source_url": GEM_STC_PAGE_URL,
    }


def search_gem_gtc_pdf(query: str = "", date_yyyymmdd: str = "", max_matches: int = 10) -> dict[str, Any]:
    """Download and search GeM's official 57-page General Terms and Conditions (GTC) PDF."""
    date_str = date_yyyymmdd.strip() or datetime.now(timezone.utc).strftime("%Y%m%d")
    cache_key = f"gtc_pdf_{date_str}"
    parsed = _cache_get(cache_key)
    if parsed is None:
        session = gem_scraper.get_thread_session()
        url = f"{GEM_GTC_PDF_API}?date={date_str}"
        r = session.get(url, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        reader = PdfReader(io.BytesIO(r.content))
        pages = [
            {"page": i + 1, "text": " ".join((p.extract_text() or "").split())}
            for i, p in enumerate(reader.pages)
        ]
        header_line = pages[0]["text"][:160] if pages else ""
        parsed = _cache_set(cache_key, {
            "url": url,
            "page_count": len(pages),
            "version_header": header_line,
            "pages": pages,
        })

    if not query:
        return {
            "url": parsed["url"],
            "page_count": parsed["page_count"],
            "version_header": parsed["version_header"],
            "sample_page_1": parsed["pages"][0]["text"][:1500] if parsed["pages"] else "",
        }

    terms = [t for t in re.split(r"\s+", query.lower().strip()) if t]
    matches: list[dict[str, Any]] = []
    for p in parsed["pages"]:
        txt_lower = p["text"].lower()
        score = sum(txt_lower.count(t) for t in terms)
        if score > 0 and all(t in txt_lower for t in terms):
            first_pos = txt_lower.find(terms[0])
            start = max(0, first_pos - 160)
            snippet = p["text"][start:start + 600]
            matches.append({"page": p["page"], "score": score, "snippet": snippet})
    if not matches:
        for p in parsed["pages"]:
            txt_lower = p["text"].lower()
            score = sum(txt_lower.count(t) for t in terms)
            if score > 0:
                first_pos = min(txt_lower.find(t) for t in terms if t in txt_lower)
                start = max(0, first_pos - 160)
                matches.append({"page": p["page"], "score": score, "snippet": p["text"][start:start + 600]})

    matches.sort(key=lambda m: m["score"], reverse=True)
    return {
        "url": parsed["url"],
        "version_header": parsed["version_header"],
        "query": query,
        "match_count": len(matches),
        "matches": matches[:max_matches],
    }


def fetch_gem_faqs(section: str = "seller", query: str = "", limit: int = 20) -> list[dict[str, str]]:
    """Fetch and search official GeM FAQs by section (latest_faq, buyer, seller, incident, services, forward_auction, vsv)."""
    sec = section.lower().strip() or "seller"
    valid_secs = {"latest_faq", "buyer", "seller", "incident", "services", "forward_auction", "vsv"}
    if sec not in valid_secs:
        sec = "seller"

    cache_key = f"faq_{sec}"
    faqs = _cache_get(cache_key)
    if faqs is None:
        session = gem_scraper.get_thread_session()
        url = f"{GEM_FAQS_BASE_URL}/{sec}"
        r = session.get(url, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "lxml")
        faqs = []
        for panel in soup.select(".panel"):
            title_el = panel.select_one(".panel-title a, .panel-title")
            body_el = panel.select_one(".panel-collapse .panel-body, .panel-body")
            q_txt = " ".join(title_el.get_text(" ", strip=True).split()) if title_el else ""
            a_txt = " ".join(body_el.get_text(" ", strip=True).split()) if body_el else ""
            if q_txt and a_txt and len(a_txt) > 15:
                faqs.append({"section": sec, "question": q_txt, "answer": a_txt[:1200], "source_url": url})
        _cache_set(cache_key, faqs)

    if query:
        terms = [t for t in re.split(r"\s+", query.lower().strip()) if t]
        filtered = [
            f for f in faqs
            if all(t in (f["question"] + " " + f["answer"]).lower() for t in terms)
        ]
        if not filtered:
            filtered = [
                f for f in faqs
                if any(t in (f["question"] + " " + f["answer"]).lower() for t in terms)
            ]
        return filtered[:limit]
    return faqs[:limit]


def check_suspended_sellers(query: str = "", limit: int = 25) -> dict[str, Any]:
    """Query GeM's official Non-Compliance Suspended/Delisted Sellers & Brands registry."""
    session = gem_scraper.get_thread_session()
    payload = {
        "draw": "1",
        "start": "0",
        "length": str(max(10, min(limit, 100))),
        "search[value]": re.sub(r"[^a-zA-Z0-9\s/]", "", query).strip(),
        "search[regex]": "false",
    }
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Referer": GEM_SUSPENDED_SELLERS_PAGE,
    }
    r = session.post(GEM_SUSPENDED_SELLERS_API, data=payload, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
    r.raise_for_status()
    data = r.json()
    records = data.get("data", [])
    return {
        "query": query,
        "total_records": data.get("recordsTotal", len(records)),
        "filtered_records": data.get("recordsFiltered", len(records)),
        "results": records[:limit],
        "source_url": GEM_SUSPENDED_SELLERS_PAGE,
    }


def extract_pdf_from_url(url: str, query: str = "", max_chars: int = 6000) -> dict[str, Any]:
    """Download and extract text from any GeM OM / Buyer Spec / GTC PDF URL."""
    session = gem_scraper.get_thread_session()
    r = session.get(url, timeout=REQUEST_TIMEOUT_SEC)
    r.raise_for_status()
    if "pdf" not in r.headers.get("Content-Type", "").lower() and r.content[:4] != b"%PDF":
        soup = BeautifulSoup(r.text, "lxml")
        for tag in soup(["script", "style", "nav", "header", "footer"]):
            tag.decompose()
        txt = " ".join(soup.get_text(" ", strip=True).split())
        return {"url": url, "content_type": "html", "text_excerpt": txt[:max_chars]}

    reader = PdfReader(io.BytesIO(r.content))
    pages = [" ".join((p.extract_text() or "").split()) for p in reader.pages]
    full = "\n\n".join(f"[Page {i+1}] {p}" for i, p in enumerate(pages) if p)

    matched_pages: list[dict[str, Any]] = []
    if query:
        terms = [t for t in re.split(r"\s+", query.lower().strip()) if t]
        for i, p in enumerate(pages, 1):
            if any(t in p.lower() for t in terms):
                matched_pages.append({"page": i, "excerpt": p[:1000]})

    return {
        "url": url,
        "content_type": "pdf",
        "page_count": len(reader.pages),
        "matched_pages": matched_pages[:8],
        "text_excerpt": full[:max_chars],
    }


# ─── Clause Extraction & Legal Verification ───────────────────────────────────

def extract_clauses_and_requirements(
    bid_detail: dict[str, Any] | None = None,
    raw_text: str = "",
) -> dict[str, Any]:
    """Identify and structure mandatory clauses, obligations, and numbered ATC items."""
    text = raw_text or ""
    if bid_detail:
        text = text or (bid_detail.get("full_text") or bid_detail.get("full_text_excerpt") or "")
    flat = " ".join(text.split())

    # Split numbered Buyer Added ATC clauses if available
    atc_section = (bid_detail or {}).get("atc_section_text", "") or ""
    if not atc_section and "Buyer Added Bid Specific Terms and Conditions" in flat:
        idx = flat.find("Buyer Added Bid Specific Terms and Conditions")
        atc_section = flat[idx:idx + 6000]

    atc_clauses: list[dict[str, str]] = []
    if atc_section:
        # Split on numbered markers like "1 . Generic", "2. Buyer Added", etc.
        parts = re.split(r"(?=\b\d{1,2}\s*\.\s*(?:Generic|[A-Z][a-z]+))", atc_section)
        for p in parts:
            cleaned = p.strip()
            if len(cleaned) > 25 and re.match(r"^\d{1,2}\s*\.", cleaned):
                atc_clauses.append({"clause": cleaned[:600]})

    elig = (bid_detail or {}).get("eligibility", {})
    fin = (bid_detail or {}).get("financial", {})
    pref = (bid_detail or {}).get("preferences", {})

    statutory_obligations: list[str] = []
    if re.search(r"land\s*border|clause\s*26|144\s*\(xi\)", flat, re.I):
        statutory_obligations.append("GFR Rule 144(xi) / GeM GTC Clause 26 Land Border Declaration required")
    if pref.get("mii_purchase_preference") == "Yes" or re.search(r"MII\s*Purchase\s*Preference\s*Yes", flat, re.I):
        statutory_obligations.append("PPP-MII Order 2017 Local Content Self-Certification (Class-I >=50% / Class-II >=20%)")
    if pref.get("mse_purchase_preference") == "Yes" or re.search(r"MSE\s*Purchase\s*Preference\s*Yes", flat, re.I):
        statutory_obligations.append("MSE Udyam Registration + OEM/Manufacturer proof (Traders excluded from MSE preference)")
    if re.search(r"Option\s*Clause", flat, re.I):
        statutory_obligations.append("Option Clause: Buyer may increase/decrease quantity up to +/- 25%")

    return {
        "bid_no": (bid_detail or {}).get("bid_no", ""),
        "eligibility_criteria": elig,
        "financial_obligations": fin,
        "purchase_preferences": pref,
        "document_checklist": elig.get("documents_required", []),
        "statutory_obligations": statutory_obligations,
        "consignees": (bid_detail or {}).get("consignees", []),
        "atc_clauses_count": len(atc_clauses),
        "atc_clauses": atc_clauses[:20],
        "embedded_spec_and_policy_links": (bid_detail or {}).get("links", {}),
    }


def _strip_gem_disclaimer(text: str) -> str:
    """Remove GeM's printed ATC Disclaimer boilerplate so it doesn't cause false-positive audits."""
    cleaned = re.sub(
        r"(?:/?\s*Disclaimer\s+)?The\s+Additional\s+Terms\s+and\s+Conditions\s*\(ATC\)\s+have\s+been\s+incorporated\s+by\s+the\s+Buyer.*?(?=This\s+Bid\s+is\s+also\s+governed\s+by\s+the\s+General\s+Terms\s+and\s+Conditions|$)",
        " ",
        text,
        flags=re.I | re.S,
    )
    return cleaned


def verify_legal_framework(
    bid_detail: dict[str, Any] | None = None,
    raw_text: str = "",
) -> dict[str, Any]:
    """Audit a GeM bid or ATC text against GFR 2017, GeM GTC, PPP-MII, MSE Policy, and DoE OMs."""
    text = raw_text or ""
    if bid_detail:
        atc_only = bid_detail.get("atc_section_text", "")
        if atc_only:
            text = text or atc_only
        else:
            parts = [
                bid_detail.get("full_text", ""),
                bid_detail.get("full_text_excerpt", ""),
            ]
            text = text or "\n".join(p for p in parts if p)
    flat = " ".join(_strip_gem_disclaimer(text).split())
    full_flat = " ".join(
        ((bid_detail or {}).get("full_text") or (bid_detail or {}).get("full_text_excerpt") or text).split()
    )

    findings: list[dict[str, str]] = []
    for chk in _ATC_AUDIT_CHECKS:
        target_text = full_flat if chk["id"] == "ATC-LAND-BORDER" else flat
        m = re.search(chk["pattern"], target_text, re.I)
        if m:
            start = max(0, m.start() - 60)
            snippet = target_text[start:m.end() + 120]
            findings.append({
                "check_id": chk["id"],
                "severity": chk["severity"],
                "rule": chk["rule"],
                "message": chk["message"],
                "matched_snippet": snippet,
                "suggested_representation": chk["representation"],
            })

    # Structured checks from parsed PDF fields
    if bid_detail:
        elig = bid_detail.get("eligibility", {})
        fin = bid_detail.get("financial", {})
        mse_rel = str(elig.get("mse_relaxation", "")).lower()
        startup_rel = str(elig.get("startup_relaxation", "")).lower()
        if mse_rel == "no" or startup_rel == "no":
            findings.append({
                "check_id": "DOE-MSE-STARTUP-RELAXATION",
                "severity": "medium",
                "rule": "DoE OM No. F.20/2/2014-PPD(Pt.) — MSE & Startup Relaxation",
                "message": (
                    f"Prior experience/turnover relaxation is marked No (MSE={elig.get('mse_relaxation')}, "
                    f"Startup={elig.get('startup_relaxation')}). Under DoE/DPIIT norms, relaxation should be granted "
                    "unless public safety, health, or critical strategic defence justifies strict norms."
                ),
                "matched_snippet": f"MSE Relaxation: {elig.get('mse_relaxation')} | Startup Relaxation: {elig.get('startup_relaxation')}",
                "suggested_representation": "If non-critical item, submit pre-bid representation requesting MSE/Startup relaxation per DoE OM F.20/2/2014-PPD(Pt.).",
            })

        epbg_pct_str = str(fin.get("epbg_percentage", "") or "").strip()
        if epbg_pct_str:
            try:
                epbg_val = float(epbg_pct_str)
                if epbg_val > 5.0:
                    findings.append({
                        "check_id": "DOE-EPBG-CAP",
                        "severity": "medium",
                        "rule": "GFR Rule 171 & DoE Performance Security OMs (3%-5% standard)",
                        "message": f"ePBG percentage is {epbg_val}%, which is above the typical 3%-5% range.",
                        "matched_snippet": f"ePBG Percentage: {epbg_val}%",
                        "suggested_representation": "Verify if higher ePBG is justified; consider requesting reduction to 3%-5% per DoE Performance Security OMs.",
                    })
            except ValueError:
                pass

    severity_weights = {"critical": 3, "high": 2, "medium": 1, "info": 0}
    risk_score = sum(severity_weights.get(f["severity"], 0) for f in findings)
    compliance_status = (
        "attention_required" if any(f["severity"] in ("critical", "high") for f in findings)
        else ("review_recommended" if any(f["severity"] == "medium" for f in findings) else "standard_compliant")
    )

    return {
        "bid_no": (bid_detail or {}).get("bid_no", ""),
        "compliance_status": compliance_status,
        "risk_score": risk_score,
        "findings_count": len(findings),
        "findings": findings,
        "framework_reference": [r["id"] for r in LEGAL_FRAMEWORK_RULES],
        "framework_resource_uri": "gem://legal-framework",
        "representation_tips": [
            "Raise representations before GeM cutoff (check get_bid_corrigendums).",
            "Cite exact GeM GTC Clause 4(xiii), GFR 2017 Rules, and DoE/DPIIT OM dates.",
            "Upload Udyam (MSE), DPIIT Startup certificate, and MII declaration in Packet A.",
        ],
    }


def evaluate_bid_eligibility(
    bid_detail: dict[str, Any],
    vendor_profile: dict[str, Any],
) -> dict[str, Any]:
    """Evaluate vendor eligibility (turnover, experience, MSE/Startup exemptions, MII, OEM) for a bid."""
    elig = bid_detail.get("eligibility", {})
    fin = bid_detail.get("financial", {})
    pref = bid_detail.get("preferences", {})

    checks: list[dict[str, Any]] = []
    blockers: list[str] = []
    advantages: list[str] = []

    is_mse = bool(vendor_profile.get("is_mse") and vendor_profile.get("udyam_registered", True))
    is_startup = bool(vendor_profile.get("is_dpiit_startup"))
    is_oem = bool(vendor_profile.get("is_oem"))
    mse_relaxed = str(elig.get("mse_relaxation", "")).lower().startswith("yes")
    startup_relaxed = str(elig.get("startup_relaxation", "")).lower().startswith("yes")
    exempted = (is_mse and mse_relaxed) or (is_startup and startup_relaxed)

    # 1. Turnover check
    req_to_str = elig.get("bidder_turnover", "")
    m_to = re.search(r"(\d+(?:\.\d+)?)", req_to_str)
    req_to = float(m_to.group(1)) if m_to else 0.0
    vendor_to = float(vendor_profile.get("annual_turnover_lakhs", 0) or 0)
    if req_to > 0:
        if exempted:
            checks.append({"criterion": "Bidder Annual Turnover", "required": req_to_str, "vendor": f"{vendor_to} Lakhs", "status": "exempted", "note": "MSE/Startup relaxation applies"})
        elif vendor_to >= req_to:
            checks.append({"criterion": "Bidder Annual Turnover", "required": req_to_str, "vendor": f"{vendor_to} Lakhs", "status": "pass"})
        else:
            checks.append({"criterion": "Bidder Annual Turnover", "required": req_to_str, "vendor": f"{vendor_to} Lakhs", "status": "fail"})
            blockers.append(f"Turnover {vendor_to}L < required {req_to}L (no MSE/Startup exemption).")

    # 2. Past Experience check
    req_exp_str = elig.get("past_experience_years", "")
    m_exp = re.search(r"(\d+)", req_exp_str)
    req_exp = int(m_exp.group(1)) if m_exp else 0
    vendor_exp = int(vendor_profile.get("past_experience_years", 0) or 0)
    if req_exp > 0:
        if exempted:
            checks.append({"criterion": "Past Experience", "required": req_exp_str, "vendor": f"{vendor_exp} Years", "status": "exempted", "note": "MSE/Startup relaxation applies"})
        elif vendor_exp >= req_exp:
            checks.append({"criterion": "Past Experience", "required": req_exp_str, "vendor": f"{vendor_exp} Years", "status": "pass"})
        else:
            checks.append({"criterion": "Past Experience", "required": req_exp_str, "vendor": f"{vendor_exp} Years", "status": "fail"})
            blockers.append(f"Experience {vendor_exp} yrs < required {req_exp} yrs (no MSE/Startup exemption).")

    # 3. OEM Authorization & MSE Purchase Preference check
    docs_req = elig.get("documents_required", [])
    needs_oem_auth = any("oem" in d.lower() for d in docs_req)
    if needs_oem_auth and not is_oem:
        checks.append({"criterion": "OEM Authorization", "required": "OEM Authorization Certificate", "vendor": "Reseller (non-OEM)", "status": "action_needed", "note": "Must obtain OEM Authorization Form (MAF) for this bid."})
    if pref.get("mse_purchase_preference") == "Yes":
        if is_mse and is_oem:
            advantages.append("Eligible for MSE Purchase Preference (L1+15% matching for up to 25% quantity) as MSE OEM.")
        elif is_mse and not is_oem:
            checks.append({"criterion": "MSE Purchase Preference", "required": "MSE + OEM", "vendor": "MSE Trader/Reseller", "status": "ineligible_for_preference", "note": "Traders are excluded from MSE Purchase Preference on GeM."})

    # 4. EMD exemption
    if fin.get("emd_required") == "Yes":
        if is_mse:
            advantages.append("Eligible for EMD exemption via valid Udyam MSE certificate (upload proof in Packet A).")
        else:
            checks.append({"criterion": "EMD", "required": fin.get("emd_amount") or "Yes", "vendor": "Non-MSE", "status": "action_needed", "note": "Arrange EMD instrument / BG per Advisory Bank."})

    # 5. MII Purchase Preference
    local_pct = float(vendor_profile.get("local_content_pct", 0) or 0)
    if pref.get("mii_purchase_preference") == "Yes":
        if local_pct >= 50:
            advantages.append(f"Class-I Local Supplier ({local_pct}% local content) — qualifies for MII 20% price preference margin.")
        elif local_pct >= 20:
            checks.append({"criterion": "PPP-MII Class", "required": "MII Preference", "vendor": f"Class-II ({local_pct}%)", "status": "pass_no_preference"})
        else:
            checks.append({"criterion": "PPP-MII Class", "required": "Local Supplier", "vendor": f"Non-Local ({local_pct}%)", "status": "warning", "note": "Non-local suppliers may be restricted in MII bids."})

    # 6. Land Border Rule 144(xi)
    if not vendor_profile.get("land_border_compliant", True):
        blockers.append("Bidder/OEM must hold Competent Authority registration under GFR Rule 144(xi).")

    verdict = "not_eligible" if blockers else ("conditional" if any(c["status"] == "action_needed" for c in checks) else "eligible")
    return {
        "bid_no": bid_detail.get("bid_no", ""),
        "verdict": verdict,
        "blockers": blockers,
        "advantages": advantages,
        "criterion_checks": checks,
        "required_documents_checklist": docs_req,
    }


# ─── Cross-Website & Previous Orders Research ─────────────────────────────────

def search_indiankanoon_orders(query: str, max_results: int = 8) -> dict[str, Any]:
    """Search High Court & Supreme Court procurement orders/judgments on indiankanoon.org."""
    session = gem_scraper.get_thread_session()
    try:
        r = session.get(
            INDIANKANOON_SEARCH_URL,
            params={"formInput": query},
            timeout=REQUEST_TIMEOUT_SEC,
        )
        r.raise_for_status()
    except requests.RequestException as e:
        return {"source": "indiankanoon", "error": str(e), "results": []}

    soup = BeautifulSoup(r.text, "lxml")
    results: list[dict[str, str]] = []
    for res in soup.select(".result")[:max_results]:
        a = res.select_one(".result_title a")
        src = res.select_one(".docsource")
        hl = res.select_one(".headline")
        href = a["href"] if a and a.has_attr("href") else ""
        doc_url = f"{INDIANKANOON_BASE_URL}{href}" if href.startswith("/") else href
        doc_id_m = re.search(r"/(?:doc|docfragment)/(\d+)/", href)
        results.append({
            "title": " ".join(a.get_text(" ", strip=True).split()) if a else "",
            "court": " ".join(src.get_text(" ", strip=True).split()) if src else "",
            "snippet": " ".join(hl.get_text(" ", strip=True).split())[:350] if hl else "",
            "doc_id": doc_id_m.group(1) if doc_id_m else "",
            "url": doc_url,
        })

    return {
        "source": "indiankanoon",
        "query": query,
        "count": len(results),
        "results": results,
    }


def fetch_indiankanoon_doc(doc_id_or_url: str, max_chars: int = 6000) -> dict[str, Any]:
    """Fetch key text/paragraphs of a court order/judgment from indiankanoon.org."""
    session = gem_scraper.get_thread_session()
    if doc_id_or_url.startswith("http"):
        # Normalize docfragment URLs to /doc/{id}/ so full judgment loads
        m = re.search(r"/(?:doc|docfragment)/(\d+)/", doc_id_or_url)
        url = f"{INDIANKANOON_BASE_URL}/doc/{m.group(1)}/" if m else doc_id_or_url
    else:
        url = f"{INDIANKANOON_BASE_URL}/doc/{doc_id_or_url.strip('/')}/"

    r = session.get(url, timeout=REQUEST_TIMEOUT_SEC)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "lxml")
    title_el = soup.select_one(".doc_title, h2")
    court_el = soup.select_one(".docsource_main, .doc_bench")
    judgments_el = soup.select_one(".judgments") or soup
    paragraphs = [
        " ".join(p.get_text(" ", strip=True).split())
        for p in judgments_el.find_all(["p", "pre"])
        if len(p.get_text(strip=True)) > 20
    ]
    joined = "\n\n".join(paragraphs)
    return {
        "url": url,
        "title": " ".join(title_el.get_text(" ", strip=True).split()) if title_el else "",
        "court": " ".join(court_el.get_text(" ", strip=True).split()) if court_el else "",
        "excerpt": joined[:max_chars],
    }


def search_across_sources(
    query: str,
    sources: list[str] | None = None,
    include_awarded_l1_details: bool = False,
    max_per_source: int = 5,
) -> dict[str, Any]:
    """Concurrent unified research across GeM OMs, GTC, ATC, STC, Guides, FAQs, Awarded Bids, MKP Catalog, and Indian Kanoon."""
    enabled = [s for s in (sources or [
        "gem_oms",
        "gem_gtc",
        "gem_atc",
        "gem_stc",
        "gem_guides",
        "gem_faqs",
        "gem_precedent_bids",
        "gem_catalog",
        "indiankanoon",
    ])]
    report: dict[str, Any] = {"query": query, "sources": {}}

    def _run_source(src: str) -> Any:
        if src == "gem_oms":
            return fetch_gem_oms_circulars(query=query, limit=max_per_source)
        if src == "gem_gtc":
            return search_gem_gtc_pdf(query=query, max_matches=max_per_source)
        if src == "gem_atc":
            return fetch_gem_atc_library(query=query, limit=max_per_source)
        if src == "gem_stc":
            return search_gem_stc(
                query=query, limit=max_per_source, fetch_details_count=min(2, max_per_source)
            )
        if src == "gem_guides":
            return fetch_gem_guides_and_policies(query=query, limit=max_per_source)
        if src == "gem_faqs":
            return fetch_gem_faqs(section="seller", query=query, limit=max_per_source)
        if src == "gem_precedent_bids":
            sess = gem_scraper.get_thread_session()
            awarded = gem_scraper.search_bids(
                sess,
                keyword=query,
                max_results=max_per_source,
                bid_status="bidrastatus",
                eval_status="bid_awarded",
                sort="Bid-End-Date-Latest",
            )
            if include_awarded_l1_details and awarded:
                def _enrich(b: dict[str, Any]) -> None:
                    if b.get("bid_id"):
                        try:
                            res_view = gem_scraper.fetch_bid_result(gem_scraper.get_thread_session(), b["bid_id"])
                            b["financial_rankings"] = res_view.get("financial_rankings", [])[:3]
                        except Exception:
                            pass

                with ThreadPoolExecutor(max_workers=min(3, len(awarded[:3]))) as l1_pool:
                    list(l1_pool.map(_enrich, awarded[:3]))
            return [gem_scraper.compact_bid(b) | ({"financial_rankings": b["financial_rankings"]} if "financial_rankings" in b else {}) for b in awarded]
        if src == "gem_catalog":
            sess = gem_scraper.get_thread_session()
            return gem_scraper.search_marketplace_catalog(sess, query, max_items=max_per_source)
        if src == "indiankanoon":
            ik_q = query if "gem" in query.lower() else f"GeM procurement {query}"
            return search_indiankanoon_orders(ik_q, max_results=max_per_source)
        return {"error": f"Unknown source '{src}'"}

    with ThreadPoolExecutor(max_workers=min(6, max(1, len(enabled)))) as pool:
        future_map = {pool.submit(_run_source, src): src for src in enabled}
        for fut in as_completed(future_map):
            src = future_map[fut]
            try:
                report["sources"][src] = fut.result()
            except Exception as e:
                report["sources"][src] = {"error": str(e)}

    return report
