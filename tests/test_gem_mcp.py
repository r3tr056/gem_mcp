"""
Deterministic unit & MCP ASGI tests for the GeM MCP Server Suite.
Run with: .venv/Scripts/pytest.exe tests/ -v
"""

from __future__ import annotations

import os
import sys
from unittest.mock import MagicMock, patch

import pytest
import requests
from starlette.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import gem_legal
import gem_scraper
import server


# ─── 1. Solr Document Parsing Tests ───────────────────────────────────────────

def test_parse_solr_doc_fixes_start_date_status_and_ra_urls():
    doc = {
        "b_id": [10125534],
        "b_bid_number": ["GEM/2026/B/8238994"],
        "b_category_name": ["Drone M7 Udan"],
        "b_total_quantity": [5],
        "b_status": [1],
        "b_bid_type": [1],
        "b_type": [0],
        "b_buyer_status": [0],
        "final_start_date_sort": ["2026-11-04T13:27:02Z"],
        "final_end_date_sort": ["2099-12-31T09:00:00Z"],
        "ba_official_details_minName": ["Ministry of Defence"],
        "ba_official_details_deptName": ["Indian Army"],
        "is_rc_bid": [1],
    }
    parsed = gem_scraper.parse_solr_doc(doc)
    assert parsed["bid_no"] == "GEM/2026/B/8238994"
    assert parsed["start_date"] == "04-11-2026 13:27"
    assert parsed["end_date"] == "31-12-2099 09:00"
    assert parsed["start_date_iso"] == "2026-11-04T13:27:02Z"
    assert parsed["end_date_iso"] == "2099-12-31T09:00:00Z"
    assert parsed["status"] == "open"
    assert parsed["bid_type"] == "BID"
    assert parsed["is_rc_bid"] is True
    assert parsed["detail_url"] == "https://bidplus.gem.gov.in/showbidDocument/10125534"


def test_parse_solr_doc_cancelled_and_direct_ra():
    cancelled_doc = {
        "b_id": [999],
        "b_bid_number": ["GEM/2026/B/999"],
        "b_status": [3],
        "b_bid_type": [5],
        "final_start_date_sort": ["2026-11-01T10:00:00Z"],
        "final_end_date_sort": ["2026-12-15T10:00:00Z"],
    }
    parsed = gem_scraper.parse_solr_doc(cancelled_doc)
    assert parsed["status"] == "cancelled"
    assert parsed["bid_type"] == "Direct RA"
    assert parsed["detail_url"] == "https://bidplus.gem.gov.in/showdirectradocumentPdf/999"


def test_parse_solr_doc_awarded_status():
    awarded_doc = {
        "b_id": [10220828],
        "b_bid_number": ["GEM/2026/R/777691"],
        "b_status": [2],
        "b_bid_type": [2],
        "b_buyer_status": [3],
        "b_eval_type": [1],
        "final_start_date_sort": ["2026-11-27T21:00:00Z"],
        "final_end_date_sort": ["2026-11-28T21:00:00Z"],
    }
    parsed = gem_scraper.parse_solr_doc(awarded_doc)
    assert parsed["status"] == "awarded"
    assert parsed["eval_stage"] == "Bid Award"
    assert parsed["bid_type"] == "RA"
    assert parsed["detail_url"] == "https://bidplus.gem.gov.in/list-ra-schedules/10220828"


# ─── 2. Fail-Fast Connection Error Handling ───────────────────────────────────

def test_refresh_csrf_raises_gem_connection_error_on_refused():
    sess = MagicMock(spec=requests.Session)
    sess.get.side_effect = requests.ConnectionError("[Errno 111] Connection refused")
    with pytest.raises(gem_scraper.GeMConnectionError) as exc_info:
        gem_scraper.refresh_csrf(sess, force=True)
    assert "GEM_PROXY_URL" in str(exc_info.value)


def test_fetch_bids_api_treats_404_as_zero_results():
    sess = MagicMock(spec=requests.Session)
    resp = MagicMock()
    resp.status_code = 404
    sess.post.return_value = resp
    res = gem_scraper.fetch_bids_api(sess, "csrf123", search_keyword="octocopter")
    assert res == {"numFound": 0, "start": 0, "docs": []}


def test_resolve_bid_id_uses_all_bids_for_awarded_bid():
    sess = MagicMock(spec=requests.Session)
    with patch("gem_scraper.search_bids", return_value=[{
        "bid_no": "GEM/2026/R/777691",
        "bid_id": "10220828",
        "detail_url": "https://bidplus.gem.gov.in/showradocumentPdf/10220828",
        "bid_type_code": 2,
    }]):
        bid_id, detail_url, code = gem_scraper.resolve_bid_id(sess, bid_no="GEM/2026/R/777691", db=None)
    assert bid_id == "10220828"
    assert code == 2
    assert "10220828" in detail_url


def test_om_synonym_scoring_matches_relaxation_pdf():
    score = gem_legal._score_text_match(
        "startup experience turnover exemption",
        "Department of Expenditure OM No. F.20/2/2014-PPD(Pt.) relaxsation_of_norms_1655212435.pdf",
    )
    assert score >= 4


def test_fetch_bid_result_falls_back_to_single_packet_view():
    empty_resp = MagicMock(status_code=200, text="")
    sp_html = """
    <html><body>
      <div>Bid Status: Active Quantity: 12 View Contract</div>
      <table>
        <tr><th>S.No.</th><th>Seller Name</th><th>Offered Item</th><th>Total Price</th><th>Rank</th><th>Status</th></tr>
        <tr><td>1</td><td>SHIVALIK TRADERS</td><td>Nabhyan Drone</td><td>` 105600.00</td><td>L1</td><td>Qualified</td></tr>
      </table>
    </body></html>
    """
    sp_resp = MagicMock(status_code=200, text=sp_html)
    sess = MagicMock(spec=requests.Session)
    sess.get.side_effect = [empty_resp, sp_resp]

    res = gem_scraper.fetch_bid_result(sess, "10165831")
    assert "getSinglePacketResultView/10165831" in res["result_url"]
    assert res["bid_status"] == "Active"
    assert res["contract_awarded"] is True
    assert res["financial_rankings"][0]["seller_name"] == "SHIVALIK TRADERS"
    assert res["financial_rankings"][0]["rank"] == "L1"
    assert res["financial_rankings"][0]["status"] == "Qualified"
    assert res["technical_evaluation"][0]["Status"] == "Qualified"


# ─── 3. Legal Verification, Clause Extraction & Eligibility Tests ─────────────

def test_verify_legal_framework_detects_prohibited_atc_clauses():
    sample_atc = """
    Buyer Added Bid Specific Terms and Conditions:
    1. Bidders must submit hard copy documents via courier within 3 days of bid opening as a pre-requisite to qualify.
    2. A non-refundable Tender fee of Rs 5000 is applicable.
    3. Bidder must have experience only from DRDO or IIT and strictly DJI make, no equivalent accepted.
    4. Refer to website https://example-external-terms.in/rules for SLA.
    """
    bid_detail = {
        "bid_no": "GEM/2026/B/123456",
        "eligibility": {"mse_relaxation": "No", "startup_relaxation": "No"},
        "financial": {"epbg_percentage": "10"},
        "atc_section_text": sample_atc,
        "full_text": sample_atc,
    }
    audit = gem_legal.verify_legal_framework(bid_detail=bid_detail)
    check_ids = {f["check_id"] for f in audit["findings"]}
    assert audit["compliance_status"] == "attention_required"
    assert "ATC-PHYSICAL-DOCS" in check_ids
    assert "ATC-TENDER-FEE" in check_ids
    assert "ATC-SPECIFIC-ORG-EXP" in check_ids
    assert "ATC-BRAND-RESTRICTION" in check_ids
    assert "ATC-EXTERNAL-URL" in check_ids
    assert "DOE-MSE-STARTUP-RELAXATION" in check_ids
    assert "DOE-EPBG-CAP" in check_ids


def test_verify_legal_framework_ignores_gem_printed_disclaimer():
    text_with_disclaimer = """
    1. Generic OPTION CLAUSE: 25%.
    /Disclaimer The Additional Terms and Conditions (ATC) have been incorporated by the Buyer.
    4. Seeking hard copy documents within 5 days of bid opening in physical form as a pre-requisite.
    11. Asking for any Tender fee / Bid Participation fee.
    This Bid is also governed by the General Terms and Conditions.
    In terms of GeM GTC clause 26 regarding land border with India.
    """
    audit = gem_legal.verify_legal_framework(raw_text=text_with_disclaimer)
    check_ids = {f["check_id"] for f in audit["findings"]}
    assert "ATC-PHYSICAL-DOCS" not in check_ids
    assert "ATC-TENDER-FEE" not in check_ids
    assert "ATC-OPTION-CLAUSE" in check_ids
    assert "ATC-LAND-BORDER" in check_ids
    assert audit["compliance_status"] == "standard_compliant"


def test_extract_clauses_and_eligibility_mse_oem_vs_trader():
    bid_detail = {
        "bid_no": "GEM/2026/B/777",
        "eligibility": {
            "bidder_turnover": "50 Lakh (s)",
            "past_experience_years": "3 Year (s)",
            "mse_relaxation": "Yes | Complete",
            "startup_relaxation": "Yes | Complete",
            "documents_required": ["Experience Criteria", "OEM Authorization Certificate"],
        },
        "financial": {"emd_required": "Yes", "emd_amount": "100000"},
        "preferences": {"mii_purchase_preference": "Yes", "mse_purchase_preference": "Yes"},
        "atc_section_text": "1. Generic OPTION CLAUSE 25%. Clause 26 land border with India.",
        "full_text": "OPTION CLAUSE 25% land border with India MSE Purchase Preference Yes MII Purchase Preference Yes",
        "links": {"buyer_specification_pdfs": ["https://mkp.gem.gov.in/spec.pdf"]},
    }
    clauses = gem_legal.extract_clauses_and_requirements(bid_detail=bid_detail)
    assert len(clauses["statutory_obligations"]) >= 3
    assert clauses["document_checklist"] == ["Experience Criteria", "OEM Authorization Certificate"]

    mse_oem_profile = {
        "is_mse": True,
        "udyam_registered": True,
        "is_dpiit_startup": False,
        "is_oem": True,
        "local_content_pct": 60,
        "annual_turnover_lakhs": 10,
        "past_experience_years": 1,
        "land_border_compliant": True,
    }
    verdict_oem = gem_legal.evaluate_bid_eligibility(bid_detail, mse_oem_profile)
    assert verdict_oem["verdict"] == "eligible"
    assert any("MSE Purchase Preference" in a for a in verdict_oem["advantages"])
    assert any("MII 20%" in a for a in verdict_oem["advantages"])

    trader_profile = dict(mse_oem_profile, is_oem=False)
    verdict_trader = gem_legal.evaluate_bid_eligibility(bid_detail, trader_profile)
    assert verdict_trader["verdict"] == "conditional"
    assert any(c["status"] == "ineligible_for_preference" for c in verdict_trader["criterion_checks"])


# ─── 4. MCP ASGI Server Stability Tests ───────────────────────────────────────

def test_mcp_server_endpoints_and_tool_error_propagation(monkeypatch):
    monkeypatch.setenv("INGEST_API_KEY", "test-secret")
    # Run without real MongoDB during unit tests
    with patch("gem_scraper.get_mongo_client", side_effect=RuntimeError("no local mongo")):
        with TestClient(server.app) as client:
            # 1. Landing page, logo, favicon, and health check
            home = client.get("/")
            assert home.status_code == 200
            assert 'href="/logo.png"' in home.text
            assert 'href="/favicon.ico"' in home.text

            for asset in ("/logo.png", "/favicon.ico", "/favicon.png"):
                resp_asset = client.get(asset)
                assert resp_asset.status_code == 200
                assert resp_asset.headers["content-type"].startswith("image/png")
                assert len(resp_asset.content) > 1000

            h = client.get("/health")
            assert h.status_code == 503
            assert h.json()["database"] == "disconnected"
            assert h.json()["version"] == "2.0.0"

            headers = {
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            }

            # 1b. MCP initialize includes serverInfo.icons
            r_init = client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "pytest", "version": "1.0"},
                    },
                },
                headers=headers,
            )
            assert r_init.status_code == 200
            srv_info = r_init.json()["result"]["serverInfo"]
            assert srv_info["icons"][0]["src"].endswith("/logo.png")

            # 2. Trailing slash /mcp/ does NOT 307 redirect, and ALL 29 tools are
            #    strictly schema-compatible with Gemini, ChatGPT, and Claude (no anyOf/null, all annotated)
            r_slash = client.post(
                "/mcp/",
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                headers=headers,
                follow_redirects=False,
            )
            assert r_slash.status_code == 200
            tools = r_slash.json()["result"]["tools"]
            tool_names = {t["name"] for t in tools}
            assert len(tools) == 29
            assert {
                "search_bids",
                "advance_search_bids",
                "verify_legal_framework",
                "search_gem_stc",
                "research_across_websites_and_orders",
            }.issubset(tool_names)

            import json as _json
            for t in tools:
                schema_str = _json.dumps(t["inputSchema"])
                assert "anyOf" not in schema_str, f"{t['name']} has anyOf in schema (breaks Gemini)"
                assert "oneOf" not in schema_str, f"{t['name']} has oneOf in schema"
                assert '"null"' not in schema_str, f"{t['name']} has null type in schema"
                assert "annotations" in t, f"{t['name']} missing MCP ToolAnnotations"

            # 2b. Verify Accept: application/json only and CORS preflight OPTIONS work
            r_json_only = client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "id": 11, "method": "tools/list", "params": {}},
                headers={"Content-Type": "application/json", "Accept": "application/json"},
            )
            assert r_json_only.status_code == 200
            r_opt = client.options(
                "/mcp",
                headers={"Origin": "https://claude.ai", "Access-Control-Request-Method": "POST"},
            )
            assert r_opt.status_code in (200, 204)

            # 3. Connection error in search_bids returns MCP isError=True cleanly
            with patch(
                "gem_scraper.search_bids",
                side_effect=gem_scraper.GeMConnectionError("Connection refused by GeM"),
            ):
                r_err = client.post(
                    "/mcp",
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {"name": "search_bids", "arguments": {"keyword": "drone"}},
                    },
                    headers=headers,
                )
                assert r_err.status_code == 200
                assert r_err.json()["result"]["isError"] is True
                assert "Connection refused" in r_err.json()["result"]["content"][0]["text"]

            # 4. Verify legal framework works completely offline with raw_text
            r_legal = client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "verify_legal_framework",
                        "arguments": {"raw_text": "Non-refundable tender fee of Rs 1000 required."},
                    },
                },
                headers=headers,
            )
            assert r_legal.status_code == 200
            assert r_legal.json()["result"]["isError"] is False
            assert "ATC-TENDER-FEE" in r_legal.json()["result"]["content"][0]["text"]

            # 5. Ingest auth protection
            r_unauth = client.post("/api/ingest", json={"bids": []}, headers={"X-Ingest-Key": "wrong"})
            assert r_unauth.status_code == 401
