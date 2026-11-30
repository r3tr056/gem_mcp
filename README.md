# GeM MCP Server — Complete Government e-Marketplace Intelligence & Legal Suite

A **Model Context Protocol (MCP)** server for automating end-to-end **Government e-Marketplace (GeM)** workflows: live tender discovery, PDF eligibility extraction, legal framework verification, clause & red-flag auditing, cross-website & court-order research, L1 precedent analysis, and bid pipeline tracking.

---

## Capabilities

### 1. Live Discovery & Directory Tools
| Tool | Description |
| :--- | :--- |
| `search_bids` | Search `/all-bids-data` with status (`ongoing_bids`, `bidrastatus`, `cancelled_bids`), type (`product`, `service`, `bidToRA`, `boq`, `rcbid`, `gt`), high-value, and date filters |
| `advance_search_bids` | Search `/search-bids` by `bid_no`, `ministry`, `buyer_state`, `organization`, `department`, `consignee_state`/`city`, or `boq_title` |
| `get_latest_bids` | Crawl latest paginated GeM bid listings |
| `search_drone_bids` | Fail-fast crawl across monitored drone/UAV keywords |
| `list_gem_directories` | Fetch official GeM Ministries, States, Organizations, Departments, and Cities |
| `search_gem_catalog` | Search `mkp.gem.gov.in` product & service categories |

### 2. Bid Deep-Dive, PDF Parsing & Results
| Tool | Description |
| :--- | :--- |
| `get_bid_detail` | Downloads and parses official Bid/RA PDF (`pypdf`) + embedded Buyer Spec/GTC PDF URLs + corrigendums + results |
| `get_bid_corrigendums` | Check corrigendum date extensions and representation flags |
| `get_bid_results` | Scrape technical evaluation and financial L1/L2/L3 rankings & prices (`getBidResultView`) |
| `extract_document_text` | Download & search any Buyer Spec PDF, OM PDF, ATC PDF, or GTC PDF URL |

### 3. Legal Framework Verification, Clause Audit & Eligibility
| Tool | Description |
| :--- | :--- |
| `verify_legal_framework` | Audit bids/ATCs against **GFR 2017**, **GeM 4.0 GTC Clause 4(xiii)** prohibitions, **PPP-MII Order 2017**, **MSE Policy 2012**, **Rule 144(xi)**, and **DoE OMs** |
| `extract_bid_clauses_and_requirements` | Structured breakdown of turnover/experience gates, EMD/ePBG, Packet-A documents, statutory declarations, and numbered Buyer ATC clauses |
| `check_bid_eligibility` | Automated Go/No-Go eligibility check against your saved Vendor Profile |
| `check_suspended_sellers` | Query GeM's Non-Compliance Suspended / Delisted Sellers & Brands registry |

### 4. Cross-Website & Precedent Orders Research
| Tool | Description |
| :--- | :--- |
| `research_gem_oms_and_policies` | Search 60+ official Government OMs & Circulars + Buyer/Seller/Vigilance Manuals & Handbook |
| `search_gem_gtc_and_atc` | Search the live 57-page GeM 4.0 GTC PDF and 173 standard GeM ATC clause templates |
| `search_gem_stc` | Search GeM's 14,000+ category-specific Special Terms & Conditions (STC) & SLAs |
| `search_gem_faqs` | Search official GeM FAQs (`seller`, `buyer`, `incident`, `services`, `forward_auction`, `vsv`) |
| `research_across_websites_and_orders` | Unified search across **Indian Kanoon** court orders, GeM OMs, GTC, ATC, Guides, FAQs, Awarded L1 Precedent Bids, and MKP Catalog |
| `read_court_order` | Read full excerpts/holdings of an Indian Kanoon High Court or Supreme Court order |

### 5. Pipeline Tracking, Alerts & Automation
| Tool | Description |
| :--- | :--- |
| `get_stored_bids` | Query MongoDB with chronological `end_date_iso` sorting, stage, ministry, and keyword filters |
| `get_expiring_bids` | Find open bids closing within the next N days, soonest-first |
| `lookup_bid` | Look up a specific bid in MongoDB |
| `update_bid_tracking` | Track bids through stages (`new`, `reviewing`, `shortlisted`, `preparing`, `submitted`, `won`, `lost`, `archived`) with notes & tags |
| `manage_vendor_profile` | Get/set company turnover, experience, MSE/Startup/MII/OEM status |
| `manage_watchlists` | Create, list, delete, and run custom multi-keyword procurement watchlists |
| `get_bid_stats` | Counts, 7-day expiring count, top ministries, bid types, pipeline stage breakdown |
| `cleanup_old_bids` | Prune bids scraped more than N days ago |
| `export_bids` | Export stored bids chronologically as JSON |

---

## Deploying to Render (Important Network Note)

`bidplus.gem.gov.in` blocks connections from many non-Indian datacenter IPs (such as Render's Singapore region) with `Connection refused`. To run live scraping from Render:
1. **Recommended:** Set `GEM_PROXY_URL` in Render environment variables to an Indian HTTP/HTTPS/SOCKS5 proxy, **or**
2. **India-side Sync:** Run `gem_runner.py` locally/on an Indian host (either writing directly to your `MONGODB_URI`, or posting to `POST /api/ingest` with `INGEST_API_KEY` set on Render).

---

## Local Setup & Testing

```bash
python -m venv .venv
.venv\Scripts\activate      # Windows (or source .venv/bin/activate on Linux/macOS)
pip install -r requirements.txt
python server.py
```

Run tests:
```bash
pytest tests/ -v
```
