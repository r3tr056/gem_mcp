#!/usr/bin/env python3
"""
gem_runner.py — Daily Scraper & Remote Sync Runner for GeM MCP
==============================================================

Run locally against MongoDB:
  python gem_runner.py                 # Drone/UAV bids -> MongoDB
  python gem_runner.py latest          # Latest 5 pages -> MongoDB
  python gem_runner.py full            # Latest 50 pages -> MongoDB
  python gem_runner.py search "lidar"  # Search keyword -> MongoDB

Or scrape from an Indian machine and push directly to Render via /api/ingest:
  python gem_runner.py latest --sync-url https://gem-mcp-server.onrender.com/api/ingest --ingest-key YOUR_KEY
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

import requests

sys.path.insert(0, os.path.dirname(__file__))
import gem_scraper

log = logging.getLogger("gem.runner")


def main() -> int:
    parser = argparse.ArgumentParser(description="GeM Bid Scraper & Sync Runner")
    parser.add_argument("mode", nargs="?", default="vortex", choices=["vortex", "latest", "full", "search"])
    parser.add_argument("keyword", nargs="?", default="drone", help="Keyword when mode=search")
    parser.add_argument("--pages", type=int, default=5, help="Pages for mode=latest")
    parser.add_argument("--sync-url", default="", help="Remote /api/ingest URL to push scraped bids")
    parser.add_argument("--ingest-key", default=os.getenv("INGEST_API_KEY", ""), help="X-Ingest-Key header value")
    args = parser.parse_args()

    session = gem_scraper.make_session()
    if args.mode == "vortex":
        bids = gem_scraper.crawl_vortex_bids(session)
    elif args.mode == "full":
        bids = gem_scraper.crawl_all_bids(session, max_pages=50)
    elif args.mode == "search":
        bids = gem_scraper.search_bids(session, args.keyword)
    else:
        bids = gem_scraper.crawl_all_bids(session, max_pages=args.pages)

    print(f"Scraped {len(bids)} bids (mode={args.mode})")

    if args.sync_url:
        if not args.ingest_key:
            print("ERROR: --ingest-key or INGEST_API_KEY env var required with --sync-url", file=sys.stderr)
            return 1
        r = requests.post(
            args.sync_url,
            json={"bids": bids},
            headers={"X-Ingest-Key": args.ingest_key},
            timeout=60,
        )
        print(f"Remote ingest ({r.status_code}): {r.text}")
        return 0 if r.ok else 1

    client = gem_scraper.get_mongo_client()
    db = gem_scraper.get_db(client)
    if bids:
        res = gem_scraper.upsert_bids(db, bids)
        print("MongoDB update:", json.dumps(res))
    stats = gem_scraper.get_stats(db)
    print(json.dumps(stats, indent=2, default=str))
    client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
