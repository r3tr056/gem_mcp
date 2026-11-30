"""
Full end-to-end verification script against a running GeM MCP Server (local or Render).
Usage:
  python test_mcp.py                             # tests http://localhost:8000/mcp
  python test_mcp.py https://gem-mcp-server.onrender.com/mcp
"""

import json
import sys
import requests

MCP_URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000/mcp"
BASE_URL = MCP_URL.rsplit("/mcp", 1)[0]
HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}

req_id = 0


def mcp_call(method: str, params: dict | None = None, timeout: int = 120) -> dict:
    global req_id
    req_id += 1
    payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}
    r = requests.post(MCP_URL, json=payload, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    return r.json()


def main() -> int:
    print(f"Testing GeM MCP Server at: {MCP_URL}")

    # 1. Health
    h = requests.get(f"{BASE_URL}/health", timeout=15)
    print("Health:", h.status_code, h.json())

    # 2. Initialize & Tools
    init = mcp_call("initialize", {
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "gem-e2e", "version": "2.0.0"},
    })
    print("Server:", init["result"]["serverInfo"])

    tools = mcp_call("tools/list")["result"]["tools"]
    print(f"Tools registered: {len(tools)}")
    assert len(tools) == 29

    # 3. Live search + detail + legal verification
    res = mcp_call("tools/call", {
        "name": "search_bids",
        "arguments": {"keyword": "drone", "max_results": 3, "save_to_db": False},
    })
    if res["result"].get("isError"):
        print("Live GeM search returned expected connection error:", res["result"]["content"][0]["text"])
    else:
        data = json.loads(res["result"]["content"][0]["text"])
        print(f"Live drone bids found: {data['count']}")
        if data["bids"]:
            bid_no = data["bids"][0]["bid_no"]
            audit = mcp_call("tools/call", {
                "name": "verify_legal_framework",
                "arguments": {"bid_no": bid_no},
            })
            print("Legal audit status:", json.loads(audit["result"]["content"][0]["text"])["compliance_status"])

    # 4. Resources & Prompts
    resources = mcp_call("resources/list")["result"]["resources"]
    prompts = mcp_call("prompts/list")["result"]["prompts"]
    print(f"Resources: {len(resources)} | Prompts: {len(prompts)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
