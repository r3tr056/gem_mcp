"""
AWS Lambda Entry Point for GeM MCP Server
=========================================
Keeps MongoDB and MCPServer's StreamableHTTPSessionManager alive across warm
Lambda invocations on a persistent asyncio event loop, avoiding per-request
cold lifespan restarts.
"""

from __future__ import annotations

import asyncio
import atexit
from mangum import Mangum

import server

_loop = asyncio.new_event_loop()
asyncio.set_event_loop(_loop)

_lifespan_cm = server.lifespan(server.starlette_app)
_loop.run_until_complete(_lifespan_cm.__aenter__())


def _shutdown() -> None:
    try:
        _loop.run_until_complete(_lifespan_cm.__aexit__(None, None, None))
    except Exception:
        pass


atexit.register(_shutdown)

_mangum = Mangum(server.app, lifespan="off")


def lambda_handler(event, context):
    """AWS Lambda Function URL / API Gateway HTTP API v2 handler."""
    asyncio.set_event_loop(_loop)
    return _mangum(event, context)
