"""
websockets library compatibility.

Prefer ``websockets.asyncio.client.connect`` (``additional_headers``).

Legacy ``websockets.connect`` / ``websockets.legacy.client.connect`` only accepts
``extra_headers``; passing ``additional_headers`` ends up in ``**kwargs`` and is
forwarded to ``asyncio.loop.create_connection``, which raises::

    TypeError: create_connection() got an unexpected keyword argument 'additional_headers'
"""

from __future__ import annotations

import inspect
import logging
from typing import Any

import websockets

log = logging.getLogger("ws-compat")


def _asyncio_connect():
    try:
        from websockets.asyncio.client import connect as asyncio_connect  # type: ignore[attr-defined]
    except ImportError:
        return None
    return asyncio_connect


async def connect_authorized(
    url: str,
    *,
    authorization: str,
    max_size: int | None = None,
) -> Any:
    """
    Open a client WebSocket with ``Authorization`` on the opening handshake.

    ``authorization`` is the full value, e.g. ``Bearer sk-...`` or ``Token ...``.
    """
    headers: list[tuple[str, str]] = [("Authorization", authorization)]
    ac = _asyncio_connect()
    if ac is not None:
        kw: dict[str, Any] = {"additional_headers": headers}
        if max_size is not None:
            kw["max_size"] = max_size
        return await ac(url, **kw)

    connect_fn = websockets.connect
    init = getattr(connect_fn, "__init__", None)
    if init is None:
        raise RuntimeError("websockets.connect is missing __init__")
    params = inspect.signature(init).parameters
    kw = {}
    if "additional_headers" in params:
        kw["additional_headers"] = headers
    elif "extra_headers" in params:
        kw["extra_headers"] = headers
    else:
        kw["extra_headers"] = headers
        log.warning("websockets.connect: falling back to extra_headers (unknown signature)")
    if max_size is not None and "max_size" in params:
        kw["max_size"] = max_size
    return await connect_fn(url, **kw)
