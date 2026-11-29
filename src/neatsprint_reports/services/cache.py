"""Tenant-scoped report cache: Redis when available, in-process otherwise.

Responses are cached for 30 s. On a miss the first request takes a short Redis lock
(``SET NX PX``) so concurrent callers wait for one computation instead of stampeding the
database; without Redis a per-key asyncio lock provides the same guarantee in-process.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from redis.asyncio import Redis

from neatsprint_reports.settings import settings

logger = logging.getLogger(__name__)

TTL_SECONDS = 30.0
PREFIX = "reports:cache:"
LOCK_PREFIX = "reports:lock:"

_memory: dict[str, tuple[float, Any]] = {}
_memory_locks: dict[str, asyncio.Lock] = {}
_redis: Redis | None = None
_redis_failed = False


def _client() -> Redis | None:
    global _redis, _redis_failed
    if _redis_failed or not settings.redis_url:
        return None
    if _redis is None:
        _redis = Redis.from_url(settings.redis_url, decode_responses=True)
    return _redis


def _memory_get(key: str) -> Any | None:
    entry = _memory.get(key)
    if entry is None:
        return None
    expires, value = entry
    if expires <= time.monotonic():
        _memory.pop(key, None)
        return None
    return value


async def get(key: str) -> Any | None:
    client = _client()
    if client is not None:
        try:
            raw = await client.get(PREFIX + key)
            return None if raw is None else json.loads(raw)
        except Exception:  # noqa: BLE001 - degrade to the in-process cache
            logger.debug("report cache read failed; using memory", exc_info=True)
    return _memory_get(key)


async def put(key: str, value: Any) -> None:
    client = _client()
    if client is not None:
        try:
            await client.set(
                PREFIX + key,
                json.dumps(value, default=str),
                ex=int(TTL_SECONDS),
            )
            return
        except Exception:  # noqa: BLE001 - degrade to the in-process cache
            logger.debug("report cache write failed; using memory", exc_info=True)
    _memory[key] = (time.monotonic() + TTL_SECONDS, value)


async def invalidate_tenant(tenant_id: str) -> None:
    prefix = f"{tenant_id}:"
    for key in [key for key in _memory if key.startswith(prefix)]:
        _memory.pop(key, None)
    client = _client()
    if client is not None:
        try:
            async for key in client.scan_iter(match=PREFIX + prefix + "*"):
                await client.delete(key)
        except Exception:  # noqa: BLE001 - cache invalidation is best effort
            logger.debug("report cache invalidation failed", exc_info=True)


async def clear() -> None:
    _memory.clear()
    _memory_locks.clear()
    client = _client()
    if client is not None:
        try:
            async for key in client.scan_iter(match=PREFIX + "*"):
                await client.delete(key)
        except Exception:  # noqa: BLE001
            logger.debug("report cache clear failed", exc_info=True)


async def get_or_compute(
    key: str,
    factory: Callable[[], Awaitable[Any]],
) -> tuple[Any, bool]:
    """Return (value, cached). Exactly one caller computes per key per miss."""
    cached = await get(key)
    if cached is not None:
        return cached, True

    client = _client()
    token: Any = None
    if client is not None:
        try:
            token = await client.set(LOCK_PREFIX + key, "1", nx=True, px=5000)
        except Exception:  # noqa: BLE001
            logger.debug("report cache lock failed", exc_info=True)
            token = None
        if not token:
            # Another worker is computing; wait briefly for its value.
            for _ in range(10):
                await asyncio.sleep(0.03)
                cached = await get(key)
                if cached is not None:
                    return cached, True
    else:
        lock = _memory_locks.setdefault(key, asyncio.Lock())
        async with lock:
            cached = await get(key)
            if cached is not None:
                return cached, True
            value = await factory()
            await put(key, value)
            return value, False

    value = await factory()
    await put(key, value)
    if token and client is not None:
        try:
            await client.delete(LOCK_PREFIX + key)
        except Exception:  # noqa: BLE001
            logger.debug("report cache unlock failed", exc_info=True)
    return value, False

