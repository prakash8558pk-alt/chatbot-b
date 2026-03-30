import json
import logging
import os
import time
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha1
from typing import Any
from urllib.parse import urlparse

from chat_memory import redis
from redis_state import add_sorted_members, hset_many, push_list_items, set_string
from security import sanitize_text

from database import bulk_insert_analytics_logs

logger = logging.getLogger(__name__)

ANALYTICS_QUEUE_KEY = "deepsight:live_traffic_queue"
ANALYTICS_LAST_FLUSH_KEY = "deepsight:last_flush_at"
ACTIVE_USER_WINDOW_SECONDS = 60 * 5
SESSION_META_TTL_SECONDS = 60 * 60
ANALYTICS_QUEUE_TTL_SECONDS = 60 * 30
ANALYTICS_LAST_FLUSH_TTL_SECONDS = 60 * 60 * 24
QUEUE_FLUSH_BATCH_SIZE = 500
DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS = max(5, int(os.getenv("DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS", "10")))
DEEPSIGHT_ANALYTICS_INLINE_FLUSH_ENABLED = os.getenv("DEEPSIGHT_ANALYTICS_INLINE_FLUSH_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
_MEMORY_QUEUE: list[str] = []
_REDIS_DISABLED = False


def _disable_redis(reason: str, exc: Exception | None = None) -> None:
    global _REDIS_DISABLED
    if _REDIS_DISABLED:
        return
    _REDIS_DISABLED = True
    if exc is not None:
        logger.warning("%s Redis disabled for DeepSight analytics fallback: %s", reason, exc)
    else:
        logger.warning("%s Redis disabled for DeepSight analytics fallback.", reason)


def _redis_client():
    if _REDIS_DISABLED:
        return None
    return redis


def _active_key(client_id: str) -> str:
    return f"deepsight:active:{client_id}"


def _session_meta_key(client_id: str, session_id: str) -> str:
    return f"deepsight:active:{client_id}:session:{session_id}"


def _safe_text(value: Any, max_length: int) -> str:
    return sanitize_text(value, max_length=max_length) or ""


def _normalize_url(raw_value: Any) -> str:
    candidate = _safe_text(raw_value, 2000)
    if not candidate:
        return ""
    parsed = urlparse(candidate)
    if not parsed.scheme or not parsed.netloc:
        return ""
    normalized = parsed._replace(fragment="").geturl()
    return normalized[:2000]


def _normalize_path(url: str) -> str:
    parsed = urlparse(url)
    return (parsed.path or "/")[:500]


def _normalize_referrer(raw_value: Any) -> str:
    return _normalize_url(raw_value)


def _visitor_fingerprint(ip_address: str, user_agent: str, url: str) -> str:
    source = f"{ip_address}|{user_agent}|{url}"
    return sha1(source.encode("utf-8", errors="ignore")).hexdigest()[:24]


async def enqueue_analytics_ping(payload: dict[str, Any]) -> None:
    serialized = json.dumps(payload, ensure_ascii=True, separators=(",", ":"))
    redis_client = _redis_client()
    if redis_client is None:
        _MEMORY_QUEUE.append(serialized)
        return
    try:
        await push_list_items(
            redis_client,
            ANALYTICS_QUEUE_KEY,
            [serialized],
            ttl_seconds=ANALYTICS_QUEUE_TTL_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Analytics enqueue failed.", exc)
        _MEMORY_QUEUE.append(serialized)


async def register_active_visitor(
    *,
    client_id: str,
    session_id: str,
    ip_address: str,
    url: str,
    referrer: str,
    user_agent: str,
    page_title: str,
) -> None:
    redis_client = _redis_client()
    if redis_client is None:
        return
    now_ts = int(time.time())
    active_key = _active_key(client_id)
    session_key = _session_meta_key(client_id, session_id)
    try:
        await add_sorted_members(redis_client, active_key, {session_id: now_ts}, ttl_seconds=ACTIVE_USER_WINDOW_SECONDS + 120)
        await hset_many(
            redis_client,
            session_key,
            {
                "client_id": client_id,
                "session_id": session_id,
                "ip_address": ip_address,
                "url": url,
                "path": _normalize_path(url),
                "referrer": referrer,
                "user_agent": user_agent,
                "page_title": page_title,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            },
            ttl_seconds=SESSION_META_TTL_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Active visitor registration failed.", exc)


async def flush_analytics_queue() -> dict[str, Any]:
    drained_items: list[str] = []
    redis_client = _redis_client()
    if redis_client is None:
        if not _MEMORY_QUEUE:
            return {"inserted": 0, "queue_depth": 0}
        drained_items = _MEMORY_QUEUE[:QUEUE_FLUSH_BATCH_SIZE]
        del _MEMORY_QUEUE[: len(drained_items)]
    else:
        try:
            drained_items = [item for item in (await redis_client.lrange(ANALYTICS_QUEUE_KEY, 0, QUEUE_FLUSH_BATCH_SIZE - 1)) or [] if item]
            if not drained_items:
                return {"inserted": 0, "queue_depth": 0}
            await redis_client.ltrim(ANALYTICS_QUEUE_KEY, len(drained_items), -1)
        except Exception as exc:  # noqa: BLE001
            _disable_redis("Analytics queue flush failed.", exc)
            if not _MEMORY_QUEUE:
                return {"inserted": 0, "queue_depth": 0}
            drained_items = _MEMORY_QUEUE[:QUEUE_FLUSH_BATCH_SIZE]
            del _MEMORY_QUEUE[: len(drained_items)]

    rows: list[dict[str, Any]] = []
    for raw_item in drained_items:
        try:
            normalized = raw_item.decode("utf-8") if isinstance(raw_item, bytes) else str(raw_item)
            payload = json.loads(normalized)
        except (UnicodeDecodeError, TypeError, ValueError):
            continue
        if not isinstance(payload, dict):
            continue
        client_id = _safe_text(payload.get("client_id"), 100)
        session_id = _safe_text(payload.get("session_id"), 120) or _visitor_fingerprint(
            _safe_text(payload.get("ip_address"), 128),
            _safe_text(payload.get("user_agent"), 512),
            _safe_text(payload.get("url"), 2000),
        )
        url = _normalize_url(payload.get("url"))
        if not client_id or not url:
            continue
        rows.append(
            {
                "client_id": client_id,
                "session_id": session_id,
                "ip_address": _safe_text(payload.get("ip_address"), 128),
                "url": url,
                "path": _normalize_path(url),
                "referrer": _normalize_referrer(payload.get("referrer")),
                "user_agent": _safe_text(payload.get("user_agent"), 1000),
                "page_title": _safe_text(payload.get("page_title"), 255),
                "host": _safe_text(urlparse(url).hostname or "", 255),
                "created_at": _safe_text(payload.get("created_at"), 64) or datetime.now(timezone.utc).isoformat(),
            }
        )
    inserted = 0
    if rows:
        inserted = await bulk_insert_analytics_logs(rows)
    if redis_client is not None and not _REDIS_DISABLED:
        try:
            await set_string(
                redis_client,
                ANALYTICS_LAST_FLUSH_KEY,
                datetime.now(timezone.utc).isoformat(),
                ttl_seconds=ANALYTICS_LAST_FLUSH_TTL_SECONDS,
            )
            queue_depth = int(await redis_client.llen(ANALYTICS_QUEUE_KEY) or 0)
        except Exception as exc:  # noqa: BLE001
            _disable_redis("Analytics queue post-flush bookkeeping failed.", exc)
            queue_depth = len(_MEMORY_QUEUE)
    else:
        queue_depth = len(_MEMORY_QUEUE)
    logger.info("DeepSight flush complete inserted=%s queue_depth=%s", inserted, queue_depth)
    return {"inserted": inserted, "queue_depth": queue_depth}


async def get_deepsight_queue_depth() -> int:
    redis_client = _redis_client()
    if redis_client is None:
        return len(_MEMORY_QUEUE)
    try:
        return int(await redis_client.llen(ANALYTICS_QUEUE_KEY) or 0)
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Queue depth read failed.", exc)
        return len(_MEMORY_QUEUE)


async def get_deepsight_last_flush_at() -> str | None:
    redis_client = _redis_client()
    if redis_client is None:
        return None
    try:
        raw_value = await redis_client.get(ANALYTICS_LAST_FLUSH_KEY)
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Last flush lookup failed.", exc)
        return None
    if isinstance(raw_value, bytes):
        return raw_value.decode("utf-8", errors="ignore")
    return str(raw_value or "") or None


async def list_active_visitors(client_id: str, *, limit: int = 20) -> list[dict[str, Any]]:
    redis_client = _redis_client()
    if redis_client is None:
        return []
    now_ts = int(time.time())
    cutoff = now_ts - ACTIVE_USER_WINDOW_SECONDS
    active_key = _active_key(client_id)
    try:
        await redis_client.zremrangebyscore(active_key, 0, cutoff)
        session_ids = await redis_client.zrange(active_key, 0, -1)
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Active visitor listing failed.", exc)
        return []
    normalized_ids = []
    for item in session_ids or []:
        normalized_ids.append(item.decode("utf-8") if isinstance(item, bytes) else str(item))
    active_sessions = normalized_ids[-limit:]
    active_sessions.reverse()
    visitors: list[dict[str, Any]] = []
    for session_id in active_sessions:
        try:
            data = await redis_client.hgetall(_session_meta_key(client_id, session_id))
        except Exception as exc:  # noqa: BLE001
            _disable_redis("Active visitor session lookup failed.", exc)
            return []
        if not data:
            continue
        normalized = {}
        for key, value in data.items():
            normalized_key = key.decode("utf-8") if isinstance(key, bytes) else str(key)
            normalized_value = value.decode("utf-8") if isinstance(value, bytes) else str(value)
            normalized[normalized_key] = normalized_value
        visitors.append(normalized)
    return visitors


async def count_active_visitors(client_id: str) -> int:
    active = await list_active_visitors(client_id, limit=100)
    return len(active)


def summarize_recent_pages(rows: list[dict[str, Any]], *, limit: int = 5) -> list[dict[str, Any]]:
    counter: Counter[str] = Counter()
    for row in rows:
        page_path = _safe_text(row.get("path"), 500) or "/"
        counter[page_path] += 1
    most_common = counter.most_common(limit)
    return [{"path": path, "hits": hits} for path, hits in most_common]
