import json
import os
from datetime import datetime, timezone
from typing import Any

from upstash_redis.asyncio import Redis

from env_loader import load_backend_env

load_backend_env()

redis = None
if os.getenv("UPSTASH_REDIS_REST_URL") and os.getenv("UPSTASH_REDIS_REST_TOKEN"):
    redis = Redis(
        url=os.getenv("UPSTASH_REDIS_REST_URL"),
        token=os.getenv("UPSTASH_REDIS_REST_TOKEN"),
    )

MAX_MESSAGES = 24
SESSION_HISTORY_TTL_SECONDS = 60 * 60 * 24 * 3
SESSION_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 3
CONTACT_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 5
IP_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 5


def _messages_key(session_id: str) -> str:
    return f"chat:{session_id}:messages"


def _meta_key(session_id: str) -> str:
    return f"chat:{session_id}:meta"


def _sessions_key(client_id: str) -> str:
    return f"client:{client_id}:sessions"


def _human_mode_key(session_id: str) -> str:
    return f"human_mode_{session_id}"


def _memory_key(session_id: str) -> str:
    return f"chat:{session_id}:memory"


def _contact_memory_key(client_id: str, phone_number: str) -> str:
    return f"client:{client_id}:contact:{phone_number}"


def _ip_memory_key(client_id: str, client_ip: str) -> str:
    safe_ip = (client_ip or "unknown").replace(":", "_")
    return f"client:{client_id}:ip:{safe_ip}"


def _normalize_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


async def _hset_many(key: str, values: dict[str, Any]) -> None:
    if redis is None:
        return
    for field, value in values.items():
        await redis.hset(key, field, "" if value is None else str(value))


async def _touch_session_ttl(session_id: str) -> None:
    if redis is None:
        return
    await redis.expire(_messages_key(session_id), SESSION_HISTORY_TTL_SECONDS)
    await redis.expire(_meta_key(session_id), SESSION_HISTORY_TTL_SECONDS)
    await redis.expire(_memory_key(session_id), SESSION_HISTORY_TTL_SECONDS)
    await redis.expire(_human_mode_key(session_id), SESSION_HISTORY_TTL_SECONDS)


async def get_recent_messages(session_id: str) -> list[dict[str, Any]]:
    if redis is None:
        return []
    entries = await redis.lrange(_messages_key(session_id), 0, -1)
    messages: list[dict[str, Any]] = []
    for entry in entries or []:
        entry = _normalize_value(entry)
        if isinstance(entry, str):
            messages.append(json.loads(entry))
    return messages[-MAX_MESSAGES:]


async def append_message(
    session_id: str,
    role: str,
    content: str,
    metadata: dict[str, Any] | None = None,
) -> None:
    if redis is None:
        return
    created_at = datetime.now(timezone.utc).isoformat()
    payload = json.dumps({"role": role, "content": content, "metadata": metadata or {}, "created_at": created_at}, ensure_ascii=True)
    await redis.rpush(_messages_key(session_id), payload)
    await redis.ltrim(_messages_key(session_id), -MAX_MESSAGES, -1)
    await _hset_many(
        _meta_key(session_id),
        {
            "last_message": content,
            "last_role": role,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def update_session_memory(
    session_id: str,
    *,
    visitor_name: str | None = None,
    visitor_phone: str | None = None,
    intent_summary: str | None = None,
) -> None:
    if redis is None:
        return
    payload = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    if visitor_name:
        payload["visitor_name"] = visitor_name
    if visitor_phone:
        payload["visitor_phone"] = visitor_phone
    if intent_summary:
        payload["intent_summary"] = intent_summary
    await _hset_many(_memory_key(session_id), payload)
    await redis.expire(_memory_key(session_id), SESSION_MEMORY_TTL_SECONDS)
    await _touch_session_ttl(session_id)


async def get_session_memory(session_id: str) -> dict[str, Any]:
    if redis is None:
        return {}
    metadata = await redis.hgetall(_memory_key(session_id))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def update_contact_memory(
    client_id: str,
    phone_number: str,
    *,
    visitor_name: str | None = None,
    intent_summary: str | None = None,
) -> None:
    if redis is None or not phone_number:
        return
    payload = {
        "phone_number": phone_number,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    if visitor_name:
        payload["visitor_name"] = visitor_name
    if intent_summary:
        payload["intent_summary"] = intent_summary
    key = _contact_memory_key(client_id, phone_number)
    await _hset_many(key, payload)
    await redis.expire(key, CONTACT_MEMORY_TTL_SECONDS)


async def get_contact_memory(client_id: str, phone_number: str | None) -> dict[str, Any]:
    if redis is None or not phone_number:
        return {}
    metadata = await redis.hgetall(_contact_memory_key(client_id, phone_number))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def update_ip_memory(
    client_id: str,
    client_ip: str | None,
    *,
    visitor_name: str | None = None,
    visitor_phone: str | None = None,
    intent_summary: str | None = None,
) -> None:
    if redis is None or not client_ip:
        return
    payload = {
        "client_ip": client_ip,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    if visitor_name:
        payload["visitor_name"] = visitor_name
    if visitor_phone:
        payload["visitor_phone"] = visitor_phone
    if intent_summary:
        payload["intent_summary"] = intent_summary
    key = _ip_memory_key(client_id, client_ip)
    await _hset_many(key, payload)
    await redis.expire(key, IP_MEMORY_TTL_SECONDS)


async def get_ip_memory(client_id: str, client_ip: str | None) -> dict[str, Any]:
    if redis is None or not client_ip:
        return {}
    metadata = await redis.hgetall(_ip_memory_key(client_id, client_ip))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def set_current_page(session_id: str, page_url: str) -> None:
    if redis is None or not page_url:
        return
    await _hset_many(
        _meta_key(session_id),
        {
            "current_page": page_url,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def get_current_page(session_id: str) -> str | None:
    if redis is None:
        return None
    page_url = await redis.hget(_meta_key(session_id), "current_page")
    page_url = _normalize_value(page_url)
    return page_url if isinstance(page_url, str) else None


async def register_active_session(
    client_id: str,
    session_id: str,
    channel: str = "widget",
    client_ip: str | None = None,
) -> None:
    if redis is None:
        return
    await redis.sadd(_sessions_key(client_id), session_id)
    await _hset_many(
        _meta_key(session_id),
        {
            "client_id": client_id,
            "session_id": session_id,
            "channel": channel,
            "client_ip": client_ip or "unknown",
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def unregister_active_session(client_id: str, session_id: str) -> None:
    if redis is None:
        return
    await redis.srem(_sessions_key(client_id), session_id)


async def list_active_sessions(client_id: str) -> list[dict[str, Any]]:
    if redis is None:
        return []
    session_ids = await redis.smembers(_sessions_key(client_id))
    sessions: list[dict[str, Any]] = []
    for raw_session_id in session_ids or []:
        session_id = _normalize_value(raw_session_id)
        if not isinstance(session_id, str):
            continue
        metadata = await redis.hgetall(_meta_key(session_id))
        normalized = {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}
        memory = await get_session_memory(session_id)
        if memory:
            normalized.update(memory)
        normalized["session_id"] = session_id
        normalized["human_mode"] = await get_human_mode(session_id)
        sessions.append(normalized)
    sessions.sort(key=lambda item: str(item.get("last_seen") or ""), reverse=True)
    return sessions


async def set_human_mode(session_id: str, enabled: bool) -> None:
    if redis is None:
        return
    await redis.set(_human_mode_key(session_id), "1" if enabled else "0")
    payload = {"last_seen": datetime.now(timezone.utc).isoformat()}
    if enabled:
        payload["human_mode_last_active_at"] = datetime.now(timezone.utc).isoformat()
    await _hset_many(_meta_key(session_id), payload)
    await _touch_session_ttl(session_id)


async def get_human_mode(session_id: str) -> bool:
    if redis is None:
        return False
    value = await redis.get(_human_mode_key(session_id))
    value = _normalize_value(value)
    return str(value or "0") == "1"


async def mark_human_activity(session_id: str) -> None:
    if redis is None:
        return
    timestamp = datetime.now(timezone.utc).isoformat()
    await _hset_many(
        _meta_key(session_id),
        {
            "last_seen": timestamp,
            "human_mode_last_active_at": timestamp,
        },
    )
    await _touch_session_ttl(session_id)


async def get_human_last_active(session_id: str) -> str | None:
    if redis is None:
        return None
    value = await redis.hget(_meta_key(session_id), "human_mode_last_active_at")
    value = _normalize_value(value)
    return value if isinstance(value, str) else None


async def set_handover_request(session_id: str, requested: bool, reason: str | None = None) -> None:
    if redis is None:
        return
    payload = {
        "handover_requested": "1" if requested else "0",
        "last_seen": datetime.now(timezone.utc).isoformat(),
    }
    if requested:
        payload["handover_requested_at"] = datetime.now(timezone.utc).isoformat()
        payload["handover_reason"] = reason or "Visitor may need human support."
    else:
        payload["handover_requested_at"] = ""
        payload["handover_reason"] = ""
    await _hset_many(_meta_key(session_id), payload)
    await _touch_session_ttl(session_id)


async def get_cache_value(key: str) -> str | None:
    if redis is None:
        return None
    value = await redis.get(key)
    value = _normalize_value(value)
    return value if isinstance(value, str) else None


async def get_json_cache(key: str) -> Any | None:
    value = await get_cache_value(key)
    if not value:
        return None
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return None


async def set_cache_value(key: str, value: str, ttl_seconds: int) -> None:
    if redis is None:
        return
    await redis.setex(key, ttl_seconds, value)


async def set_json_cache(key: str, value: Any, ttl_seconds: int) -> None:
    await set_cache_value(key, json.dumps(value, ensure_ascii=True, default=str), ttl_seconds)


async def delete_cache_value(key: str) -> None:
    if redis is None:
        return
    await redis.delete(key)


async def delete_cache_values(keys: list[str]) -> None:
    if redis is None or not keys:
        return
    await redis.delete(*keys)


async def close_redis_connection() -> None:
    if redis is None:
        return
    if hasattr(redis, "aclose"):
        await redis.aclose()
    elif hasattr(redis, "close"):
        result = redis.close()
        if hasattr(result, "__await__"):
            await result
