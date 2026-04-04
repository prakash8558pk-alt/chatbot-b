import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

try:
    from upstash_redis.asyncio import Redis
except ImportError:  # pragma: no cover - local offline fallback
    Redis = None
from local_redis import InMemoryRedis

from env_loader import load_backend_env
from redis_state import add_set_members, decrement_counter, expire_keys, hset_many as redis_hset_many, increment_counter, push_list_items, set_string

load_backend_env()
logger = logging.getLogger(__name__)

APP_ENVIRONMENT = (
    os.getenv("ENVIRONMENT")
    or os.getenv("APP_ENV")
    or os.getenv("NODE_ENV")
    or ""
).strip().lower()
USE_LOCAL_REDIS = APP_ENVIRONMENT == "development" and str(os.getenv("LOCAL_REDIS_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"}

redis = None
if USE_LOCAL_REDIS:
    redis = InMemoryRedis()
elif Redis is not None and os.getenv("UPSTASH_REDIS_REST_URL") and os.getenv("UPSTASH_REDIS_REST_TOKEN"):
    redis = Redis(
        url=os.getenv("UPSTASH_REDIS_REST_URL"),
        token=os.getenv("UPSTASH_REDIS_REST_TOKEN"),
    )

MAX_MESSAGES = 120
MAX_VISITOR_JOURNEY_ENTRIES = 30
SESSION_HISTORY_TTL_SECONDS = 60 * 60 * 24 * 3
SESSION_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 3
CONTACT_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 5
IP_MEMORY_TTL_SECONDS = 60 * 60 * 24 * 5
STAFF_PRESENCE_TTL_SECONDS = 90
WHATSAPP_HISTORY_TTL_SECONDS = 60 * 60 * 24 * 7
WHATSAPP_MAX_MESSAGES = 20
WHATSAPP_PROCESSING_TTL_SECONDS = 60 * 3


def _messages_key(session_id: str) -> str:
    return f"chat:{session_id}:messages"


def _meta_key(session_id: str) -> str:
    return f"chat:{session_id}:meta"


def _sessions_key(client_id: str) -> str:
    return f"client:{client_id}:sessions"


def _human_mode_key(session_id: str) -> str:
    return f"human_mode_{session_id}"


def _session_connection_count_key(session_id: str) -> str:
    return f"chat:{session_id}:connections"


def _memory_key(session_id: str) -> str:
    return f"chat:{session_id}:memory"


def _online_staff_key(client_id: str) -> str:
    return f"client:{client_id}:online_staff"


def _online_staff_meta_key(client_id: str, staff_user_id: str) -> str:
    return f"client:{client_id}:staff:{staff_user_id}:meta"


def _online_staff_conn_key(client_id: str, staff_user_id: str) -> str:
    return f"client:{client_id}:staff:{staff_user_id}:connections"


def _contact_memory_key(client_id: str, phone_number: str) -> str:
    return f"client:{client_id}:contact:{phone_number}"


def _ip_memory_key(client_id: str, client_ip: str) -> str:
    safe_ip = (client_ip or "unknown").replace(":", "_")
    return f"client:{client_id}:ip:{safe_ip}"


def _wa_storage_phone_key(phone_number: str) -> str:
    return "".join(character for character in str(phone_number or "") if character.isdigit()) or "unknown"


def _wa_phone_key(phone_number: str) -> str:
    digits = _wa_storage_phone_key(phone_number)
    if digits == "unknown":
        return digits
    return digits[-10:] if len(digits) > 10 else digits


def _wa_raw_messages_key(client_id: str, phone_key: str) -> str:
    return f"wa:client:{client_id}:chat:{phone_key}:messages"


def _wa_raw_meta_key(client_id: str, phone_key: str) -> str:
    return f"wa:client:{client_id}:chat:{phone_key}:meta"


def _wa_raw_bot_key(client_id: str, phone_key: str) -> str:
    return f"wa:client:{client_id}:chat:{phone_key}:bot"


def _wa_raw_takeover_key(client_id: str, phone_key: str) -> str:
    return f"wa:client:{client_id}:chat:{phone_key}:takeover"


def _wa_chats_key(client_id: str) -> str:
    return f"wa:client:{client_id}:chats"


def _wa_chats_cache_key(client_id: str) -> str:
    return f"wa:client:{client_id}:chats:cache"


def _wa_messages_key(client_id: str, phone_number: str) -> str:
    return _wa_raw_messages_key(client_id, _wa_phone_key(phone_number))


def _wa_meta_key(client_id: str, phone_number: str) -> str:
    return _wa_raw_meta_key(client_id, _wa_phone_key(phone_number))


def _wa_bot_key(client_id: str, phone_number: str) -> str:
    return _wa_raw_bot_key(client_id, _wa_phone_key(phone_number))


def _wa_takeover_key(client_id: str, phone_number: str) -> str:
    return _wa_raw_takeover_key(client_id, _wa_phone_key(phone_number))


def _wa_message_seen_key(client_id: str, phone_number: str, message_id: str) -> str:
    safe_phone = _wa_phone_key(phone_number)
    safe_message_id = _wa_safe_message_id(message_id)
    return f"wa:client:{client_id}:chat:{safe_phone}:message:{safe_message_id}"


def _wa_safe_message_id(message_id: str | None) -> str:
    return "".join(character for character in str(message_id or "") if character.isalnum() or character in {"-", "_", ":"})


def _wa_message_processing_key(client_id: str, phone_number: str, message_id: str) -> str:
    safe_phone = _wa_phone_key(phone_number)
    safe_message_id = _wa_safe_message_id(message_id)
    return f"wa:client:{client_id}:chat:{safe_phone}:message:{safe_message_id}:processing"


def _wa_message_processed_key(client_id: str, phone_number: str, message_id: str) -> str:
    safe_phone = _wa_phone_key(phone_number)
    safe_message_id = _wa_safe_message_id(message_id)
    return f"wa:client:{client_id}:chat:{safe_phone}:message:{safe_message_id}:processed"


def _normalize_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


def _truthy_flag(value: Any) -> bool:
    return str(_normalize_value(value) or "").strip().lower() in {"1", "true", "yes", "on"}


def _parse_iso_datetime(value: Any) -> datetime | None:
    normalized = _normalize_value(value)
    if not isinstance(normalized, str) or not normalized:
        return None
    try:
        return datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    except ValueError:
        return None


def _is_future_iso_datetime(value: Any) -> bool:
    parsed = _parse_iso_datetime(value)
    if parsed is None:
        return False
    return parsed > datetime.now(timezone.utc)


def _sanitize_journey_value(value: Any, *, max_length: int) -> str:
    normalized = _normalize_value(value)
    if normalized is None:
        return ""
    text = str(normalized).replace("\x00", "").strip()
    return text[:max_length]


def _normalize_visitor_journey(entries: list[dict[str, Any]] | None) -> list[dict[str, str]]:
    normalized_entries: list[dict[str, str]] = []
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        url = _sanitize_journey_value(entry.get("url"), max_length=600)
        occurred_at = _sanitize_journey_value(entry.get("at"), max_length=80)
        if not url:
            continue
        parsed_time = _parse_iso_datetime(occurred_at)
        if parsed_time is not None and parsed_time.tzinfo is None:
            parsed_time = parsed_time.replace(tzinfo=timezone.utc)
        safe_time = parsed_time.astimezone(timezone.utc).isoformat() if parsed_time else datetime.now(timezone.utc).isoformat()
        if normalized_entries and normalized_entries[-1]["url"] == url:
            normalized_entries[-1]["at"] = safe_time
            continue
        normalized_entries.append({"url": url, "at": safe_time})
    return normalized_entries[-MAX_VISITOR_JOURNEY_ENTRIES:]


def _parse_visitor_journey(raw_value: Any) -> list[dict[str, str]]:
    normalized = _normalize_value(raw_value)
    if not normalized:
        return []
    if isinstance(normalized, list):
        return _normalize_visitor_journey(normalized)
    if not isinstance(normalized, str):
        return []
    try:
        parsed = json.loads(normalized)
    except (TypeError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    return _normalize_visitor_journey(parsed)


async def _hset_many(key: str, values: dict[str, Any]) -> None:
    if redis is None:
        return
    await redis_hset_many(redis, key, values)


async def _touch_session_ttl(session_id: str) -> None:
    if redis is None:
        return
    await expire_keys(
        redis,
        (_messages_key(session_id), SESSION_HISTORY_TTL_SECONDS),
        (_meta_key(session_id), SESSION_HISTORY_TTL_SECONDS),
        (_memory_key(session_id), SESSION_HISTORY_TTL_SECONDS),
        (_human_mode_key(session_id), SESSION_HISTORY_TTL_SECONDS),
        (_session_connection_count_key(session_id), SESSION_HISTORY_TTL_SECONDS),
    )


async def _touch_online_staff_ttl(client_id: str, staff_user_id: str) -> None:
    if redis is None or not client_id or not staff_user_id:
        return
    await expire_keys(
        redis,
        (_online_staff_key(client_id), STAFF_PRESENCE_TTL_SECONDS),
        (_online_staff_meta_key(client_id, staff_user_id), STAFF_PRESENCE_TTL_SECONDS),
        (_online_staff_conn_key(client_id, staff_user_id), STAFF_PRESENCE_TTL_SECONDS),
    )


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
    await push_list_items(
        redis,
        _messages_key(session_id),
        [payload],
        ttl_seconds=SESSION_HISTORY_TTL_SECONDS,
        max_length=MAX_MESSAGES,
    )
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
    await _hset_many(_meta_key(session_id), {key: value for key, value in payload.items() if key != "updated_at"})
    await expire_keys(redis, (_memory_key(session_id), SESSION_MEMORY_TTL_SECONDS))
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
    await redis_hset_many(redis, key, payload, ttl_seconds=CONTACT_MEMORY_TTL_SECONDS)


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
    await redis_hset_many(redis, key, payload, ttl_seconds=IP_MEMORY_TTL_SECONDS)


async def get_ip_memory(client_id: str, client_ip: str | None) -> dict[str, Any]:
    if redis is None or not client_ip:
        return {}
    metadata = await redis.hgetall(_ip_memory_key(client_id, client_ip))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def set_current_page(session_id: str, page_url: str) -> None:
    if redis is None or not page_url:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    existing_journey = await get_visitor_journey(session_id)
    next_journey = _normalize_visitor_journey([*existing_journey, {"url": page_url, "at": now_iso}])
    await _hset_many(
        _meta_key(session_id),
        {
            "current_page": page_url,
            "visitor_journey": json.dumps(next_journey, ensure_ascii=True, separators=(",", ":")),
            "last_seen": now_iso,
        },
    )
    await _touch_session_ttl(session_id)


async def set_visitor_journey(session_id: str, entries: list[dict[str, Any]] | None) -> list[dict[str, str]]:
    if redis is None:
        return []
    normalized_entries = _normalize_visitor_journey(entries)
    now_iso = datetime.now(timezone.utc).isoformat()
    payload: dict[str, Any] = {
        "visitor_journey": json.dumps(normalized_entries, ensure_ascii=True, separators=(",", ":")),
        "last_seen": now_iso,
    }
    if normalized_entries:
        payload["current_page"] = normalized_entries[-1]["url"]
    await _hset_many(_meta_key(session_id), payload)
    await _touch_session_ttl(session_id)
    return normalized_entries


async def get_visitor_journey(session_id: str) -> list[dict[str, str]]:
    if redis is None:
        return []
    value = await redis.hget(_meta_key(session_id), "visitor_journey")
    return _parse_visitor_journey(value)


async def get_current_page(session_id: str) -> str | None:
    if redis is None:
        return None
    page_url = await redis.hget(_meta_key(session_id), "current_page")
    page_url = _normalize_value(page_url)
    return page_url if isinstance(page_url, str) else None


async def get_session_meta(session_id: str) -> dict[str, Any]:
    if redis is None:
        return {}
    metadata = await redis.hgetall(_meta_key(session_id))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def _build_session_summary(client_id: str, session_id: str) -> dict[str, Any]:
    metadata = await redis.hgetall(_meta_key(session_id)) if redis is not None else {}
    normalized = {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}

    if not normalized.get("visitor_name") or not normalized.get("visitor_phone") or not normalized.get("intent_summary"):
        memory = await get_session_memory(session_id)
        if memory:
            for key in ("visitor_name", "visitor_phone", "intent_summary"):
                if not normalized.get(key) and memory.get(key):
                    normalized[key] = memory.get(key)

    normalized["session_id"] = session_id
    normalized["visitor_journey"] = _parse_visitor_journey(normalized.get("visitor_journey"))
    normalized["assigned_staff_id"] = _sanitize_journey_value(normalized.get("assigned_staff_id"), max_length=120) or ""
    normalized["assigned_staff_name"] = _sanitize_journey_value(normalized.get("assigned_staff_name"), max_length=160) or ""
    normalized["assigned_staff_actor_id"] = _sanitize_journey_value(normalized.get("assigned_staff_actor_id"), max_length=160) or ""
    normalized["assigned_at"] = _sanitize_journey_value(normalized.get("assigned_at"), max_length=80) or ""
    ai_pause_active = _is_future_iso_datetime(normalized.get("ai_paused_until"))
    normalized["human_mode"] = _truthy_flag(normalized.get("human_mode")) or ai_pause_active
    started_at_dt = _parse_iso_datetime(normalized.get("started_at"))
    if started_at_dt is not None:
        normalized["time_on_site_seconds"] = max(int((datetime.now(timezone.utc) - started_at_dt).total_seconds()), 0)
    else:
        normalized["time_on_site_seconds"] = 0
    if ai_pause_active:
        normalized["ai_status"] = "paused"
    else:
        normalized["ai_status"] = str(normalized.get("ai_status") or "active")
    normalized["ai_paused"] = normalized["human_mode"]
    return normalized


async def get_active_session_summary(client_id: str, session_id: str) -> dict[str, Any]:
    if redis is None:
        return {}
    return await _build_session_summary(client_id, session_id)


async def register_active_session(
    client_id: str,
    session_id: str,
    channel: str = "widget",
    client_ip: str | None = None,
    user_agent: str | None = None,
    browser_name: str | None = None,
    os_name: str | None = None,
    geo_location: str | None = None,
) -> None:
    if redis is None:
        return
    existing_metadata = await get_session_meta(session_id)
    hydrated_fields: dict[str, Any] = {}
    if client_ip:
        ip_memory = await get_ip_memory(client_id, client_ip)
        for key in ("visitor_name", "visitor_phone", "intent_summary"):
            if ip_memory.get(key):
                hydrated_fields[key] = ip_memory.get(key)
    now_iso = datetime.now(timezone.utc).isoformat()
    existing_started_at = _normalize_value(existing_metadata.get("started_at"))
    if not isinstance(existing_started_at, str) or not existing_started_at:
        existing_started_at = now_iso
    preserved_human_mode = existing_metadata.get("human_mode")
    if preserved_human_mode in {None, ""}:
        preserved_human_mode = "1" if _is_future_iso_datetime(existing_metadata.get("ai_paused_until")) else "0"
    await add_set_members(redis, _sessions_key(client_id), [session_id], ttl_seconds=SESSION_HISTORY_TTL_SECONDS)
    connection_count = await increment_counter(
        redis,
        _session_connection_count_key(session_id),
        ttl_seconds=SESSION_HISTORY_TTL_SECONDS,
    )
    await _hset_many(
        _meta_key(session_id),
        {
            "client_id": client_id,
            "session_id": session_id,
            "channel": channel,
            "client_ip": client_ip or "unknown",
            "user_agent": user_agent or "",
            "browser_name": browser_name or "",
            "os_name": os_name or "",
            "geo_location": geo_location or "",
            "started_at": existing_started_at,
            "last_seen": now_iso,
            "human_mode": str(preserved_human_mode),
            "connection_count": int(connection_count or 1),
            **hydrated_fields,
        },
    )
    await _touch_session_ttl(session_id)


async def unregister_active_session(client_id: str, session_id: str) -> bool:
    if redis is None:
        return True
    remaining_connections = 0
    try:
        remaining_connections = await decrement_counter(
            redis,
            _session_connection_count_key(session_id),
            ttl_seconds=SESSION_HISTORY_TTL_SECONDS,
        )
    except Exception:
        remaining_connections = 0
    if remaining_connections > 0:
        await _hset_many(
            _meta_key(session_id),
            {
                "connection_count": remaining_connections,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            },
        )
        await _touch_session_ttl(session_id)
        return False
    await redis.delete(_session_connection_count_key(session_id))
    await redis.srem(_sessions_key(client_id), session_id)
    await _hset_many(
        _meta_key(session_id),
        {
            "connection_count": 0,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)
    return True


async def list_active_sessions(client_id: str) -> list[dict[str, Any]]:
    if redis is None:
        return []
    session_ids = await redis.smembers(_sessions_key(client_id))
    normalized_session_ids: list[str] = []
    for raw_session_id in session_ids or []:
        session_id = _normalize_value(raw_session_id)
        if not isinstance(session_id, str) or not session_id:
            continue
        normalized_session_ids.append(session_id)
    if not normalized_session_ids:
        return []
    sessions = await asyncio.gather(*[_build_session_summary(client_id, session_id) for session_id in normalized_session_ids])
    sessions.sort(key=lambda item: str(item.get("last_seen") or ""), reverse=True)
    return sessions


async def count_active_sessions(client_id: str) -> int:
    if redis is None:
        return 0
    session_ids = await redis.smembers(_sessions_key(client_id))
    return len(session_ids or [])


async def set_human_mode(session_id: str, enabled: bool) -> None:
    if redis is None:
        return
    await set_string(redis, _human_mode_key(session_id), "1" if enabled else "0", ttl_seconds=SESSION_HISTORY_TTL_SECONDS)
    payload = {"last_seen": datetime.now(timezone.utc).isoformat(), "human_mode": "1" if enabled else "0"}
    if enabled:
        payload["human_mode_last_active_at"] = datetime.now(timezone.utc).isoformat()
    await _hset_many(_meta_key(session_id), payload)
    await _touch_session_ttl(session_id)


async def get_human_mode(session_id: str) -> bool:
    if redis is None:
        return False
    metadata = await redis.hget(_meta_key(session_id), "human_mode")
    if metadata is not None:
        return _truthy_flag(metadata)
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


async def set_assigned_staff(
    session_id: str,
    staff_user_id: str | None,
    staff_name: str | None = None,
    *,
    actor_id: str | None = None,
) -> None:
    if redis is None:
        return
    safe_staff_user_id = _sanitize_journey_value(staff_user_id, max_length=120)
    safe_staff_name = _sanitize_journey_value(staff_name, max_length=160)
    safe_actor_id = _sanitize_journey_value(actor_id, max_length=160)
    payload = {
        "assigned_staff_id": safe_staff_user_id,
        "assigned_staff_name": safe_staff_name,
        "assigned_staff_actor_id": safe_actor_id,
        "assigned_at": datetime.now(timezone.utc).isoformat() if safe_staff_user_id else "",
        "last_seen": datetime.now(timezone.utc).isoformat(),
    }
    await _hset_many(_meta_key(session_id), payload)
    await _touch_session_ttl(session_id)


async def get_assigned_staff(session_id: str) -> dict[str, str]:
    if redis is None:
        return {}
    metadata = await redis.hgetall(_meta_key(session_id))
    normalized = {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}
    return {
        "staff_user_id": _sanitize_journey_value(normalized.get("assigned_staff_id"), max_length=120),
        "staff_name": _sanitize_journey_value(normalized.get("assigned_staff_name"), max_length=160),
        "actor_id": _sanitize_journey_value(normalized.get("assigned_staff_actor_id"), max_length=160),
        "assigned_at": _sanitize_journey_value(normalized.get("assigned_at"), max_length=80),
    }


async def claim_human_owner(session_id: str, actor_id: str, actor_label: str | None = None) -> None:
    if redis is None or not actor_id:
        return
    await _hset_many(
        _meta_key(session_id),
        {
            "human_owner_actor_id": actor_id,
            "human_owner_actor_label": actor_label or "",
            "human_owner_claimed_at": datetime.now(timezone.utc).isoformat(),
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def release_human_owner(session_id: str) -> None:
    if redis is None:
        return
    await _hset_many(
        _meta_key(session_id),
        {
            "human_owner_actor_id": "",
            "human_owner_actor_label": "",
            "human_owner_claimed_at": "",
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def mark_staff_online(client_id: str, staff_user_id: str, staff_name: str | None = None, *, role: str = "staff") -> None:
    if redis is None or not client_id or not staff_user_id:
        return
    connection_count = await increment_counter(
        redis,
        _online_staff_conn_key(client_id, staff_user_id),
        ttl_seconds=STAFF_PRESENCE_TTL_SECONDS,
    )
    await add_set_members(redis, _online_staff_key(client_id), [staff_user_id], ttl_seconds=STAFF_PRESENCE_TTL_SECONDS)
    await _hset_many(
        _online_staff_meta_key(client_id, staff_user_id),
        {
            "staff_user_id": staff_user_id,
            "staff_name": staff_name or "",
            "role": role,
            "connection_count": int(connection_count or 1),
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_online_staff_ttl(client_id, staff_user_id)


async def mark_staff_activity(client_id: str, staff_user_id: str) -> None:
    if redis is None or not client_id or not staff_user_id:
        return
    await _hset_many(
        _online_staff_meta_key(client_id, staff_user_id),
        {"last_seen": datetime.now(timezone.utc).isoformat()},
    )
    await _touch_online_staff_ttl(client_id, staff_user_id)


async def mark_staff_offline(client_id: str, staff_user_id: str) -> None:
    if redis is None or not client_id or not staff_user_id:
        return
    remaining_connections = 0
    try:
        remaining_connections = await decrement_counter(
            redis,
            _online_staff_conn_key(client_id, staff_user_id),
            ttl_seconds=STAFF_PRESENCE_TTL_SECONDS,
        )
    except Exception:
        remaining_connections = 0
    if remaining_connections > 0:
        await _hset_many(
            _online_staff_meta_key(client_id, staff_user_id),
            {
                "connection_count": remaining_connections,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            },
        )
        await _touch_online_staff_ttl(client_id, staff_user_id)
        return
    await redis.delete(_online_staff_conn_key(client_id, staff_user_id))
    await redis.delete(_online_staff_meta_key(client_id, staff_user_id))
    await redis.srem(_online_staff_key(client_id), staff_user_id)
    await expire_keys(redis, (_online_staff_key(client_id), STAFF_PRESENCE_TTL_SECONDS))


async def list_online_staff(client_id: str) -> list[dict[str, Any]]:
    if redis is None or not client_id:
        return []
    staff_ids = await redis.smembers(_online_staff_key(client_id))
    normalized_staff_ids: list[str] = []
    for raw_staff_id in staff_ids or []:
        staff_user_id = _normalize_value(raw_staff_id)
        if not isinstance(staff_user_id, str) or not staff_user_id:
            continue
        normalized_staff_ids.append(staff_user_id)
    if not normalized_staff_ids:
        return []
    metadata_payloads = await asyncio.gather(
        *[redis.hgetall(_online_staff_meta_key(client_id, staff_user_id)) for staff_user_id in normalized_staff_ids]
    )
    items: list[dict[str, Any]] = []
    for staff_user_id, metadata in zip(normalized_staff_ids, metadata_payloads):
        normalized = {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}
        connection_count = int(normalized.get("connection_count") or 0)
        if connection_count <= 0:
            continue
        items.append(
            {
                "staff_user_id": staff_user_id,
                "staff_name": _sanitize_journey_value(normalized.get("staff_name"), max_length=160) or "",
                "role": _sanitize_journey_value(normalized.get("role"), max_length=40) or "staff",
                "connection_count": connection_count,
                "last_seen": _sanitize_journey_value(normalized.get("last_seen"), max_length=80) or "",
            }
        )
    items.sort(key=lambda item: (item.get("connection_count") or 0, item.get("last_seen") or "", item.get("staff_name") or ""))
    return items


async def set_ai_pause(session_id: str, paused_until: str | None, *, actor_label: str | None = None) -> None:
    if redis is None:
        return
    await _hset_many(
        _meta_key(session_id),
        {
            "ai_paused_until": paused_until or "",
            "ai_status": "paused" if paused_until else "active",
            "ai_paused_by": actor_label or "",
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def get_ai_pause_until(session_id: str) -> str | None:
    if redis is None:
        return None
    value = await redis.hget(_meta_key(session_id), "ai_paused_until")
    value = _normalize_value(value)
    return value if isinstance(value, str) and value else None


async def set_pending_seen_admin_message(session_id: str, client_message_id: str | None) -> None:
    if redis is None or not client_message_id:
        return
    await _hset_many(
        _meta_key(session_id),
        {
            "pending_seen_admin_message_id": client_message_id,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)


async def consume_pending_seen_admin_message(session_id: str) -> str | None:
    if redis is None:
        return None
    metadata = await get_session_meta(session_id)
    value = str(metadata.get("pending_seen_admin_message_id") or "").strip()
    if not value:
        return None
    await _hset_many(
        _meta_key(session_id),
        {
            "pending_seen_admin_message_id": "",
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _touch_session_ttl(session_id)
    return value


async def get_human_owner(session_id: str) -> dict[str, Any]:
    if redis is None:
        return {}
    metadata = await get_session_meta(session_id)
    return {
        "actor_id": str(metadata.get("human_owner_actor_id") or ""),
        "actor_label": str(metadata.get("human_owner_actor_label") or ""),
        "claimed_at": str(metadata.get("human_owner_claimed_at") or ""),
    }


async def _touch_whatsapp_ttl(client_id: str, phone_number: str) -> None:
    if redis is None:
        return
    safe_phone = _wa_phone_key(phone_number)
    await expire_keys(
        redis,
        (_wa_chats_key(client_id), WHATSAPP_HISTORY_TTL_SECONDS),
        (_wa_chats_cache_key(client_id), WHATSAPP_HISTORY_TTL_SECONDS),
        (_wa_messages_key(client_id, safe_phone), WHATSAPP_HISTORY_TTL_SECONDS),
        (_wa_meta_key(client_id, safe_phone), WHATSAPP_HISTORY_TTL_SECONDS),
        (_wa_bot_key(client_id, safe_phone), WHATSAPP_HISTORY_TTL_SECONDS),
    )


async def claim_whatsapp_incoming_processing(client_id: str, phone_number: str, message_id: str | None) -> str:
    safe_message_id = _wa_safe_message_id(message_id)
    if not safe_message_id or redis is None:
        return "claimed"

    processed_key = _wa_message_processed_key(client_id, phone_number, safe_message_id)
    processing_key = _wa_message_processing_key(client_id, phone_number, safe_message_id)

    if _normalize_value(await redis.get(processed_key)):
        return "processed"

    claimed = await redis.set(
        processing_key,
        datetime.now(timezone.utc).isoformat(),
        nx=True,
        ex=WHATSAPP_PROCESSING_TTL_SECONDS,
    )
    if claimed:
        return "claimed"

    if _normalize_value(await redis.get(processed_key)):
        return "processed"
    return "processing"


async def mark_whatsapp_incoming_processed(client_id: str, phone_number: str, message_id: str | None) -> None:
    safe_message_id = _wa_safe_message_id(message_id)
    if not safe_message_id or redis is None:
        return
    await redis.setex(
        _wa_message_processed_key(client_id, phone_number, safe_message_id),
        WHATSAPP_HISTORY_TTL_SECONDS,
        datetime.now(timezone.utc).isoformat(),
    )
    await redis.delete(_wa_message_processing_key(client_id, phone_number, safe_message_id))
    await _touch_whatsapp_ttl(client_id, phone_number)


async def release_whatsapp_incoming_processing(client_id: str, phone_number: str, message_id: str | None) -> None:
    safe_message_id = _wa_safe_message_id(message_id)
    if not safe_message_id or redis is None:
        return
    await redis.delete(_wa_message_processing_key(client_id, phone_number, safe_message_id))


async def _get_whatsapp_chats_cache(client_id: str) -> list[dict[str, Any]]:
    if redis is None:
        return []
    raw_value = await redis.get(_wa_chats_cache_key(client_id))
    normalized = _normalize_value(raw_value)
    if not isinstance(normalized, str) or not normalized:
        return []
    try:
        data = json.loads(normalized)
    except json.JSONDecodeError:
        return []
    return data if isinstance(data, list) else []


async def _set_whatsapp_chats_cache(client_id: str, items: list[dict[str, Any]]) -> None:
    if redis is None:
        return
    sorted_items = sorted(items, key=lambda item: str(item.get("last_seen") or ""), reverse=True)
    await set_string(
        redis,
        _wa_chats_cache_key(client_id),
        json.dumps(sorted_items, ensure_ascii=True),
        ttl_seconds=WHATSAPP_HISTORY_TTL_SECONDS,
    )


async def _wa_related_storage_phone_keys(client_id: str, phone_number: str) -> list[str]:
    canonical_phone = _wa_phone_key(phone_number)
    storage_keys = {canonical_phone}
    raw_phone = _wa_storage_phone_key(phone_number)
    if raw_phone and raw_phone != "unknown":
        storage_keys.add(raw_phone)

    if redis is None:
        return [item for item in storage_keys if item]

    try:
        phone_numbers = await redis.smembers(_wa_chats_key(client_id))
    except Exception:
        phone_numbers = []

    for raw_phone_number in phone_numbers or []:
        normalized = _normalize_value(raw_phone_number)
        if isinstance(normalized, str) and _wa_phone_key(normalized) == canonical_phone:
            storage_keys.add(_wa_storage_phone_key(normalized))

    return [item for item in storage_keys if item]


def _merge_whatsapp_chat_entry(existing: dict[str, Any] | None, incoming: dict[str, Any]) -> dict[str, Any]:
    normalized_incoming = _normalize_whatsapp_chat_item(incoming)
    if not existing:
        return normalized_incoming

    existing_last_seen = str(existing.get("last_seen") or "")
    incoming_last_seen = str(normalized_incoming.get("last_seen") or "")
    latest = normalized_incoming if incoming_last_seen >= existing_last_seen else existing
    fallback = existing if latest is normalized_incoming else normalized_incoming

    merged = {
        "phone_number": latest.get("phone_number") or fallback.get("phone_number"),
        "display_name": latest.get("display_name") or fallback.get("display_name"),
        "avatar_url": latest.get("avatar_url") or fallback.get("avatar_url"),
        "last_message": latest.get("last_message") or fallback.get("last_message") or "",
        "last_direction": latest.get("last_direction") or fallback.get("last_direction") or "incoming",
        "last_seen": latest.get("last_seen") or fallback.get("last_seen") or "",
        "unread_count": max(int(existing.get("unread_count") or 0), int(normalized_incoming.get("unread_count") or 0)),
        "bot_enabled": bool(existing.get("bot_enabled", True)) if existing.get("bot_enabled") is not None else bool(normalized_incoming.get("bot_enabled", True)),
        "human_takeover_until": latest.get("human_takeover_until") or fallback.get("human_takeover_until"),
    }

    primary_name = str(existing.get("display_name") or "").strip()
    incoming_name = str(normalized_incoming.get("display_name") or "").strip()
    if primary_name and _wa_storage_phone_key(primary_name) == _wa_storage_phone_key(existing.get("phone_number")) and incoming_name:
        merged["display_name"] = incoming_name

    return _normalize_whatsapp_chat_item(merged)


def _message_sort_key(item: dict[str, Any]) -> tuple[str, str]:
    return (
        str(item.get("created_at") or ""),
        str(item.get("metadata", {}).get("message_id") if isinstance(item.get("metadata"), dict) else ""),
    )


def _normalize_whatsapp_chat_item(item: dict[str, Any]) -> dict[str, Any]:
    safe_phone = _wa_phone_key(item.get("phone_number"))
    return {
        "phone_number": safe_phone,
        "display_name": item.get("display_name") or safe_phone,
        "avatar_url": item.get("avatar_url") or None,
        "last_message": item.get("last_message") or "",
        "last_direction": item.get("last_direction") or "incoming",
        "last_seen": item.get("last_seen") or "",
        "unread_count": int(item.get("unread_count") or 0),
        "bot_enabled": bool(item.get("bot_enabled", True)),
        "human_takeover_until": item.get("human_takeover_until") or None,
    }


async def _upsert_whatsapp_chats_cache_entry(client_id: str, entry: dict[str, Any]) -> None:
    if redis is None:
        return

    safe_phone = _wa_phone_key(entry.get("phone_number"))
    if not safe_phone:
        return

    items = await _get_whatsapp_chats_cache(client_id)
    updated = False
    next_items: list[dict[str, Any]] = []

    for item in items:
        if _wa_phone_key(item.get("phone_number")) == safe_phone:
            merged = {**item, **entry, "phone_number": safe_phone}
            merged.setdefault("display_name", safe_phone)
            merged.setdefault("unread_count", 0)
            merged.setdefault("last_message", "")
            merged.setdefault("last_seen", "")
            next_items.append(merged)
            updated = True
        else:
            next_items.append(item)

    if not updated:
        next_entry = {"phone_number": safe_phone, **entry}
        next_entry.setdefault("display_name", safe_phone)
        next_entry.setdefault("unread_count", 0)
        next_entry.setdefault("last_message", "")
        next_entry.setdefault("last_seen", "")
        next_items.append(next_entry)

    await _set_whatsapp_chats_cache(client_id, next_items)


async def append_whatsapp_message(
    client_id: str,
    phone_number: str,
    *,
    direction: str,
    content: str,
    created_at: str | None = None,
    sender_name: str | None = None,
    avatar_url: str | None = None,
    unread_increment: bool = False,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    safe_metadata = metadata or {}
    message_id = str(safe_metadata.get("message_id") or "").strip()

    if redis is None:
        created_at = created_at or datetime.now(timezone.utc).isoformat()
        return {
            "direction": direction,
            "content": content,
            "created_at": created_at,
            "metadata": safe_metadata,
        }

    created_at = created_at or datetime.now(timezone.utc).isoformat()
    safe_phone = _wa_phone_key(phone_number)
    if message_id:
        seen_key = _wa_message_seen_key(client_id, safe_phone, message_id)
        existing = await redis.get(seen_key)
        if _normalize_value(existing):
            return {
                "phone_number": safe_phone,
                "direction": direction,
                "content": content,
                "created_at": created_at,
                "metadata": safe_metadata,
            }
        await redis.setex(seen_key, WHATSAPP_HISTORY_TTL_SECONDS, "1")

    item = {
        "phone_number": safe_phone,
        "direction": direction,
        "content": content,
        "created_at": created_at,
        "metadata": safe_metadata,
    }
    messages_key = _wa_messages_key(client_id, safe_phone)
    meta_key = _wa_meta_key(client_id, safe_phone)
    await add_set_members(redis, _wa_chats_key(client_id), [safe_phone], ttl_seconds=WHATSAPP_HISTORY_TTL_SECONDS)
    await push_list_items(
        redis,
        messages_key,
        [json.dumps(item, ensure_ascii=True)],
        ttl_seconds=WHATSAPP_HISTORY_TTL_SECONDS,
        max_length=WHATSAPP_MAX_MESSAGES,
    )

    existing_unread = await redis.hget(meta_key, "unread_count")
    unread_count = int(_normalize_value(existing_unread) or "0")
    if unread_increment:
        unread_count += 1

    existing_last_seen = _normalize_value(await redis.hget(meta_key, "last_seen"))
    should_update_preview = not isinstance(existing_last_seen, str) or created_at >= existing_last_seen

    meta_payload = {
        "phone_number": safe_phone,
        "sender_name": sender_name or safe_phone,
        "avatar_url": avatar_url or "",
        "unread_count": unread_count,
    }
    if should_update_preview:
        meta_payload.update(
            {
                "last_message": content,
                "last_direction": direction,
                "last_seen": created_at,
            }
        )

    await _hset_many(meta_key, meta_payload)
    stored_count = await redis.llen(messages_key)
    stored_last_message = _normalize_value(await redis.hget(meta_key, "last_message"))
    print(
        "[REDIS SAVED WHATSAPP MESSAGE]",
        {
            "client_id": client_id,
            "phone_number": safe_phone,
            "messages_key": messages_key,
            "meta_key": meta_key,
            "direction": direction,
            "created_at": created_at,
            "message_id": str(safe_metadata.get("message_id") or ""),
            "stored_count": int(stored_count or 0),
            "stored_last_message": stored_last_message,
        },
        flush=True,
    )
    await _upsert_whatsapp_chats_cache_entry(
        client_id,
        {
            "phone_number": safe_phone,
            "display_name": sender_name or safe_phone,
            "last_message": content,
            "last_direction": direction,
            "last_seen": created_at,
            "unread_count": unread_count,
        },
    )
    await _touch_whatsapp_ttl(client_id, safe_phone)
    return item


async def upsert_whatsapp_chat(
    client_id: str,
    phone_number: str,
    *,
    sender_name: str | None = None,
    avatar_url: str | None = None,
    last_message: str | None = None,
    last_direction: str | None = None,
    last_seen: str | None = None,
    unread_increment: bool = False,
) -> dict[str, Any]:
    if redis is None:
        return {
            "phone_number": _wa_phone_key(phone_number),
            "display_name": sender_name or _wa_phone_key(phone_number),
            "avatar_url": avatar_url or "",
            "last_message": last_message or "",
            "last_direction": last_direction or "incoming",
            "last_seen": last_seen or "",
            "unread_count": 1 if unread_increment else 0,
        }

    safe_phone = _wa_phone_key(phone_number)
    meta_key = _wa_meta_key(client_id, safe_phone)
    await add_set_members(redis, _wa_chats_key(client_id), [safe_phone], ttl_seconds=WHATSAPP_HISTORY_TTL_SECONDS)

    existing_unread = await redis.hget(meta_key, "unread_count")
    unread_count = int(_normalize_value(existing_unread) or "0")
    if unread_increment:
        unread_count += 1

    meta_payload: dict[str, Any] = {
        "phone_number": safe_phone,
        "sender_name": sender_name or safe_phone,
        "avatar_url": avatar_url or "",
        "unread_count": unread_count,
    }
    if last_message is not None:
        meta_payload["last_message"] = last_message
    if last_direction is not None:
        meta_payload["last_direction"] = last_direction
    if last_seen is not None:
        meta_payload["last_seen"] = last_seen

    await _hset_many(meta_key, meta_payload)
    cache_entry: dict[str, Any] = {
        "phone_number": safe_phone,
        "display_name": sender_name or safe_phone,
        "avatar_url": avatar_url or "",
        "unread_count": unread_count,
    }
    if last_message is not None:
        cache_entry["last_message"] = last_message
    if last_direction is not None:
        cache_entry["last_direction"] = last_direction
    if last_seen is not None:
        cache_entry["last_seen"] = last_seen

    await _upsert_whatsapp_chats_cache_entry(client_id, cache_entry)
    await _touch_whatsapp_ttl(client_id, safe_phone)
    return cache_entry


async def list_whatsapp_messages(client_id: str, phone_number: str) -> list[dict[str, Any]]:
    if redis is None:
        return []
    entries = await redis.lrange(_wa_messages_key(client_id, phone_number), 0, -1)
    messages: list[dict[str, Any]] = []
    for entry in entries or []:
        normalized = _normalize_value(entry)
        if isinstance(normalized, str):
            try:
                messages.append(json.loads(normalized))
            except json.JSONDecodeError:
                continue
    return messages[-WHATSAPP_MAX_MESSAGES:]


async def update_whatsapp_message_delivery_status(
    client_id: str,
    phone_number: str,
    client_message_id: str | None,
    delivery_status: str,
    *,
    error_message: str | None = None,
) -> bool:
    if redis is None:
        return False

    safe_phone = _wa_phone_key(phone_number)
    safe_client_message_id = str(client_message_id or "").strip()
    safe_delivery_status = str(delivery_status or "").strip().lower()
    if not safe_phone or not safe_client_message_id or safe_delivery_status not in {"pending", "sending", "delivered", "failed"}:
        return False

    messages_key = _wa_messages_key(client_id, safe_phone)
    entries = await redis.lrange(messages_key, 0, -1)
    if not entries:
        return False

    parsed_items: list[dict[str, Any]] = []
    for entry in entries:
        normalized = _normalize_value(entry)
        if not isinstance(normalized, str):
            continue
        try:
            parsed_items.append(json.loads(normalized))
        except json.JSONDecodeError:
            continue

    updated = False
    for item in reversed(parsed_items):
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        if str(metadata.get("client_message_id") or "").strip() != safe_client_message_id:
            continue
        if str(item.get("direction") or "").strip().lower() != "outgoing":
            continue
        next_metadata = {**metadata, "delivery_status": safe_delivery_status}
        if error_message:
            next_metadata["delivery_error"] = error_message
        else:
            next_metadata.pop("delivery_error", None)
        item["metadata"] = next_metadata
        updated = True
        break

    if not updated:
        return False

    serialized_items = [json.dumps(item, ensure_ascii=True) for item in parsed_items]
    pipeline = redis.pipeline()
    pipeline.delete(messages_key)
    if serialized_items:
        pipeline.rpush(messages_key, *serialized_items)
        pipeline.expire(messages_key, WHATSAPP_HISTORY_TTL_SECONDS)
    await pipeline.execute()
    await _touch_whatsapp_ttl(client_id, safe_phone)
    return True


async def get_whatsapp_chat_meta(client_id: str, phone_number: str) -> dict[str, Any]:
    if redis is None:
        return {}
    metadata = await redis.hgetall(_wa_meta_key(client_id, phone_number))
    return {str(_normalize_value(key)): _normalize_value(value) for key, value in (metadata or {}).items()}


async def mark_whatsapp_chat_read(client_id: str, phone_number: str) -> None:
    if redis is None:
        return
    safe_phone = _wa_phone_key(phone_number)
    await _hset_many(_wa_meta_key(client_id, safe_phone), {"unread_count": 0})
    await _upsert_whatsapp_chats_cache_entry(client_id, {"phone_number": safe_phone, "unread_count": 0})
    await _touch_whatsapp_ttl(client_id, phone_number)


async def set_whatsapp_bot_mode(client_id: str, phone_number: str, enabled: bool) -> None:
    if redis is None:
        return
    safe_phone = _wa_phone_key(phone_number)
    await set_string(redis, _wa_bot_key(client_id, safe_phone), "1" if enabled else "0", ttl_seconds=WHATSAPP_HISTORY_TTL_SECONDS)
    await _hset_many(
        _wa_meta_key(client_id, safe_phone),
        {
            "bot_enabled": "1" if enabled else "0",
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _upsert_whatsapp_chats_cache_entry(client_id, {"phone_number": safe_phone, "bot_enabled": enabled})
    await _touch_whatsapp_ttl(client_id, safe_phone)


async def get_whatsapp_bot_mode(client_id: str, phone_number: str) -> bool:
    if redis is None:
        return True
    value = await redis.get(_wa_bot_key(client_id, phone_number))
    normalized = _normalize_value(value)
    if normalized is None:
        return True
    return str(normalized) == "1"


async def set_whatsapp_human_takeover(client_id: str, phone_number: str, *, ttl_seconds: int) -> str:
    if redis is None:
        return datetime.now(timezone.utc).isoformat()
    safe_phone = _wa_phone_key(phone_number)
    until = datetime.now(timezone.utc).timestamp() + max(ttl_seconds, 1)
    await redis.setex(_wa_takeover_key(client_id, safe_phone), ttl_seconds, str(until))
    expires_at = datetime.fromtimestamp(until, tz=timezone.utc).isoformat()
    await _hset_many(
        _wa_meta_key(client_id, safe_phone),
        {
            "human_takeover_until": expires_at,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        },
    )
    await _upsert_whatsapp_chats_cache_entry(client_id, {"phone_number": safe_phone, "human_takeover_until": expires_at})
    await _touch_whatsapp_ttl(client_id, safe_phone)
    return expires_at


async def clear_whatsapp_human_takeover(client_id: str, phone_number: str) -> None:
    if redis is None:
        return
    safe_phone = _wa_phone_key(phone_number)
    await redis.delete(_wa_takeover_key(client_id, safe_phone))
    await _hset_many(_wa_meta_key(client_id, safe_phone), {"human_takeover_until": ""})
    await _upsert_whatsapp_chats_cache_entry(client_id, {"phone_number": safe_phone, "human_takeover_until": ""})
    await _touch_whatsapp_ttl(client_id, safe_phone)


async def get_whatsapp_human_takeover_until(client_id: str, phone_number: str) -> str | None:
    if redis is None:
        return None
    value = await redis.get(_wa_takeover_key(client_id, phone_number))
    normalized = _normalize_value(value)
    if normalized is None:
        return None
    try:
        return datetime.fromtimestamp(float(str(normalized)), tz=timezone.utc).isoformat()
    except (TypeError, ValueError):
        return None


async def is_whatsapp_human_takeover_active(client_id: str, phone_number: str) -> bool:
    return bool(await get_whatsapp_human_takeover_until(client_id, phone_number))


async def count_whatsapp_chats(client_id: str) -> int:
    if redis is None:
        return 0
    cached_items = await _get_whatsapp_chats_cache(client_id)
    if cached_items:
        return len(cached_items)
    count = await redis.scard(_wa_chats_key(client_id))
    try:
        return int(count or 0)
    except (TypeError, ValueError):
        return 0


async def list_whatsapp_chats(client_id: str, *, limit: int | None = None, offset: int = 0) -> list[dict[str, Any]]:
    if redis is None:
        return []
    safe_offset = max(0, int(offset or 0))
    safe_limit = None if limit is None else max(1, min(int(limit or 20), 100))
    cached_items = await _get_whatsapp_chats_cache(client_id)
    if cached_items:
        normalized_items = [_normalize_whatsapp_chat_item(item) for item in cached_items]
        normalized_items.sort(key=lambda item: str(item.get("last_seen") or ""), reverse=True)
        if safe_limit is None:
            return normalized_items[safe_offset:]
        return normalized_items[safe_offset : safe_offset + safe_limit]

    phone_numbers = await redis.smembers(_wa_chats_key(client_id))
    items: list[dict[str, Any]] = []
    for raw_phone in phone_numbers or []:
        phone_number = _normalize_value(raw_phone)
        if not isinstance(phone_number, str):
            continue
        metadata = await get_whatsapp_chat_meta(client_id, phone_number)
        item = {
            "phone_number": phone_number,
            "display_name": metadata.get("sender_name") or phone_number,
            "avatar_url": metadata.get("avatar_url") or None,
            "last_message": metadata.get("last_message") or "",
            "last_direction": metadata.get("last_direction") or "incoming",
            "last_seen": metadata.get("last_seen") or "",
            "unread_count": int(metadata.get("unread_count") or 0),
            "bot_enabled": await get_whatsapp_bot_mode(client_id, phone_number),
            "human_takeover_until": await get_whatsapp_human_takeover_until(client_id, phone_number),
        }
        items.append(item)
    items.sort(key=lambda item: str(item.get("last_seen") or ""), reverse=True)
    await _set_whatsapp_chats_cache(client_id, items)
    if safe_limit is None:
        return items[safe_offset:]
    return items[safe_offset : safe_offset + safe_limit]


async def get_cache_value(key: str) -> str | None:
    if redis is None:
        return None
    try:
        value = await redis.get(key)
    except Exception:
        logger.warning("Redis get failed for cache key %s", key, exc_info=True)
        return None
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
    try:
        await redis.setex(key, ttl_seconds, value)
    except Exception:
        logger.warning("Redis setex failed for cache key %s", key, exc_info=True)


async def set_json_cache(key: str, value: Any, ttl_seconds: int) -> None:
    await set_cache_value(key, json.dumps(value, ensure_ascii=True, default=str), ttl_seconds)


async def delete_cache_value(key: str) -> None:
    if redis is None:
        return
    try:
        await redis.delete(key)
    except Exception:
        logger.warning("Redis delete failed for cache key %s", key, exc_info=True)


async def delete_cache_values(keys: list[str]) -> None:
    if redis is None or not keys:
        return
    try:
        await redis.delete(*keys)
    except Exception:
        logger.warning("Redis bulk delete failed for cache keys", exc_info=True)


async def close_redis_connection() -> None:
    if redis is None:
        return
    if hasattr(redis, "aclose"):
        await redis.aclose()
    elif hasattr(redis, "close"):
        result = redis.close()
        if hasattr(result, "__await__"):
            await result
