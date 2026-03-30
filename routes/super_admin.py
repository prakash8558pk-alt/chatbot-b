import asyncio
import os
from datetime import datetime, timezone
from typing import Any, Callable

import cloudinary
import cloudinary.api
from fastapi import APIRouter
from pydantic import BaseModel

from database import count_rows_for_table, fetch_all, get_ai_usage_summary_today, get_runtime_settings_snapshot
from observability import snapshot_runtime_metrics
from routes.super_admin_health_router import build_super_admin_health_router
from routes.super_admin_runtime_router import build_super_admin_runtime_router
from routes.system_health_router import build_system_health_router
from security import sanitize_text
from vector_store import get_vector_health


class RuntimeSettingsPayload(BaseModel):
    global_ai_stop: bool | None = None
    maintenance_mode: bool | None = None
    global_daily_ai_token_limit: int | None = None
    global_daily_ai_user_token_limit: int | None = None


def _parse_redis_info(raw: Any) -> dict[str, str]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="ignore")
    if not isinstance(raw, str):
        return {}
    parsed: dict[str, str] = {}
    for line in raw.splitlines():
        if not line or line.startswith("#") or ":" not in line:
            continue
        key, value = line.split(":", 1)
        parsed[key.strip()] = value.strip()
    return parsed


def _environment_guard() -> dict[str, Any]:
    service_requirements = {
        "turso": ["TURSO_DATABASE_URL", "TURSO_AUTH_TOKEN"],
        "redis": ["UPSTASH_REDIS_REST_URL", "UPSTASH_REDIS_REST_TOKEN"],
        "vector": ["UPSTASH_VECTOR_REST_URL", "UPSTASH_VECTOR_REST_TOKEN"],
        "cloudinary": ["CLOUDINARY_CLOUD_NAME", "CLOUDINARY_API_KEY", "CLOUDINARY_API_SECRET"],
        "whatsapp_gateway": ["WHATSAPP_GATEWAY_URL", "WHATSAPP_INTERNAL_SECRET", "WHATSAPP_SOCKET_SECRET"],
    }
    items: dict[str, Any] = {}
    for service_name, env_keys in service_requirements.items():
        missing = [key for key in env_keys if not str(os.getenv(key) or "").strip()]
        items[service_name] = {"healthy": not missing, "missing": missing}
    return items


async def _get_turso_status() -> dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    try:
        tables = await fetch_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name ASC",
            (),
        )
        total_rows = 0
        table_items: list[dict[str, Any]] = []
        for row in tables:
            table_name = sanitize_text(row.get("name"), max_length=120) or ""
            if not table_name:
                continue
            table_total = await count_rows_for_table(table_name)
            total_rows += table_total
            table_items.append({"table": table_name, "rows": table_total})
        return {
            "healthy": True,
            "latency_ms": max(int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000), 0),
            "table_count": len(table_items),
            "row_count": total_rows,
            "tables": table_items[:20],
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "healthy": False,
            "latency_ms": max(int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000), 0),
            "detail": str(exc),
        }


async def _get_redis_status(redis_client: Any) -> dict[str, Any]:
    if redis_client is None:
        return {"configured": False, "healthy": False, "detail": "Redis is not configured."}
    try:
        pong = await redis_client.ping()
        dbsize = await redis_client.dbsize()
        memory_info = _parse_redis_info(await redis_client.execute(["INFO", "MEMORY"]))
        return {
            "configured": True,
            "healthy": True,
            "pong": pong,
            "dbsize": int(dbsize or 0),
            "used_memory": memory_info.get("used_memory"),
            "used_memory_human": memory_info.get("used_memory_human"),
            "maxmemory_human": memory_info.get("maxmemory_human"),
            "used_memory_bytes": int(memory_info.get("used_memory") or 0) if str(memory_info.get("used_memory") or "").isdigit() else 0,
            "maxmemory_bytes": int(memory_info.get("maxmemory") or 0) if str(memory_info.get("maxmemory") or "").isdigit() else 0,
        }
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "healthy": False, "detail": str(exc)}


async def _get_cloudinary_status() -> dict[str, Any]:
    cloud_name = (os.getenv("CLOUDINARY_CLOUD_NAME") or "").strip()
    api_key = (os.getenv("CLOUDINARY_API_KEY") or "").strip()
    api_secret = (os.getenv("CLOUDINARY_API_SECRET") or "").strip()
    if not cloud_name or not api_key or not api_secret:
        return {"configured": False, "healthy": False, "detail": "Cloudinary is not configured."}
    try:
        cloudinary.config(cloud_name=cloud_name, api_key=api_key, api_secret=api_secret, secure=True)
        result = await asyncio.to_thread(cloudinary.api.ping)
        return {"configured": True, "healthy": True, "detail": result}
    except Exception as exc:  # noqa: BLE001
        return {"configured": True, "healthy": False, "detail": str(exc)}


async def _get_openai_status() -> dict[str, Any]:
    openai_key = (os.getenv("OPENAI_API_KEY") or "").strip()
    gemini_key = (os.getenv("GEMINI_API_KEY") or "").strip()
    provider = "openai" if openai_key else ("gemini" if gemini_key else "unconfigured")
    return {"configured": bool(openai_key or gemini_key), "healthy": bool(openai_key or gemini_key), "provider": provider}


def _build_health_payload(
    *,
    current_admin: dict[str, Any],
    turso_status: dict[str, Any],
    redis_status: dict[str, Any],
    vector_status: dict[str, Any],
    storage_status: dict[str, Any],
    openai_status: dict[str, Any],
    ai_tokens_today: dict[str, Any],
    runtime_settings: dict[str, Any],
    runtime_health: dict[str, Any],
) -> dict[str, Any]:
    return {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "viewer": sanitize_text(current_admin.get("email"), max_length=255) or "super-admin",
        "runtime_settings": runtime_settings,
        "system": runtime_health.get("system") or {},
        "runtime_metrics": runtime_health.get("runtime_metrics") or snapshot_runtime_metrics(),
        "websocket": runtime_health.get("websocket") or {},
        "turso": turso_status,
        "redis": redis_status,
        "vector": vector_status,
        "storage": storage_status,
        "openai": openai_status,
        "environment_guard": _environment_guard(),
        "cost_alert": {
            "tokens_used_today": int(ai_tokens_today.get("total_tokens") or 0),
            "prompt_tokens_today": int(ai_tokens_today.get("prompt_tokens") or 0),
            "completion_tokens_today": int(ai_tokens_today.get("completion_tokens") or 0),
            "events_today": int(ai_tokens_today.get("event_count") or 0),
        },
    }


def build_super_admin_router(*, redis_client: Any, runtime_health_provider: Callable[[], dict[str, Any]] | None = None) -> APIRouter:
    router = APIRouter()

    async def _get_health_payload(current_admin: dict[str, Any]) -> dict[str, Any]:
        turso_status, redis_status, vector_status, storage_status, openai_status, ai_tokens_today, runtime_settings = await asyncio.gather(
            _get_turso_status(),
            _get_redis_status(redis_client),
            get_vector_health(),
            _get_cloudinary_status(),
            _get_openai_status(),
            get_ai_usage_summary_today(),
            get_runtime_settings_snapshot(),
        )
        runtime_health = runtime_health_provider() if callable(runtime_health_provider) else {}
        return _build_health_payload(
            current_admin=current_admin,
            turso_status=turso_status,
            redis_status=redis_status,
            vector_status=vector_status,
            storage_status=storage_status,
            openai_status=openai_status,
            ai_tokens_today=ai_tokens_today,
            runtime_settings=runtime_settings,
            runtime_health=runtime_health,
        )

    router.include_router(build_super_admin_runtime_router(runtime_settings_payload_model=RuntimeSettingsPayload))
    router.include_router(build_super_admin_health_router(get_health_payload=_get_health_payload))
    router.include_router(build_system_health_router(get_health_payload=_get_health_payload))
    return router
