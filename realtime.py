import asyncio
import base64
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable
from urllib.parse import quote

import httpx

from env_loader import load_backend_env

load_backend_env()

logger = logging.getLogger(__name__)

RealtimeDelivery = Callable[[dict[str, Any]], Awaitable[int]]

REALTIME_BACKEND = (os.getenv("REALTIME_BACKEND") or "memory").strip().lower()
REALTIME_LOG_PARITY = (os.getenv("REALTIME_LOG_PARITY") or "false").strip().lower() in {"1", "true", "yes", "on"}
REALTIME_PUBLISH_TIMEOUT_MS = int(os.getenv("REALTIME_PUBLISH_TIMEOUT_MS", "2000"))
ABLY_API_KEY = (os.getenv("ABLY_API_KEY") or "").strip()
ABLY_REST_HOST = (os.getenv("ABLY_REST_HOST") or "https://rest.ably.io").strip().rstrip("/")

_ably_client: httpx.AsyncClient | None = None
_ably_client_lock = asyncio.Lock()


def get_realtime_mode() -> str:
    return REALTIME_BACKEND if REALTIME_BACKEND in {"memory", "dual", "broker"} else "memory"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _build_event_envelope(channel: str, event_type: str, payload: dict[str, Any], *, client_id: str | None = None, session_id: str | None = None) -> dict[str, Any]:
    event_id = str(uuid.uuid4())
    created_at = _utc_now_iso()
    local_payload = {
        **payload,
        "eventId": event_id,
        "eventType": event_type,
        "emittedAt": created_at,
    }
    return {
        "event_id": event_id,
        "event_type": event_type,
        "created_at": created_at,
        "channel": channel,
        "client_id": client_id,
        "session_id": session_id,
        "source": f"backend-{get_realtime_mode()}",
        "version": 1,
        "payload": local_payload,
    }


async def _get_ably_client() -> httpx.AsyncClient | None:
    global _ably_client
    if not ABLY_API_KEY:
        return None
    if _ably_client is not None:
        return _ably_client
    async with _ably_client_lock:
        if _ably_client is None:
            _ably_client = httpx.AsyncClient(timeout=REALTIME_PUBLISH_TIMEOUT_MS / 1000)
    return _ably_client


async def close_realtime_resources() -> None:
    global _ably_client
    if _ably_client is None:
        return
    await _ably_client.aclose()
    _ably_client = None


async def _publish_to_ably(channel: str, envelope: dict[str, Any]) -> bool:
    client = await _get_ably_client()
    if client is None:
        logger.warning("Realtime broker publish skipped because ABLY_API_KEY is not configured.")
        return False

    auth_header = base64.b64encode(ABLY_API_KEY.encode("utf-8")).decode("ascii")
    url = f"{ABLY_REST_HOST}/channels/{quote(channel, safe='')}/messages"
    body = [
        {
            "name": envelope["event_type"],
            "id": envelope["event_id"],
            "data": envelope,
        }
    ]

    try:
        response = await client.post(
            url,
            headers={
                "Authorization": f"Basic {auth_header}",
                "Content-Type": "application/json",
            },
            content=json.dumps(body, ensure_ascii=True),
        )
        response.raise_for_status()
        if REALTIME_LOG_PARITY:
            logger.info(
                "Realtime broker publish ok event_id=%s channel=%s event_type=%s",
                envelope["event_id"],
                channel,
                envelope["event_type"],
            )
        return True
    except Exception:  # noqa: BLE001
        logger.exception(
            "Realtime broker publish failed event_id=%s channel=%s event_type=%s",
            envelope["event_id"],
            channel,
            envelope["event_type"],
        )
        return False


async def _emit(channel: str, event_type: str, payload: dict[str, Any], local_delivery: RealtimeDelivery, *, client_id: str | None = None, session_id: str | None = None) -> int:
    envelope = _build_event_envelope(channel, event_type, payload, client_id=client_id, session_id=session_id)
    mode = get_realtime_mode()
    delivered = 0

    if mode in {"memory", "dual"}:
        delivered = await local_delivery(envelope["payload"])
        if REALTIME_LOG_PARITY:
            logger.info(
                "Realtime local emit event_id=%s channel=%s event_type=%s delivered=%s",
                envelope["event_id"],
                channel,
                envelope["event_type"],
                delivered,
            )

    if mode in {"dual", "broker"}:
        await _publish_to_ably(channel, envelope)

    return delivered


async def emit_admin_event(client_id: str, payload: dict[str, Any], local_delivery: RealtimeDelivery) -> int:
    event_type = str(payload.get("type") or "admin_event")
    channel = f"client:{client_id}:admin"
    return await _emit(channel, event_type, payload, local_delivery, client_id=client_id)


async def emit_visitor_event(session_id: str, payload: dict[str, Any], local_delivery: RealtimeDelivery, *, client_id: str | None = None) -> int:
    event_type = str(payload.get("type") or "visitor_event")
    channel = f"session:{session_id}:visitor"
    return await _emit(channel, event_type, payload, local_delivery, client_id=client_id, session_id=session_id)


async def emit_session_event(client_id: str, payload: dict[str, Any], local_delivery: RealtimeDelivery, *, session_id: str | None = None) -> int:
    event_type = str(payload.get("type") or "session_event")
    channel = f"client:{client_id}:sessions"
    return await _emit(channel, event_type, payload, local_delivery, client_id=client_id, session_id=session_id)
