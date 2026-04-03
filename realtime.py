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
from redis.asyncio import Redis as AsyncRedis

from env_loader import load_backend_env

load_backend_env()

logger = logging.getLogger(__name__)

RealtimeDelivery = Callable[[dict[str, Any]], Awaitable[int]]
RealtimeEnvelopeHandler = Callable[[dict[str, Any]], Awaitable[None]]

REALTIME_BACKEND = (os.getenv("REALTIME_BACKEND") or "memory").strip().lower()
REALTIME_LOG_PARITY = (os.getenv("REALTIME_LOG_PARITY") or "false").strip().lower() in {"1", "true", "yes", "on"}
REALTIME_PUBLISH_TIMEOUT_MS = int(os.getenv("REALTIME_PUBLISH_TIMEOUT_MS", "2000"))
ABLY_API_KEY = (os.getenv("ABLY_API_KEY") or "").strip()
ABLY_REST_HOST = (os.getenv("ABLY_REST_HOST") or "https://rest.ably.io").strip().rstrip("/")
REDIS_BROKER_URL = (
    os.getenv("REALTIME_REDIS_URL")
    or os.getenv("REDIS_URL")
    or os.getenv("UPSTASH_REDIS_URL")
    or ""
).strip()
REALTIME_INSTANCE_ID = (
    os.getenv("REALTIME_INSTANCE_ID")
    or os.getenv("HOSTNAME")
    or f"rt-{uuid.uuid4().hex[:10]}"
).strip()
REALTIME_CHANNEL_PATTERNS = [
    "client:*:admin",
    "client:*:sessions",
    "session:*:visitor",
]

_ably_client: httpx.AsyncClient | None = None
_ably_client_lock = asyncio.Lock()
_redis_publish_client: AsyncRedis | None = None
_redis_subscribe_client: AsyncRedis | None = None
_redis_pubsub = None
_redis_listener_task: asyncio.Task[None] | None = None
_redis_listener_lock = asyncio.Lock()
_realtime_envelope_handler: RealtimeEnvelopeHandler | None = None


def _redis_broker_required() -> bool:
    return get_realtime_mode() == "broker"


def _resolve_redis_broker_error(exc: Exception | None = None) -> str:
    if not REDIS_BROKER_URL:
      return "Realtime broker Redis URL is missing."
    message = str(exc or "").strip().lower()
    if "cast to integer" in message or "port could not be cast" in message:
        return "Realtime broker Redis URL is invalid. Falling back to direct realtime mode."
    return "Realtime broker Redis connection is invalid. Falling back to direct realtime mode."


def get_realtime_mode() -> str:
    return REALTIME_BACKEND if REALTIME_BACKEND in {"memory", "dual", "broker"} else "memory"


def _redis_mode_enabled() -> bool:
    return get_realtime_mode() in {"dual", "broker"}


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
        "source_instance": REALTIME_INSTANCE_ID,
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


async def _get_redis_publish_client() -> AsyncRedis | None:
    global _redis_publish_client
    if not _redis_mode_enabled():
        return None
    if not REDIS_BROKER_URL:
        if _redis_broker_required():
            raise RuntimeError("REALTIME_REDIS_URL or REDIS_URL is required when REALTIME_BACKEND is broker.")
        logger.warning("Realtime dual mode broker disabled: %s", _resolve_redis_broker_error())
        return None
    if _redis_publish_client is None:
        try:
            _redis_publish_client = AsyncRedis.from_url(REDIS_BROKER_URL, encoding="utf-8", decode_responses=True)
        except Exception as exc:  # noqa: BLE001
            if _redis_broker_required():
                raise RuntimeError(_resolve_redis_broker_error(exc)) from exc
            logger.warning("Realtime dual mode broker publish disabled: %s", _resolve_redis_broker_error(exc))
            return None
    return _redis_publish_client


async def close_realtime_resources() -> None:
    global _ably_client, _redis_publish_client, _redis_subscribe_client, _redis_pubsub, _redis_listener_task
    if _redis_listener_task is not None:
        _redis_listener_task.cancel()
        try:
            await _redis_listener_task
        except asyncio.CancelledError:
            pass
        _redis_listener_task = None
    if _redis_pubsub is not None:
        await _redis_pubsub.close()
        _redis_pubsub = None
    if _redis_subscribe_client is not None:
        await _redis_subscribe_client.aclose()
        _redis_subscribe_client = None
    if _redis_publish_client is not None:
        await _redis_publish_client.aclose()
        _redis_publish_client = None
    if _ably_client is not None:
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


async def _publish_to_redis(channel: str, envelope: dict[str, Any]) -> bool:
    client = await _get_redis_publish_client()
    if client is None:
        return False
    try:
        await client.publish(channel, json.dumps(envelope, ensure_ascii=True))
        if REALTIME_LOG_PARITY:
            logger.info(
                "Realtime redis publish ok event_id=%s channel=%s event_type=%s",
                envelope["event_id"],
                channel,
                envelope["event_type"],
            )
        return True
    except Exception:  # noqa: BLE001
        logger.exception(
            "Realtime redis publish failed event_id=%s channel=%s event_type=%s",
            envelope["event_id"],
            channel,
            envelope["event_type"],
        )
        return False


async def start_realtime_broker_listener(handler: RealtimeEnvelopeHandler) -> None:
    global _redis_subscribe_client, _redis_pubsub, _redis_listener_task, _realtime_envelope_handler
    _realtime_envelope_handler = handler
    if not _redis_mode_enabled():
        return
    if not REDIS_BROKER_URL:
        if _redis_broker_required():
            raise RuntimeError("REALTIME_REDIS_URL or REDIS_URL is required when REALTIME_BACKEND is broker.")
        logger.warning("Realtime dual mode broker listener disabled: %s", _resolve_redis_broker_error())
        return
    async with _redis_listener_lock:
        if _redis_listener_task and not _redis_listener_task.done():
            return
        try:
            _redis_subscribe_client = AsyncRedis.from_url(REDIS_BROKER_URL, encoding="utf-8", decode_responses=True)
        except Exception as exc:  # noqa: BLE001
            if _redis_broker_required():
                raise RuntimeError(_resolve_redis_broker_error(exc)) from exc
            logger.warning("Realtime dual mode broker listener disabled: %s", _resolve_redis_broker_error(exc))
            return
        _redis_pubsub = _redis_subscribe_client.pubsub()
        await _redis_pubsub.psubscribe(*REALTIME_CHANNEL_PATTERNS)

        async def _listener() -> None:
            assert _redis_pubsub is not None
            while True:
                try:
                    message = await _redis_pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if not message:
                        await asyncio.sleep(0.05)
                        continue
                    raw_data = message.get("data")
                    if not isinstance(raw_data, str):
                        continue
                    envelope = json.loads(raw_data)
                    if not isinstance(envelope, dict):
                        continue
                    if str(envelope.get("source_instance") or "") == REALTIME_INSTANCE_ID:
                        continue
                    if _realtime_envelope_handler is not None:
                        await _realtime_envelope_handler(envelope)
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001
                    logger.exception("Realtime redis listener failed.")
                    await asyncio.sleep(0.5)

        _redis_listener_task = asyncio.create_task(_listener())


async def _emit(channel: str, event_type: str, payload: dict[str, Any], local_delivery: RealtimeDelivery, *, client_id: str | None = None, session_id: str | None = None) -> int:
    envelope = _build_event_envelope(channel, event_type, payload, client_id=client_id, session_id=session_id)
    mode = get_realtime_mode()
    delivered = 0

    if mode in {"memory", "dual", "broker"}:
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
        redis_published = await _publish_to_redis(channel, envelope)
        if not redis_published:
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
