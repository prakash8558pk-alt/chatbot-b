import os
from hashlib import sha1
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

from ai_engine import generate_ai_reply
from auth import get_current_client
from chat_memory import (
    append_whatsapp_message,
    claim_whatsapp_incoming_processing,
    clear_whatsapp_human_takeover,
    count_whatsapp_chats,
    get_whatsapp_bot_mode,
    is_whatsapp_human_takeover_active,
    list_whatsapp_chats,
    list_whatsapp_messages,
    mark_whatsapp_incoming_processed,
    mark_whatsapp_chat_read,
    release_whatsapp_incoming_processing,
    set_whatsapp_bot_mode,
    set_whatsapp_human_takeover,
    upsert_whatsapp_chat,
)
from database import get_whatsapp_chat_setting, list_whatsapp_chat_settings, upsert_whatsapp_chat_setting
from env_loader import load_backend_env
from security import ensure_safe_text_input, rate_limit_request, sanitize_text
from slowapi_config import limiter as slowapi_limiter
from whatsapp_crypto import decrypt_whatsapp_payload, encrypt_whatsapp_payload, whatsapp_payload_encryption_enabled

load_backend_env()

router = APIRouter()

WHATSAPP_GATEWAY_TIMEOUT_SECONDS = 60
HUMAN_TAKEOVER_SECONDS = 20 * 60


class WhatsAppManualSendPayload(BaseModel):
    phone_number: str
    message: str
    client_message_id: str | None = None


class WhatsAppBotModePayload(BaseModel):
    phone_number: str
    enabled: bool


class WhatsAppIncomingPayload(BaseModel):
    client_id: str
    phone_number: str
    message: str
    push_name: str | None = None
    remote_jid: str | None = None
    message_id: str | None = None
    direction: str | None = "incoming"
    sender_type: str | None = None
    created_at: str | None = None
    is_history: bool = False


class WhatsAppChatPreviewPayload(BaseModel):
    client_id: str
    phone_number: str
    push_name: str | None = None
    created_at: str | None = None
    direction: str | None = "incoming"
    unread_increment: bool = False


def _normalize_phone(value: str | None) -> str:
    digits = "".join(character for character in str(value or "") if character.isdigit())
    return digits


def _sanitize_whatsapp_message(value: str | None, *, field_name: str) -> str:
    raw = str(value or "")
    lowered = raw.lower()
    if any(token in lowered for token in ("javascript:", "vbscript:", "data:text/html", "<script", "onerror=", "onload=")):
        raise HTTPException(status_code=400, detail="Unsafe WhatsApp message content detected.")
    return ensure_safe_text_input(raw, field_name=field_name, max_length=4000)


def _require_internal_whatsapp_key(request: Request) -> None:
    expected = (os.getenv("WHATSAPP_INTERNAL_SECRET") or "").strip()
    if not expected:
        raise HTTPException(status_code=503, detail="WhatsApp internal secret is not configured.")
    provided = (request.headers.get("x-whatsapp-internal-secret") or "").strip()
    if provided != expected:
        raise HTTPException(status_code=403, detail="Invalid internal WhatsApp secret.")


def _require_gateway_whatsapp_key(request: Request) -> None:
    gateway_expected = (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()
    internal_expected = (os.getenv("WHATSAPP_INTERNAL_SECRET") or "").strip()
    provided_gateway = (request.headers.get("x-gateway-key") or "").strip()
    provided_internal = (request.headers.get("x-whatsapp-internal-secret") or "").strip()

    if not gateway_expected and not internal_expected:
        raise HTTPException(status_code=503, detail="WhatsApp gateway secrets are not configured.")

    if gateway_expected and provided_gateway == gateway_expected:
        return
    if internal_expected and provided_internal == internal_expected:
        return

    raise HTTPException(status_code=403, detail="Invalid WhatsApp gateway secret.")


def _get_whatsapp_gateway_url() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_URL") or "http://127.0.0.1:3011").strip().rstrip("/")


def _get_whatsapp_gateway_key() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()


def _format_whatsapp_gateway_error(response: httpx.Response, data: Any) -> str:
    raw_detail = ""
    if isinstance(data, dict):
        raw_detail = str(data.get("error") or data.get("detail") or "").strip()
    elif data is not None:
        raw_detail = str(data).strip()

    if not raw_detail:
        raw_detail = (response.text or "").strip()

    raw_preview = raw_detail[:400].lower()
    if response.status_code in {502, 503, 504} or raw_preview.startswith("<!doctype html") or "<html" in raw_preview:
        return "WhatsApp gateway is temporarily unavailable on Render. Please wait a minute and refresh."

    return sanitize_text(raw_detail, max_length=300) or "WhatsApp gateway request failed."


def _normalize_gateway_http_exception(exc: HTTPException) -> HTTPException:
    detail = str(exc.detail or "").strip()
    lowered = detail.lower()

    if exc.status_code >= 500 and "not connected yet" in lowered:
        return HTTPException(
            status_code=409,
            detail="WhatsApp is disconnected right now. Reconnect WhatsApp from the status panel, then send the message again.",
        )

    if exc.status_code >= 500 and "valid whatsapp phone number is required" in lowered:
        return HTTPException(status_code=400, detail="A valid WhatsApp phone number is required.")

    return exc


async def _call_whatsapp_gateway(
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    url = f"{_get_whatsapp_gateway_url()}{path}"
    headers: dict[str, str] = {}
    gateway_key = _get_whatsapp_gateway_key()
    if not gateway_key:
        raise HTTPException(
            status_code=503,
            detail="WHATSAPP_GATEWAY_KEY is missing on the backend. Secure gateway calls are blocked until it is configured.",
        )
    headers["x-gateway-key"] = gateway_key

    try:
        async with httpx.AsyncClient(timeout=WHATSAPP_GATEWAY_TIMEOUT_SECONDS) as client:
            payload = encrypt_whatsapp_payload(json_body)
            if json_body is not None and whatsapp_payload_encryption_enabled():
                headers["x-whatsapp-payload-encrypted"] = "1"
            response = await client.request(method, url, params=params, json=payload, headers=headers)
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=503,
            detail="WhatsApp gateway is not reachable. Deploy the WhatsApp gateway service and set WHATSAPP_GATEWAY_URL correctly.",
        ) from exc

    try:
        data = response.json() if response.content else {}
    except ValueError:
        data = {"error": _format_whatsapp_gateway_error(response, response.text or "")}
    if response.status_code >= 400:
        raise _normalize_gateway_http_exception(
            HTTPException(status_code=response.status_code, detail=_format_whatsapp_gateway_error(response, data))
        )
    return data if isinstance(data, dict) else {}


def _serialize_message(item: dict[str, Any]) -> dict[str, Any]:
    direction = sanitize_text(item.get("direction"), max_length=20) or "incoming"
    metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
    delivery_status = sanitize_text(metadata.get("delivery_status"), max_length=20) or ("delivered" if direction == "outgoing" else "")
    return {
        "id": f"{direction}:{sanitize_text(item.get('created_at'), max_length=80) or datetime.now(timezone.utc).isoformat()}",
        "direction": direction,
        "content": sanitize_text(item.get("content"), max_length=4000) or "",
        "created_at": sanitize_text(item.get("created_at"), max_length=80),
        "sender_type": sanitize_text(metadata.get("sender_type"), max_length=40) or ("human" if direction == "outgoing" else "visitor"),
        "delivery_status": delivery_status or None,
        "client_message_id": sanitize_text(metadata.get("client_message_id"), max_length=120) or None,
    }


async def _trigger_whatsapp_typing(client_id: str, phone_number: str, duration_ms: int = 30000) -> None:
    try:
        await _call_whatsapp_gateway(
            "POST",
            "/api/whatsapp/typing",
            json_body={
                "clientId": client_id,
                "phoneNumber": phone_number,
                "durationMs": max(duration_ms, 3000),
            },
        )
    except HTTPException as exc:
        print(
            "[WHATSAPP TYPING FAILED]",
            {
                "client_id": client_id,
                "phone_number": phone_number,
                "status_code": exc.status_code,
                "detail": sanitize_text(str(exc.detail), max_length=200),
            },
            flush=True,
        )


async def _get_effective_whatsapp_bot_mode(client_id: str, phone_number: str) -> bool:
    persisted = await get_whatsapp_chat_setting(client_id, phone_number)
    if persisted is not None:
        is_ai_active = bool(int((persisted or {}).get("is_ai_active") or 0))
        await set_whatsapp_bot_mode(client_id, phone_number, is_ai_active)
        return is_ai_active
    return await get_whatsapp_bot_mode(client_id, phone_number)


async def _hydrate_chat_bot_modes(client_id: str, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not items:
        return items

    settings = await list_whatsapp_chat_settings(client_id)
    settings_map = {
        _normalize_phone(item.get("phone_number")): bool(int(item.get("is_ai_active") or 0))
        for item in settings
        if _normalize_phone(item.get("phone_number"))
    }

    hydrated_items: list[dict[str, Any]] = []
    for item in items:
        phone_number = _normalize_phone(item.get("phone_number"))
        if phone_number and phone_number in settings_map:
            bot_enabled = settings_map[phone_number]
            hydrated_items.append({**item, "bot_enabled": bot_enabled})
            await set_whatsapp_bot_mode(client_id, phone_number, bot_enabled)
        else:
            hydrated_items.append(item)
    return hydrated_items


def _normalize_pagination(limit: int, offset: int) -> tuple[int, int]:
    safe_limit = max(1, min(int(limit or 20), 100))
    safe_offset = max(0, int(offset or 0))
    return safe_limit, safe_offset


def _resolve_incoming_message_key(
    message_id: str | None,
    *,
    phone_number: str,
    remote_jid: str | None,
    created_at: str | None,
    message: str,
) -> str:
    explicit_message_id = sanitize_text(message_id, max_length=120) or ""
    if explicit_message_id:
        return explicit_message_id
    fingerprint = "|".join(
        [
            sanitize_text(remote_jid, max_length=120) or "",
            sanitize_text(phone_number, max_length=40) or "",
            sanitize_text(created_at, max_length=80) or "",
            sanitize_text(message, max_length=500) or "",
        ]
    )
    return f"wa-fallback-{sha1(fingerprint.encode('utf-8')).hexdigest()}"


async def _handle_incoming_whatsapp_message(payload: WhatsAppIncomingPayload) -> dict:
    client_id = sanitize_text(payload.client_id, max_length=100) or ""
    normalized_phone = _normalize_phone(payload.phone_number)
    safe_message = _sanitize_whatsapp_message(payload.message, field_name="WhatsApp incoming message")
    sender_name = sanitize_text(payload.push_name, max_length=120)
    remote_jid = sanitize_text(payload.remote_jid, max_length=120)
    raw_message_id = sanitize_text(payload.message_id, max_length=120)
    direction = (sanitize_text(payload.direction, max_length=20) or "incoming").lower()
    created_at = sanitize_text(payload.created_at, max_length=80)
    sender_type = sanitize_text(payload.sender_type, max_length=40) or ("human" if direction == "outgoing" else "visitor")
    is_history = bool(payload.is_history)

    if not client_id or not normalized_phone or not safe_message:
        raise HTTPException(status_code=400, detail="client_id, phone_number, and message are required.")

    message_id = _resolve_incoming_message_key(
        raw_message_id,
        phone_number=normalized_phone,
        remote_jid=remote_jid,
        created_at=created_at,
        message=safe_message,
    )

    await append_whatsapp_message(
        client_id,
        normalized_phone,
        direction=direction if direction in {"incoming", "outgoing"} else "incoming",
        content=safe_message,
        created_at=created_at,
        sender_name=sender_name or normalized_phone,
        unread_increment=direction == "incoming" and not is_history,
        metadata={
            "sender_type": sender_type,
            "remote_jid": remote_jid,
            "message_id": message_id,
            "gateway_message_id": raw_message_id or message_id,
            "is_history": is_history,
        },
    )

    if direction != "incoming" or is_history:
        return {
            "status": "stored_only",
            "bot_enabled": await get_whatsapp_bot_mode(client_id, normalized_phone),
            "human_takeover_active": await is_whatsapp_human_takeover_active(client_id, normalized_phone),
            "direction": direction,
            "is_history": is_history,
        }

    bot_enabled = await _get_effective_whatsapp_bot_mode(client_id, normalized_phone)
    human_takeover_active = await is_whatsapp_human_takeover_active(client_id, normalized_phone)
    if not bot_enabled or human_takeover_active:
        return {
            "status": "stored_only",
            "bot_enabled": bot_enabled,
            "human_takeover_active": human_takeover_active,
        }

    processing_status = await claim_whatsapp_incoming_processing(client_id, normalized_phone, message_id)
    if processing_status == "processed":
        return {
            "status": "duplicate_ignored",
            "bot_enabled": bot_enabled,
            "human_takeover_active": human_takeover_active,
            "message_id": message_id,
        }
    if processing_status == "processing":
        return {
            "status": "already_processing",
            "bot_enabled": bot_enabled,
            "human_takeover_active": human_takeover_active,
            "message_id": message_id,
        }

    await _trigger_whatsapp_typing(client_id, normalized_phone)

    try:
        result = await generate_ai_reply(
            client_id=client_id,
            session_id=f"whatsapp:{normalized_phone}",
            user_message=safe_message,
            page_url="whatsapp",
        )
        reply = _sanitize_whatsapp_message(result.get("reply"), field_name="WhatsApp AI reply") if result.get("reply") else ""
        if not reply:
            await release_whatsapp_incoming_processing(client_id, normalized_phone, message_id)
            return {"status": "stored_only", "reason": "empty_ai_reply", "message_id": message_id}

        gateway_result = await _call_whatsapp_gateway(
            "POST",
            "/api/whatsapp/manual-send",
            json_body={
                "clientId": client_id,
                "phoneNumber": normalized_phone,
                "message": reply,
                "kind": "ai_reply",
                "messageId": f"ai:{client_id}:{normalized_phone}:{message_id}",
            },
        )
        await append_whatsapp_message(
            client_id,
            normalized_phone,
            direction="outgoing",
            content=reply,
            sender_name=sender_name or normalized_phone,
            metadata={"sender_type": "ai"},
        )
        await mark_whatsapp_incoming_processed(client_id, normalized_phone, message_id)
    except Exception:
        await release_whatsapp_incoming_processing(client_id, normalized_phone, message_id)
        raise

    return {
        "status": "replied",
        "bot_enabled": bot_enabled,
        "human_takeover_active": human_takeover_active,
        "message_id": message_id,
        "gateway": gateway_result,
    }


async def _handle_whatsapp_chat_preview(payload: WhatsAppChatPreviewPayload) -> dict:
    client_id = sanitize_text(payload.client_id, max_length=100) or ""
    normalized_phone = _normalize_phone(payload.phone_number)
    sender_name = sanitize_text(payload.push_name, max_length=120)
    created_at = sanitize_text(payload.created_at, max_length=80)
    direction = (sanitize_text(payload.direction, max_length=20) or "incoming").lower()

    if not client_id or not normalized_phone:
        raise HTTPException(status_code=400, detail="client_id and phone_number are required.")

    item = await upsert_whatsapp_chat(
        client_id,
        normalized_phone,
        sender_name=sender_name or normalized_phone,
        last_seen=created_at or datetime.now(timezone.utc).isoformat(),
        last_direction=direction if direction in {"incoming", "outgoing"} else "incoming",
        unread_increment=bool(payload.unread_increment),
    )
    return {"status": "upserted", "item": item}


@router.get("/api/client/whatsapp/chats", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("120/minute")
async def get_client_whatsapp_chats(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    current_client: dict = Depends(get_current_client),
) -> dict:
    safe_limit, safe_offset = _normalize_pagination(limit, offset)
    total = await count_whatsapp_chats(current_client["client_id"])
    items = await _hydrate_chat_bot_modes(
        current_client["client_id"],
        await list_whatsapp_chats(current_client["client_id"], limit=safe_limit, offset=safe_offset),
    )
    return {
        "items": items,
        "pagination": {
            "limit": safe_limit,
            "offset": safe_offset,
            "returned": len(items),
            "total": total,
            "has_more": safe_offset + len(items) < total,
        },
    }


@router.get("/api/whatsapp/chats", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("120/minute")
async def get_whatsapp_chats(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    current_client: dict = Depends(get_current_client),
) -> dict:
    safe_limit, safe_offset = _normalize_pagination(limit, offset)
    total = await count_whatsapp_chats(current_client["client_id"])
    items = await _hydrate_chat_bot_modes(
        current_client["client_id"],
        await list_whatsapp_chats(current_client["client_id"], limit=safe_limit, offset=safe_offset),
    )
    return {
        "items": items,
        "pagination": {
            "limit": safe_limit,
            "offset": safe_offset,
            "returned": len(items),
            "total": total,
            "has_more": safe_offset + len(items) < total,
        },
    }


@router.get("/api/client/whatsapp/chats/{phone_number}/messages", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("180/minute")
async def get_client_whatsapp_chat_messages(
    request: Request,
    phone_number: str,
    current_client: dict = Depends(get_current_client),
) -> dict:
    normalized_phone = _normalize_phone(phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")
    items = await list_whatsapp_messages(current_client["client_id"], normalized_phone)
    await mark_whatsapp_chat_read(current_client["client_id"], normalized_phone)
    return {"items": [_serialize_message(item) for item in items]}


@router.post("/api/client/whatsapp/send-manual-message", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("24/minute")
async def send_client_whatsapp_manual_message(
    request: Request,
    payload: WhatsAppManualSendPayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    normalized_phone = _normalize_phone(payload.phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")

    safe_message = _sanitize_whatsapp_message(payload.message, field_name="WhatsApp manual message")
    gateway_result = await _call_whatsapp_gateway(
        "POST",
        "/api/whatsapp/manual-send",
        json_body={
            "clientId": current_client["client_id"],
            "phoneNumber": normalized_phone,
            "message": safe_message,
            "kind": "manual_reply",
            "messageId": sanitize_text(payload.client_message_id, max_length=120),
        },
    )

    persisted = True
    persistence_warning: str | None = None
    created_at = datetime.now(timezone.utc).isoformat()
    message_item: dict[str, Any] = {
        "direction": "outgoing",
        "content": safe_message,
        "created_at": created_at,
        "metadata": {"sender_type": "human"},
    }
    takeover_until = created_at

    try:
        message_item = await append_whatsapp_message(
            current_client["client_id"],
            normalized_phone,
            direction="outgoing",
            content=safe_message,
            created_at=created_at,
            metadata={
                "sender_type": "human",
                "client_message_id": sanitize_text(payload.client_message_id, max_length=120),
                "delivery_status": "pending",
            },
        )
        takeover_until = await set_whatsapp_human_takeover(
            current_client["client_id"],
            normalized_phone,
            ttl_seconds=HUMAN_TAKEOVER_SECONDS,
        )
    except Exception as exc:
        persisted = False
        persistence_warning = sanitize_text(str(exc), max_length=500) or "Failed to persist WhatsApp send state."
        print(
            "[WHATSAPP MANUAL SEND PERSISTENCE FAILED]",
            {
                "client_id": current_client["client_id"],
                "phone_number": normalized_phone,
                "error": persistence_warning,
            },
            flush=True,
        )

    return {
        "queued": True,
        "persisted": persisted,
        "warning": persistence_warning,
        "takeover_until": takeover_until,
        "gateway": gateway_result,
        "message": _serialize_message(message_item),
    }


@router.post("/api/client/whatsapp/bot-mode", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("30/minute")
async def update_client_whatsapp_bot_mode(
    request: Request,
    payload: WhatsAppBotModePayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    normalized_phone = _normalize_phone(payload.phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")
    await upsert_whatsapp_chat_setting(current_client["client_id"], normalized_phone, payload.enabled)
    await set_whatsapp_bot_mode(current_client["client_id"], normalized_phone, payload.enabled)
    if payload.enabled:
        await clear_whatsapp_human_takeover(current_client["client_id"], normalized_phone)
    return {"phone_number": normalized_phone, "bot_enabled": payload.enabled, "is_ai_active": payload.enabled}


@router.post("/api/internal/whatsapp/incoming", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("240/minute")
async def receive_internal_whatsapp_incoming(request: Request) -> dict:
    _require_internal_whatsapp_key(request)
    payload = WhatsAppIncomingPayload(**decrypt_whatsapp_payload(await request.json()))
    return await _handle_incoming_whatsapp_message(payload)


@router.post("/api/internal/whatsapp/chat-preview", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("360/minute")
async def receive_internal_whatsapp_chat_preview(request: Request) -> dict:
    _require_internal_whatsapp_key(request)
    payload = WhatsAppChatPreviewPayload(**decrypt_whatsapp_payload(await request.json()))
    return await _handle_whatsapp_chat_preview(payload)


@router.post("/api/whatsapp/webhook", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("240/minute")
async def receive_whatsapp_webhook(request: Request) -> dict:
    payload = WhatsAppIncomingPayload(**decrypt_whatsapp_payload(await request.json()))
    print(
        "[FASTAPI WEBHOOK RECEIVED]",
        {
            "client_id": payload.client_id,
            "phone_number": payload.phone_number,
            "push_name": payload.push_name,
            "remote_jid": payload.remote_jid,
            "message_id": payload.message_id,
            "direction": payload.direction,
            "sender_type": payload.sender_type,
            "created_at": payload.created_at,
            "is_history": payload.is_history,
            "message": payload.message,
        },
        flush=True,
    )
    _require_gateway_whatsapp_key(request)
    return await _handle_incoming_whatsapp_message(payload)
