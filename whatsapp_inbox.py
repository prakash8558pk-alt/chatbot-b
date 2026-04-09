import os
from hashlib import sha1
import asyncio
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

from ai_engine import generate_ai_reply
from auth import get_current_admin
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
from services.whatsapp_service import (
    call_whatsapp_gateway,
    require_gateway_whatsapp_key,
    require_internal_whatsapp_key,
)
from slowapi_config import limiter as slowapi_limiter
from whatsapp_crypto import decrypt_whatsapp_payload

load_backend_env()

router = APIRouter()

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


def _attach_admin_identifiers(item: dict[str, Any], *, admin_id: str) -> dict[str, Any]:
    normalized = dict(item or {})
    legacy_client_id = sanitize_text(normalized.get("client_id") or admin_id, max_length=100) or ""
    resolved_admin_id = sanitize_text(normalized.get("admin_id") or admin_id or legacy_client_id, max_length=100) or legacy_client_id
    if resolved_admin_id:
        normalized["admin_id"] = resolved_admin_id
    if legacy_client_id:
        normalized["legacy_client_id"] = legacy_client_id
        normalized["client_id"] = legacy_client_id
    return normalized


async def _trigger_whatsapp_typing(client_id: str, phone_number: str, duration_ms: int = 30000) -> None:
    try:
        await call_whatsapp_gateway(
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


async def _process_whatsapp_ai_reply(
    *,
    client_id: str,
    normalized_phone: str,
    message_id: str,
    safe_message: str,
    sender_name: str | None,
) -> None:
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
            return

        try:
            gateway_result = await call_whatsapp_gateway(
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
        except HTTPException as exc:
            await release_whatsapp_incoming_processing(client_id, normalized_phone, message_id)
            print(
                "[WHATSAPP AI REPLY SEND FAILED]",
                {
                    "client_id": client_id,
                    "phone_number": normalized_phone,
                    "message_id": message_id,
                    "status_code": exc.status_code,
                    "detail": sanitize_text(str(exc.detail), max_length=300),
                },
                flush=True,
            )
            return

        await append_whatsapp_message(
            client_id,
            normalized_phone,
            direction="outgoing",
            content=reply,
            sender_name=sender_name or normalized_phone,
            metadata={"sender_type": "ai"},
        )
        await mark_whatsapp_incoming_processed(client_id, normalized_phone, message_id)
        print(
            "[WHATSAPP AI REPLY SENT]",
            {
                "client_id": client_id,
                "phone_number": normalized_phone,
                "message_id": message_id,
                "gateway": gateway_result,
            },
            flush=True,
        )
    except Exception as exc:
        await release_whatsapp_incoming_processing(client_id, normalized_phone, message_id)
        print(
            "[WHATSAPP AI BACKGROUND FAILED]",
            {
                "client_id": client_id,
                "phone_number": normalized_phone,
                "message_id": message_id,
                "error": sanitize_text(str(exc), max_length=400),
            },
            flush=True,
        )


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

    asyncio.create_task(
        _process_whatsapp_ai_reply(
            client_id=client_id,
            normalized_phone=normalized_phone,
            message_id=message_id,
            safe_message=safe_message,
            sender_name=sender_name,
        )
    )
    return {
        "status": "processing_started",
        "bot_enabled": bot_enabled,
        "human_takeover_active": human_takeover_active,
        "message_id": message_id,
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
    return {"status": "upserted", "item": _attach_admin_identifiers(item, admin_id=client_id)}


@router.get("/api/admin/whatsapp/chats")
async def get_client_whatsapp_chats(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    current_admin: dict = Depends(get_current_admin),
) -> dict:
    safe_limit, safe_offset = _normalize_pagination(limit, offset)
    total = await count_whatsapp_chats(current_admin["client_id"])
    items = await _hydrate_chat_bot_modes(
        current_admin["client_id"],
        await list_whatsapp_chats(current_admin["client_id"], limit=safe_limit, offset=safe_offset),
    )
    items = [_attach_admin_identifiers(item, admin_id=current_admin["client_id"]) for item in items]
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


@router.get("/api/whatsapp/chats")
async def get_whatsapp_chats(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    current_admin: dict = Depends(get_current_admin),
) -> dict:
    safe_limit, safe_offset = _normalize_pagination(limit, offset)
    total = await count_whatsapp_chats(current_admin["client_id"])
    items = await _hydrate_chat_bot_modes(
        current_admin["client_id"],
        await list_whatsapp_chats(current_admin["client_id"], limit=safe_limit, offset=safe_offset),
    )
    items = [_attach_admin_identifiers(item, admin_id=current_admin["client_id"]) for item in items]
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


@router.get("/api/admin/whatsapp/chats/{phone_number}/messages")
async def get_client_whatsapp_chat_messages(
    request: Request,
    phone_number: str,
    current_admin: dict = Depends(get_current_admin),
) -> dict:
    normalized_phone = _normalize_phone(phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")
    items = await list_whatsapp_messages(current_admin["client_id"], normalized_phone)
    await mark_whatsapp_chat_read(current_admin["client_id"], normalized_phone)
    return {"items": [_serialize_message(item) for item in items]}


@router.post("/api/admin/whatsapp/send-manual-message")
async def send_client_whatsapp_manual_message(
    request: Request,
    payload: WhatsAppManualSendPayload,
    current_admin: dict = Depends(get_current_admin),
) -> dict:
    normalized_phone = _normalize_phone(payload.phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")

    safe_message = _sanitize_whatsapp_message(payload.message, field_name="WhatsApp manual message")
    gateway_result = await call_whatsapp_gateway(
        "POST",
        "/api/whatsapp/manual-send",
        json_body={
            "clientId": current_admin["client_id"],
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
    bot_enabled = await _get_effective_whatsapp_bot_mode(current_admin["client_id"], normalized_phone)

    try:
        message_item = await append_whatsapp_message(
            current_admin["client_id"],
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
        if bot_enabled:
            await clear_whatsapp_human_takeover(current_admin["client_id"], normalized_phone)
            takeover_until = created_at
        else:
            takeover_until = await set_whatsapp_human_takeover(
                current_admin["client_id"],
                normalized_phone,
                ttl_seconds=HUMAN_TAKEOVER_SECONDS,
            )
    except Exception as exc:
        persisted = False
        persistence_warning = sanitize_text(str(exc), max_length=500) or "Failed to persist WhatsApp send state."
        print(
            "[WHATSAPP MANUAL SEND PERSISTENCE FAILED]",
            {
                "client_id": current_admin["client_id"],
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


@router.post("/api/admin/whatsapp/bot-mode")
async def update_client_whatsapp_bot_mode(
    request: Request,
    payload: WhatsAppBotModePayload,
    current_admin: dict = Depends(get_current_admin),
) -> dict:
    normalized_phone = _normalize_phone(payload.phone_number)
    if not normalized_phone:
        raise HTTPException(status_code=400, detail="Phone number is required.")
    await upsert_whatsapp_chat_setting(current_admin["client_id"], normalized_phone, payload.enabled)
    await set_whatsapp_bot_mode(current_admin["client_id"], normalized_phone, payload.enabled)
    if payload.enabled:
        await clear_whatsapp_human_takeover(current_admin["client_id"], normalized_phone)
    return {"phone_number": normalized_phone, "bot_enabled": payload.enabled, "is_ai_active": payload.enabled}


@router.post("/api/internal/whatsapp/incoming")
async def receive_internal_whatsapp_incoming(request: Request) -> dict:
    require_internal_whatsapp_key(request)
    payload = WhatsAppIncomingPayload(**decrypt_whatsapp_payload(await request.json()))
    return await _handle_incoming_whatsapp_message(payload)


@router.post("/api/internal/whatsapp/chat-preview")
async def receive_internal_whatsapp_chat_preview(request: Request) -> dict:
    require_internal_whatsapp_key(request)
    payload = WhatsAppChatPreviewPayload(**decrypt_whatsapp_payload(await request.json()))
    return await _handle_whatsapp_chat_preview(payload)


@router.post("/api/whatsapp/webhook")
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
    require_gateway_whatsapp_key(request)
    return await _handle_incoming_whatsapp_message(payload)
