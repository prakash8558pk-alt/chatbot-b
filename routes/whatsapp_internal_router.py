from fastapi import APIRouter, HTTPException, Request


def build_whatsapp_internal_router(
    *,
    require_internal_whatsapp_key,
    decrypt_whatsapp_payload,
    WhatsAppStatusSyncPayload,
    upsert_whatsapp_account,
    sanitize_text,
    get_client_by_id,
    invalidate_client_read_caches,
    WhatsAppInboundPayload,
    validate_admin_text,
    generate_ai_reply,
):
    router = APIRouter()

    @router.post("/api/internal/whatsapp/status-sync")
    async def sync_whatsapp_status(request: Request) -> dict:
        require_internal_whatsapp_key(request)
        raw_payload = await request.json()
        payload = WhatsAppStatusSyncPayload(**decrypt_whatsapp_payload(raw_payload))
        item = await upsert_whatsapp_account(
            sanitize_text(payload.client_id, max_length=100) or "",
            connection_status=sanitize_text(payload.status, max_length=40) or "disconnected",
            connected_phone=sanitize_text(payload.phone, max_length=40),
            qr_available=bool(payload.qr_available),
            last_qr_at=sanitize_text(payload.last_qr_at, max_length=80),
            last_error=sanitize_text(payload.last_error, max_length=500),
        )
        if payload.client_id:
            client = await get_client_by_id(payload.client_id)
            await invalidate_client_read_caches(payload.client_id, phone_number=client.get("phone_number") if client else None)
        return {"item": item}

    @router.post("/api/internal/whatsapp/ai-reply")
    async def generate_whatsapp_ai_reply(payload: WhatsAppInboundPayload, request: Request) -> dict:
        require_internal_whatsapp_key(request)
        client_id = sanitize_text(payload.client_id, max_length=100) or ""
        user_message = validate_admin_text(payload.message, field_name="WhatsApp message", max_length=4000) or ""
        session_id = sanitize_text(payload.session_id, max_length=120) or ""
        if not client_id or not user_message or not session_id:
            raise HTTPException(status_code=400, detail="client_id, session_id, and message are required.")
        result = await generate_ai_reply(
            client_id=client_id,
            session_id=session_id,
            user_message=user_message,
            page_url=sanitize_text(payload.page_url, max_length=255) or "whatsapp",
        )
        return {
            "reply": result.get("reply") or "",
            "handover_requested": bool(result.get("handover_requested")),
            "handover_reason": result.get("handover_reason"),
        }

    return router
