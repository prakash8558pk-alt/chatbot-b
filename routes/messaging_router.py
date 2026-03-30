from fastapi import APIRouter

from database import get_client_by_id, upsert_whatsapp_account
from routes.whatsapp_internal_router import build_whatsapp_internal_router
from schemas import WhatsAppInboundPayload, WhatsAppStatusSyncPayload
from security import sanitize_text
from services.whatsapp_service import require_internal_whatsapp_key
from whatsapp import router as whatsapp_router
from whatsapp_crypto import decrypt_whatsapp_payload
from whatsapp_inbox import router as whatsapp_inbox_router


def build_messaging_router(
    *,
    invalidate_client_read_caches,
    validate_admin_text,
    generate_ai_reply,
) -> APIRouter:
    router = APIRouter()
    router.include_router(whatsapp_router)
    router.include_router(whatsapp_inbox_router)
    router.include_router(
        build_whatsapp_internal_router(
            require_internal_whatsapp_key=require_internal_whatsapp_key,
            decrypt_whatsapp_payload=decrypt_whatsapp_payload,
            WhatsAppStatusSyncPayload=WhatsAppStatusSyncPayload,
            upsert_whatsapp_account=upsert_whatsapp_account,
            sanitize_text=sanitize_text,
            get_client_by_id=get_client_by_id,
            invalidate_client_read_caches=invalidate_client_read_caches,
            WhatsAppInboundPayload=WhatsAppInboundPayload,
            validate_admin_text=validate_admin_text,
            generate_ai_reply=generate_ai_reply,
        )
    )
    return router

