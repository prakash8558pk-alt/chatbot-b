from fastapi import APIRouter, Depends, HTTPException, Request

from database import get_whatsapp_account, upsert_whatsapp_account
from schemas import WhatsAppLeadAlertPayload
from services.whatsapp_service import (
    build_gateway_forward_headers,
    call_whatsapp_gateway,
    get_client_whatsapp_status_payload,
    serialize_whatsapp_account,
)


def build_settings_whatsapp_router(
    *,
    get_current_client,
    rate_limit_request,
    slowapi_limiter,
    get_business_profile,
    validate_admin_text,
    invalidate_client_read_caches,
):
    router = APIRouter()

    @router.get("/api/client/whatsapp/status", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("30/minute")
    async def get_client_whatsapp_status(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        return await get_client_whatsapp_status_payload(current_client, request)

    @router.get("/api/backend/client/whatsapp/status", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("30/minute")
    async def get_backend_client_whatsapp_status(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        return await get_client_whatsapp_status_payload(current_client, request)

    @router.post("/api/client/whatsapp/init", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("8/minute")
    async def init_client_whatsapp(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        profile = await get_business_profile(current_client["client_id"]) or {}
        result = await call_whatsapp_gateway(
            "POST",
            "/api/whatsapp/init",
            json_body={
                "clientId": current_client["client_id"],
                "ownNumber": validate_admin_text(profile.get("whatsapp_number"), field_name="WhatsApp", max_length=40)
                or validate_admin_text(current_client.get("phone_number"), field_name="Phone", max_length=40),
            },
        )
        await upsert_whatsapp_account(current_client["client_id"], connection_status="initializing", qr_available=False)
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
        return {"item": result}

    @router.delete("/api/client/whatsapp/session", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("8/minute")
    async def disconnect_client_whatsapp_session(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        result = await call_whatsapp_gateway(
            "DELETE",
            "/api/whatsapp/session",
            json_body={"clientId": current_client["client_id"]},
            extra_headers=build_gateway_forward_headers(request),
        )
        await upsert_whatsapp_account(
            current_client["client_id"],
            connection_status="disconnected",
            connected_phone=None,
            qr_available=False,
            last_error="WhatsApp disconnected by admin. Reconnect to generate a fresh QR.",
        )
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
        return {"item": result}

    @router.get("/api/client/whatsapp/qr", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("20/minute")
    async def get_client_whatsapp_qr(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        account = await get_whatsapp_account(current_client["client_id"])
        try:
            gateway_state = await call_whatsapp_gateway("GET", "/api/whatsapp/qr", params={"clientId": current_client["client_id"]})
        except HTTPException as exc:
            if exc.status_code >= 500:
                item = serialize_whatsapp_account(account)
                item["gateway_reachable"] = False
                item["last_error"] = validate_admin_text(str(exc.detail), field_name="Gateway error", max_length=300) or item.get("last_error")
                return {"item": item}
            raise
        item = serialize_whatsapp_account(account, gateway_state)
        item["gateway_reachable"] = True
        return {"item": item}

    @router.post("/api/client/whatsapp/lead-alert", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("15/minute")
    async def send_client_whatsapp_lead_alert(request: Request, payload: WhatsAppLeadAlertPayload, current_client: dict = Depends(get_current_client)) -> dict:
        safe_message = validate_admin_text(payload.message, field_name="Lead alert message", max_length=2000)
        if not safe_message:
            raise HTTPException(status_code=400, detail="Lead alert message is required.")
        result = await call_whatsapp_gateway(
            "POST",
            "/api/whatsapp/lead-alert",
            json_body={
                "clientId": current_client["client_id"],
                "message": safe_message,
                "phoneNumber": validate_admin_text(payload.phone_number, field_name="Phone number", max_length=40),
            },
        )
        return {"item": result}

    return router
