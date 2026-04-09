import base64
import hmac
import os
import time
from typing import Any

import httpx
from fastapi import HTTPException, Request

from database import get_whatsapp_account
from security import sanitize_text
from whatsapp_crypto import encrypt_whatsapp_payload, whatsapp_payload_encryption_enabled

WHATSAPP_GATEWAY_TIMEOUT_SECONDS = 60
WHATSAPP_SOCKET_TOKEN_TTL_SECONDS = 60 * 10


def _urlsafe_b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("utf-8").rstrip("=")


def get_whatsapp_gateway_url() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_URL") or "").strip().rstrip("/")


def get_whatsapp_gateway_key() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()


def get_whatsapp_socket_secret() -> str:
    return (
        os.getenv("WHATSAPP_SOCKET_SECRET")
        or os.getenv("WHATSAPP_INTERNAL_SECRET")
        or os.getenv("AUTH_SECRET")
        or os.getenv("NEXTAUTH_SECRET")
        or os.getenv("JWT_SECRET")
        or ""
    ).strip()


def build_whatsapp_socket_token(client_id: str) -> str:
    secret = get_whatsapp_socket_secret()
    if not secret:
        return ""
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    if not safe_client_id:
        return ""
    expires_at = int(time.time()) + WHATSAPP_SOCKET_TOKEN_TTL_SECONDS
    payload = f"{safe_client_id}:{expires_at}"
    signature = hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), "sha256").digest()
    return _urlsafe_b64encode(f"{safe_client_id}:{expires_at}:{_urlsafe_b64encode(signature)}".encode("utf-8"))


def format_whatsapp_gateway_error(response: httpx.Response, data: Any) -> str:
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


async def call_whatsapp_gateway(
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    gateway_base_url = get_whatsapp_gateway_url()
    if not gateway_base_url:
        raise HTTPException(
            status_code=503,
            detail="WHATSAPP_GATEWAY_URL is missing. Deploy the WhatsApp gateway service and configure its public URL.",
        )
    url = f"{gateway_base_url}{path}"
    headers: dict[str, str] = {}
    gateway_key = get_whatsapp_gateway_key()
    if gateway_key:
        headers["x-gateway-key"] = gateway_key
    if extra_headers:
        headers.update({key: value for key, value in extra_headers.items() if value})
    payload = encrypt_whatsapp_payload(json_body)
    if json_body is not None and whatsapp_payload_encryption_enabled():
        headers["x-whatsapp-payload-encrypted"] = "1"
    try:
        async with httpx.AsyncClient(timeout=WHATSAPP_GATEWAY_TIMEOUT_SECONDS) as client:
            response = await client.request(method, url, params=params, json=payload, headers=headers)
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=503,
            detail="WhatsApp gateway is not reachable. Deploy the WhatsApp gateway service and set WHATSAPP_GATEWAY_URL correctly.",
        ) from exc
    try:
        data = response.json() if response.content else {}
    except ValueError:
        data = {"error": format_whatsapp_gateway_error(response, response.text or "")}
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=format_whatsapp_gateway_error(response, data))
    return data if isinstance(data, dict) else {}


def build_gateway_forward_headers(request: Request | None = None) -> dict[str, str]:
    if request is None:
        return {}
    forwarded: dict[str, str] = {}
    request_id = sanitize_text(request.headers.get("x-request-id"), max_length=120)
    forwarded_for = sanitize_text(request.headers.get("x-forwarded-for"), max_length=255)
    forwarded_host = sanitize_text(request.headers.get("x-forwarded-host"), max_length=255)
    forwarded_proto = sanitize_text(request.headers.get("x-forwarded-proto"), max_length=30)
    if request_id:
        forwarded["x-request-id"] = request_id
    if forwarded_for:
        forwarded["x-forwarded-for"] = forwarded_for
    if forwarded_host:
        forwarded["x-forwarded-host"] = forwarded_host
    if forwarded_proto:
        forwarded["x-forwarded-proto"] = forwarded_proto
    return forwarded


def serialize_whatsapp_account(account: dict[str, Any] | None, gateway_state: dict[str, Any] | None = None) -> dict[str, Any]:
    base = {
        "connection_status": "disconnected",
        "connected": False,
        "connected_phone": None,
        "qr_available": False,
        "qr_code_data_url": None,
        "last_qr_at": None,
        "last_error": None,
    }
    if account:
        base.update(
            {
                "connection_status": sanitize_text(account.get("connection_status"), max_length=40) or "disconnected",
                "connected": (sanitize_text(account.get("connection_status"), max_length=40) or "").lower() == "connected",
                "connected_phone": sanitize_text(account.get("connected_phone"), max_length=40) or None,
                "qr_available": bool(account.get("qr_available")),
                "last_qr_at": sanitize_text(account.get("last_qr_at"), max_length=80) or None,
                "last_error": sanitize_text(account.get("last_error"), max_length=500) or None,
            }
        )
    if gateway_state:
        status = sanitize_text(gateway_state.get("status"), max_length=40) or base["connection_status"]
        connected = bool(gateway_state.get("connected"))
        qr_code_data_url = sanitize_text(gateway_state.get("qrCodeDataUrl"), max_length=2_000_000) or None
        base.update(
            {
                "connection_status": status,
                "connected": connected,
                "connected_phone": sanitize_text(gateway_state.get("phone"), max_length=40) or base["connected_phone"],
                "qr_available": bool(qr_code_data_url or gateway_state.get("qrAvailable")),
                "qr_code_data_url": qr_code_data_url,
                "last_qr_at": sanitize_text(gateway_state.get("lastQrAt"), max_length=80) or base["last_qr_at"],
            }
        )
    return base


def require_internal_whatsapp_key(request: Request) -> None:
    internal_expected = (os.getenv("WHATSAPP_INTERNAL_SECRET") or "").strip()
    gateway_expected = (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()
    provided_internal = (request.headers.get("x-whatsapp-internal-secret") or "").strip()
    provided_gateway = (request.headers.get("x-gateway-key") or "").strip()
    if internal_expected and hmac.compare_digest(provided_internal, internal_expected):
        return
    if gateway_expected and hmac.compare_digest(provided_gateway, gateway_expected):
        return
    raise HTTPException(status_code=401, detail="Unauthorized internal WhatsApp request.")


def require_gateway_whatsapp_key(request: Request) -> None:
    gateway_expected = (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()
    internal_expected = (os.getenv("WHATSAPP_INTERNAL_SECRET") or "").strip()
    provided_gateway = (request.headers.get("x-gateway-key") or "").strip()
    provided_internal = (request.headers.get("x-whatsapp-internal-secret") or "").strip()
    if not gateway_expected and not internal_expected:
        raise HTTPException(status_code=503, detail="WhatsApp gateway secrets are not configured.")
    if gateway_expected and hmac.compare_digest(provided_gateway, gateway_expected):
        return
    if internal_expected and hmac.compare_digest(provided_internal, internal_expected):
        return
    raise HTTPException(status_code=403, detail="Invalid WhatsApp gateway secret.")


def normalize_gateway_http_exception(exc: HTTPException) -> HTTPException:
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


async def get_client_whatsapp_status_payload(current_admin: dict, request: Request | None = None) -> dict:
    admin_id = sanitize_text(current_admin.get("admin_id") or current_admin.get("client_id"), max_length=100) or ""
    legacy_client_id = sanitize_text(current_admin.get("client_id"), max_length=100) or admin_id
    try:
        account = await get_whatsapp_account(legacy_client_id)
        gateway_state: dict[str, Any] | None = await call_whatsapp_gateway(
            "GET",
            "/api/whatsapp/status",
            params={"clientId": legacy_client_id},
            extra_headers=build_gateway_forward_headers(request),
        )
        if gateway_state and not gateway_state.get("connected") and gateway_state.get("qrAvailable") and not gateway_state.get("qrCodeDataUrl"):
            qr_state = await call_whatsapp_gateway(
                "GET",
                "/api/whatsapp/qr",
                params={"clientId": legacy_client_id},
                extra_headers=build_gateway_forward_headers(request),
            )
            if qr_state:
                gateway_state = {**gateway_state, **qr_state}
        item = serialize_whatsapp_account(account, gateway_state)
        item["admin_id"] = admin_id or None
        item["legacy_client_id"] = legacy_client_id or None
        if legacy_client_id:
            item["client_id"] = legacy_client_id
        item["gateway_reachable"] = True
        item["realtime"] = {
            "socket_url": get_whatsapp_gateway_url(),
            "socket_token": build_whatsapp_socket_token(legacy_client_id),
            "admin_id": admin_id or None,
            "legacy_client_id": legacy_client_id or None,
            "client_id": legacy_client_id or None,
        }
        return {"item": item}
    except HTTPException as exc:
        if exc.status_code < 500:
            raise
        account_payload = serialize_whatsapp_account(locals().get("account"))
        account_payload["admin_id"] = admin_id or None
        account_payload["legacy_client_id"] = legacy_client_id or None
        if legacy_client_id:
            account_payload["client_id"] = legacy_client_id
        account_payload["gateway_reachable"] = False
        account_payload["last_error"] = sanitize_text(str(exc.detail), max_length=500) or account_payload.get("last_error")
        account_payload["realtime"] = {
            "socket_url": get_whatsapp_gateway_url(),
            "socket_token": build_whatsapp_socket_token(legacy_client_id),
            "admin_id": admin_id or None,
            "legacy_client_id": legacy_client_id or None,
            "client_id": legacy_client_id or None,
        }
        return {"item": account_payload}
    except Exception as exc:
        account_payload = serialize_whatsapp_account(locals().get("account"))
        account_payload["admin_id"] = admin_id or None
        account_payload["legacy_client_id"] = legacy_client_id or None
        if legacy_client_id:
            account_payload["client_id"] = legacy_client_id
        account_payload["gateway_reachable"] = False
        account_payload["last_error"] = sanitize_text(str(exc), max_length=500) or account_payload.get("last_error")
        account_payload["realtime"] = {
            "socket_url": get_whatsapp_gateway_url(),
            "socket_token": build_whatsapp_socket_token(legacy_client_id),
            "admin_id": admin_id or None,
            "legacy_client_id": legacy_client_id or None,
            "client_id": legacy_client_id or None,
        }
        return {"item": account_payload}


__all__ = [
    "WHATSAPP_GATEWAY_TIMEOUT_SECONDS",
    "WHATSAPP_SOCKET_TOKEN_TTL_SECONDS",
    "build_gateway_forward_headers",
    "build_whatsapp_socket_token",
    "call_whatsapp_gateway",
    "format_whatsapp_gateway_error",
    "get_client_whatsapp_status_payload",
    "get_whatsapp_gateway_key",
    "get_whatsapp_gateway_url",
    "get_whatsapp_socket_secret",
    "normalize_gateway_http_exception",
    "require_gateway_whatsapp_key",
    "require_internal_whatsapp_key",
    "serialize_whatsapp_account",
]
