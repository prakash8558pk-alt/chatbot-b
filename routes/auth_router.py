import asyncio
import os
import time
import uuid
import logging
from typing import Any, Callable

import cloudinary.utils
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel

from ai_engine import AiDailyTokenLimitReachedError, AiSystemMaintenanceError, AiUsageLimitReachedError, generate_tts_audio_bytes
from auth import (
    CheckAccountPayload,
    CheckPhonePayload,
    LoginPayload,
    LogoutPayload,
    RefreshTokenPayload,
    SetupAdminPayload,
    SetupStatusResponse,
    TokenResponse,
    check_account_exists,
    check_phone_exists,
    get_auth_setup_status,
    get_current_admin,
    login_admin,
    logout_admin,
    refresh_admin_session,
    setup_first_admin,
)
from database import get_admin_by_id
from security import rate_limit_request, sanitize_text

logger = logging.getLogger(__name__)


class BrandingSignaturePayload(BaseModel):
    asset_kind: str = "logo"


def build_auth_router(
    *,
    service_name: str,
    startup_ready,
    get_startup_error: Callable[[], str | None],
    append_query_params: Callable[..., str],
    invalidate_client_read_caches: Callable[..., Any],
    cache_key_client_me: Callable[[str], str],
    cache_key_client_dashboard: Callable[[str], str],
    get_or_set_json_cache_distributed: Callable[..., Any],
    dashboard_cache_ttl_seconds: int,
    dashboard_cache_lock_timeout_ms: int,
    serialize_admin_profile: Callable[..., Any],
    load_dashboard_overview: Callable[..., Any],
    ensure_admin_access: Callable[..., Any],
    require_admin_panel_access: Callable[[dict[str, Any]], None],
    check_plan_entitlement: Callable[..., Any],
    track_dashboard_security_event: Callable[..., Any],
) -> APIRouter:
    router = APIRouter()

    @router.get("/")
    async def root_status() -> dict[str, str]:
        return {
            "status": "ok",
            "service": service_name,
        }

    @router.get("/health")
    async def health_check() -> dict[str, str]:
        startup_error = get_startup_error()
        return {
            "status": "ok",
            "startup_ready": "true" if startup_ready.is_set() else "false",
            "startup_error": sanitize_text(startup_error, max_length=300) or "",
        }

    @router.get("/generate-audio", dependencies=[Depends(rate_limit_request)])
    async def generate_audio(
        text: str = Query(..., min_length=1, max_length=500),
        current_admin: dict = Depends(get_current_admin),
    ) -> Response:
        speech_text = sanitize_text(text, max_length=500).strip()
        if not speech_text:
            raise HTTPException(status_code=400, detail="Text is required.")
        try:
            await ensure_admin_access(current_admin)
            audio_bytes = await generate_tts_audio_bytes(current_admin["client_id"], speech_text)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except (AiUsageLimitReachedError, AiDailyTokenLimitReachedError, AiSystemMaintenanceError) as exc:
            raise HTTPException(status_code=402, detail=str(exc)) from exc
        except Exception:
            raise HTTPException(status_code=503, detail="Audio generation is unavailable right now.") from None

        return Response(
            content=audio_bytes,
            media_type="audio/mpeg",
            headers={
                "Cache-Control": "no-store, max-age=0",
                "Content-Disposition": 'inline; filename="reply.mp3"',
            },
        )

    @router.post("/api/auth/check-phone", dependencies=[Depends(rate_limit_request)])
    async def check_phone(payload: CheckPhonePayload) -> dict[str, bool]:
        return await check_phone_exists(payload)

    @router.post("/api/auth/check-account", dependencies=[Depends(rate_limit_request)])
    async def check_account(payload: CheckAccountPayload) -> dict[str, Any]:
        return await check_account_exists(payload)

    @router.get("/api/auth/setup-status", response_model=SetupStatusResponse, dependencies=[Depends(rate_limit_request)])
    async def get_setup_status() -> dict[str, Any]:
        return await get_auth_setup_status()

    @router.post("/api/auth/setup", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def complete_setup(payload: SetupAdminPayload, request: Request) -> dict[str, str]:
        forwarded_for = sanitize_text(request.headers.get("x-forwarded-for"), max_length=255) or ""
        forwarded_ip = forwarded_for.split(",", 1)[0].strip() if forwarded_for else ""
        try:
            return await setup_first_admin(
                payload,
                ip_address=forwarded_ip or sanitize_text(request.client.host if request.client else "", max_length=128) or None,
            )
        except HTTPException:
            raise
        except Exception:
            logger.exception("Unexpected admin setup failure")
            raise HTTPException(status_code=503, detail="Unable to complete setup right now.") from None

    @router.post("/api/auth/refresh", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def refresh_auth_session(payload: RefreshTokenPayload) -> dict[str, str]:
        return await refresh_admin_session(payload.refresh_token)

    @router.post("/api/auth/logout", dependencies=[Depends(rate_limit_request)])
    async def logout_auth_session(payload: LogoutPayload, request: Request) -> dict[str, bool]:
        authorization = request.headers.get("authorization") or ""
        access_token = authorization.removeprefix("Bearer ").strip() if authorization.startswith("Bearer ") else None
        revoked_admin_id = await logout_admin(access_token, payload.refresh_token)
        if revoked_admin_id:
            current_admin = await get_admin_by_id(revoked_admin_id)
            await invalidate_client_read_caches(
                revoked_admin_id,
                phone_number=current_admin.get("phone_number") if current_admin else None,
                include_widget=True,
            )
        return {"ok": True}

    @router.post("/api/auth/login", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def login(payload: LoginPayload, request: Request) -> dict[str, str]:
        forwarded_for = sanitize_text(request.headers.get("x-forwarded-for"), max_length=255) or ""
        forwarded_ip = forwarded_for.split(",", 1)[0].strip() if forwarded_for else ""
        try:
            return await login_admin(
                payload,
                ip_address=forwarded_ip or sanitize_text(request.client.host if request.client else "", max_length=128) or None,
                user_agent=sanitize_text(request.headers.get("user-agent"), max_length=1000) or None,
            )
        except HTTPException:
            raise
        except Exception:
            logger.exception("Unexpected login failure")
            raise HTTPException(status_code=503, detail="Unable to sign in right now.") from None

    async def _load_serialized_admin(current_admin: dict) -> dict[str, Any]:
        return await serialize_admin_profile(current_admin)

    @router.get("/api/auth/me", dependencies=[Depends(rate_limit_request)])
    @router.get("/api/admin/me", dependencies=[Depends(rate_limit_request)])
    async def get_me(request: Request, current_admin: dict = Depends(get_current_admin)) -> dict:
        await track_dashboard_security_event(current_admin["client_id"], request=request, route_name="auth-me", threshold=40)

        return await get_or_set_json_cache_distributed(
            cache_key_client_me(current_admin["client_id"]),
            60,
            lambda: _load_serialized_admin(current_admin),
            lock_timeout_ms=5000,
        )

    async def _build_dashboard_bootstrap(client_id: str, current_admin: dict) -> dict[str, Any]:
        admin_payload, overview_payload = await asyncio.gather(
            serialize_admin_profile(current_admin),
            get_or_set_json_cache_distributed(
                cache_key_client_dashboard(client_id),
                dashboard_cache_ttl_seconds,
                lambda: load_dashboard_overview(client_id),
                lock_timeout_ms=dashboard_cache_lock_timeout_ms,
            ),
        )
        return {
            "admin": admin_payload,
            "client": admin_payload,
            "overview": overview_payload,
        }

    @router.get("/api/admin/dashboard-bootstrap", dependencies=[Depends(rate_limit_request)])
    async def get_dashboard_bootstrap(request: Request, current_admin: dict = Depends(get_current_admin)) -> dict:
        client_id = current_admin["client_id"]
        await track_dashboard_security_event(client_id, request=request, route_name="dashboard-bootstrap", threshold=40)

        return await get_or_set_json_cache_distributed(
            f"{cache_key_client_me(client_id)}:dashboard-bootstrap",
            30,
            lambda: _build_dashboard_bootstrap(client_id, current_admin),
            lock_timeout_ms=5000,
        )

    @router.post("/api/admin/branding/cloudinary-signature", dependencies=[Depends(rate_limit_request)])
    async def create_branding_cloudinary_signature(
        payload: BrandingSignaturePayload,
        current_admin: dict = Depends(get_current_admin),
    ) -> dict:
        require_admin_panel_access(current_admin)
        billing = await ensure_admin_access(current_admin)
        if bool(billing.get("is_branding_banned")):
            raise HTTPException(status_code=403, detail="Custom branding is disabled for this admin panel.")
        asset_kind = (sanitize_text(payload.asset_kind, max_length=20) or "logo").strip().lower()
        if asset_kind == "favicon":
            await check_plan_entitlement(current_admin["client_id"], "branding.custom_favicon", billing=billing)
        else:
            asset_kind = "logo"
            await check_plan_entitlement(current_admin["client_id"], "branding.custom_logo", billing=billing)

        cloud_name = (os.getenv("CLOUDINARY_CLOUD_NAME") or "").strip()
        api_key = (os.getenv("CLOUDINARY_API_KEY") or "").strip()
        api_secret = (os.getenv("CLOUDINARY_API_SECRET") or "").strip()
        if not cloud_name or not api_key or not api_secret:
            raise HTTPException(status_code=503, detail="Cloudinary is not configured.")

        timestamp = int(time.time())
        folder = f"ai-agent/{current_admin['client_id']}/branding"
        public_id = uuid.uuid4().hex
        params_to_sign = {
            "folder": folder,
            "public_id": public_id,
            "timestamp": timestamp,
        }
        signature = cloudinary.utils.api_sign_request(params_to_sign, api_secret)
        return {
            "cloud_name": cloud_name,
            "api_key": api_key,
            "timestamp": timestamp,
            "folder": folder,
            "public_id": public_id,
            "signature": signature,
            "asset_kind": asset_kind,
        }

    return router
