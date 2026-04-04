import asyncio
import os
import time
import uuid
import logging
from typing import Any, Callable

import cloudinary.utils
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import RedirectResponse, Response
from pydantic import BaseModel

from ai_engine import AiDailyTokenLimitReachedError, AiSystemMaintenanceError, AiUsageLimitReachedError, generate_tts_audio_bytes
from auth import (
    CheckAccountPayload,
    CheckPhonePayload,
    GoogleSetupPayload,
    LoginPayload,
    LogoutPayload,
    RefreshTokenPayload,
    RegisterPayload,
    TokenResponse,
    build_google_authorization_url,
    check_account_exists,
    check_phone_exists,
    client_auth_setup_required,
    complete_google_client_setup,
    consume_google_auth_exchange,
    create_google_auth_exchange,
    decode_google_oauth_state,
    exchange_google_code,
    get_current_client,
    login_client,
    login_or_register_google_user,
    logout_client,
    refresh_client_session,
    register_client,
)
from database import get_client_by_id, get_pricing_catalog, sync_client_billing_state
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
    serialize_client: Callable[..., Any],
    load_dashboard_overview: Callable[..., Any],
    ensure_client_access: Callable[..., Any],
    require_workspace_owner: Callable[[dict[str, Any]], None],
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
        current_client: dict = Depends(get_current_client),
    ) -> Response:
        speech_text = sanitize_text(text, max_length=500).strip()
        if not speech_text:
            raise HTTPException(status_code=400, detail="Text is required.")
        try:
            await ensure_client_access(current_client)
            audio_bytes = await generate_tts_audio_bytes(current_client["client_id"], speech_text)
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

    @router.get("/api/auth/google/start", dependencies=[Depends(rate_limit_request)])
    async def google_auth_start(
        request: Request,
        mode: str = Query("login"),
        redirect_uri: str | None = Query(None),
    ) -> RedirectResponse:
        callback_uri = str(request.url_for("google_auth_callback"))
        authorization_url = build_google_authorization_url(
            callback_uri=callback_uri,
            frontend_redirect_uri=redirect_uri or "",
            mode=mode,
        )
        return RedirectResponse(url=authorization_url, status_code=302)

    @router.get("/api/auth/google/callback", name="google_auth_callback")
    async def google_auth_callback(
        request: Request,
        state: str = Query(...),
        code: str | None = Query(None),
        error: str | None = Query(None),
    ) -> RedirectResponse:
        state_payload = decode_google_oauth_state(state)
        frontend_redirect_uri = state_payload["frontend_redirect_uri"]

        if error:
            return RedirectResponse(
                url=append_query_params(
                    frontend_redirect_uri,
                    auth_error=sanitize_text(error, max_length=120) or "google_sign_in_failed",
                ),
                status_code=302,
            )

        if not code:
            return RedirectResponse(
                url=append_query_params(frontend_redirect_uri, auth_error="missing_google_code"),
                status_code=302,
            )

        try:
            callback_uri = str(request.url_for("google_auth_callback"))
            google_profile = await exchange_google_code(code=code, callback_uri=callback_uri)
            auth_result = await login_or_register_google_user(
                email=str(google_profile.get("email") or ""),
                name=google_profile.get("name"),
            )
            exchange_code = await create_google_auth_exchange(auth_result)
            return RedirectResponse(
                url=append_query_params(
                    frontend_redirect_uri,
                    code=exchange_code,
                    client_id=auth_result["client_id"],
                ),
                status_code=302,
            )
        except HTTPException as exc:
            detail = sanitize_text(exc.detail if isinstance(exc.detail, str) else "google_sign_in_failed", max_length=160)
            return RedirectResponse(
                url=append_query_params(frontend_redirect_uri, auth_error=detail or "google_sign_in_failed"),
                status_code=302,
            )
        except Exception as exc:
            detail = sanitize_text(str(exc), max_length=160) or "google_sign_in_failed"
            return RedirectResponse(
                url=append_query_params(frontend_redirect_uri, auth_error=detail),
                status_code=302,
            )

    @router.post("/api/auth/refresh", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def refresh_auth_session(payload: RefreshTokenPayload) -> dict[str, str]:
        return await refresh_client_session(payload.refresh_token)

    @router.post("/api/auth/logout", dependencies=[Depends(rate_limit_request)])
    async def logout_auth_session(payload: LogoutPayload, request: Request) -> dict[str, bool]:
        authorization = request.headers.get("authorization") or ""
        access_token = authorization.removeprefix("Bearer ").strip() if authorization.startswith("Bearer ") else None
        revoked_client_id = await logout_client(access_token, payload.refresh_token)
        if revoked_client_id:
            current_client = await get_client_by_id(revoked_client_id)
            await invalidate_client_read_caches(
                revoked_client_id,
                phone_number=current_client.get("phone_number") if current_client else None,
                include_widget=True,
            )
        return {"ok": True}

    @router.get("/api/auth/google/exchange", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def google_auth_exchange(code: str = Query(...)) -> dict[str, str]:
        result = await consume_google_auth_exchange(code)
        client = await get_client_by_id(result["client_id"])
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        return {
            "access_token": result["access_token"],
            "refresh_token": result["refresh_token"],
            "client_id": client["client_id"],
            "business_name": client["business_name"],
        }

    @router.post("/api/auth/register", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def register(payload: RegisterPayload) -> dict[str, str]:
        try:
            return await register_client(payload)
        except HTTPException:
            raise
        except Exception:
            logger.exception("Unexpected register failure")
            raise HTTPException(status_code=503, detail="Unable to create your account right now.") from None

    @router.post("/api/auth/login", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def login(payload: LoginPayload, request: Request) -> dict[str, str]:
        forwarded_for = sanitize_text(request.headers.get("x-forwarded-for"), max_length=255) or ""
        forwarded_ip = forwarded_for.split(",", 1)[0].strip() if forwarded_for else ""
        try:
            return await login_client(
                payload,
                ip_address=forwarded_ip or sanitize_text(request.client.host if request.client else "", max_length=128) or None,
                user_agent=sanitize_text(request.headers.get("user-agent"), max_length=1000) or None,
            )
        except HTTPException:
            raise
        except Exception:
            logger.exception("Unexpected login failure")
            raise HTTPException(status_code=503, detail="Unable to sign in right now.") from None

    @router.get("/api/public/pricing-catalog", dependencies=[Depends(rate_limit_request)])
    async def public_pricing_catalog() -> dict:
        return {"item": await get_pricing_catalog()}

    @router.get("/api/auth/me", dependencies=[Depends(rate_limit_request)])
    async def get_me(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        await track_dashboard_security_event(current_client["client_id"], request=request, route_name="auth-me", threshold=40)

        async def load_client() -> dict[str, Any]:
            return await serialize_client(current_client)

        return await get_or_set_json_cache_distributed(
            cache_key_client_me(current_client["client_id"]),
            60,
            load_client,
            lock_timeout_ms=5000,
        )

    @router.get("/api/client/dashboard-bootstrap", dependencies=[Depends(rate_limit_request)])
    async def get_dashboard_bootstrap(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        client_id = current_client["client_id"]
        await track_dashboard_security_event(client_id, request=request, route_name="dashboard-bootstrap", threshold=40)

        async def load_bootstrap() -> dict[str, Any]:
            client_payload, overview_payload = await asyncio.gather(
                serialize_client(current_client),
                get_or_set_json_cache_distributed(
                    cache_key_client_dashboard(client_id),
                    dashboard_cache_ttl_seconds,
                    lambda: load_dashboard_overview(client_id),
                    lock_timeout_ms=dashboard_cache_lock_timeout_ms,
                ),
            )
            return {
                "client": client_payload,
                "overview": overview_payload,
            }

        return await get_or_set_json_cache_distributed(
            f"{cache_key_client_me(client_id)}:dashboard-bootstrap",
            30,
            load_bootstrap,
            lock_timeout_ms=5000,
        )

    @router.post("/api/auth/complete-google-setup", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
    async def complete_google_setup(payload: GoogleSetupPayload, current_client: dict = Depends(get_current_client)) -> dict[str, str]:
        result = await complete_google_client_setup(current_client, payload)
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"), include_widget=True)
        return result

    @router.get("/api/client/billing/status", dependencies=[Depends(rate_limit_request)])
    async def get_billing_status(current_client: dict = Depends(get_current_client)) -> dict:
        require_workspace_owner(current_client)
        billing = await sync_client_billing_state(current_client["client_id"])
        return {"item": billing}

    @router.post("/api/client/branding/cloudinary-signature", dependencies=[Depends(rate_limit_request)])
    async def create_branding_cloudinary_signature(
        payload: BrandingSignaturePayload,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        require_workspace_owner(current_client)
        billing = await ensure_client_access(current_client)
        if bool(billing.get("is_branding_banned")):
            raise HTTPException(status_code=403, detail="Custom branding is disabled for this workspace.")
        asset_kind = (sanitize_text(payload.asset_kind, max_length=20) or "logo").strip().lower()
        if asset_kind == "favicon":
            await check_plan_entitlement(current_client["client_id"], "branding.custom_favicon", billing=billing)
        else:
            asset_kind = "logo"
            await check_plan_entitlement(current_client["client_id"], "branding.custom_logo", billing=billing)

        cloud_name = (os.getenv("CLOUDINARY_CLOUD_NAME") or "").strip()
        api_key = (os.getenv("CLOUDINARY_API_KEY") or "").strip()
        api_secret = (os.getenv("CLOUDINARY_API_SECRET") or "").strip()
        if not cloud_name or not api_key or not api_secret:
            raise HTTPException(status_code=503, detail="Cloudinary is not configured.")

        timestamp = int(time.time())
        folder = f"ai-agent/{current_client['client_id']}/branding"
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
