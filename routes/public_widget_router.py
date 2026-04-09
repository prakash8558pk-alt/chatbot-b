from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile


def build_public_widget_router(
    *,
    rate_limit_request,
    get_site_branding_snapshot,
    get_or_set_json_cache,
    cache_key_widget_config,
    read_cache_long_ttl_seconds: int,
    get_admin_by_id,
    get_client_billing_snapshot,
    get_business_profile,
    resolve_admin_branding,
    get_widget_preferences,
    sanitize_text,
    safe_widget_color,
    resolve_widget_session,
    extract_widget_session_token,
    rate_limit_session,
    require_widget_session,
    get_recent_messages,
    max_upload_bytes: int,
    ensure_safe_filename,
    widget_allowed_suffixes,
    upload_secure_widget_asset,
    create_widget_upload,
    append_message,
    create_or_update_site_health_event,
    extract_request_ip,
):
    router = APIRouter()

    @router.get("/api/public/site-branding", dependencies=[Depends(rate_limit_request)])
    async def get_public_site_branding() -> dict:
        return {"item": await get_site_branding_snapshot()}

    def normalize_embed_domain(value: str | None) -> str:
        candidate = (value or "").strip().lower()
        if not candidate:
            return ""
        if "://" in candidate:
            try:
                candidate = (urlsplit(candidate).hostname or "").strip().lower()
            except ValueError:
                return ""
        if candidate.startswith("www."):
            candidate = candidate[4:]
        return candidate

    def origin_matches_allowed(origin_value: str | None, allowed_domains: list[str]) -> bool:
        origin_host = normalize_embed_domain(origin_value)
        if not origin_host:
            return False
        for domain in allowed_domains:
            safe_domain = normalize_embed_domain(domain)
            if not safe_domain:
                continue
            if origin_host == safe_domain or origin_host.endswith(f".{safe_domain}"):
                return True
        return False

    def parse_optional_int(value) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def parse_optional_float(value) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    async def resolve_verified_widget_origin(admin_id: str, request: Request) -> list[str]:
        return []

    @router.get("/api/public/widget/{admin_id}", dependencies=[Depends(rate_limit_request)])
    async def get_widget_config(request: Request, admin_id: str, session_id: str = Query(default=""), session_token: str = Query(default="")) -> dict:
        async def load_widget_config() -> dict:
            admin = await get_admin_by_id(admin_id)
            if not admin:
                raise HTTPException(status_code=404, detail="Admin not found.")
            billing = await get_client_billing_snapshot(admin_id)
            profile = await get_business_profile(admin_id) or {}
            branding = await resolve_admin_branding(admin, billing=billing, profile=profile)
            widget_preferences = await get_widget_preferences(admin_id) or {}
            safe_business_name = sanitize_text(admin["business_name"], max_length=200) or "Admin Business"
            return {
                "primary_color": safe_widget_color(admin.get("widget_color")),
                "widget_color": safe_widget_color(admin.get("widget_color")),
                "widget_welcome_msg": sanitize_text(admin.get("widget_welcome_msg"), max_length=300) or f"Hi, welcome to {safe_business_name}. How can I help you today?",
                "business_name": sanitize_text(branding.get("display_name"), max_length=200) or safe_business_name,
                "widget_title": sanitize_text(widget_preferences.get("widget_title"), max_length=120) or None,
                "widget_status_label": sanitize_text(widget_preferences.get("widget_status_label"), max_length=60) or None,
                "widget_panel_bg_start": sanitize_text(widget_preferences.get("panel_bg_start"), max_length=20) or None,
                "widget_panel_bg_end": sanitize_text(widget_preferences.get("panel_bg_end"), max_length=20) or None,
                "widget_user_bubble_color": sanitize_text(widget_preferences.get("user_bubble_color"), max_length=20) or None,
                "widget_assistant_bubble_color": sanitize_text(widget_preferences.get("assistant_bubble_color"), max_length=20) or None,
                "widget_send_button_color": sanitize_text(widget_preferences.get("send_button_color"), max_length=20) or None,
                "branding": branding,
                "logo_image_url": sanitize_text(branding.get("logo_image_url"), max_length=1000) or None,
                "favicon_image_url": sanitize_text(branding.get("favicon_image_url"), max_length=1000) or None,
                "watermark_text": sanitize_text(branding.get("watermark_text"), max_length=160) or None,
                "watermark_required": bool(branding.get("watermark_required")),
                "widget_teaser_mode": "off",
                "widget_teaser_title": None,
                "widget_teaser_text": None,
                "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
                "reply_mode": sanitize_text(widget_preferences.get("reply_mode"), max_length=20) or "smart",
                "health_monitor_enabled": False,
            }

        payload = await get_or_set_json_cache(cache_key_widget_config(admin_id), read_cache_long_ttl_seconds, load_widget_config)
        resolved_session_id, resolved_session_token = resolve_widget_session(admin_id, session_id, extract_widget_session_token(request, session_token))
        if resolved_session_id:
            await rate_limit_session(resolved_session_id, "widget-config")
        return {**payload, "session_id": resolved_session_id, "session_token": resolved_session_token}

    @router.get("/api/public/widget/{admin_id}/history", dependencies=[Depends(rate_limit_request)])
    async def get_widget_history(request: Request, admin_id: str, session_id: str = Query(default=""), session_token: str = Query(default="")) -> dict:
        safe_session_id = require_widget_session(admin_id, session_id, extract_widget_session_token(request, session_token))
        await rate_limit_session(safe_session_id, "widget-history")
        admin = await get_admin_by_id(admin_id)
        if not admin:
            raise HTTPException(status_code=404, detail="Admin not found.")
        history = await get_recent_messages(safe_session_id)
        return {"items": history[-16:]}

    @router.post("/api/public/widget/{admin_id}/upload", dependencies=[Depends(rate_limit_request)])
    async def upload_widget_asset(request: Request, admin_id: str, file: UploadFile = File(...), session_id: str = Form(default=""), session_token: str = Form(default="")) -> dict:
        admin = await get_admin_by_id(admin_id)
        if not admin:
            raise HTTPException(status_code=404, detail="Admin not found.")
        content_length = request.headers.get("content-length")
        safe_session_id = require_widget_session(admin_id, session_id, extract_widget_session_token(request, session_token))
        await rate_limit_session(safe_session_id, "widget-upload")
        safe_filename = ensure_safe_filename(file.filename, field_name="Upload filename", allowed_extensions=widget_allowed_suffixes())
        asset_url, asset_type = await upload_secure_widget_asset(file, admin_id)
        if safe_session_id:
            await create_widget_upload(client_id=admin_id, session_id=safe_session_id, asset_url=asset_url, asset_type=asset_type, original_name=safe_filename)
            await append_message(safe_session_id, "system", f"Visitor uploaded a file: {safe_filename}", {"asset_url": asset_url, "asset_type": asset_type, "channel": "upload"})
        return {"url": asset_url, "content_type": asset_type, "filename": safe_filename}

    @router.post("/api/public/widget/{admin_id}/health-events", dependencies=[Depends(rate_limit_request)])
    async def ingest_widget_health_events(request: Request, admin_id: str) -> dict:
        admin = await get_admin_by_id(admin_id)
        if not admin:
            raise HTTPException(status_code=404, detail="Admin not found.")
        return {"ok": True, "accepted": 0}

    return router



