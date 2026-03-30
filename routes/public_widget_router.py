from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile


def build_public_widget_router(
    *,
    rate_limit_request,
    get_site_branding_snapshot,
    get_or_set_json_cache,
    cache_key_widget_config,
    read_cache_long_ttl_seconds: int,
    get_client_by_id,
    get_client_billing_snapshot,
    get_business_profile,
    resolve_client_branding,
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

    async def resolve_verified_widget_origin(client_id: str, request: Request) -> list[str]:
        widget_preferences = await get_widget_preferences(client_id) or {}
        allowed_domains = widget_preferences.get("allowed_domains")
        if not isinstance(allowed_domains, list) or not allowed_domains:
            raise HTTPException(status_code=404, detail="Client not found.")
        origin = request.headers.get("origin")
        referer = request.headers.get("referer")
        if origin_matches_allowed(origin, allowed_domains) or origin_matches_allowed(referer, allowed_domains):
            return allowed_domains
        raise HTTPException(status_code=403, detail="Origin not allowed.")

    @router.get("/api/public/widget/{client_id}", dependencies=[Depends(rate_limit_request)])
    async def get_widget_config(request: Request, client_id: str, session_id: str = Query(default=""), session_token: str = Query(default="")) -> dict:
        async def load_widget_config() -> dict:
            client = await get_client_by_id(client_id)
            if not client:
                raise HTTPException(status_code=404, detail="Client not found.")
            billing = await get_client_billing_snapshot(client_id)
            profile = await get_business_profile(client_id) or {}
            branding = await resolve_client_branding(client, billing=billing, profile=profile)
            widget_preferences = await get_widget_preferences(client_id) or {}
            safe_business_name = sanitize_text(client["business_name"], max_length=200) or "Business"
            return {
                "primary_color": safe_widget_color(client.get("widget_color")),
                "widget_color": safe_widget_color(client.get("widget_color")),
                "widget_welcome_msg": sanitize_text(client.get("widget_welcome_msg"), max_length=300) or f"Hi, welcome to {safe_business_name}. How can I help you today?",
                "business_name": sanitize_text(branding.get("display_name"), max_length=200) or safe_business_name,
                "branding": branding,
                "logo_image_url": sanitize_text(branding.get("logo_image_url"), max_length=1000) or None,
                "favicon_image_url": sanitize_text(branding.get("favicon_image_url"), max_length=1000) or None,
                "watermark_text": sanitize_text(branding.get("watermark_text"), max_length=160) or None,
                "watermark_required": bool(branding.get("watermark_required")),
                "widget_teaser_mode": sanitize_text(widget_preferences.get("teaser_mode"), max_length=20) or "auto",
                "widget_teaser_title": sanitize_text(widget_preferences.get("teaser_title"), max_length=120) or None,
                "widget_teaser_text": sanitize_text(widget_preferences.get("teaser_text"), max_length=240) or None,
                "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
                "health_monitor_enabled": bool(widget_preferences.get("health_monitor_enabled")),
            }

        payload = await get_or_set_json_cache(cache_key_widget_config(client_id), read_cache_long_ttl_seconds, load_widget_config)
        resolved_session_id, resolved_session_token = resolve_widget_session(client_id, session_id, extract_widget_session_token(request, session_token))
        if resolved_session_id:
            await rate_limit_session(resolved_session_id, "widget-config")
        return {**payload, "session_id": resolved_session_id, "session_token": resolved_session_token}

    @router.get("/api/public/widget/{client_id}/history", dependencies=[Depends(rate_limit_request)])
    async def get_widget_history(request: Request, client_id: str, session_id: str = Query(default=""), session_token: str = Query(default="")) -> dict:
        safe_session_id = require_widget_session(client_id, session_id, extract_widget_session_token(request, session_token))
        await rate_limit_session(safe_session_id, "widget-history")
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        history = await get_recent_messages(safe_session_id)
        return {"items": history[-24:]}

    @router.post("/api/public/widget/{client_id}/upload", dependencies=[Depends(rate_limit_request)])
    async def upload_widget_asset(request: Request, client_id: str, file: UploadFile = File(...), session_id: str = Form(default=""), session_token: str = Form(default="")) -> dict:
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        content_length = request.headers.get("content-length")
        if content_length and content_length.isdigit() and int(content_length) > max_upload_bytes:
            raise HTTPException(status_code=400, detail="File size must be 5MB or smaller.")
        safe_session_id = require_widget_session(client_id, session_id, extract_widget_session_token(request, session_token))
        await rate_limit_session(safe_session_id, "widget-upload")
        safe_filename = ensure_safe_filename(file.filename, field_name="Upload filename", allowed_extensions=widget_allowed_suffixes())
        asset_url, asset_type = await upload_secure_widget_asset(file, client_id)
        if safe_session_id:
            await create_widget_upload(client_id=client_id, session_id=safe_session_id, asset_url=asset_url, asset_type=asset_type, original_name=safe_filename)
            await append_message(safe_session_id, "system", f"Visitor uploaded a file: {safe_filename}", {"asset_url": asset_url, "asset_type": asset_type, "channel": "upload"})
        return {"url": asset_url, "content_type": asset_type, "filename": safe_filename}

    @router.post("/api/public/widget/{client_id}/health-events", dependencies=[Depends(rate_limit_request)])
    async def ingest_widget_health_events(request: Request, client_id: str) -> dict:
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        widget_preferences = await get_widget_preferences(client_id) or {}
        if not bool(widget_preferences.get("health_monitor_enabled")):
            raise HTTPException(status_code=404, detail="Client not found.")
        await resolve_verified_widget_origin(client_id, request)
        try:
            payload = await request.json()
        except Exception:  # noqa: BLE001
            raw_body = (await request.body()).decode("utf-8", errors="ignore").strip()
            if not raw_body:
                raise HTTPException(status_code=400, detail="Health events are required.")
            try:
                import json

                payload = json.loads(raw_body)
            except Exception as exc:  # noqa: BLE001
                raise HTTPException(status_code=400, detail="Invalid health payload.") from exc
        items = payload.get("events") if isinstance(payload, dict) else payload
        if not isinstance(items, list) or not items:
            raise HTTPException(status_code=400, detail="Health events are required.")
        accepted = 0
        source_ip = extract_request_ip(request)
        for raw_item in items[:25]:
            if not isinstance(raw_item, dict):
                continue
            page_url = sanitize_text(raw_item.get("page_url"), max_length=1200) or ""
            event_type = sanitize_text(raw_item.get("event_type"), max_length=40) or ""
            if not page_url or not event_type:
                continue
            await create_or_update_site_health_event(
                client_id=client_id,
                page_url=page_url,
                event_type=event_type,
                severity=sanitize_text(raw_item.get("severity"), max_length=20) or "warning",
                metric_name=sanitize_text(raw_item.get("metric_name"), max_length=80) or None,
                metric_value=parse_optional_float(raw_item.get("metric_value")),
                metric_unit=sanitize_text(raw_item.get("metric_unit"), max_length=20) or None,
                browser_name=sanitize_text(raw_item.get("browser_name"), max_length=120) or None,
                device_type=sanitize_text(raw_item.get("device_type"), max_length=40) or None,
                script_url=sanitize_text(raw_item.get("script_url"), max_length=1200) or None,
                line_number=parse_optional_int(raw_item.get("line_number")),
                column_number=parse_optional_int(raw_item.get("column_number")),
                message=sanitize_text(raw_item.get("message"), max_length=4000) or None,
                stack_trace=sanitize_text(raw_item.get("stack_trace"), max_length=16000) or None,
                fingerprint=sanitize_text(raw_item.get("fingerprint"), max_length=255) or None,
                ip_address=source_ip,
                metadata=raw_item.get("metadata") if isinstance(raw_item.get("metadata"), dict) else None,
            )
            accepted += 1
        return {"ok": True, "accepted": accepted}

    return router
