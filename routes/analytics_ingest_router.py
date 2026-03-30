import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request


def build_analytics_ingest_router(
    *,
    rate_limit_request,
    parse_analytics_ping_payload,
    sanitize_text,
    sanitize_page_url,
    extract_request_ip,
    enqueue_analytics_ping,
    register_active_visitor,
    delete_cache_value,
    cache_key_client_deepsight_overview,
    get_current_client,
    ensure_client_access,
    get_or_set_json_cache,
    cache_key_client_analytics,
    read_cache_medium_ttl_seconds: int,
    load_client_analytics,
):
    router = APIRouter()

    @router.post("/api/analytics/ping", dependencies=[Depends(rate_limit_request)])
    async def deepsight_analytics_ping(request: Request) -> dict[str, bool]:
        payload = await parse_analytics_ping_payload(request)
        client_id = sanitize_text(payload.get("client_id"), max_length=100) or ""
        if not client_id:
            raise HTTPException(status_code=400, detail="Client ID is required.")
        session_id = sanitize_text(payload.get("session_id"), max_length=120) or str(uuid.uuid4())
        page_url = sanitize_page_url(payload.get("url"))
        if not page_url or page_url == "whatsapp":
            raise HTTPException(status_code=400, detail="Valid URL is required.")
        referrer = sanitize_page_url(payload.get("referrer"))
        user_agent = sanitize_text(payload.get("user_agent") or request.headers.get("user-agent"), max_length=1000) or ""
        page_title = sanitize_text(payload.get("page_title"), max_length=255) or ""
        ip_address = extract_request_ip(request)
        created_at = datetime.now(timezone.utc).isoformat()
        await enqueue_analytics_ping(
            {
                "client_id": client_id,
                "session_id": session_id,
                "ip_address": ip_address,
                "url": page_url,
                "referrer": referrer,
                "user_agent": user_agent,
                "page_title": page_title,
                "created_at": created_at,
            }
        )
        await register_active_visitor(
            client_id=client_id,
            session_id=session_id,
            ip_address=ip_address,
            url=page_url,
            referrer=referrer,
            user_agent=user_agent,
            page_title=page_title,
        )
        await delete_cache_value(cache_key_client_deepsight_overview(client_id))
        return {"ok": True}

    @router.get("/api/client/analytics", dependencies=[Depends(rate_limit_request)])
    async def get_analytics(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        return await get_or_set_json_cache(
            cache_key_client_analytics(current_client["client_id"]),
            read_cache_medium_ttl_seconds,
            lambda: load_client_analytics(current_client["client_id"]),
        )

    return router
