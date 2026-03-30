from fastapi import APIRouter

from routes.analytics_ingest_router import build_analytics_ingest_router
from routes.dashboard_overview_router import build_dashboard_overview_router
from routes.site_health_router import build_site_health_router


def build_analytics_router(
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
    slowapi_limiter,
    track_dashboard_security_event,
    cache_key_client_dashboard,
    dashboard_cache_ttl_seconds: int,
    get_or_set_json_cache_distributed,
    dashboard_cache_lock_timeout_ms: int,
    load_dashboard_overview,
    DashboardOverviewPayload,
    list_client_site_health_events,
    list_client_site_health_pages,
    get_client_site_health_summary,
):
    router = APIRouter()
    router.include_router(
        build_analytics_ingest_router(
            rate_limit_request=rate_limit_request,
            parse_analytics_ping_payload=parse_analytics_ping_payload,
            sanitize_text=sanitize_text,
            sanitize_page_url=sanitize_page_url,
            extract_request_ip=extract_request_ip,
            enqueue_analytics_ping=enqueue_analytics_ping,
            register_active_visitor=register_active_visitor,
            delete_cache_value=delete_cache_value,
            cache_key_client_deepsight_overview=cache_key_client_deepsight_overview,
            get_current_client=get_current_client,
            ensure_client_access=ensure_client_access,
            get_or_set_json_cache=get_or_set_json_cache,
            cache_key_client_analytics=cache_key_client_analytics,
            read_cache_medium_ttl_seconds=read_cache_medium_ttl_seconds,
            load_client_analytics=load_client_analytics,
        )
    )
    router.include_router(
        build_dashboard_overview_router(
            rate_limit_request=rate_limit_request,
            get_current_client=get_current_client,
            ensure_client_access=ensure_client_access,
            slowapi_limiter=slowapi_limiter,
            track_dashboard_security_event=track_dashboard_security_event,
            cache_key_client_dashboard=cache_key_client_dashboard,
            dashboard_cache_ttl_seconds=dashboard_cache_ttl_seconds,
            get_or_set_json_cache_distributed=get_or_set_json_cache_distributed,
            dashboard_cache_lock_timeout_ms=dashboard_cache_lock_timeout_ms,
            load_dashboard_overview=load_dashboard_overview,
            DashboardOverviewPayload=DashboardOverviewPayload,
        )
    )
    router.include_router(
        build_site_health_router(
            rate_limit_request=rate_limit_request,
            get_current_client=get_current_client,
            ensure_client_access=ensure_client_access,
            track_dashboard_security_event=track_dashboard_security_event,
            list_client_site_health_events=list_client_site_health_events,
            list_client_site_health_pages=list_client_site_health_pages,
            get_client_site_health_summary=get_client_site_health_summary,
        )
    )
    return router
