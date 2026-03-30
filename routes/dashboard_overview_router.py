from fastapi import APIRouter, Depends, Request


def build_dashboard_overview_router(
    *,
    rate_limit_request,
    get_current_client,
    ensure_client_access,
    slowapi_limiter,
    track_dashboard_security_event,
    cache_key_client_dashboard,
    dashboard_cache_ttl_seconds: int,
    get_or_set_json_cache_distributed,
    dashboard_cache_lock_timeout_ms: int,
    load_dashboard_overview,
    DashboardOverviewPayload,
):
    router = APIRouter()

    @router.get("/api/client/dashboard-overview", dependencies=[Depends(rate_limit_request)])
    @slowapi_limiter.limit("20/minute")
    async def get_dashboard_overview(request: Request, current_client: dict = Depends(get_current_client)) -> DashboardOverviewPayload:
        await ensure_client_access(current_client)
        await track_dashboard_security_event(current_client["client_id"], request=request, route_name="dashboard-overview")
        payload = await get_or_set_json_cache_distributed(
            cache_key_client_dashboard(current_client["client_id"]),
            dashboard_cache_ttl_seconds,
            lambda: load_dashboard_overview(current_client["client_id"]),
            lock_timeout_ms=dashboard_cache_lock_timeout_ms,
        )
        return DashboardOverviewPayload(**payload)

    return router
