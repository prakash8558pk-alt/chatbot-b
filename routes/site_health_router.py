from fastapi import APIRouter, Depends, Query, Request


def build_site_health_router(
    *,
    rate_limit_request,
    get_current_client,
    ensure_client_access,
    track_dashboard_security_event,
    list_client_site_health_events,
    list_client_site_health_pages,
    get_client_site_health_summary,
):
    router = APIRouter()

    @router.get("/api/client/site-health", dependencies=[Depends(rate_limit_request)])
    async def get_client_site_health(
        request: Request,
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=1, le=100),
        severity: str | None = Query(default=None),
        search: str | None = Query(default=None),
        page_path: str | None = Query(default=None),
        date_from: str | None = Query(default=None),
        date_to: str | None = Query(default=None),
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        await ensure_client_access(current_client)
        await track_dashboard_security_event(current_client["client_id"], request=request, route_name="client-site-health")
        summary = await get_client_site_health_summary(current_client["client_id"])
        pages = await list_client_site_health_pages(current_client["client_id"])
        issues = await list_client_site_health_events(
            current_client["client_id"],
            page=page,
            page_size=page_size,
            severity=severity,
            search=search,
            page_path=page_path,
            date_from=date_from,
            date_to=date_to,
        )
        return {
            "summary": summary,
            "pages": pages,
            "issues": issues,
        }

    return router
