from typing import Any, Callable

from fastapi import APIRouter, Depends, Header, HTTPException, Query

from auth import decode_super_admin_access_token
from database import list_system_error_logs, resolve_system_error_log
from error_monitoring import build_predictive_warnings
from security import rate_limit_request, sanitize_text


async def _require_hidden_super_admin(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    bearer = sanitize_text(authorization, max_length=4000) or ""
    if not bearer.lower().startswith("bearer "):
        raise HTTPException(status_code=404, detail="Not Found")
    token = bearer[7:].strip()
    if not token:
        raise HTTPException(status_code=404, detail="Not Found")
    try:
        return await decode_super_admin_access_token(token)
    except HTTPException as exc:
        raise HTTPException(status_code=404, detail="Not Found") from exc


def build_system_health_router(*, get_health_payload: Callable[[dict[str, Any]], Any]) -> APIRouter:
    router = APIRouter()

    @router.get("/api/super-admin/system-health", dependencies=[Depends(rate_limit_request)])
    async def get_system_health(
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=1, le=100),
        severity: str | None = Query(default=None),
        date_from: str | None = Query(default=None),
        date_to: str | None = Query(default=None),
        search: str | None = Query(default=None),
        status: str = Query(default="active"),
        current_admin: dict[str, Any] = Depends(_require_hidden_super_admin),
    ) -> dict[str, Any]:
        overview = await get_health_payload(current_admin)
        issues = await list_system_error_logs(
            severity=severity,
            search=search,
            date_from=date_from,
            date_to=date_to,
            status=status if status in {"active", "resolved", "all"} else "active",
            page=page,
            page_size=page_size,
        )
        return {
            "overview": overview,
            "warnings": build_predictive_warnings(overview=overview, issues=issues),
            "issues": issues,
        }

    @router.post("/api/super-admin/system-health/issues/{issue_id}/resolve", dependencies=[Depends(rate_limit_request)])
    async def mark_system_issue_resolved(
        issue_id: str,
        current_admin: dict[str, Any] = Depends(_require_hidden_super_admin),
    ) -> dict[str, Any]:
        _ = current_admin
        item = await resolve_system_error_log(issue_id)
        if not item:
            raise HTTPException(status_code=404, detail="Not Found")
        return {"item": item}

    return router
