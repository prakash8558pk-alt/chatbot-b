from typing import Any, Callable

from fastapi import APIRouter, Depends

from auth import get_current_super_admin
from security import rate_limit_request


def build_super_admin_health_router(*, get_health_payload: Callable[[dict[str, Any]], Any]) -> APIRouter:
    router = APIRouter()

    @router.get("/api/super-admin/pulse", dependencies=[Depends(rate_limit_request)])
    async def get_super_admin_pulse(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        return {"item": await get_health_payload(current_admin)}

    @router.get("/api/admin/health", dependencies=[Depends(rate_limit_request)])
    async def get_admin_health(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        return {"item": await get_health_payload(current_admin)}

    return router
