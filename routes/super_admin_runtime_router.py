from fastapi import APIRouter, Depends

from auth import get_current_super_admin
from database import get_runtime_settings_snapshot, set_runtime_setting
from security import rate_limit_request


def build_super_admin_runtime_router(*, runtime_settings_payload_model: type) -> APIRouter:
    router = APIRouter()

    @router.get("/api/super-admin/runtime-settings", dependencies=[Depends(rate_limit_request)])
    async def get_runtime_settings(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        _ = current_admin
        return {"item": await get_runtime_settings_snapshot()}

    @router.put("/api/super-admin/runtime-settings", dependencies=[Depends(rate_limit_request)])
    async def update_runtime_settings(payload: runtime_settings_payload_model, current_admin: dict = Depends(get_current_super_admin)) -> dict:
        _ = current_admin
        if payload.global_ai_stop is not None:
            await set_runtime_setting("GLOBAL_AI_STOP", bool(payload.global_ai_stop))
        if payload.maintenance_mode is not None:
            await set_runtime_setting("MAINTENANCE_MODE", bool(payload.maintenance_mode))
        if payload.global_daily_ai_token_limit is not None:
            await set_runtime_setting("GLOBAL_DAILY_AI_TOKEN_LIMIT", max(0, int(payload.global_daily_ai_token_limit)))
        if payload.global_daily_ai_user_token_limit is not None:
            await set_runtime_setting("GLOBAL_DAILY_AI_USER_TOKEN_LIMIT", max(0, int(payload.global_daily_ai_user_token_limit)))
        return {"item": await get_runtime_settings_snapshot()}

    return router
