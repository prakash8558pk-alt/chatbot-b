from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException

from auth import create_live_chat_ws_ticket, get_current_admin
from security import rate_limit_request


def build_live_chat_sessions_router(
    *,
    ensure_admin_access: Callable[[dict[str, Any]], Any],
    live_actor_identity: Callable[[dict[str, Any]], tuple[str, str]],
    load_live_chat_sessions_snapshot: Callable[..., Any],
    filter_sessions_for_current_admin: Callable[..., Any],
    ensure_live_chat_session_access: Callable[..., Any],
    get_recent_messages: Callable[[str], Any],
) -> APIRouter:
    router = APIRouter()

    @router.post("/api/admin/live-chat/ws-ticket", dependencies=[Depends(rate_limit_request)])
    async def create_live_chat_websocket_ticket(current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        actor_id, actor_label = live_actor_identity(current_admin)
        if not actor_id:
            raise HTTPException(status_code=400, detail="Live actor identity is required.")
        return {"ticket": create_live_chat_ws_ticket(current_admin["client_id"], actor_id, actor_label)}

    @router.get("/api/admin/live-chat/sessions", dependencies=[Depends(rate_limit_request)])
    async def get_live_chat_sessions(current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        items = await load_live_chat_sessions_snapshot(current_admin["client_id"], force_refresh=False)
        return {"items": await filter_sessions_for_current_admin(current_admin, items)}

    @router.get("/api/admin/live-chat/history", dependencies=[Depends(rate_limit_request)])
    async def get_live_chat_history(session_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        await ensure_live_chat_session_access(current_admin["client_id"], session_id)
        return {"items": await get_recent_messages(session_id)}

    return router
