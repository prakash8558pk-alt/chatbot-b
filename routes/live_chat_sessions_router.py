from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException

from auth import create_live_chat_ws_ticket, get_current_client
from security import rate_limit_request


def build_live_chat_sessions_router(
    *,
    ensure_client_access: Callable[[dict[str, Any]], Any],
    live_actor_identity: Callable[[dict[str, Any]], tuple[str, str]],
    load_live_chat_sessions_snapshot: Callable[..., Any],
    filter_sessions_for_current_client: Callable[..., Any],
    ensure_staff_feature_access: Callable[[dict[str, Any], str], None],
    list_live_chat_online_staff: Callable[..., Any],
    ensure_live_chat_session_access: Callable[..., Any],
    ensure_staff_live_chat_assignment: Callable[..., Any],
    get_recent_messages: Callable[[str], Any],
) -> APIRouter:
    router = APIRouter()

    @router.post("/api/client/live-chat/ws-ticket", dependencies=[Depends(rate_limit_request)])
    async def create_live_chat_websocket_ticket(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        actor_id, actor_label = live_actor_identity(current_client)
        if not actor_id:
            raise HTTPException(status_code=400, detail="Live actor identity is required.")
        return {"ticket": create_live_chat_ws_ticket(current_client["client_id"], actor_id, actor_label)}

    @router.get("/api/client/live-chat/sessions", dependencies=[Depends(rate_limit_request)])
    async def get_live_chat_sessions(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        items = await load_live_chat_sessions_snapshot(current_client["client_id"], force_refresh=False)
        return {"items": await filter_sessions_for_current_client(current_client, items)}

    @router.get("/api/client/live-chat/online-staff", dependencies=[Depends(rate_limit_request)])
    async def get_live_chat_online_staff(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        ensure_staff_feature_access(current_client, "live_chat")
        return {"items": await list_live_chat_online_staff(current_client["client_id"])}

    @router.get("/api/client/live-chat/history", dependencies=[Depends(rate_limit_request)])
    async def get_live_chat_history(session_id: str, current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        await ensure_live_chat_session_access(current_client["client_id"], session_id)
        await ensure_staff_live_chat_assignment(current_client, session_id)
        return {"items": await get_recent_messages(session_id)}

    return router
