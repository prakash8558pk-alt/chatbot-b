from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException

from auth import get_current_admin
from security import rate_limit_request, sanitize_text


def build_live_chat_actions_router(
    *,
    live_chat_payload_model: type,
    session_payload_model: type,
    ensure_admin_access: Callable[[dict[str, Any]], Any],

    ensure_live_chat_session_access: Callable[..., Any],
    live_actor_identity: Callable[[dict[str, Any]], tuple[str, str]],
    send_live_chat_admin_message: Callable[..., Any],
    ensure_human_owner_access: Callable[..., Any],
    set_human_mode: Callable[..., Any],
    set_handover_request: Callable[..., Any],
    mark_human_activity: Callable[..., Any],
    claim_human_owner: Callable[..., Any],
    release_human_owner: Callable[..., Any],
    set_ai_pause: Callable[..., Any],
    append_message: Callable[..., Any],
    notify_visitor: Callable[..., Any],
    broadcast_to_admins: Callable[..., Any],
    broadcast_session_delta: Callable[..., Any],
    live_chat_admin_pause_seconds: int,
) -> APIRouter:
    router = APIRouter()

    @router.post("/api/admin/live-chat/send", dependencies=[Depends(rate_limit_request)])
    async def send_live_chat_message(payload: live_chat_payload_model, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        await ensure_live_chat_session_access(current_admin["client_id"], payload.session_id)
        actor_id, actor_label = live_actor_identity(current_admin)
        item = await send_live_chat_admin_message(
            current_admin["client_id"],
            payload.session_id,
            payload.message,
            client_message_id=payload.client_message_id,
            actor_id=actor_id,
            actor_label=actor_label,
        )
        return {"item": item}

    @router.post("/api/admin/live-chat/takeover", dependencies=[Depends(rate_limit_request)])
    async def takeover_session(payload: session_payload_model, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        await ensure_live_chat_session_access(current_admin["client_id"], payload.session_id)
        actor_id, actor_label = live_actor_identity(current_admin)
        if not actor_id:
            raise HTTPException(status_code=400, detail="Live actor identity is required.")
        await ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=True)
        pause_until = (datetime.now(timezone.utc) + timedelta(seconds=live_chat_admin_pause_seconds)).isoformat()
        await set_human_mode(payload.session_id, True)
        await set_handover_request(payload.session_id, False)
        await mark_human_activity(payload.session_id)
        await claim_human_owner(payload.session_id, actor_id, actor_label)
        await set_ai_pause(payload.session_id, pause_until, actor_label=actor_label)
        system_message = "An agent has joined the chat."
        await append_message(payload.session_id, "system", system_message, {"channel": "system"})
        await notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_admin["client_id"])
        await broadcast_to_admins(current_admin["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
        await broadcast_session_delta(current_admin["client_id"], payload.session_id)
        return {"status": "ok"}

    @router.post("/api/admin/live-chat/release", dependencies=[Depends(rate_limit_request)])
    async def release_session(payload: session_payload_model, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        await ensure_live_chat_session_access(current_admin["client_id"], payload.session_id)
        actor_id, actor_label = live_actor_identity(current_admin)
        await ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=False)
        await set_human_mode(payload.session_id, False)
        await set_handover_request(payload.session_id, False)
        await release_human_owner(payload.session_id)
        await set_ai_pause(payload.session_id, None, actor_label=actor_label)
        system_message = "The AI assistant has resumed the chat."
        await append_message(payload.session_id, "system", system_message, {"channel": "system"})
        await notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_admin["client_id"])
        await broadcast_to_admins(current_admin["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
        await broadcast_session_delta(current_admin["client_id"], payload.session_id)
        return {"status": "ok"}

    return router
