from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException

from auth import get_current_client
from security import rate_limit_request, sanitize_text


def build_live_chat_actions_router(
    *,
    live_chat_payload_model: type,
    session_payload_model: type,
    transfer_payload_model: type,
    ensure_client_access: Callable[[dict[str, Any]], Any],
    check_plan_entitlement: Callable[..., Any],
    ensure_live_chat_session_access: Callable[..., Any],
    ensure_staff_live_chat_assignment: Callable[..., Any],
    live_actor_identity: Callable[[dict[str, Any]], tuple[str, str]],
    send_live_chat_admin_message: Callable[..., Any],
    assign_live_chat_session: Callable[..., Any],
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
    list_live_chat_online_staff: Callable[..., Any],
    notify_specific_staff: Callable[..., Any],
    live_chat_admin_pause_seconds: int,
) -> APIRouter:
    router = APIRouter()

    @router.post("/api/client/live-chat/send", dependencies=[Depends(rate_limit_request)])
    async def send_live_chat_message(payload: live_chat_payload_model, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "live_chat.admin_reply", billing=billing)
        await ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
        await ensure_staff_live_chat_assignment(current_client, payload.session_id)
        actor_id, actor_label = live_actor_identity(current_client)
        item = await send_live_chat_admin_message(
            current_client["client_id"],
            payload.session_id,
            payload.message,
            client_message_id=payload.client_message_id,
            actor_id=actor_id,
            actor_label=actor_label,
        )
        return {"item": item}

    @router.post("/api/client/live-chat/takeover", dependencies=[Depends(rate_limit_request)])
    async def takeover_session(payload: session_payload_model, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "live_chat.takeover", billing=billing)
        await ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
        actor_id, actor_label = live_actor_identity(current_client)
        if not actor_id:
            raise HTTPException(status_code=400, detail="Live actor identity is required.")
        if (sanitize_text(current_client.get("auth_role"), max_length=20) or "") == "staff":
            await ensure_staff_live_chat_assignment(current_client, payload.session_id)
            await assign_live_chat_session(
                current_client["client_id"],
                payload.session_id,
                staff_user_id=sanitize_text(current_client.get("staff_user_id"), max_length=100) or "",
                staff_name=sanitize_text(current_client.get("staff_name"), max_length=160) or actor_label,
                assigned_by_actor_id=actor_id,
            )
        await ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=True)
        pause_until = (datetime.now(timezone.utc) + timedelta(seconds=live_chat_admin_pause_seconds)).isoformat()
        await set_human_mode(payload.session_id, True)
        await set_handover_request(payload.session_id, False)
        await mark_human_activity(payload.session_id)
        await claim_human_owner(payload.session_id, actor_id, actor_label)
        await set_ai_pause(payload.session_id, pause_until, actor_label=actor_label)
        system_message = "An agent has joined the chat."
        await append_message(payload.session_id, "system", system_message, {"channel": "system"})
        await notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_client["client_id"])
        await broadcast_to_admins(current_client["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
        await broadcast_session_delta(current_client["client_id"], payload.session_id)
        return {"status": "ok"}

    @router.post("/api/client/live-chat/release", dependencies=[Depends(rate_limit_request)])
    async def release_session(payload: session_payload_model, current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        await ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
        await ensure_staff_live_chat_assignment(current_client, payload.session_id)
        actor_id, actor_label = live_actor_identity(current_client)
        await ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=False)
        await set_human_mode(payload.session_id, False)
        await set_handover_request(payload.session_id, False)
        await release_human_owner(payload.session_id)
        await set_ai_pause(payload.session_id, None, actor_label=actor_label)
        system_message = "The AI assistant has resumed the chat."
        await append_message(payload.session_id, "system", system_message, {"channel": "system"})
        await notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_client["client_id"])
        await broadcast_to_admins(current_client["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
        await broadcast_session_delta(current_client["client_id"], payload.session_id)
        return {"status": "ok"}

    @router.post("/api/client/live-chat/transfer", dependencies=[Depends(rate_limit_request)])
    async def transfer_live_chat(payload: transfer_payload_model, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "live_chat.takeover", billing=billing)
        await ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
        await ensure_staff_live_chat_assignment(current_client, payload.session_id)

        target_staff_user_id = sanitize_text(payload.target_staff_user_id, max_length=100) or ""
        if not target_staff_user_id:
            raise HTTPException(status_code=400, detail="Target staff member is required.")

        online_staff = await list_live_chat_online_staff(current_client["client_id"])
        target_staff = next(
            (
                item
                for item in online_staff
                if (sanitize_text(item.get("staff_user_id"), max_length=100) or "") == target_staff_user_id
            ),
            None,
        )
        if not target_staff:
            raise HTTPException(status_code=404, detail="Target staff member is not online.")

        target_staff_name = sanitize_text(target_staff.get("staff_name"), max_length=160) or "Staff"
        actor_id, _actor_label = live_actor_identity(current_client)
        await assign_live_chat_session(
            current_client["client_id"],
            payload.session_id,
            staff_user_id=target_staff_user_id,
            staff_name=target_staff_name,
            assigned_by_actor_id=actor_id,
        )
        await claim_human_owner(payload.session_id, f"staff:{target_staff_user_id}", target_staff_name)
        await mark_human_activity(payload.session_id)
        transfer_message = f"Chat transferred to {target_staff_name}."
        await append_message(payload.session_id, "system", transfer_message, {"channel": "system"})
        created_at = datetime.now(timezone.utc).isoformat()
        await notify_specific_staff(
            current_client["client_id"],
            target_staff_user_id,
            {
                "type": "chat_transferred",
                "sessionId": payload.session_id,
                "assignedStaffId": target_staff_user_id,
                "assignedStaffName": target_staff_name,
                "content": transfer_message,
                "createdAt": created_at,
            },
        )
        await broadcast_to_admins(
            current_client["client_id"],
            {
                "type": "system",
                "sessionId": payload.session_id,
                "content": transfer_message,
                "createdAt": created_at,
            },
        )
        await broadcast_session_delta(current_client["client_id"], payload.session_id)
        return {
            "status": "ok",
            "assigned_staff_id": target_staff_user_id,
            "assigned_staff_name": target_staff_name,
        }

    return router
