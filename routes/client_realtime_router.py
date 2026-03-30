from __future__ import annotations

from typing import Any, Callable

from fastapi import APIRouter
from routes.deepsight_router import build_deepsight_router
from routes.live_chat_actions_router import build_live_chat_actions_router
from routes.live_chat_sessions_router import build_live_chat_sessions_router


def build_client_realtime_router(
    *,
    deepsight_payload_model: type,
    live_chat_payload_model: type,
    session_payload_model: type,
    transfer_payload_model: type,
    ensure_client_access: Callable[[dict[str, Any]], Any],
    check_plan_entitlement: Callable[..., Any],
    load_deepsight_overview: Callable[[str], Any],
    validate_admin_text: Callable[..., str | None],
    audit_seo_url: Callable[[str], Any],
    run_deepsight_audit_background: Callable[[str, str, str], Any],
    audit_actor_label: Callable[[dict[str, Any]], str],
    live_actor_identity: Callable[[dict[str, Any]], tuple[str, str]],
    load_live_chat_sessions_snapshot: Callable[..., Any],
    filter_sessions_for_current_client: Callable[..., Any],
    ensure_staff_feature_access: Callable[[dict[str, Any], str], None],
    list_live_chat_online_staff: Callable[..., Any],
    ensure_live_chat_session_access: Callable[..., Any],
    ensure_staff_live_chat_assignment: Callable[..., Any],
    get_recent_messages: Callable[[str], Any],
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
    notify_specific_staff: Callable[..., Any],
    live_chat_admin_pause_seconds: int,
) -> APIRouter:
    router = APIRouter()
    router.include_router(
        build_deepsight_router(
            deepsight_payload_model=deepsight_payload_model,
            ensure_client_access=ensure_client_access,
            check_plan_entitlement=check_plan_entitlement,
            load_deepsight_overview=load_deepsight_overview,
            validate_admin_text=validate_admin_text,
            audit_seo_url=audit_seo_url,
            run_deepsight_audit_background=run_deepsight_audit_background,
            audit_actor_label=audit_actor_label,
        )
    )

    router.include_router(
        build_live_chat_sessions_router(
            ensure_client_access=ensure_client_access,
            live_actor_identity=live_actor_identity,
            load_live_chat_sessions_snapshot=load_live_chat_sessions_snapshot,
            filter_sessions_for_current_client=filter_sessions_for_current_client,
            ensure_staff_feature_access=ensure_staff_feature_access,
            list_live_chat_online_staff=list_live_chat_online_staff,
            ensure_live_chat_session_access=ensure_live_chat_session_access,
            ensure_staff_live_chat_assignment=ensure_staff_live_chat_assignment,
            get_recent_messages=get_recent_messages,
        )
    )
    router.include_router(
        build_live_chat_actions_router(
            live_chat_payload_model=live_chat_payload_model,
            session_payload_model=session_payload_model,
            transfer_payload_model=transfer_payload_model,
            ensure_client_access=ensure_client_access,
            check_plan_entitlement=check_plan_entitlement,
            ensure_live_chat_session_access=ensure_live_chat_session_access,
            ensure_staff_live_chat_assignment=ensure_staff_live_chat_assignment,
            live_actor_identity=live_actor_identity,
            send_live_chat_admin_message=send_live_chat_admin_message,
            assign_live_chat_session=assign_live_chat_session,
            ensure_human_owner_access=ensure_human_owner_access,
            set_human_mode=set_human_mode,
            set_handover_request=set_handover_request,
            mark_human_activity=mark_human_activity,
            claim_human_owner=claim_human_owner,
            release_human_owner=release_human_owner,
            set_ai_pause=set_ai_pause,
            append_message=append_message,
            notify_visitor=notify_visitor,
            broadcast_to_admins=broadcast_to_admins,
            broadcast_session_delta=broadcast_session_delta,
            list_live_chat_online_staff=list_live_chat_online_staff,
            notify_specific_staff=notify_specific_staff,
            live_chat_admin_pause_seconds=live_chat_admin_pause_seconds,
        )
    )
    return router
