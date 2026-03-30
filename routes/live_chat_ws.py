import asyncio
import json
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query, WebSocket, WebSocketDisconnect


def build_live_chat_ws_router(
    *,
    get_client_by_id,
    ensure_client_access,
    safe_send,
    require_widget_session,
    sanitize_page_url,
    sanitize_visitor_journey_entries,
    sanitize_text,
    parse_browser_os,
    resolve_geo_location,
    rate_limit_websocket_connect,
    reserve_websocket_slot,
    release_websocket_slot,
    websocket_widget_connection_limit: int,
    cancel_session_disconnect_task,
    socket_registry,
    record_websocket_event,
    register_active_session,
    set_visitor_journey,
    set_current_page,
    recompute_dashboard_summary_row,
    delete_cache_values,
    cache_key_client_dashboard,
    broadcast_session_delta,
    ensure_websocket_message_size,
    broadcast_to_admins,
    get_human_mode,
    get_ai_pause_until,
    parse_iso_datetime,
    get_human_last_active,
    human_mode_idle_timeout_seconds: int,
    human_mode_auto_resume_enabled: bool,
    append_message,
    consume_pending_seen_admin_message,
    notify_visitor,
    set_human_mode,
    set_handover_request,
    release_human_owner,
    set_ai_pause,
    rate_limit_websocket_message,
    ensure_safe_text_input,
    generate_ai_reply,
    auto_assign_human_handoff,
    unregister_active_session,
    schedule_session_disconnect_broadcast,
    record_background_failure,
    extract_live_chat_ws_ticket,
    decode_live_chat_ws_ticket,
    extract_staff_user_id_from_actor,
    mark_staff_online,
    cache_key_live_chat_online_staff,
    delete_cache_value,
    send_session_snapshot,
    mark_staff_activity,
    ensure_staff_actor_live_chat_assignment,
    check_plan_entitlement,
    ensure_live_chat_session_access,
    assign_live_chat_session,
    ensure_human_owner_access,
    mark_human_activity,
    claim_human_owner,
    live_chat_admin_pause_seconds: int,
    staff_socket_key,
    mark_staff_offline,
    send_live_chat_admin_message,
):
    router = APIRouter()

    @router.websocket("/ws/chat/{client_id}/{session_id}")
    async def chat_socket(websocket: WebSocket, client_id: str, session_id: str, token: str = Query(default="")) -> None:
        current_client = await get_client_by_id(client_id)
        if not current_client:
            await websocket.close(code=1008)
            return
        try:
            await ensure_client_access(current_client)
        except HTTPException:
            await websocket.close(code=1008)
            return
        await websocket.accept()
        try:
            raw_auth_message = await asyncio.wait_for(websocket.receive_text(), timeout=5)
            ensure_websocket_message_size(raw_auth_message)
            auth_payload = json.loads(raw_auth_message)
            if not isinstance(auth_payload, dict) or auth_payload.get("type") != "auth":
                raise HTTPException(status_code=401, detail="Widget auth payload is required.")
            widget_token = sanitize_text(auth_payload.get("token") or auth_payload.get("sessionToken") or token, max_length=2048) or ""
            safe_session_id = require_widget_session(client_id, session_id, widget_token)
            initial_page_url = sanitize_page_url(auth_payload.get("pageUrl", ""))
            initial_visitor_journey = sanitize_visitor_journey_entries(auth_payload.get("visitorJourney"), fallback_page_url=initial_page_url, fallback_timestamp=sanitize_text(auth_payload.get("occurredAt"), max_length=80) or None)
        except (asyncio.TimeoutError, json.JSONDecodeError, HTTPException):
            await safe_send(websocket, {"type": "auth_error", "content": "Widget authentication failed."})
            await websocket.close(code=1008)
            return
        client_ip = websocket.client.host if websocket.client else "unknown"
        user_agent = sanitize_text(websocket.headers.get("user-agent"), max_length=255)
        browser_name, os_name = parse_browser_os(user_agent)
        geo_location = resolve_geo_location(websocket.headers)
        if not await rate_limit_websocket_connect(websocket, f"widget:{client_id}:{safe_session_id}", fingerprint=f"widget:{client_id}:{safe_session_id}"):
            record_websocket_event("widget", "connect_blocked")
            return
        if not await reserve_websocket_slot("widget-session", safe_session_id, websocket_widget_connection_limit):
            await websocket.close(code=1013)
            return
        if not await reserve_websocket_slot("widget-ip", client_ip, 5):
            await websocket.close(code=1013)
            await release_websocket_slot("widget-session", safe_session_id)
            return
        await cancel_session_disconnect_task(client_id, safe_session_id)
        socket_registry.register_visitor(safe_session_id, client_id, websocket)
        record_websocket_event("widget", "connect")
        try:
            await register_active_session(client_id, safe_session_id, "widget", client_ip=client_ip, user_agent=user_agent, browser_name=browser_name, os_name=os_name, geo_location=geo_location)
            if initial_visitor_journey:
                await set_visitor_journey(safe_session_id, initial_visitor_journey)
            elif initial_page_url:
                await set_current_page(safe_session_id, initial_page_url)
            try:
                await recompute_dashboard_summary_row(client_id)
            except Exception:
                pass
            await delete_cache_values([cache_key_client_dashboard(client_id)])
            await broadcast_session_delta(client_id, safe_session_id)
            await safe_send(websocket, {"type": "auth_ok", "sessionId": safe_session_id})
        except Exception:
            await safe_send(websocket, {"type": "auth_error", "content": "Widget session setup failed."})
            await websocket.close(code=1011)
            await release_websocket_slot("widget-session", safe_session_id)
            await release_websocket_slot("widget-ip", client_ip)
            socket_registry.unregister_visitor(safe_session_id)
            return
        try:
            while True:
                raw_message = await websocket.receive_text()
                try:
                    try:
                        ensure_websocket_message_size(raw_message)
                    except HTTPException:
                        await safe_send(websocket, {"type": "system", "content": "Message too large. Please keep it shorter."})
                        continue
                    try:
                        payload = json.loads(raw_message)
                    except json.JSONDecodeError:
                        payload = {"type": "message", "message": raw_message}
                    message_type = payload.get("type", "message")
                    if message_type not in {"message", "ping", "page_view", "typing", "auth"}:
                        await safe_send(websocket, {"type": "system", "content": "Unsupported widget event."})
                        continue
                    if message_type == "auth":
                        continue
                    if message_type == "ping":
                        await websocket.send_json({"type": "pong"})
                        continue
                    if message_type == "typing":
                        await broadcast_to_admins(client_id, {"type": "visitor_typing", "sessionId": safe_session_id, "active": bool(payload.get("active", True)), "createdAt": datetime.now(timezone.utc).isoformat()})
                        continue
                    if message_type == "page_view":
                        try:
                            sanitized_page_url = sanitize_page_url(payload.get("pageUrl", ""))
                            sanitized_journey = sanitize_visitor_journey_entries(payload.get("visitorJourney"), fallback_page_url=sanitized_page_url, fallback_timestamp=sanitize_text(payload.get("occurredAt"), max_length=80) or None)
                            if sanitized_journey:
                                await set_visitor_journey(safe_session_id, sanitized_journey)
                            elif sanitized_page_url:
                                await set_current_page(safe_session_id, sanitized_page_url)
                            await broadcast_session_delta(client_id, safe_session_id)
                        except Exception:
                            pass
                        continue
                    user_message = ensure_safe_text_input(payload.get("message"), field_name="Widget live chat message", max_length=4000)
                    if not user_message:
                        continue
                    event_timestamp = datetime.now(timezone.utc).isoformat()
                    try:
                        rate_limited_ok = await rate_limit_websocket_message(websocket, safe_session_id, fingerprint=f"widget:{client_id}:{safe_session_id}")
                    except Exception:
                        rate_limited_ok = True
                    if not rate_limited_ok:
                        await notify_visitor(safe_session_id, {"type": "assistant", "content": "You are sending messages too fast. Please wait a moment."}, client_id=client_id)
                        continue
                    try:
                        await broadcast_to_admins(client_id, {"type": "visitor_message", "sessionId": safe_session_id, "content": user_message, "pageUrl": sanitize_page_url(payload.get("pageUrl")), "clientIp": client_ip, "createdAt": event_timestamp})
                        await broadcast_session_delta(client_id, safe_session_id)
                    except Exception:
                        pass
                    try:
                        human_mode = await get_human_mode(safe_session_id)
                        ai_pause_until = await get_ai_pause_until(safe_session_id)
                    except Exception:
                        human_mode = False
                        ai_pause_until = None
                    parsed_pause_until = parse_iso_datetime(ai_pause_until)
                    if parsed_pause_until is not None and parsed_pause_until > datetime.now(timezone.utc):
                        human_mode = True
                    if human_mode:
                        human_mode_active = True
                        try:
                            last_human_active = await get_human_last_active(safe_session_id)
                            parsed_last_human_active = parse_iso_datetime(last_human_active)
                            pause_expired = parsed_pause_until is not None and parsed_pause_until <= datetime.now(timezone.utc)
                            if pause_expired:
                                human_mode_active = False
                            if parsed_last_human_active is not None:
                                idle_seconds = (datetime.now(timezone.utc) - parsed_last_human_active).total_seconds()
                                if idle_seconds >= human_mode_idle_timeout_seconds and (pause_expired or parsed_pause_until is None):
                                    human_mode_active = False
                        except Exception:
                            pass
                        try:
                            await append_message(safe_session_id, "user", user_message, {"page_url": sanitize_page_url(payload.get("pageUrl")), "channel": "human"})
                            seen_message_id = await consume_pending_seen_admin_message(safe_session_id)
                            if seen_message_id:
                                await broadcast_to_admins(client_id, {"type": "message_status", "sessionId": safe_session_id, "clientMessageId": seen_message_id, "status": "seen", "createdAt": event_timestamp})
                        except Exception:
                            pass
                        if not socket_registry.has_admin_connections(client_id) or not human_mode_active:
                            try:
                                should_auto_resume = human_mode_auto_resume_enabled and not human_mode_active
                                if should_auto_resume:
                                    await set_human_mode(safe_session_id, False)
                                    await set_handover_request(safe_session_id, False)
                                    await release_human_owner(safe_session_id)
                                    await set_ai_pause(safe_session_id, None)
                                    auto_resume_message = "The AI assistant has resumed because the human agent was inactive."
                                    await append_message(safe_session_id, "system", auto_resume_message, {"channel": "system"})
                                    await broadcast_to_admins(client_id, {"type": "system", "sessionId": safe_session_id, "content": auto_resume_message, "createdAt": event_timestamp})
                                else:
                                    await set_handover_request(safe_session_id, True, "Human follow-up is pending.")
                                    wait_message = "A human agent has been notified and will reply shortly."
                                    await append_message(safe_session_id, "system", wait_message, {"channel": "system"})
                                    await notify_visitor(safe_session_id, {"type": "assistant", "content": wait_message, "createdAt": event_timestamp}, client_id=client_id)
                                    await broadcast_to_admins(client_id, {"type": "system", "sessionId": safe_session_id, "content": wait_message, "createdAt": event_timestamp})
                                await broadcast_session_delta(client_id, safe_session_id)
                            except Exception:
                                pass
                        else:
                            system_message = "A human agent is handling this conversation. Please wait for their reply."
                            try:
                                await append_message(safe_session_id, "system", system_message, {"channel": "system"})
                                await notify_visitor(safe_session_id, {"type": "assistant", "content": system_message, "createdAt": event_timestamp}, client_id=client_id)
                                await broadcast_to_admins(client_id, {"type": "system", "sessionId": safe_session_id, "content": system_message, "createdAt": event_timestamp})
                                await broadcast_session_delta(client_id, safe_session_id)
                            except Exception:
                                pass
                            continue
                    try:
                        await broadcast_to_admins(client_id, {"type": "assistant_typing", "sessionId": safe_session_id, "active": True, "createdAt": event_timestamp})

                        async def _emit_ai_stream(stream_payload: dict[str, object]) -> None:
                            await notify_visitor(safe_session_id, stream_payload, client_id=client_id)
                            await broadcast_to_admins(client_id, {**stream_payload, "sessionId": safe_session_id})

                        result = await generate_ai_reply(client_id=client_id, session_id=safe_session_id, user_message=user_message, page_url=sanitize_page_url(payload.get("pageUrl")), client_ip=client_ip, emit_stream=_emit_ai_stream)
                    except Exception:
                        result = {"reply": "I'm having trouble responding right now. Please try again in a moment.", "lead_captured": False, "streamed": False}
                    finally:
                        await broadcast_to_admins(client_id, {"type": "assistant_typing", "sessionId": safe_session_id, "active": False, "createdAt": datetime.now(timezone.utc).isoformat()})
                    try:
                        if not result.get("streamed"):
                            assistant_timestamp = datetime.now(timezone.utc).isoformat()
                            await notify_visitor(safe_session_id, {"type": "assistant", "content": result["reply"], "leadCaptured": result["lead_captured"], "createdAt": assistant_timestamp}, client_id=client_id)
                            await broadcast_to_admins(client_id, {"type": "assistant_message", "sessionId": safe_session_id, "content": result["reply"], "leadCaptured": result["lead_captured"], "createdAt": assistant_timestamp})
                        if result.get("handover_requested"):
                            handover_message = result.get("handover_reason") or "Visitor may need a human agent."
                            await set_handover_request(safe_session_id, True, handover_message)
                            await auto_assign_human_handoff(client_id, safe_session_id, handover_message)
                            await append_message(safe_session_id, "system", f"Handover alert: {handover_message}", {"channel": "system"})
                            await broadcast_to_admins(client_id, {"type": "handover_alert", "sessionId": safe_session_id, "content": handover_message, "createdAt": datetime.now(timezone.utc).isoformat()})
                        else:
                            await set_handover_request(safe_session_id, False)
                        await broadcast_session_delta(client_id, safe_session_id)
                    except Exception:
                        pass
                except Exception:
                    await safe_send(websocket, {"type": "assistant", "content": "I'm still connected, but something went wrong on my side. Please try again."})
        except WebSocketDisconnect:
            record_websocket_event("widget", "disconnect")
        except Exception:
            record_background_failure("widget-websocket")
        finally:
            socket_registry.unregister_visitor(safe_session_id)
            await release_websocket_slot("widget-session", safe_session_id)
            await release_websocket_slot("widget-ip", client_ip)
            try:
                session_removed = await unregister_active_session(client_id, safe_session_id)
                try:
                    await recompute_dashboard_summary_row(client_id)
                except Exception:
                    pass
                await delete_cache_values([cache_key_client_dashboard(client_id)])
                if session_removed:
                    await schedule_session_disconnect_broadcast(client_id, safe_session_id)
                else:
                    await broadcast_session_delta(client_id, safe_session_id)
            except Exception:
                pass

    @router.websocket("/ws/admin/{client_id}")
    async def admin_socket(websocket: WebSocket, client_id: str) -> None:
        try:
            ticket = extract_live_chat_ws_ticket(websocket)
            ticket_payload = decode_live_chat_ws_ticket(ticket)
            if ticket_payload["client_id"] != client_id:
                raise HTTPException(status_code=403, detail="Client mismatch.")
        except HTTPException:
            await websocket.close(code=1008)
            return
        actor_fingerprint = f"admin:{client_id}:{ticket_payload['actor_id']}"
        if not await rate_limit_websocket_connect(websocket, f"admin:{client_id}", fingerprint=actor_fingerprint):
            record_websocket_event("admin", "connect_blocked")
            return
        if not await reserve_websocket_slot("admin-client", client_id, 12):
            await websocket.close(code=1013)
            return
        await websocket.accept(subprotocol="rf-admin-v1")
        auth_role = "staff" if extract_staff_user_id_from_actor(ticket_payload.get("actor_id")) else "client"
        staff_user_id = extract_staff_user_id_from_actor(ticket_payload.get("actor_id"))
        socket_meta = {"auth_role": auth_role, "staff_user_id": staff_user_id, "actor_id": sanitize_text(ticket_payload.get("actor_id"), max_length=160) or "", "actor_label": sanitize_text(ticket_payload.get("actor_label"), max_length=160) or ""}
        socket_registry.register_admin(client_id, websocket, socket_meta)
        record_websocket_event("admin", "connect")
        if staff_user_id:
            socket_registry.register_staff_socket(staff_socket_key(client_id, staff_user_id), websocket)
            await mark_staff_online(client_id, staff_user_id, sanitize_text(ticket_payload.get("actor_label"), max_length=160) or "Staff", role="staff")
            await delete_cache_value(cache_key_live_chat_online_staff(client_id))
        try:
            await send_session_snapshot(client_id, immediate=True)
            await websocket.send_json({"type": "system", "content": "Admin live chat connected."})
        except Exception:
            pass
        try:
            while True:
                raw_message = await websocket.receive_text()
                try:
                    try:
                        ensure_websocket_message_size(raw_message)
                    except HTTPException:
                        await safe_send(websocket, {"type": "system", "content": "Message too large. Please keep it shorter."})
                        continue
                    try:
                        rate_limited_ok = await rate_limit_websocket_message(websocket, actor_fingerprint, fingerprint=actor_fingerprint)
                    except Exception:
                        rate_limited_ok = True
                    if not rate_limited_ok:
                        continue
                    try:
                        payload = json.loads(raw_message)
                    except json.JSONDecodeError:
                        await websocket.send_json({"type": "system", "content": "Invalid admin payload."})
                        continue
                    message_type = payload.get("type")
                    session_id = payload.get("sessionId")
                    if message_type == "ping":
                        if staff_user_id:
                            await mark_staff_activity(client_id, staff_user_id)
                        await websocket.send_json({"type": "pong", "createdAt": datetime.now(timezone.utc).isoformat()})
                        continue
                    if message_type == "admin_typing" and session_id:
                        if staff_user_id:
                            await ensure_staff_actor_live_chat_assignment(session_id, ticket_payload.get("actor_id"))
                            await mark_staff_activity(client_id, staff_user_id)
                        await broadcast_to_admins(client_id, {"type": "admin_typing", "sessionId": session_id, "active": bool(payload.get("active", True)), "actorId": ticket_payload["actor_id"], "actorLabel": ticket_payload.get("actor_label"), "createdAt": datetime.now(timezone.utc).isoformat()})
                        continue
                    if message_type not in {"takeover", "release", "admin_message"}:
                        await websocket.send_json({"type": "system", "content": "Unsupported admin event."})
                        continue
                    if message_type == "takeover" and session_id:
                        await check_plan_entitlement(client_id, "live_chat.takeover")
                        await ensure_live_chat_session_access(client_id, session_id)
                        await ensure_staff_actor_live_chat_assignment(session_id, ticket_payload.get("actor_id"))
                        system_message = "An agent has joined the chat."
                        event_timestamp = datetime.now(timezone.utc).isoformat()
                        if staff_user_id:
                            await assign_live_chat_session(client_id, session_id, staff_user_id=staff_user_id, staff_name=sanitize_text(ticket_payload.get("actor_label"), max_length=160) or "Staff", assigned_by_actor_id=sanitize_text(ticket_payload.get("actor_id"), max_length=160) or None)
                            await mark_staff_activity(client_id, staff_user_id)
                        await ensure_human_owner_access(session_id, ticket_payload["actor_id"], ticket_payload.get("actor_label"), allow_claim=True)
                        pause_until = (datetime.now(timezone.utc) + timedelta(seconds=live_chat_admin_pause_seconds)).isoformat()
                        await set_human_mode(session_id, True)
                        await set_handover_request(session_id, False)
                        await mark_human_activity(session_id)
                        await claim_human_owner(session_id, ticket_payload["actor_id"], ticket_payload.get("actor_label"))
                        await set_ai_pause(session_id, pause_until, actor_label=ticket_payload.get("actor_label"))
                        await append_message(session_id, "system", system_message, {"channel": "system"})
                        await notify_visitor(session_id, {"type": "assistant", "content": system_message, "createdAt": event_timestamp}, client_id=client_id)
                        await broadcast_to_admins(client_id, {"type": "system", "sessionId": session_id, "content": system_message, "createdAt": event_timestamp})
                        await broadcast_session_delta(client_id, session_id)
                    elif message_type == "release" and session_id:
                        await ensure_live_chat_session_access(client_id, session_id)
                        await ensure_staff_actor_live_chat_assignment(session_id, ticket_payload.get("actor_id"))
                        system_message = "The AI assistant has resumed the chat."
                        event_timestamp = datetime.now(timezone.utc).isoformat()
                        if staff_user_id:
                            await mark_staff_activity(client_id, staff_user_id)
                        await ensure_human_owner_access(session_id, ticket_payload["actor_id"], ticket_payload.get("actor_label"), allow_claim=False)
                        await set_human_mode(session_id, False)
                        await set_handover_request(session_id, False)
                        await release_human_owner(session_id)
                        await set_ai_pause(session_id, None, actor_label=ticket_payload.get("actor_label"))
                        await append_message(session_id, "system", system_message, {"channel": "system"})
                        await notify_visitor(session_id, {"type": "assistant", "content": system_message, "createdAt": event_timestamp}, client_id=client_id)
                        await broadcast_to_admins(client_id, {"type": "system", "sessionId": session_id, "content": system_message, "createdAt": event_timestamp})
                        await broadcast_session_delta(client_id, session_id)
                    elif message_type == "admin_message" and session_id:
                        await check_plan_entitlement(client_id, "live_chat.admin_reply")
                        message = sanitize_text(payload.get("message"), max_length=4000)
                        client_message_id = sanitize_text(payload.get("clientMessageId"), max_length=120)
                        if not message:
                            continue
                        await ensure_live_chat_session_access(client_id, session_id)
                        await ensure_staff_actor_live_chat_assignment(session_id, ticket_payload.get("actor_id"))
                        if staff_user_id:
                            await mark_staff_activity(client_id, staff_user_id)
                        await send_live_chat_admin_message(client_id, session_id, message, client_message_id=client_message_id, actor_id=ticket_payload["actor_id"], actor_label=ticket_payload.get("actor_label"))
                except Exception:
                    await safe_send(websocket, {"type": "system", "content": "Live chat hit a temporary error. Please retry."})
        except WebSocketDisconnect:
            record_websocket_event("admin", "disconnect")
        except Exception:
            record_background_failure("admin-websocket")
        finally:
            socket_meta = socket_registry.unregister_admin(client_id, websocket)
            disconnected_staff_user_id = sanitize_text(socket_meta.get("staff_user_id"), max_length=100) or ""
            if disconnected_staff_user_id:
                socket_registry.unregister_staff_socket(staff_socket_key(client_id, disconnected_staff_user_id), websocket)
                await mark_staff_offline(client_id, disconnected_staff_user_id)
                await delete_cache_value(cache_key_live_chat_online_staff(client_id))
            await release_websocket_slot("admin-client", client_id)
            try:
                await send_session_snapshot(client_id)
            except Exception:
                pass

    return router
