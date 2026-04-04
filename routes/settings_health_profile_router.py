from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query


def build_settings_health_profile_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    startup_ready,
    get_startup_error,
    chat_memory_redis,
    get_realtime_mode,
    scheduler,
    get_crm_delivery_stats,
    get_knowledge_sync_stats,
    get_whatsapp_account,
    validate_admin_text,
    SettingsPayload,
    AccountSettingsPayload,
    ensure_revision_match,
    client_settings_revision,
    update_client_profile,
    invalidate_client_read_caches,
    create_settings_audit_entry,
    serialize_client,
    cache_key_client_me,
    get_or_set_json_cache_distributed,
    apply_client_account_settings,
    revoke_client_auth_access,
):
    router = APIRouter()

    async def build_settings_health_item(current_client: dict) -> dict:
        whatsapp_account = await get_whatsapp_account(current_client["client_id"])
        return {
            "startup_ready": startup_ready.is_set(),
            "startup_error": validate_admin_text(get_startup_error(), field_name="Startup error", max_length=300) or None,
            "redis_configured": chat_memory_redis is not None,
            "realtime_backend": get_realtime_mode(),
            "scheduler_running": scheduler.running,
            "crm_delivery": get_crm_delivery_stats(),
            "knowledge_sync": get_knowledge_sync_stats(),
            "whatsapp_connected": bool(
                whatsapp_account
                and (validate_admin_text(whatsapp_account.get("connection_status"), field_name="WA status", max_length=40) or "").lower() == "connected"
            ),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }

    @router.get("/api/client/settings/bootstrap", dependencies=[Depends(rate_limit_request)])
    async def get_settings_bootstrap(
        include_health: bool = Query(False),
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        client_id = current_client["client_id"]

        async def load_client() -> dict:
            return await serialize_client(current_client)

        client_payload = await get_or_set_json_cache_distributed(
            cache_key_client_me(client_id),
            60,
            load_client,
            lock_timeout_ms=5000,
        )
        item = {"client": client_payload}
        if include_health:
            item["health"] = await build_settings_health_item(current_client)
        return item

    @router.get("/api/client/settings/health", dependencies=[Depends(rate_limit_request)])
    async def get_settings_health(current_client: dict = Depends(get_current_client)) -> dict:
        return {"item": await build_settings_health_item(current_client)}

    @router.put("/api/client/settings", dependencies=[Depends(rate_limit_request)])
    async def save_settings(payload: SettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
        ensure_revision_match(payload.revision, client_settings_revision(current_client), section_name="Profile settings")
        updated_client = await update_client_profile(
            client_id=current_client["client_id"],
            business_name=validate_admin_text(payload.business_name, field_name="Business name", max_length=200) or current_client["business_name"],
            phone=validate_admin_text(payload.phone, field_name="Phone", max_length=40),
            telegram_chat_id=validate_admin_text(payload.telegram_chat_id, field_name="Telegram chat ID", max_length=100),
        )
        if not updated_client:
            raise HTTPException(status_code=404, detail="Client not found.")
        await invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
        changed_fields = ["business_name"]
        if payload.phone is not None:
            changed_fields.append("phone")
        if payload.telegram_chat_id is not None:
            changed_fields.append("telegram_chat_id")
        await create_settings_audit_entry(current_client, "settings.profile.updated", f"Updated fields: {', '.join(changed_fields)}")
        return await serialize_client(updated_client)

    @router.put("/api/client/settings/account", dependencies=[Depends(rate_limit_request)])
    async def save_account_settings(payload: AccountSettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        updated_client, changed_fields = await apply_client_account_settings(payload, current_client)
        reauth_required = False
        if changed_fields:
            revoked_client = await revoke_client_auth_access(updated_client["client_id"], revoke_reason="credentials_updated")
            if revoked_client:
                updated_client = revoked_client
            reauth_required = True
            await invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
            await create_settings_audit_entry(current_client, "settings.account.updated", f"Updated account access fields: {', '.join(changed_fields)}")
        serialized_client = await serialize_client(updated_client)
        serialized_client["reauth_required"] = reauth_required
        return serialized_client

    return router
