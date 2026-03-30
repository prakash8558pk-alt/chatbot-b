from fastapi import APIRouter, Depends, HTTPException


def build_settings_integrations_widget_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    IntegrationPayload,
    WidgetSettingsPayload,
    check_plan_entitlement,
    ensure_revision_match,
    client_settings_revision,
    update_integrations,
    ensure_safe_outbound_webhook_url,
    normalize_domain,
    invalidate_client_read_caches,
    create_settings_audit_entry,
    serialize_client,
    get_widget_preferences,
    widget_settings_revision,
    update_widget_settings,
    validate_admin_text,
):
    router = APIRouter()

    @router.put("/api/client/integrations", dependencies=[Depends(rate_limit_request)])
    async def save_integrations(payload: IntegrationPayload, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "integrations.api", billing=billing)
        ensure_revision_match(payload.revision, client_settings_revision(current_client), section_name="Integration settings")
        updated_client = await update_integrations(
            current_client["client_id"],
            ensure_safe_outbound_webhook_url(payload.crm_webhook_url, field_name="CRM webhook URL"),
            ensure_safe_outbound_webhook_url(payload.google_sheets_webhook_url, field_name="Google Sheets webhook URL"),
        )
        if not updated_client:
            raise HTTPException(status_code=404, detail="Client not found.")
        await invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"))
        domains: list[str] = []
        crm_domain = normalize_domain(payload.crm_webhook_url or "")
        sheets_domain = normalize_domain(payload.google_sheets_webhook_url or "")
        if crm_domain:
            domains.append(f"crm={crm_domain}")
        if sheets_domain:
            domains.append(f"sheets={sheets_domain}")
        note = f"Updated integration destinations: {', '.join(domains)}" if domains else "Updated integration destinations."
        await create_settings_audit_entry(current_client, "settings.integrations.updated", note)
        return await serialize_client(updated_client)

    @router.put("/api/client/widget-settings", dependencies=[Depends(rate_limit_request)])
    async def save_widget_config(payload: WidgetSettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
        widget_preferences = await get_widget_preferences(current_client["client_id"]) or {}
        ensure_revision_match(payload.revision, widget_settings_revision(widget_preferences, current_client), section_name="Widget settings")
        updated_client = await update_widget_settings(
            client_id=current_client["client_id"],
            widget_color=payload.widget_color,
            widget_welcome_msg=validate_admin_text(payload.widget_welcome_msg, field_name="Widget welcome message", max_length=300),
            widget_teaser_mode=payload.widget_teaser_mode,
            widget_teaser_title=validate_admin_text(payload.widget_teaser_title, field_name="Widget teaser title", max_length=120),
            widget_teaser_text=validate_admin_text(payload.widget_teaser_text, field_name="Widget teaser text", max_length=240),
            widget_welcome_mode=payload.widget_welcome_mode,
            widget_allowed_domains=payload.widget_allowed_domains,
            health_monitor_enabled=payload.health_monitor_enabled,
        )
        if not updated_client:
            raise HTTPException(status_code=404, detail="Client not found.")
        await invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
        await create_settings_audit_entry(current_client, "settings.widget.updated", "Updated widget fields: color, welcome_msg, teaser_mode, teaser_title, teaser_text, welcome_mode, allowed_domains, health_monitor_enabled")
        return await serialize_client(updated_client)

    return router
