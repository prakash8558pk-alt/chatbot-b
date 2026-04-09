from fastapi import APIRouter, Depends, HTTPException, Request


def build_settings_persona_router(
    *,
    get_current_admin,
    rate_limit_request,
    PersonaPayload,
    PersonaGeneratePayload,
    PersonaPreviewPayload,
    update_persona_settings,
    validate_admin_text,
    set_cache_value,
    delete_cache_value,
    cache_ttl_seconds: int,
    invalidate_client_read_caches,
    serialize_admin_profile,
    rate_limit_persona_generation_request,
    generate_persona_blueprint_from_website,
    generate_persona_preview,
):
    router = APIRouter()

    @router.get("/api/admin/persona/bootstrap", dependencies=[Depends(rate_limit_request)])
    async def persona_bootstrap(current_admin: dict = Depends(get_current_admin)) -> dict:
        serialized_client = await serialize_admin_profile(current_admin)
        return {
            "admin_id": serialized_client.get("admin_id")
            or serialized_client.get("client_id")
            or current_admin.get("admin_id")
            or current_admin.get("client_id"),
            "client_id": serialized_client.get("client_id") or current_admin.get("client_id"),
            "system_prompt": serialized_client.get("system_prompt") or "",
            "tone": serialized_client.get("tone") or "professional",
            "guardrails": serialized_client.get("guardrails") or "",
            "settings_revision": serialized_client.get("settings_revision") or "legacy",
        }

    @router.put("/api/admin/persona", dependencies=[Depends(rate_limit_request)])
    async def save_persona(payload: PersonaPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        updated_client = await update_persona_settings(
            client_id=current_admin["client_id"],
            system_prompt=validate_admin_text(payload.system_prompt, field_name="System prompt", max_length=4000) or "You are a helpful AI assistant.",
            tone=validate_admin_text(payload.tone, field_name="Tone", max_length=50) or "professional",
            guardrails=validate_admin_text(payload.guardrails, field_name="Guardrails", max_length=1000),
        )
        if not updated_client:
            raise HTTPException(status_code=404, detail="Admin not found.")
        cache_key = f"system_prompt_{current_admin['client_id']}"
        if updated_client.get("system_prompt"):
            await set_cache_value(cache_key, updated_client["system_prompt"], cache_ttl_seconds)
        else:
            await delete_cache_value(cache_key)
        await invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"))
        return await serialize_admin_profile(updated_client)

    @router.post("/api/admin/persona/generate", dependencies=[Depends(rate_limit_request)])
    async def generate_persona(payload: PersonaGeneratePayload, request: Request, current_admin: dict = Depends(get_current_admin)) -> dict:
        request.state.client_id = current_admin["client_id"]
        await rate_limit_persona_generation_request(request)
        return await generate_persona_blueprint_from_website(validate_admin_text(payload.url, field_name="Website URL", max_length=1000) or "")

    @router.post("/api/admin/persona/preview", dependencies=[Depends(rate_limit_request)])
    async def preview_persona(payload: PersonaPreviewPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        reply = await generate_persona_preview(
            current_admin["client_id"],
            validate_admin_text(payload.message, field_name="Preview message", max_length=1000) or "",
            system_prompt=validate_admin_text(payload.system_prompt, field_name="System prompt", max_length=4000) or "You are a helpful AI assistant.",
            tone=validate_admin_text(payload.tone, field_name="Tone", max_length=50) or "professional",
            guardrails=validate_admin_text(payload.guardrails, field_name="Guardrails", max_length=1000),
        )
        return {"reply": reply}

    return router
