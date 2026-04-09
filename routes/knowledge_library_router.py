from fastapi import APIRouter, Depends, HTTPException, Query


def build_knowledge_library_router(
    *,
    get_current_admin,
    rate_limit_request,
    ensure_admin_access,
    get_or_set_json_cache,
    cache_key_knowledge_overview,
    read_cache_short_ttl_seconds: int,
    load_knowledge_overview,
    cache_key_internal_sops,
    list_internal_sop_chunks,
    InternalSopPayload,
    sanitize_internal_sop_text,
    normalize_internal_sop_priority,
    normalize_internal_sop_expiry,
    build_internal_sop_source,
    enforce_knowledge_quota,
    enqueue_knowledge_embed_job,
    invalidate_client_read_caches,
    list_manual_knowledge_chunks,
    cache_key_manual_knowledge,
    list_file_knowledge_chunks,
    list_reply_rules,
    create_reply_rule,
    update_reply_rule,
    delete_reply_rule,
    get_reply_rule,
    update_reply_behavior_settings,
    get_widget_preferences,
    ReplyRulePayload,
    ReplyBehaviorPayload,
    get_client_pdf_quota_snapshot,
    build_pdf_quota_payload,
    KnowledgeChunkPayload,
    get_manual_knowledge_chunk,
    update_knowledge_chunk_for_client,
    update_knowledge_record,
    record_knowledge_activity,
    delete_knowledge_record,
    delete_knowledge_chunk_for_client,
    recompute_knowledge_summary,
    load_knowledge_chunks,
    get_knowledge_chunk,
    clean_knowledge_chunk_text,
    get_internal_sop_chunk,
    delete_knowledge_chunk,
    validate_admin_text,
    sanitize_manual_knowledge_text,
):
    router = APIRouter()

    @router.get("/api/admin/knowledge/overview", dependencies=[Depends(rate_limit_request)])
    async def get_knowledge_overview(current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        return await get_or_set_json_cache(
            cache_key_knowledge_overview(current_admin["client_id"]),
            read_cache_short_ttl_seconds,
            lambda: load_knowledge_overview(current_admin["client_id"]),
        )

    @router.get("/api/admin/knowledge/internal-sops", dependencies=[Depends(rate_limit_request)])
    async def get_internal_sops(page: int = Query(default=1, ge=1), per_page: int = Query(default=10, ge=1, le=50), search: str | None = Query(default=None), current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        return await get_or_set_json_cache(
            f"{cache_key_internal_sops(current_admin['client_id'], page, per_page)}:{validate_admin_text(search, field_name='Search', max_length=120) or ''}",
            read_cache_short_ttl_seconds,
            lambda: list_internal_sop_chunks(current_admin["client_id"], page=page, per_page=per_page, search=search),
        )

    @router.post("/api/admin/knowledge/internal-sops", dependencies=[Depends(rate_limit_request)])
    async def save_internal_sop(payload: InternalSopPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        safe_title = sanitize_internal_sop_text(payload.title, field_name="SOP title", max_length=180)
        safe_details = sanitize_internal_sop_text(payload.details, field_name="SOP details", max_length=12000)
        safe_category = sanitize_internal_sop_text(payload.category or "General", field_name="SOP category", max_length=120)
        safe_priority = normalize_internal_sop_priority(payload.priority)
        safe_expiry = normalize_internal_sop_expiry(payload.expiry_date)
        combined_text = f"SOP Title: {safe_title}\n\n{safe_details}"
        await enforce_knowledge_quota(current_admin["client_id"], combined_text)
        queued = enqueue_knowledge_embed_job(
            client_id=current_admin["client_id"],
            phone_number=current_admin.get("phone_number"),
            text=combined_text,
            source=build_internal_sop_source(safe_title),
            source_type="internal_sop",
            extra_metadata={"sop_title": safe_title, "sop_category": safe_category, "sop_priority": safe_priority, "sop_expires_at": safe_expiry},
        )
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"status": "queued" if queued else "processing", "source_label": safe_title, "source_type": "internal_sop", "indexed_chunks": 0, "priority": safe_priority, "category": safe_category, "expiry_date": safe_expiry, "warning": "Internal SOP queued for AI sync in the background."}

    @router.get("/api/admin/knowledge/manual", dependencies=[Depends(rate_limit_request)])
    async def get_manual_knowledge(page: int = Query(default=1, ge=1), per_page: int = Query(default=10, ge=1, le=50), search: str | None = Query(default=None), current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        normalized_search = validate_admin_text(search, field_name="Search", max_length=120) or ""
        return await get_or_set_json_cache(
            f"{cache_key_manual_knowledge(current_admin['client_id'], page, per_page)}:{normalized_search}",
            read_cache_short_ttl_seconds,
            lambda: list_manual_knowledge_chunks(current_admin["client_id"], page=page, per_page=per_page, search=search),
        )

    @router.get("/api/admin/knowledge/files", dependencies=[Depends(rate_limit_request)])
    async def get_file_knowledge(page: int = Query(default=1, ge=1), per_page: int = Query(default=10, ge=1, le=50), search: str | None = Query(default=None), current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        items_payload = await list_file_knowledge_chunks(current_admin["client_id"], page=page, per_page=per_page, search=search)
        quota_snapshot = await get_client_pdf_quota_snapshot(current_admin["client_id"])
        return {**items_payload, "quota": build_pdf_quota_payload(quota_snapshot)}

    @router.get("/api/admin/knowledge/reply-rules", dependencies=[Depends(rate_limit_request)])
    async def get_reply_rule_items(page: int = Query(default=1, ge=1), per_page: int = Query(default=10, ge=1, le=50), search: str | None = Query(default=None), current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        return await list_reply_rules(current_admin["client_id"], page=page, per_page=per_page, search=search)

    @router.post("/api/admin/knowledge/reply-rules", dependencies=[Depends(rate_limit_request)])
    async def save_reply_rule(payload: ReplyRulePayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        item = await create_reply_rule(
            current_admin["client_id"],
            trigger_text=validate_admin_text(payload.trigger_text, field_name="Rule trigger", max_length=300),
            reply_text=sanitize_manual_knowledge_text(payload.reply_text, field_name="Rule reply", max_length=6000),
            match_type=payload.match_type,
            category=validate_admin_text(payload.category, field_name="Rule category", max_length=120) or "General",
            priority=payload.priority,
        )
        if not item:
            raise HTTPException(status_code=400, detail="Unable to save reply rule.")
        await record_knowledge_activity(current_admin["client_id"], activity_type="Reply Rule", source_label=item.get("trigger_text"), body="Reply rule created.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"item": item}

    @router.put("/api/admin/knowledge/reply-rules/{rule_id}", dependencies=[Depends(rate_limit_request)])
    async def save_reply_rule_item(rule_id: str, payload: ReplyRulePayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        existing = await get_reply_rule(current_admin["client_id"], rule_id)
        if not existing:
            raise HTTPException(status_code=404, detail="Reply rule not found.")
        item = await update_reply_rule(
            current_admin["client_id"],
            rule_id,
            trigger_text=validate_admin_text(payload.trigger_text, field_name="Rule trigger", max_length=300),
            reply_text=sanitize_manual_knowledge_text(payload.reply_text, field_name="Rule reply", max_length=6000),
            match_type=payload.match_type,
            category=validate_admin_text(payload.category, field_name="Rule category", max_length=120) or "General",
            priority=payload.priority,
        )
        if not item:
            raise HTTPException(status_code=404, detail="Reply rule not found.")
        await record_knowledge_activity(current_admin["client_id"], activity_type="Reply Rule", source_label=item.get("trigger_text"), body="Reply rule updated.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"item": item}

    @router.delete("/api/admin/knowledge/reply-rules/{rule_id}", dependencies=[Depends(rate_limit_request)])
    async def remove_reply_rule(rule_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        deleted = await delete_reply_rule(current_admin["client_id"], rule_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Reply rule not found.")
        await record_knowledge_activity(current_admin["client_id"], activity_type="Reply Rule", source_label=deleted.get("trigger_text"), body="Reply rule deleted.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"status": "deleted"}

    @router.get("/api/admin/knowledge/reply-settings", dependencies=[Depends(rate_limit_request)])
    async def get_reply_settings(current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        widget_preferences = await get_widget_preferences(current_admin["client_id"]) or {}
        return {
            "fallback_reply": validate_admin_text(widget_preferences.get("manual_fallback_reply"), field_name="Fallback reply", max_length=1000) or "",
            "no_match_handover": bool(widget_preferences.get("manual_no_match_handover")),
        }

    @router.put("/api/admin/knowledge/reply-settings", dependencies=[Depends(rate_limit_request)])
    async def save_reply_settings(payload: ReplyBehaviorPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        item = await update_reply_behavior_settings(
            current_admin["client_id"],
            fallback_reply=validate_admin_text(payload.fallback_reply, field_name="Fallback reply", max_length=1000),
            no_match_handover=payload.no_match_handover,
        )
        await record_knowledge_activity(current_admin["client_id"], activity_type="Reply Settings", source_label="Rule Center", body="Reply behavior settings updated.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {
            "fallback_reply": validate_admin_text((item or {}).get("manual_fallback_reply"), field_name="Fallback reply", max_length=1000) or "",
            "no_match_handover": bool((item or {}).get("manual_no_match_handover")),
        }

    @router.put("/api/admin/knowledge/manual/{chunk_id}", dependencies=[Depends(rate_limit_request)])
    async def save_manual_knowledge_chunk(chunk_id: str, payload: KnowledgeChunkPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        chunk = await get_manual_knowledge_chunk(current_admin["client_id"], chunk_id)
        if not chunk:
            raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
        updated_chunk = await update_knowledge_chunk_for_client(
            current_admin["client_id"],
            chunk_id,
            source_url=validate_admin_text(payload.source_url, field_name="Source URL", max_length=1000),
            chunk_text=sanitize_manual_knowledge_text(payload.chunk_text, field_name="Chunk text", max_length=6000),
        )
        if not updated_chunk:
            raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
        vector_synced = await update_knowledge_record(updated_chunk)
        await record_knowledge_activity(current_admin["client_id"], activity_type="Manual Knowledge", source_label=updated_chunk.get("source_url"), body="Manual knowledge entry updated.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"item": updated_chunk, "vector_synced": vector_synced}

    @router.delete("/api/admin/knowledge/manual/{chunk_id}", dependencies=[Depends(rate_limit_request)])
    async def remove_manual_knowledge_chunk(chunk_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        chunk = await get_manual_knowledge_chunk(current_admin["client_id"], chunk_id)
        if not chunk:
            raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
        vector_deleted = await delete_knowledge_record(chunk_id)
        deleted = await delete_knowledge_chunk_for_client(current_admin["client_id"], chunk_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
        await recompute_knowledge_summary(current_admin["client_id"])
        await record_knowledge_activity(current_admin["client_id"], activity_type="Manual Knowledge", source_label=deleted.get("source_url"), body="Manual knowledge entry deleted.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"status": "deleted", "vector_deleted": vector_deleted}

    @router.get("/api/admin/knowledge/chunks", dependencies=[Depends(rate_limit_request)])
    async def get_knowledge_chunks(page: int = Query(default=1, ge=1), per_page: int = Query(default=25, ge=1, le=100), current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        return await load_knowledge_chunks(current_admin["client_id"], page, per_page)

    @router.put("/api/admin/knowledge/chunks/{chunk_id}", dependencies=[Depends(rate_limit_request)])
    async def save_knowledge_chunk(chunk_id: str, payload: KnowledgeChunkPayload, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        chunk = await get_knowledge_chunk(chunk_id)
        if not chunk or chunk.get("client_id") != current_admin["client_id"]:
            raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
        updated_chunk = await update_knowledge_chunk_for_client(
            current_admin["client_id"],
            chunk_id,
            source_url=validate_admin_text(payload.source_url, field_name="Source URL", max_length=1000),
            chunk_text=clean_knowledge_chunk_text(payload.chunk_text),
        )
        if not updated_chunk:
            raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
        vector_synced = await update_knowledge_record(updated_chunk)
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"item": updated_chunk, "vector_synced": vector_synced}

    @router.delete("/api/admin/knowledge/internal-sops/{chunk_id}", dependencies=[Depends(rate_limit_request)])
    async def remove_internal_sop(chunk_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        chunk = await get_internal_sop_chunk(current_admin["client_id"], chunk_id)
        if not chunk:
            raise HTTPException(status_code=404, detail="Internal SOP not found.")
        vector_deleted = await delete_knowledge_record(chunk_id)
        await delete_knowledge_chunk(chunk_id)
        await recompute_knowledge_summary(current_admin["client_id"])
        await record_knowledge_activity(current_admin["client_id"], activity_type="Internal SOP", source_label=chunk.get("sop_title") or chunk.get("source_url"), body="Internal SOP deleted.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"status": "deleted", "vector_deleted": vector_deleted}

    @router.delete("/api/admin/knowledge/chunks/{chunk_id}", dependencies=[Depends(rate_limit_request)])
    async def remove_knowledge_chunk(chunk_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        chunk = await get_knowledge_chunk(chunk_id)
        if not chunk or chunk.get("client_id") != current_admin["client_id"]:
            raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
        vector_deleted = await delete_knowledge_record(chunk_id)
        deleted_chunk = await delete_knowledge_chunk_for_client(current_admin["client_id"], chunk_id)
        await recompute_knowledge_summary(current_admin["client_id"])
        await record_knowledge_activity(current_admin["client_id"], activity_type="Knowledge", source_label=(deleted_chunk or chunk).get("source_url"), body="Knowledge item deleted.")
        await invalidate_client_read_caches(current_admin["client_id"], phone_number=current_admin.get("phone_number"))
        return {"status": "deleted", "vector_deleted": vector_deleted}

    return router
