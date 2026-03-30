from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile


def build_business_profile_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    business_profile_owner_user_id,
    get_business_profile,
    build_business_profile_response,
    resolve_client_branding,
    list_business_profile_assets,
    count_business_profile_assets,
    serialize_business_profile_asset,
    require_workspace_owner,
    rate_limit_business_profile_image_upload,
    upload_secure_image,
    check_plan_entitlement,
    sanitize_business_profile_text,
    sanitize_brand_display_name,
    create_business_profile_history,
    upsert_business_profile,
    invalidate_client_read_caches,
    trigger_business_profile_refresh,
    create_settings_audit_entry,
    enforce_business_profile_asset_quota,
    upload_business_profile_asset,
    create_business_profile_asset,
    extract_knowledge_file,
    get_business_profile_asset,
    delete_cloudinary_asset,
    delete_business_profile_asset,
):
    router = APIRouter()

    @router.get("/api/client/business-profile", dependencies=[Depends(rate_limit_request)])
    async def read_business_profile(page: int = Query(default=1, ge=1), per_page: int = Query(default=20, ge=1, le=100), current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        owner_user_id = business_profile_owner_user_id(current_client)
        profile = await get_business_profile(current_client["client_id"], owner_user_id)
        item = await build_business_profile_response(profile, current_client["client_id"], page=page, per_page=per_page, owner_user_id=owner_user_id)
        item["branding"] = await resolve_client_branding(current_client, billing=billing, profile=profile or {})
        return {"item": item}

    @router.get("/api/client/business-profile/assets", dependencies=[Depends(rate_limit_request)])
    async def get_business_profile_assets(page: int = Query(default=1, ge=1), per_page: int = Query(default=20, ge=1, le=100), current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        owner_user_id = business_profile_owner_user_id(current_client)
        safe_page = max(1, int(page or 1))
        safe_per_page = max(1, min(int(per_page or 20), 100))
        total = await count_business_profile_assets(current_client["client_id"], owner_user_id)
        items = await list_business_profile_assets(current_client["client_id"], owner_user_id, limit=safe_per_page, offset=(safe_page - 1) * safe_per_page)
        return {"items": [serialize_business_profile_asset(item) for item in items], "page": safe_page, "per_page": safe_per_page, "total": total, "total_pages": max(1, (total + safe_per_page - 1) // safe_per_page)}

    @router.put("/api/client/business-profile", dependencies=[Depends(rate_limit_request)])
    async def save_business_profile(
        request: Request,
        current_client: dict = Depends(get_current_client),
        admin_name: str | None = Form(default=None),
        whatsapp_number: str | None = Form(default=None),
        office_address: str | None = Form(default=None),
        support_email: str | None = Form(default=None),
        bank_account_number: str | None = Form(default=None),
        ifsc_code: str | None = Form(default=None),
        bank_name: str | None = Form(default=None),
        upi_id: str | None = Form(default=None),
        brand_display_name: str | None = Form(default=None),
        qr_code_image: UploadFile | None = File(default=None),
        business_logo: UploadFile | None = File(default=None),
        brand_favicon: UploadFile | None = File(default=None),
    ) -> dict:
        require_workspace_owner(current_client)
        billing = await ensure_client_access(current_client)
        owner_user_id = business_profile_owner_user_id(current_client)
        existing_profile = await get_business_profile(current_client["client_id"], owner_user_id) or {}
        qr_image_url = existing_profile.get("qr_image_url")
        logo_image_url = existing_profile.get("logo_image_url")
        favicon_image_url = existing_profile.get("favicon_image_url")
        current_brand_display_name = existing_profile.get("brand_display_name")
        updated_fields: list[str] = []
        image_upload_count = int(qr_code_image is not None) + int(business_logo is not None) + int(brand_favicon is not None)
        if image_upload_count:
            await rate_limit_business_profile_image_upload(request, client_id=current_client["client_id"], owner_user_id=owner_user_id, count=image_upload_count)
        if qr_code_image is not None:
            qr_image_url = await upload_secure_image(qr_code_image, current_client["client_id"], "payment")
            updated_fields.append("qr_code_image")
        if business_logo is not None:
            await check_plan_entitlement(current_client["client_id"], "branding.custom_logo", billing=billing)
            logo_image_url = await upload_secure_image(business_logo, current_client["client_id"], "branding")
            updated_fields.append("business_logo")
        if brand_favicon is not None:
            await check_plan_entitlement(current_client["client_id"], "branding.custom_favicon", billing=billing)
            favicon_image_url = await upload_secure_image(brand_favicon, current_client["client_id"], "branding")
            updated_fields.append("brand_favicon")
        sanitized_admin_name = sanitize_business_profile_text(admin_name, field_name="Admin name", max_length=120)
        sanitized_whatsapp_number = sanitize_business_profile_text(whatsapp_number, field_name="WhatsApp number", max_length=40)
        sanitized_office_address = sanitize_business_profile_text(office_address, field_name="Office address", max_length=500)
        sanitized_support_email = sanitize_business_profile_text(support_email, field_name="Support email", max_length=255)
        sanitized_bank_account_number = sanitize_business_profile_text(bank_account_number, field_name="Bank account number", max_length=80)
        sanitized_ifsc_code = sanitize_business_profile_text(ifsc_code, field_name="IFSC code", max_length=30)
        sanitized_bank_name = sanitize_business_profile_text(bank_name, field_name="Bank name", max_length=120)
        sanitized_upi_id = sanitize_business_profile_text(upi_id, field_name="UPI ID", max_length=120)
        sanitized_brand_display_name = sanitize_brand_display_name(brand_display_name)
        if sanitized_brand_display_name is not None:
            await check_plan_entitlement(current_client["client_id"], "branding.custom_name", billing=billing)
            current_brand_display_name = sanitized_brand_display_name
            updated_fields.append("brand_display_name")
        for field_name, value in (("admin_name", sanitized_admin_name), ("whatsapp_number", sanitized_whatsapp_number), ("office_address", sanitized_office_address), ("support_email", sanitized_support_email), ("bank_account_number", sanitized_bank_account_number), ("ifsc_code", sanitized_ifsc_code), ("bank_name", sanitized_bank_name), ("upi_id", sanitized_upi_id)):
            if value is not None:
                updated_fields.append(field_name)
        if existing_profile:
            await create_business_profile_history(current_client["client_id"], owner_user_id, existing_profile, changed_by_user_id=owner_user_id, change_reason="profile_update")
        profile = await upsert_business_profile(
            current_client["client_id"], owner_user_id, admin_name=sanitized_admin_name, whatsapp_number=sanitized_whatsapp_number, office_address=sanitized_office_address,
            support_email=sanitized_support_email, bank_account_number=sanitized_bank_account_number, ifsc_code=sanitized_ifsc_code, bank_name=sanitized_bank_name,
            upi_id=sanitized_upi_id, qr_image_url=qr_image_url, logo_image_url=logo_image_url, brand_display_name=current_brand_display_name, favicon_image_url=favicon_image_url,
        )
        if not profile:
            raise HTTPException(status_code=500, detail="Unable to save business profile.")
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"), include_widget=True)
        queued = await trigger_business_profile_refresh(current_client, reason="profile_update")
        await create_settings_audit_entry(current_client, "settings.business_profile.updated", f"Updated business profile fields: {', '.join(dict.fromkeys(updated_fields)) or 'no fields'}")
        profile_item = await build_business_profile_response(profile, current_client["client_id"], owner_user_id=owner_user_id)
        profile_item["branding"] = await resolve_client_branding(current_client, billing=billing, profile=profile or {})
        return {"item": profile_item, "status": "queued" if queued else "processing", "synced_chunks": 0, "warning": "Business profile AI sync queued in the background."}

    @router.post("/api/client/business-profile/assets", dependencies=[Depends(rate_limit_request)])
    async def upload_business_profile_asset_route(request: Request, current_client: dict = Depends(get_current_client), file: UploadFile = File(...), description: str | None = Form(default=None)) -> dict:
        await ensure_client_access(current_client)
        owner_user_id = business_profile_owner_user_id(current_client)
        await enforce_business_profile_asset_quota(current_client["client_id"], owner_user_id)
        safe_description = sanitize_business_profile_text(description, field_name="Reference description", max_length=2000)
        if (file.content_type or "").lower().strip() in {"image/jpeg", "image/png", "image/webp", "image/gif"}:
            await rate_limit_business_profile_image_upload(request, client_id=current_client["client_id"], owner_user_id=owner_user_id, count=1)
        asset_url, content_type, safe_filename, file_bytes = await upload_business_profile_asset(file, current_client["client_id"])
        extracted_text = ""
        asset_type = "image" if content_type in {"image/jpeg", "image/png", "image/webp", "image/gif"} else "pdf"
        if content_type == "application/pdf":
            try:
                extracted_payload = extract_knowledge_file(file_bytes, safe_filename, content_type)
                extracted_text = sanitize_business_profile_text(extracted_payload.get("text"), field_name="Extracted PDF text", max_length=120000) or ""
            except ValueError:
                extracted_text = ""
        created_asset = await create_business_profile_asset(current_client["client_id"], owner_user_id, asset_url=asset_url, asset_type=asset_type, content_type=content_type, original_name=safe_filename, description=safe_description, extracted_text=extracted_text)
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
        queued = await trigger_business_profile_refresh(current_client, reason="asset_upload")
        await create_settings_audit_entry(current_client, "settings.business_profile.asset_uploaded", f"Uploaded business profile asset: {safe_filename}")
        return {
            "asset": serialize_business_profile_asset(created_asset or {}),
            "media_assets": [serialize_business_profile_asset(item) for item in await list_business_profile_assets(current_client["client_id"], owner_user_id, limit=20)],
            "status": "queued" if queued else "processing",
            "synced_chunks": 0,
            "warning": "Reference file queued for AI sync in the background.",
        }

    @router.delete("/api/client/business-profile/assets/{asset_id}", dependencies=[Depends(rate_limit_request)])
    async def remove_business_profile_asset_route(asset_id: str, current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        owner_user_id = business_profile_owner_user_id(current_client)
        existing_asset = await get_business_profile_asset(current_client["client_id"], owner_user_id, asset_id)
        if existing_asset is None:
            raise HTTPException(status_code=404, detail="Reference file not found.")
        deleted_from_cloudinary = await delete_cloudinary_asset(str(existing_asset.get("asset_url") or ""), content_type=str(existing_asset.get("content_type") or ""))
        if not deleted_from_cloudinary:
            raise HTTPException(status_code=502, detail="Remote asset cleanup failed.")
        deleted_asset = await delete_business_profile_asset(current_client["client_id"], owner_user_id, asset_id)
        if deleted_asset is None:
            raise HTTPException(status_code=500, detail="Reference file was cleaned remotely but could not be removed from the database.")
        await invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
        queued = await trigger_business_profile_refresh(current_client, reason="asset_delete")
        await create_settings_audit_entry(current_client, "settings.business_profile.asset_deleted", f"Deleted business profile asset: {sanitize_business_profile_text(deleted_asset.get('original_name'), field_name='Original name', max_length=255) or asset_id}")
        return {"status": "deleted", "asset_id": asset_id, "media_assets": [serialize_business_profile_asset(item) for item in await list_business_profile_assets(current_client["client_id"], owner_user_id, limit=20)], "sync_status": "queued" if queued else "processing", "synced_chunks": 0, "warning": "AI sync queued in the background after delete."}

    return router
