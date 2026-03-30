import json

from fastapi import APIRouter, Depends, HTTPException, Request


def build_knowledge_ingest_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    check_plan_entitlement,
    get_client_pdf_quota_snapshot,
    count_used_pdf_sources,
    ensure_request_size_within_limit,
    max_knowledge_request_bytes: int,
    coerce_uploaded_file,
    validate_admin_text,
    sanitize_manual_knowledge_text,
    inspect_pdf_training_payload,
    reserve_client_pdf_quota,
    extract_pdf_training_payload,
    refund_client_pdf_quota,
    truncate_knowledge_text_to_chunk_budget,
    max_knowledge_chunks_per_upload: int,
    enforce_knowledge_quota,
    enqueue_knowledge_embed_job,
    build_pdf_quota_payload,
):
    router = APIRouter()

    @router.post("/api/client/knowledge", dependencies=[Depends(rate_limit_request)])
    async def upload_knowledge(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        ensure_request_size_within_limit(request, max_bytes=max_knowledge_request_bytes)
        uploaded_file = None
        raw_text = None
        raw_source_url = None
        content_type = (request.headers.get("content-type") or "").strip().lower()
        content_length_header = (request.headers.get("content-length") or "").strip()
        body_size_untrusted = not content_length_header.isdigit()
        if content_type.startswith("application/json"):
            raw_body = await request.body()
            if body_size_untrusted:
                ensure_request_size_within_limit(request, max_bytes=max_knowledge_request_bytes, raw_body=raw_body)
            try:
                payload = json.loads(raw_body.decode("utf-8", errors="ignore")) if raw_body.strip() else {}
            except Exception:
                payload = {}
            if isinstance(payload, dict):
                raw_text = payload.get("text") if isinstance(payload.get("text"), str) else None
                raw_source_url = payload.get("source_url") if isinstance(payload.get("source_url"), str) else None
        elif content_type.startswith("multipart/form-data"):
            if body_size_untrusted:
                raw_body = await request.body()
                ensure_request_size_within_limit(request, max_bytes=max_knowledge_request_bytes, raw_body=raw_body)
            try:
                form = await request.form()
            except Exception:
                form = None
            if form is not None:
                uploaded_file = coerce_uploaded_file(form.get("file"))
                form_text = form.get("text")
                form_source_url = form.get("source_url")
                raw_text = form_text if isinstance(form_text, str) else None
                raw_source_url = form_source_url if isinstance(form_source_url, str) else None
        else:
            raw_body = await request.body()
            ensure_request_size_within_limit(request, max_bytes=max_knowledge_request_bytes, raw_body=raw_body)
            body_preview = raw_body.lstrip()
            if body_preview.startswith((b"{", b"[")):
                try:
                    payload = json.loads(raw_body.decode("utf-8", errors="ignore")) if raw_body.strip() else {}
                except Exception:
                    payload = {}
                if isinstance(payload, dict):
                    raw_text = payload.get("text") if isinstance(payload.get("text"), str) else None
                    raw_source_url = payload.get("source_url") if isinstance(payload.get("source_url"), str) else None
            else:
                try:
                    form = await request.form()
                except Exception:
                    form = None
                if form is not None:
                    uploaded_file = coerce_uploaded_file(form.get("file"))
                    form_text = form.get("text")
                    form_source_url = form.get("source_url")
                    raw_text = form_text if isinstance(form_text, str) else None
                    raw_source_url = form_source_url if isinstance(form_source_url, str) else None
        asset_url = validate_admin_text(raw_source_url, field_name="Source URL", max_length=1000) or ""
        extracted_text = sanitize_manual_knowledge_text(raw_text, field_name="Knowledge text", max_length=20000) if raw_text is not None else ""
        source_type = "manual"
        source_label = asset_url or "manual-entry"
        uploaded_filename = None
        upload_warnings: list[str] = []
        quota_snapshot = await get_client_pdf_quota_snapshot(current_client["client_id"])
        updated_quota_snapshot = quota_snapshot
        charged_text_pages = 0
        charged_ocr_pages = 0
        quota_usage = {"text_processed": 0, "ocr_processed": 0, "text_skipped": 0, "ocr_skipped": 0, "total_pages": 0, "processed_pages": 0}
        if not (raw_text or "").strip() and uploaded_file is None:
            raise HTTPException(status_code=400, detail="Incomplete Knowledge Data")
        if uploaded_file is not None:
            pdf_count = await count_used_pdf_sources(current_client["client_id"])
            await check_plan_entitlement(current_client["client_id"], "knowledge.pdf", billing=billing, current_count=pdf_count)
            file_bytes = await uploaded_file.read()
            try:
                inspection = inspect_pdf_training_payload(file_bytes, uploaded_file.filename, uploaded_file.content_type)
                reservation = await reserve_client_pdf_quota(
                    current_client["client_id"],
                    text_pages=int(inspection.get("text_page_count") or 0),
                    ocr_pages=int(inspection.get("ocr_page_count") or 0),
                )
                charged_text_pages = int(reservation.get("reserved_text_pages") or 0)
                charged_ocr_pages = int(reservation.get("reserved_ocr_pages") or 0)
                updated_quota_snapshot = reservation.get("quota") if isinstance(reservation.get("quota"), dict) else updated_quota_snapshot
                extracted_file = await extract_pdf_training_payload(
                    file_bytes,
                    inspection,
                    reserved_text_pages=charged_text_pages,
                    reserved_ocr_pages=charged_ocr_pages,
                )
            except ValueError as exc:
                if charged_text_pages or charged_ocr_pages:
                    updated_quota_snapshot = await refund_client_pdf_quota(
                        current_client["client_id"],
                        text_pages=charged_text_pages,
                        ocr_pages=charged_ocr_pages,
                    )
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except Exception:
                if charged_text_pages or charged_ocr_pages:
                    updated_quota_snapshot = await refund_client_pdf_quota(
                        current_client["client_id"],
                        text_pages=charged_text_pages,
                        ocr_pages=charged_ocr_pages,
                    )
                raise
            uploaded_filename = extracted_file["filename"]
            source_type = extracted_file["source_type"]
            source_label = extracted_file["source_label"]
            extracted_warning = validate_admin_text(extracted_file.get("warning"), field_name="Knowledge warning", max_length=240)
            if extracted_warning:
                upload_warnings.append(extracted_warning)
            quota_usage = {
                **quota_usage,
                **(extracted_file.get("quota_usage") if isinstance(extracted_file.get("quota_usage"), dict) else {}),
            }
            unused_text_pages = max(0, charged_text_pages - int(quota_usage.get("text_processed") or 0))
            unused_ocr_pages = max(0, charged_ocr_pages - int(quota_usage.get("ocr_processed") or 0))
            if unused_text_pages or unused_ocr_pages:
                updated_quota_snapshot = await refund_client_pdf_quota(
                    current_client["client_id"],
                    text_pages=unused_text_pages,
                    ocr_pages=unused_ocr_pages,
                )
                charged_text_pages -= unused_text_pages
                charged_ocr_pages -= unused_ocr_pages
            extracted_text = f"{extracted_file['source_label']}\n\n{extracted_file['text']}\n\n{extracted_text}".strip()
        extracted_text, was_truncated = truncate_knowledge_text_to_chunk_budget(extracted_text, max_chunks=max_knowledge_chunks_per_upload)
        if was_truncated:
            upload_warnings.append(f"Large knowledge input trimmed to the first {max_knowledge_chunks_per_upload} chunks for faster AI sync.")
        if not extracted_text and asset_url:
            extracted_text = f"Knowledge reference from {asset_url}"
        if not extracted_text:
            raise HTTPException(status_code=400, detail="Knowledge payload empty. Provide text, a source URL, or a file.")
        try:
            await enforce_knowledge_quota(current_client["client_id"], extracted_text)
            queued = enqueue_knowledge_embed_job(
                client_id=current_client["client_id"],
                phone_number=current_client.get("phone_number"),
                text=extracted_text,
                source=source_label,
                source_type=source_type,
            )
            return {
                "status": "queued" if queued else "processing",
                "asset_url": None,
                "source_label": source_label,
                "uploaded_filename": uploaded_filename,
                "source_type": source_type,
                "indexed_chunks": 0,
                "quota": build_pdf_quota_payload(updated_quota_snapshot),
                "quota_usage": quota_usage,
                "warning": " ".join(["Knowledge file queued for AI sync in the background.", *upload_warnings]).strip(),
            }
        except HTTPException:
            if charged_text_pages or charged_ocr_pages:
                await refund_client_pdf_quota(
                    current_client["client_id"],
                    text_pages=charged_text_pages,
                    ocr_pages=charged_ocr_pages,
                )
            raise

    return router
