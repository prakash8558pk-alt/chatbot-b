from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import Response


def build_leads_management_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    get_or_set_json_cache,
    cache_key_client_leads,
    read_cache_medium_ttl_seconds: int,
    load_client_leads,
    list_client_leads,
    build_leads_csv,
    sanitize_text,
    check_plan_entitlement,
    validate_admin_text,
    send_crm_lead,
    find_lead,
    list_activity_logs,
    update_lead_crm_fields,
    invalidate_client_read_caches,
    deserialize_visitor_journey,
    create_activity_log,
    get_business_profile,
    build_quote_pdf,
    ActivityLogPayload,
    LeadCrmUpdatePayload,
):
    router = APIRouter()

    @router.get("/api/client/leads", dependencies=[Depends(rate_limit_request)])
    async def get_leads(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        return await get_or_set_json_cache(
            cache_key_client_leads(current_client["client_id"]),
            read_cache_medium_ttl_seconds,
            lambda: load_client_leads(current_client["client_id"]),
        )

    @router.get("/api/client/leads/export", dependencies=[Depends(rate_limit_request)])
    async def export_leads_csv(current_client: dict = Depends(get_current_client)) -> Response:
        await ensure_client_access(current_client)
        leads = await list_client_leads(current_client["client_id"])
        csv_content = build_leads_csv(leads)
        business_slug = (
            sanitize_text(current_client.get("business_name"), max_length=80) or "resultfast"
        ).lower().replace(" ", "-")
        filename = f"{business_slug}-leads.csv"
        return Response(
            content=csv_content,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @router.post("/api/client/leads/test-webhook", dependencies=[Depends(rate_limit_request)])
    async def test_leads_webhook(current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "integrations.webhook", billing=billing)
        webhook_url = validate_admin_text(
            current_client.get("crm_webhook_url"),
            field_name="CRM webhook URL",
            max_length=1000,
        )
        if not webhook_url:
            raise HTTPException(status_code=400, detail="Please save a webhook URL first.")
        leads = await list_client_leads(current_client["client_id"])
        latest_lead = leads[0] if leads else None
        now_iso = datetime.now(timezone.utc).isoformat()
        sample_lead = {
            "id": sanitize_text(latest_lead.get("id"), max_length=120) if latest_lead else "sample-lead",
            "client_id": current_client["client_id"],
            "session_id": sanitize_text(latest_lead.get("session_id"), max_length=120)
            if latest_lead
            else "sample-session",
            "user_name": sanitize_text(latest_lead.get("user_name"), max_length=120)
            if latest_lead
            else "Demo Visitor",
            "user_phone": sanitize_text(latest_lead.get("user_phone"), max_length=40)
            if latest_lead
            else "+91 98765 43210",
            "intent_summary": sanitize_text(latest_lead.get("intent_summary"), max_length=500)
            if latest_lead
            else "Test webhook lead from ResultFast dashboard",
            "created_at": sanitize_text(latest_lead.get("created_at"), max_length=80) if latest_lead else now_iso,
            "updated_at": sanitize_text(latest_lead.get("updated_at"), max_length=80) if latest_lead else now_iso,
            "source": "manual-test",
        }
        await send_crm_lead(current_client, sample_lead, event_type="lead.test", is_test=True)
        return {"ok": True, "message": "Webhook test sent successfully."}

    @router.post("/api/client/leads/test-google-sheets", dependencies=[Depends(rate_limit_request)])
    async def test_google_sheets_sync(current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "integrations.crm", billing=billing)
        sheets_url = validate_admin_text(
            current_client.get("google_sheets_webhook_url"),
            field_name="Google Sheets webhook URL",
            max_length=1000,
        )
        if not sheets_url:
            raise HTTPException(status_code=400, detail="Please save a Google Sheets Apps Script URL first.")
        leads = await list_client_leads(current_client["client_id"])
        latest_lead = leads[0] if leads else None
        now_iso = datetime.now(timezone.utc).isoformat()
        sample_lead = {
            "id": sanitize_text(latest_lead.get("id"), max_length=120) if latest_lead else "sample-lead",
            "client_id": current_client["client_id"],
            "session_id": sanitize_text(latest_lead.get("session_id"), max_length=120)
            if latest_lead
            else "sample-session",
            "user_name": sanitize_text(latest_lead.get("user_name"), max_length=120)
            if latest_lead
            else "Demo Visitor",
            "user_phone": sanitize_text(latest_lead.get("user_phone"), max_length=40)
            if latest_lead
            else "+91 98765 43210",
            "intent_summary": sanitize_text(latest_lead.get("intent_summary"), max_length=500)
            if latest_lead
            else "Test Google Sheets sync from ResultFast dashboard",
            "created_at": sanitize_text(latest_lead.get("created_at"), max_length=80) if latest_lead else now_iso,
            "updated_at": sanitize_text(latest_lead.get("updated_at"), max_length=80) if latest_lead else now_iso,
            "source": "manual-google-sheets-test",
        }
        sheets_client = {
            **current_client,
            "crm_webhook_url": current_client.get("crm_webhook_url"),
            "google_sheets_webhook_url": sheets_url,
        }
        await send_crm_lead(sheets_client, sample_lead, event_type="lead.google_sheets_test", is_test=True)
        return {"ok": True, "message": "Google Sheets test sent successfully."}

    @router.get("/api/client/leads/{lead_id}/activity", dependencies=[Depends(rate_limit_request)])
    async def get_lead_activity(lead_id: str, current_client: dict = Depends(get_current_client)) -> dict:
        leads = await list_client_leads(current_client["client_id"])
        lead = find_lead(leads, lead_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found.")
        return {"items": await list_activity_logs(current_client["client_id"], lead_id)}

    @router.put("/api/client/leads/{lead_id}", dependencies=[Depends(rate_limit_request)])
    async def update_lead_crm(
        lead_id: str,
        payload: LeadCrmUpdatePayload,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        leads = await list_client_leads(current_client["client_id"])
        lead = find_lead(leads, lead_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found.")
        item = await update_lead_crm_fields(
            current_client["client_id"],
            lead_id,
            lead_status=validate_admin_text(payload.lead_status, field_name="Lead status", max_length=40),
            admin_notes=validate_admin_text(payload.admin_notes, field_name="Lead notes", max_length=4000),
        )
        await invalidate_client_read_caches(current_client["client_id"])
        return {
            "item": {
                **dict(item or {}),
                "visitor_journey": deserialize_visitor_journey((item or {}).get("visitor_journey")),
            }
        }

    @router.post("/api/client/leads/activity", dependencies=[Depends(rate_limit_request)])
    async def add_lead_activity(payload: ActivityLogPayload, current_client: dict = Depends(get_current_client)) -> dict:
        leads = await list_client_leads(current_client["client_id"])
        lead = find_lead(leads, payload.lead_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found.")
        item = await create_activity_log(
            current_client["client_id"],
            payload.lead_id,
            validate_admin_text(payload.action_type, field_name="Action type", max_length=50) or "Chat",
            validate_admin_text(payload.note, field_name="Activity note", max_length=2000),
        )
        return {"item": item}

    @router.get("/api/client/leads/{lead_id}/quotation", dependencies=[Depends(rate_limit_request)])
    async def generate_quote_pdf(lead_id: str, current_client: dict = Depends(get_current_client)) -> Response:
        leads = await list_client_leads(current_client["client_id"])
        lead = find_lead(leads, lead_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found.")
        profile = await get_business_profile(current_client["client_id"]) or {
            "company_name": current_client.get("business_name") or current_client.get("name") or "Business",
            "admin_name": current_client.get("name") or current_client.get("business_name") or "Business",
            "support_email": current_client.get("email"),
            "whatsapp_number": current_client.get("phone_number") or current_client.get("phone"),
            "office_address": "",
            "upi_id": "",
            "bank_account_number": "",
            "ifsc_code": "",
            "qr_image_url": None,
        }
        pdf_bytes = build_quote_pdf(profile, lead)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": f"inline; filename=quotation-{lead_id}.pdf"},
        )

    return router
