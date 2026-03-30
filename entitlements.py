from typing import Any

from fastapi import HTTPException

from database import (
    get_plan_deepsight_history_days,
    get_plan_pdf_limit,
    get_plan_team_seat_limit,
    get_plan_website_link_limit,
    plan_allows_custom_brand_name,
    plan_allows_custom_favicon,
    plan_allows_custom_logo,
    plan_has_crm_integrations,
    plan_has_live_chat_takeover,
    plan_has_live_realtime_view,
    plan_has_seo_scanner,
    sync_client_billing_state,
)


def _normalize_plan(plan_code: str | None) -> str:
    candidate = str(plan_code or "").strip().lower()
    return candidate or "trial"


def _custom_limits(billing_snapshot: dict[str, Any] | None) -> dict[str, Any]:
    value = (billing_snapshot or {}).get("custom_limits")
    return value if isinstance(value, dict) else {}


def raise_plan_upgrade_required(*, current_plan: str | None, required_plan: str, feature_name: str) -> None:
    normalized_current_plan = _normalize_plan(current_plan)
    raise HTTPException(
        status_code=403,
        detail=f"{feature_name} is locked on the {normalized_current_plan.upper()} plan. Upgrade to {required_plan.upper()} or above to continue.",
    )


async def require_plan_entitlement(
    client_id: str,
    feature_name: str,
    *,
    billing: dict[str, Any] | None = None,
    current_count: int | None = None,
) -> dict[str, Any]:
    billing_snapshot = billing or await sync_client_billing_state(client_id)
    current_plan = _normalize_plan(billing_snapshot.get("plan_code"))
    custom_limits = _custom_limits(billing_snapshot)

    if feature_name in {"knowledge.website_link", "knowledge.website_scan"}:
        limit = int(custom_limits.get("knowledge_website_limit") or get_plan_website_link_limit(current_plan))
        if current_count is not None and current_count >= limit:
            raise HTTPException(
                status_code=403,
                detail=f"Website link limit reached on the {current_plan.upper()} plan. Maximum allowed: {limit}.",
            )
        return billing_snapshot

    if feature_name in {"knowledge.pdf", "knowledge.file_upload"}:
        limit = int(custom_limits.get("knowledge_pdf_limit") or get_plan_pdf_limit(current_plan))
        if current_count is not None and current_count >= limit:
            raise HTTPException(
                status_code=403,
                detail=f"PDF limit reached on the {current_plan.upper()} plan. Maximum allowed: {limit}.",
            )
        return billing_snapshot

    if feature_name in {"live_chat.takeover", "live_chat.admin_reply"}:
        if not bool(custom_limits.get("allow_live_chat_takeover")) and not plan_has_live_chat_takeover(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="basic", feature_name="Human Live Chat")
        return billing_snapshot

    if feature_name in {"deepsight.live_realtime_view", "deepsight.overview"}:
        if not bool(custom_limits.get("allow_live_realtime_view")) and not plan_has_live_realtime_view(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="pro", feature_name="Live Real-Time View")
        return billing_snapshot

    if feature_name in {"deepsight.seo_scanner", "deepsight.audit"}:
        if not bool(custom_limits.get("allow_seo_scanner")) and not plan_has_seo_scanner(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="pro", feature_name="SEO Scanner")
        return billing_snapshot

    if feature_name in {"integrations.crm", "integrations.webhook", "integrations.api"}:
        integration_override = (
            bool(custom_limits.get("allow_crm_integrations"))
            or bool(custom_limits.get("allow_webhooks"))
            or bool(custom_limits.get("allow_api_integrations"))
        )
        if not integration_override and not plan_has_crm_integrations(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="pro", feature_name="CRM / Webhook Integrations")
        return billing_snapshot

    if feature_name in {"staff.seat_create", "staff.invite"}:
        seat_limit = custom_limits.get("team_seat_limit")
        if seat_limit is None:
            seat_limit = get_plan_team_seat_limit(current_plan)
        if seat_limit is not None and current_count is not None and current_count >= seat_limit:
            raise HTTPException(status_code=403, detail="Team Seat Limit Reached")
        return billing_snapshot

    if feature_name == "branding.custom_name":
        if not bool(custom_limits.get("allow_custom_brand_name")) and not plan_allows_custom_brand_name(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="pro", feature_name="Custom Bot Name")
        return billing_snapshot

    if feature_name == "branding.custom_logo":
        if not bool(custom_limits.get("allow_custom_logo")) and not plan_allows_custom_logo(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="pro", feature_name="Custom Logo Upload")
        return billing_snapshot

    if feature_name == "branding.custom_favicon":
        if not bool(custom_limits.get("allow_custom_favicon")) and not plan_allows_custom_favicon(current_plan):
            raise_plan_upgrade_required(current_plan=current_plan, required_plan="scale", feature_name="Custom Favicon")
        return billing_snapshot

    return billing_snapshot


def get_effective_deepsight_history_days(billing_snapshot: dict[str, Any] | None) -> int:
    current_plan = _normalize_plan((billing_snapshot or {}).get("plan_code"))
    custom_limits = _custom_limits(billing_snapshot)
    return int(custom_limits.get("deepsight_history_days") or get_plan_deepsight_history_days(current_plan))


def path_plan_feature(method: str, path: str) -> str | None:
    normalized_path = str(path or "").strip().lower()
    normalized_method = str(method or "GET").upper()

    if normalized_path == "/api/client/deepsight/overview" and normalized_method == "GET":
        return "deepsight.overview"
    if normalized_path == "/api/client/deepsight/audit" and normalized_method == "POST":
        return "deepsight.audit"
    if normalized_path == "/api/client/live-chat/send" and normalized_method == "POST":
        return "live_chat.admin_reply"
    if normalized_path in {"/api/client/live-chat/takeover", "/api/client/live-chat/transfer"} and normalized_method == "POST":
        return "live_chat.takeover"
    if normalized_path == "/api/client/integrations" and normalized_method == "PUT":
        return "integrations.api"
    if normalized_path == "/api/client/leads/test-webhook" and normalized_method == "POST":
        return "integrations.webhook"
    if normalized_path == "/api/client/leads/test-google-sheets" and normalized_method == "POST":
        return "integrations.crm"
    return None
