from typing import Any, Callable

from auth import client_auth_setup_required
from database import (
    count_client_leads,
    get_business_profile,
    get_client_billing_snapshot,
    get_staff_permissions,
    get_widget_preferences,
    get_whatsapp_account,
)
from services.whatsapp_service import serialize_whatsapp_account


async def serialize_client(
    client: dict[str, Any],
    *,
    sanitize_text: Callable[..., Any],
    resolve_client_branding: Callable[..., Any],
    client_settings_revision: Callable[[dict[str, Any]], str],
    widget_settings_revision: Callable[[dict[str, Any], dict[str, Any]], str],
    safe_widget_color: Callable[[str | None], str],
) -> dict[str, Any]:
    raw_phone_number = sanitize_text(client.get("phone_number"), max_length=40) or None
    phone_number = None if raw_phone_number and raw_phone_number.startswith("email:") else raw_phone_number
    billing = await get_client_billing_snapshot(client["client_id"])
    profile = await get_business_profile(client["client_id"]) or {}
    branding = await resolve_client_branding(client, billing=billing, profile=profile)
    widget_preferences = await get_widget_preferences(client["client_id"]) or {}
    whatsapp_account = await get_whatsapp_account(client["client_id"])
    client_revision = client_settings_revision(client)
    widget_revision = widget_settings_revision(widget_preferences, client)
    leads_limit = int(billing.get("leads_limit") or 0)
    leads_used = await count_client_leads(client["client_id"]) if leads_limit > 0 else 0
    effective_billing = {
        **billing,
        "leads_limit": leads_limit,
        "leads_used": leads_used,
    }
    if billing.get("billing_status") == "active" and leads_limit > 0 and leads_used >= leads_limit:
        effective_billing = {
            **effective_billing,
            "payment_required": True,
            "access_blocked": True,
            "blocked_reason": f"Lead limit reached ({leads_used}/{leads_limit}).",
        }
    return {
        "client_id": client["client_id"],
        "auth_role": sanitize_text(client.get("auth_role"), max_length=20) or "client",
        "staff_user_id": sanitize_text(client.get("staff_user_id"), max_length=100) or None,
        "staff_name": sanitize_text(client.get("staff_name"), max_length=120) or None,
        "staff_email": sanitize_text(client.get("staff_email"), max_length=255) or None,
        "staff_permissions": get_staff_permissions(client.get("staff_permissions")) if client.get("auth_role") == "staff" else None,
        "name": sanitize_text(client.get("name"), max_length=120) or None,
        "business_name": sanitize_text(client["business_name"], max_length=200),
        "email": sanitize_text(client.get("email"), max_length=255) or None,
        "phone": phone_number,
        "phone_number": phone_number,
        "auth_setup_required": client_auth_setup_required(client),
        "has_password": bool(client.get("password_hash")),
        "has_m_pin": bool(client.get("m_pin_hash")) and bool(phone_number),
        "settings_revision": client_revision,
        "integrations_revision": client_revision,
        "widget_revision": widget_revision,
        "telegram_chat_id": sanitize_text(client.get("telegram_chat_id"), max_length=100) or None,
        "system_prompt": sanitize_text(client.get("system_prompt"), max_length=4000),
        "subscription_status": client.get("subscription_status"),
        "crm_webhook_url": client.get("crm_webhook_url"),
        "google_sheets_webhook_url": client.get("google_sheets_webhook_url"),
        "widget_color": safe_widget_color(client.get("widget_color")),
        "widget_welcome_msg": sanitize_text(client.get("widget_welcome_msg"), max_length=300) or None,
        "widget_teaser_mode": sanitize_text(widget_preferences.get("teaser_mode"), max_length=20) or "auto",
        "widget_teaser_title": sanitize_text(widget_preferences.get("teaser_title"), max_length=120) or None,
        "widget_teaser_text": sanitize_text(widget_preferences.get("teaser_text"), max_length=240) or None,
        "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
        "widget_allowed_domains": widget_preferences.get("allowed_domains") if isinstance(widget_preferences.get("allowed_domains"), list) else [],
        "health_monitor_enabled": bool(widget_preferences.get("health_monitor_enabled")),
        "tone": sanitize_text(client.get("tone"), max_length=50),
        "guardrails": sanitize_text(client.get("guardrails"), max_length=1000) or None,
        "branding": branding,
        "whatsapp": serialize_whatsapp_account(whatsapp_account),
        "billing": effective_billing,
    }
