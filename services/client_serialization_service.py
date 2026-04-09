from typing import Any, Callable

from database import (
    get_business_profile,
    get_client_billing_snapshot,
    get_widget_preferences,
    get_whatsapp_account,
)
from services.whatsapp_service import serialize_whatsapp_account


async def serialize_admin_profile(
    admin_record: dict[str, Any],
    *,
    sanitize_text: Callable[..., Any],
    resolve_client_branding: Callable[..., Any] | None = None,
    resolve_admin_branding: Callable[..., Any] | None = None,
    client_settings_revision: Callable[[dict[str, Any]], str],
    widget_settings_revision: Callable[[dict[str, Any], dict[str, Any]], str],
    safe_widget_color: Callable[[str | None], str],
) -> dict[str, Any]:
    admin_id = sanitize_text(admin_record.get("admin_id") or admin_record.get("client_id"), max_length=100) or ""
    legacy_client_id = sanitize_text(admin_record.get("client_id"), max_length=100) or admin_id
    raw_phone_number = sanitize_text(admin_record.get("phone_number"), max_length=40) or None
    phone_number = None if raw_phone_number and raw_phone_number.startswith("email:") else raw_phone_number
    billing = await get_client_billing_snapshot(legacy_client_id)
    profile = await get_business_profile(legacy_client_id) or {}
    branding_resolver = resolve_admin_branding or resolve_client_branding
    if branding_resolver is None:
        raise ValueError("A branding resolver is required.")
    branding = await branding_resolver(admin_record, billing=billing, profile=profile)
    widget_preferences = await get_widget_preferences(legacy_client_id) or {}
    whatsapp_account = await get_whatsapp_account(legacy_client_id)
    whatsapp_payload = serialize_whatsapp_account(whatsapp_account)
    whatsapp_payload["admin_id"] = admin_id or None
    whatsapp_payload["legacy_client_id"] = legacy_client_id or None
    if legacy_client_id:
        whatsapp_payload["client_id"] = legacy_client_id
    admin_revision = client_settings_revision(admin_record)
    widget_revision = widget_settings_revision(widget_preferences, admin_record)
    return {
        "admin_id": admin_id or None,
        "legacy_client_id": legacy_client_id or None,
        "client_id": legacy_client_id or None,
        "auth_role": "admin",
        "name": sanitize_text(admin_record.get("name"), max_length=120) or None,
        "business_name": sanitize_text(admin_record["business_name"], max_length=200),
        "email": sanitize_text(admin_record.get("email"), max_length=255) or None,
        "phone": phone_number,
        "phone_number": phone_number,
        "auth_setup_required": not (
            bool(sanitize_text(admin_record.get("email"), max_length=255))
            and bool(admin_record.get("password_hash"))
        ),
        "has_password": bool(admin_record.get("password_hash")),
        "has_m_pin": False,
        "settings_revision": admin_revision,
        "integrations_revision": admin_revision,
        "widget_revision": widget_revision,
        "telegram_chat_id": sanitize_text(admin_record.get("telegram_chat_id"), max_length=100) or None,
        "system_prompt": sanitize_text(admin_record.get("system_prompt"), max_length=4000),
        "crm_webhook_url": admin_record.get("crm_webhook_url"),
        "google_sheets_webhook_url": admin_record.get("google_sheets_webhook_url"),
        "widget_color": safe_widget_color(admin_record.get("widget_color")),
        "widget_welcome_msg": sanitize_text(admin_record.get("widget_welcome_msg"), max_length=300) or None,
        "widget_teaser_mode": sanitize_text(widget_preferences.get("teaser_mode"), max_length=20) or "auto",
        "widget_teaser_title": sanitize_text(widget_preferences.get("teaser_title"), max_length=120) or None,
        "widget_teaser_text": sanitize_text(widget_preferences.get("teaser_text"), max_length=240) or None,
        "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
        "widget_title": sanitize_text(widget_preferences.get("widget_title"), max_length=120) or None,
        "widget_status_label": sanitize_text(widget_preferences.get("widget_status_label"), max_length=60) or None,
        "widget_panel_bg_start": sanitize_text(widget_preferences.get("panel_bg_start"), max_length=20) or None,
        "widget_panel_bg_end": sanitize_text(widget_preferences.get("panel_bg_end"), max_length=20) or None,
        "widget_user_bubble_color": sanitize_text(widget_preferences.get("user_bubble_color"), max_length=20) or None,
        "widget_assistant_bubble_color": sanitize_text(widget_preferences.get("assistant_bubble_color"), max_length=20) or None,
        "widget_send_button_color": sanitize_text(widget_preferences.get("send_button_color"), max_length=20) or None,
        "widget_allowed_domains": widget_preferences.get("allowed_domains") if isinstance(widget_preferences.get("allowed_domains"), list) else [],
        "health_monitor_enabled": bool(widget_preferences.get("health_monitor_enabled")),
        "reply_mode": sanitize_text(widget_preferences.get("reply_mode"), max_length=20) or "smart",
        "tone": sanitize_text(admin_record.get("tone"), max_length=50),
        "guardrails": sanitize_text(admin_record.get("guardrails"), max_length=1000) or None,
        "branding": branding,
        "whatsapp": whatsapp_payload,
    }


