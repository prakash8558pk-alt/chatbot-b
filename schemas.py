from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from security import ensure_safe_outbound_webhook_url, sanitize_text


class SanitizedPayloadModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    @model_validator(mode="before")
    @classmethod
    def _sanitize_payload(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        sensitive_fields = {"password", "m_pin", "current_password", "current_m_pin"}
        sanitized: dict[str, Any] = {}
        for key, raw_item in value.items():
            safe_key = sanitize_text(str(key), max_length=120) or ""
            if isinstance(raw_item, str):
                sanitized[safe_key] = raw_item.strip() if safe_key in sensitive_fields else sanitize_text(raw_item, max_length=12000)
            else:
                sanitized[safe_key] = raw_item
        return sanitized


class SettingsPayload(SanitizedPayloadModel):
    business_name: str
    phone: str | None = None
    telegram_chat_id: str | None = None
    revision: str | None = None


class AccountSettingsPayload(SanitizedPayloadModel):
    email: str | None = None
    phone_number: str | None = None
    password: str | None = None
    m_pin: str | None = None
    current_password: str | None = None
    current_m_pin: str | None = None
    revision: str | None = None


class PersonaPayload(SanitizedPayloadModel):
    system_prompt: str
    tone: str = "professional"
    guardrails: str | None = None


class PersonaGeneratePayload(SanitizedPayloadModel):
    url: str


class PersonaPreviewPayload(SanitizedPayloadModel):
    message: str
    system_prompt: str
    tone: str = "professional"
    guardrails: str | None = None


class IntegrationPayload(SanitizedPayloadModel):
    crm_webhook_url: str | None = None
    google_sheets_webhook_url: str | None = None
    revision: str | None = None

    @field_validator("crm_webhook_url", "google_sheets_webhook_url")
    @classmethod
    def _validate_webhook_url(cls, value: str | None) -> str | None:
        return ensure_safe_outbound_webhook_url(value)


class WidgetSettingsPayload(SanitizedPayloadModel):
    widget_color: str = "#007bff"
    widget_welcome_msg: str | None = None
    widget_teaser_mode: str = "auto"
    widget_teaser_title: str | None = None
    widget_teaser_text: str | None = None
    widget_welcome_mode: str = "smart"
    widget_title: str | None = None
    widget_status_label: str | None = None
    widget_panel_bg_start: str | None = None
    widget_panel_bg_end: str | None = None
    widget_user_bubble_color: str | None = None
    widget_assistant_bubble_color: str | None = None
    widget_send_button_color: str | None = None
    widget_allowed_domains: list[str] | str | None = None
    health_monitor_enabled: bool = False
    reply_mode: str = "smart"
    revision: str | None = None


class ScrapePayload(SanitizedPayloadModel):
    url: str


class SessionPayload(SanitizedPayloadModel):
    session_id: str


class LiveChatAdminMessagePayload(SanitizedPayloadModel):
    session_id: str
    message: str
    client_message_id: str | None = None


class KnowledgeChunkPayload(SanitizedPayloadModel):
    source_url: str | None = None
    chunk_text: str


class InternalSopPayload(SanitizedPayloadModel):
    title: str
    details: str
    priority: str | None = "medium"
    category: str | None = None
    expiry_date: str | None = None


class ReplyRulePayload(SanitizedPayloadModel):
    trigger_text: str
    reply_text: str
    match_type: str = "contains"
    category: str | None = None
    priority: int | None = 100


class ReplyBehaviorPayload(SanitizedPayloadModel):
    fallback_reply: str | None = None
    no_match_handover: bool = False


class DashboardOverviewPayload(SanitizedPayloadModel):
    total_leads: int
    active_sessions: int
    knowledge_sources: int
    conversion_rate: int
    recent_leads: list[dict[str, Any]]
    updated_at: str | None = None


class ActivityLogPayload(SanitizedPayloadModel):
    lead_id: str
    action_type: str
    note: str | None = None


class ScheduledTaskPayload(SanitizedPayloadModel):
    lead_id: str
    task_type: str
    scheduled_time: str


class LeadCrmUpdatePayload(SanitizedPayloadModel):
    lead_status: str | None = None
    admin_notes: str | None = None


class WhatsAppLeadAlertPayload(SanitizedPayloadModel):
    message: str
    phone_number: str | None = None


class WhatsAppStatusSyncPayload(SanitizedPayloadModel):
    client_id: str
    status: str
    connected: bool = False
    phone: str | None = None
    qr_available: bool = False
    last_qr_at: str | None = None
    last_error: str | None = None


class WhatsAppInboundPayload(SanitizedPayloadModel):
    client_id: str
    session_id: str
    message: str
    page_url: str | None = "whatsapp"
