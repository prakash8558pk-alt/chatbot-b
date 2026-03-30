from typing import Any

from pydantic import BaseModel


class SettingsPayload(BaseModel):
    business_name: str
    phone: str | None = None
    telegram_chat_id: str | None = None
    revision: str | None = None


class AccountSettingsPayload(BaseModel):
    email: str | None = None
    phone_number: str | None = None
    password: str | None = None
    m_pin: str | None = None
    current_password: str | None = None
    current_m_pin: str | None = None
    revision: str | None = None


class PersonaPayload(BaseModel):
    system_prompt: str
    tone: str = "professional"
    guardrails: str | None = None


class PersonaGeneratePayload(BaseModel):
    url: str


class PersonaPreviewPayload(BaseModel):
    message: str
    system_prompt: str
    tone: str = "professional"
    guardrails: str | None = None


class IntegrationPayload(BaseModel):
    crm_webhook_url: str | None = None
    google_sheets_webhook_url: str | None = None
    revision: str | None = None


class WidgetSettingsPayload(BaseModel):
    widget_color: str = "#007bff"
    widget_welcome_msg: str | None = None
    widget_teaser_mode: str = "auto"
    widget_teaser_title: str | None = None
    widget_teaser_text: str | None = None
    widget_welcome_mode: str = "smart"
    widget_allowed_domains: list[str] | str | None = None
    health_monitor_enabled: bool = False
    revision: str | None = None


class ScrapePayload(BaseModel):
    url: str


class SessionPayload(BaseModel):
    session_id: str


class LiveChatAdminMessagePayload(BaseModel):
    session_id: str
    message: str
    client_message_id: str | None = None


class TransferChatPayload(BaseModel):
    session_id: str
    target_staff_user_id: str


class KnowledgeChunkPayload(BaseModel):
    source_url: str | None = None
    chunk_text: str


class InternalSopPayload(BaseModel):
    title: str
    details: str
    priority: str | None = "medium"
    category: str | None = None
    expiry_date: str | None = None


class DashboardOverviewPayload(BaseModel):
    total_leads: int
    active_sessions: int
    knowledge_sources: int
    conversion_rate: int
    recent_leads: list[dict[str, Any]]


class DeepSightSeoAuditPayload(BaseModel):
    url: str


class ActivityLogPayload(BaseModel):
    lead_id: str
    action_type: str
    note: str | None = None


class ScheduledTaskPayload(BaseModel):
    lead_id: str
    task_type: str
    scheduled_time: str


class LeadCrmUpdatePayload(BaseModel):
    lead_status: str | None = None
    admin_notes: str | None = None


class BillingCheckoutPayload(BaseModel):
    plan_code: str
    success_url: str | None = None
    cancel_url: str | None = None


class WhatsAppLeadAlertPayload(BaseModel):
    message: str
    phone_number: str | None = None


class WhatsAppStatusSyncPayload(BaseModel):
    client_id: str
    status: str
    connected: bool = False
    phone: str | None = None
    qr_available: bool = False
    last_qr_at: str | None = None
    last_error: str | None = None


class WhatsAppInboundPayload(BaseModel):
    client_id: str
    session_id: str
    message: str
    page_url: str | None = "whatsapp"
