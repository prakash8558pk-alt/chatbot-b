import csv
import json
import os
import inspect
import asyncio
import logging
import re
import time
import uuid
from io import BytesIO, StringIO
from contextlib import asynccontextmanager
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import cloudinary
import cloudinary.uploader
import cloudinary.utils
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import BackgroundTasks, Depends, FastAPI, File, Form, HTTPException, Query, Request, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, RedirectResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from starlette.middleware.trustedhost import TrustedHostMiddleware

try:
    import bleach
except ImportError:  # pragma: no cover - production dependency fallback
    bleach = None

from ai_engine import (
    AiDailyTokenLimitReachedError,
    AiSystemMaintenanceError,
    AiUsageLimitReachedError,
    generate_ai_reply,
    generate_persona_preview,
    generate_tts_audio_bytes,
)
from auth import (
    _hash_m_pin,
    _hash_password,
    _validate_email,
    _validate_m_pin,
    _validate_password,
    _validate_phone_number,
    _verify_m_pin,
    _verify_password,
    CheckAccountPayload,
    CheckPhonePayload,
    complete_google_client_setup,
    consume_google_auth_exchange,
    GoogleSetupPayload,
    LoginPayload,
    LogoutPayload,
    RegisterPayload,
    RefreshTokenPayload,
    build_google_authorization_url,
    SuperAdminLoginPayload,
    SuperAdminTokenResponse,
    TokenResponse,
    accept_staff_invite_token,
    check_account_exists,
    check_phone_exists,
    create_live_chat_ws_ticket,
    create_widget_session_token,
    decode_google_oauth_state,
    decode_access_token,
    decode_live_chat_ws_ticket,
    decode_widget_session_token,
    exchange_google_code,
    get_current_client,
    get_current_super_admin,
    invalidate_client_auth_cache,
    logout_client,
    login_or_register_google_user,
    login_client,
    login_super_admin,
    register_client,
    refresh_client_session,
    revoke_client_auth_access,
    create_google_auth_exchange,
)
from chat_memory import (
    append_message,
    claim_human_owner,
    consume_pending_seen_admin_message,
    count_active_sessions,
    delete_cache_value,
    delete_cache_values,
    get_active_session_summary,
    get_ai_pause_until,
    get_human_last_active,
    get_human_mode,
    get_human_owner,
    get_json_cache,
    get_recent_messages,
    get_session_meta,
    get_assigned_staff,
    list_active_sessions,
    list_online_staff,
    mark_staff_activity,
    mark_staff_offline,
    mark_staff_online,
    mark_human_activity,
    register_active_session,
    release_human_owner,
    set_assigned_staff,
    set_pending_seen_admin_message,
    set_ai_pause,
    set_cache_value,
    set_current_page,
    set_visitor_journey,
    set_handover_request,
    set_json_cache,
    set_human_mode,
    unregister_active_session,
    close_redis_connection,
    redis as chat_memory_redis,
)
from crm_integration import close_crm_delivery_workers, get_crm_delivery_stats, send_crm_lead, start_crm_delivery_workers
from config.channel_constants import (
    PRIMARY_CHAT_ALIAS_PREFIXES,
    PRIMARY_CHAT_CHANNEL_SLUG,
    PRIMARY_CHAT_FEATURE_KEY,
    PRIMARY_CHAT_FIELD,
    PRIMARY_CHAT_LABEL,
    PRIMARY_CHAT_MASKED_FIELD,
    PRIMARY_CHAT_PERMISSION_KEY,
    PRIMARY_CHAT_ROUTE_PREFIX,
)
from database import (
    activate_paid_plan,
    apply_client_billing_overrides,
    archive_expired_internal_sops,
    block_client_access,
    count_business_profile_assets,
    count_client_leads,
    count_knowledge_chunks,
    count_knowledge_sources,
    close_database_resources,
    complete_scheduled_task,
    create_activity_log,
    create_business_profile_asset,
    create_business_profile_history,
    create_dashboard_audit_log,
    create_knowledge_activity_log,
    create_settings_audit_log,
    create_knowledge_crawl_job,
    create_order,
    create_scheduled_task,
    create_staff_invite,
    create_widget_upload,
    count_team_seats_in_use,
    delete_business_profile_asset,
    delete_knowledge_chunk_for_client,
    get_plan_leads_limit,
    delete_knowledge_chunks_by_source_type,
    delete_knowledge_chunk,
    ensure_client_billing,
    get_business_profile,
    get_client_billing_snapshot,
    get_client_by_email,
    get_client_by_id,
    get_client_by_phone_number,
    increment_ai_message_count,
    get_dashboard_summary_row,
    get_client_pdf_quota_snapshot,
    get_knowledge_crawl_job,
    refund_client_pdf_quota,
    reserve_client_pdf_quota,
    get_business_profile_asset,
    get_widget_preferences,
    get_internal_sop_chunk,
    get_knowledge_summary,
    get_knowledge_chunk,
    get_manual_knowledge_chunk,
    get_whatsapp_account,
    get_order_by_id,
    get_pricing_catalog,
    get_site_branding_snapshot,
    get_staff_invite_by_id,
    get_staff_permissions,
    get_super_admin_by_id,
    init_db,
    list_activity_logs,
    list_all_client_accounts,
    list_users,
    list_staff_invites,
    list_staff_login_events,
    list_client_site_health_events,
    list_client_site_health_pages,
    list_recent_analytics_logs,
    get_runtime_settings_snapshot,
    list_business_profile_assets,
    list_file_knowledge_chunks,
    list_due_scheduled_tasks,
    list_internal_sop_chunks,
    list_knowledge_activity_logs,
    list_manual_knowledge_chunks,
    list_knowledge_chunks_by_source_type,
    list_knowledge_chunks,
    list_knowledge_crawl_jobs,
    list_lead_counts_for_last_7_days,
    list_client_leads,
    list_recent_client_leads,
    list_scheduled_tasks,
    count_distinct_knowledge_chunk_sources_by_type,
    count_knowledge_sources_by_type,
    count_pending_knowledge_crawl_jobs,
    plan_allows_custom_brand_name,
    plan_allows_custom_favicon,
    plan_allows_custom_logo,
    plan_requires_trendingai_watermark,
    record_knowledge_source,
    recompute_dashboard_summary_row,
    recompute_knowledge_summary,
    revoke_staff_invite,
    set_client_branding_ban,
    sync_client_billing_state,
    upsert_chat_session_assignment,
    create_or_update_site_health_event,
    get_client_site_health_summary,
    unblock_client_access,
    upsert_knowledge_base_item,
    upsert_business_profile,
    update_super_admin_credentials,
    update_knowledge_chunk,
    update_knowledge_chunk_for_client,
    update_knowledge_crawl_job,
    update_client_profile,
    update_client_auth_credentials,
    update_integrations,
    update_user_permissions,
    update_lead_crm_fields,
    update_pricing_catalog,
    update_persona_settings,
    update_widget_settings,
)
from deepsight_analytics import (
    count_active_visitors as count_deepsight_active_visitors,
    DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS,
    DEEPSIGHT_ANALYTICS_INLINE_FLUSH_ENABLED,
    enqueue_analytics_ping,
    flush_analytics_queue,
    get_deepsight_last_flush_at,
    get_deepsight_queue_depth,
    list_active_visitors as list_deepsight_active_visitors,
    register_active_visitor,
    summarize_recent_pages,
)
from error_monitoring import capture_system_exception
from env_loader import load_backend_env
from entitlements import (
    get_effective_deepsight_history_days,
    path_plan_feature,
    raise_plan_upgrade_required as _raise_plan_upgrade_required_external,
    require_plan_entitlement,
)
from knowledge_ingest import extract_knowledge_file, extract_pdf_training_payload, inspect_pdf_training_payload
from knowledge_crawl_queue import close_knowledge_crawl_workers, enqueue_knowledge_crawl_job, queue_available as knowledge_crawl_queue_available, start_knowledge_crawl_workers
from knowledge_crawl_service import process_knowledge_crawl_job
from observability import record_background_failure, record_http_request, record_websocket_event, snapshot_runtime_metrics
from payment import router as payment_router
from redis_state import increment_counter
from realtime import close_realtime_resources, emit_admin_event, emit_session_event, emit_visitor_event, get_realtime_mode, start_realtime_broker_listener
from session_event_queue import cancel_disconnect, close_session_event_worker, schedule_delta, schedule_disconnect, schedule_snapshot, start_session_event_worker
from scraper import generate_persona_blueprint_from_website
from seo_auditor import audit_seo_url
from security import (
    cleanse_untrusted_text,
    ensure_safe_filename,
    ensure_safe_outbound_webhook_url,
    ensure_safe_text_input,
    ensure_query_params_safe,
    ensure_websocket_message_size,
    rate_limit_business_profile_image_upload,
    rate_limit_persona_generation_request,
    rate_limit_session,
    rate_limit_request,
    rate_limit_websocket_connect,
    rate_limit_websocket_message,
    release_websocket_slot,
    reserve_websocket_slot,
    sanitize_json_body_bytes,
    sanitize_text,
    WEBSOCKET_ADMIN_CONNECTION_LIMIT,
    WEBSOCKET_WIDGET_CONNECTION_LIMIT,
)
from logging_utils import get_logger, log_event, log_exception
from slowapi_config import limiter as slowapi_limiter
from routes.admin_router import build_admin_router
from routes.analytics_router import build_analytics_router
from routes.auth_router import build_auth_router
from routes.client_realtime_router import build_client_realtime_router
from routes.health_router import build_health_router
from routes.knowledge_router import build_knowledge_router
from routes.leads_router import build_leads_router
from routes.live_chat_ws import build_live_chat_ws_router
from routes.messaging_router import build_messaging_router
from routes.public_widget_router import build_public_widget_router
from routes.settings_router import build_settings_router
from routes.super_admin import build_super_admin_router
from realtime_gateway import SOCKET_REGISTRY
from schemas import (
    AccountSettingsPayload,
    ActivityLogPayload,
    BillingCheckoutPayload,
    DashboardOverviewPayload,
    DeepSightSeoAuditPayload,
    IntegrationPayload,
    InternalSopPayload,
    KnowledgeChunkPayload,
    LeadCrmUpdatePayload,
    LiveChatAdminMessagePayload,
    PersonaGeneratePayload,
    PersonaPayload,
    PersonaPreviewPayload,
    ScheduledTaskPayload,
    ScrapePayload,
    SessionPayload,
    SettingsPayload,
    TransferChatPayload,
    WidgetSettingsPayload,
)
from services.business_profile_service import (
    build_business_profile_memory as _build_business_profile_memory,
    build_masked_business_profile as _build_masked_business_profile,
    build_order_pdf as _build_order_pdf,
    build_quote_pdf as _build_quote_pdf,
    sanitize_brand_display_name as _sanitize_brand_display_name,
    sanitize_business_profile_text as _sanitize_business_profile_text,
    serialize_business_profile_asset as _serialize_business_profile_asset,
)
from services.client_serialization_service import serialize_client as _serialize_client_service
from utils.cache_keys import (
    cache_key_client_analytics as _cache_key_client_analytics,
    cache_key_client_dashboard as _cache_key_client_dashboard,
    cache_key_client_deepsight_overview as _cache_key_client_deepsight_overview,
    cache_key_client_leads as _cache_key_client_leads,
    cache_key_client_me as _cache_key_client_me,
    cache_key_internal_sops as _cache_key_internal_sops,
    cache_key_knowledge_chunks as _cache_key_knowledge_chunks,
    cache_key_knowledge_jobs as _cache_key_knowledge_jobs,
    cache_key_knowledge_overview as _cache_key_knowledge_overview,
    cache_key_live_chat_online_staff as _cache_key_live_chat_online_staff,
    cache_key_live_chat_session_summary as _cache_key_live_chat_session_summary,
    cache_key_live_chat_sessions as _cache_key_live_chat_sessions,
    cache_key_manual_knowledge as _cache_key_manual_knowledge,
    cache_key_widget_config as _cache_key_widget_config,
)
from utils.masking import mask_email as _mask_email, mask_secret as _mask_secret, mask_upi_id as _mask_upi_id
from utils.revision import (
    client_settings_revision as _client_settings_revision,
    normalize_revision as _normalize_revision,
    widget_settings_revision as _widget_settings_revision,
)
from utils.ui import safe_widget_color as _safe_widget_color
from utils.url_env import (
    append_query_params as _append_query_params,
    configured_public_urls as _configured_public_urls,
    cors_headers_for_origin as _cors_headers_for_origin,
    extract_host_from_url as _extract_host_from_url,
    load_allowed_hosts as _load_allowed_hosts,
    load_allowed_origins as _load_allowed_origins,
    normalize_public_url as _normalize_public_url,
    parse_csv_env as _parse_csv_env,
    resolve_allowed_origin as _resolve_allowed_origin,
)
from vector_store import chunk_text, close_vector_resources, delete_knowledge_record, embed_knowledge, get_vector_health, update_knowledge_record

load_backend_env()
logger = get_logger(__name__)

CACHE_TTL_SECONDS = 60 * 60 * 24
READ_CACHE_SHORT_TTL_SECONDS = 60
READ_CACHE_MEDIUM_TTL_SECONDS = 180
READ_CACHE_LONG_TTL_SECONDS = 300
DASHBOARD_CACHE_TTL_SECONDS = 60
DASHBOARD_CACHE_LOCK_TIMEOUT_MS = 5000
AUTH_ME_CACHE_TTL_SECONDS = 60
DASHBOARD_SECURITY_WINDOW_SECONDS = 300
DASHBOARD_SECURITY_LOG_THRESHOLD = 24
DEEPSIGHT_OVERVIEW_CACHE_TTL_SECONDS = 5
DEEPSIGHT_OVERVIEW_CACHE_LOCK_TIMEOUT_MS = 2000
LIVE_CHAT_SNAPSHOT_CACHE_TTL_SECONDS = 2
LIVE_CHAT_ONLINE_STAFF_CACHE_TTL_SECONDS = 2
LIVE_CHAT_SNAPSHOT_DEBOUNCE_SECONDS = 0.25
LIVE_CHAT_ADMIN_PAUSE_SECONDS = 30 * 60
LIVE_CHAT_DISCONNECT_GRACE_SECONDS = 6
HUMAN_MODE_IDLE_TIMEOUT_SECONDS = int(os.getenv("HUMAN_MODE_IDLE_TIMEOUT_SECONDS", "120"))
HUMAN_MODE_AUTO_RESUME_ENABLED = os.getenv("HUMAN_MODE_AUTO_RESUME_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
REMINDER_DEDUPE_TTL_SECONDS = 60 * 60 * 6
REQUEST_SLOW_LOG_THRESHOLD_MS = max(250, int(os.getenv("REQUEST_SLOW_LOG_THRESHOLD_MS", "1500")))
KNOWLEDGE_CRAWLER_ENABLED = os.getenv("KNOWLEDGE_CRAWLER_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
SERVICE_NAME = (os.getenv("SERVICE_NAME") or "fastapi-backend").strip() or "fastapi-backend"
_PROCESS_CPU_BASELINE = time.process_time()
_PROCESS_CLOCK_BASELINE = time.perf_counter()

ALLOWED_ORIGINS = _load_allowed_origins(env_getter=os.getenv)
ALLOWED_HOSTS = _load_allowed_hosts(env_getter=os.getenv)
SCHEDULER = AsyncIOScheduler(timezone="Asia/Kolkata")
STARTUP_READY = asyncio.Event()
STARTUP_ERROR: str | None = None
STARTUP_WARMUP_TIMEOUT_SECONDS = int(os.getenv("STARTUP_WARMUP_TIMEOUT_SECONDS", "12"))
KNOWLEDGE_SYNC_QUEUE_MAXSIZE = int(os.getenv("KNOWLEDGE_SYNC_QUEUE_MAXSIZE", "200"))
KNOWLEDGE_SYNC_WORKERS = max(1, int(os.getenv("KNOWLEDGE_SYNC_WORKERS", "2")))
MAX_BUSINESS_PROFILE_ASSETS_PER_CLIENT = max(1, int(os.getenv("MAX_BUSINESS_PROFILE_ASSETS_PER_CLIENT", "100")))
MAX_KNOWLEDGE_SOURCES_PER_CLIENT = max(1, int(os.getenv("MAX_KNOWLEDGE_SOURCES_PER_CLIENT", "300")))
MAX_KNOWLEDGE_CHUNKS_PER_CLIENT = max(50, int(os.getenv("MAX_KNOWLEDGE_CHUNKS_PER_CLIENT", "4000")))
MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD = max(1, int(os.getenv("MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD", "120")))
_knowledge_sync_queue: asyncio.Queue[dict[str, Any] | None] | None = None
_knowledge_sync_workers: list[asyncio.Task[None]] = []

ALLOWED_IMAGE_MIME_TYPES = {"image/jpeg", "image/png", "image/webp"}
MAX_UPLOAD_BYTES = 5 * 1024 * 1024
MAX_BUSINESS_PROFILE_IMAGE_UPLOAD_BYTES = 2 * 1024 * 1024
MAX_KNOWLEDGE_REQUEST_BYTES = 15 * 1024 * 1024
WIDGET_ALLOWED_FILENAME_EXTENSIONS = {
    "image/jpeg": {".jpg", ".jpeg"},
    "image/png": {".png"},
    "image/webp": {".webp"},
    "application/pdf": {".pdf"},
}


def _validate_admin_text(value: str | None, *, field_name: str, max_length: int) -> str | None:
    if value is None:
        return None
    return ensure_safe_text_input(value, field_name=field_name, max_length=max_length)


def _business_profile_owner_user_id(current_client: dict[str, Any]) -> str:
    return sanitize_text(current_client.get("client_id"), max_length=100) or ""

async def _trigger_business_profile_refresh(current_client: dict[str, Any], *, reason: str) -> bool:
    client_id = sanitize_text(current_client.get("client_id"), max_length=100) or ""
    if not client_id:
        return False
    await delete_cache_value(f"system_prompt_{client_id}")
    await set_json_cache(
        f"business-profile-refresh:{client_id}",
        {"reason": sanitize_text(reason, max_length=120) or "updated", "triggered_at": datetime.now(timezone.utc).isoformat()},
        60 * 10,
    )
    return enqueue_business_profile_sync(client_id)

_BROKEN_WORD_SPACING_RE = re.compile(r"\b(?:[A-Za-z]\s+){2,}[A-Za-z]\b")


def _clean_knowledge_chunk_text(value: str | None) -> str:
    raw = _validate_admin_text(value, field_name="Chunk text", max_length=6000) or ""
    if not raw:
        return ""
    cleaned = _BROKEN_WORD_SPACING_RE.sub(lambda match: match.group(0).replace(" ", ""), raw)
    cleaned = re.sub(r"[ \t]+\n", "\n", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def _build_pdf_quota_payload(snapshot: dict[str, Any] | None) -> dict[str, Any]:
    data = snapshot or {}
    return {
        "monthly_text_limit": int(data.get("monthly_text_limit") or 0),
        "monthly_text_used": int(data.get("monthly_text_used") or 0),
        "monthly_ocr_limit": int(data.get("monthly_ocr_limit") or 0),
        "monthly_ocr_used": int(data.get("monthly_ocr_used") or 0),
        "quota_reset_date": data.get("quota_reset_date"),
    }


def _ensure_request_size_within_limit(request: Request, *, max_bytes: int, raw_body: bytes | None = None) -> None:
    content_length_header = (request.headers.get("content-length") or "").strip()
    if content_length_header:
        try:
            if int(content_length_header) > max_bytes:
                raise HTTPException(status_code=413, detail="Payload too large. Maximum 15MB allowed.")
        except ValueError:
            pass
    if raw_body is not None and len(raw_body) > max_bytes:
        raise HTTPException(status_code=413, detail="Payload too large. Maximum 15MB allowed.")


def _coerce_uploaded_file(value: Any) -> UploadFile | None:
    if value is None:
        return None
    if isinstance(value, UploadFile):
        return value
    if hasattr(value, "filename") and hasattr(value, "read"):
        return value  # type: ignore[return-value]
    return None

def _serialize_staff_invite(invite: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": sanitize_text(invite.get("id"), max_length=64) or "",
        "email": sanitize_text(invite.get("email"), max_length=255) or "",
        "role": sanitize_text(invite.get("role"), max_length=30) or "staff",
        "status": sanitize_text(invite.get("status"), max_length=20) or "pending",
        "created_at": sanitize_text(invite.get("created_at"), max_length=80) or None,
        "expires_at": sanitize_text(invite.get("expires_at"), max_length=80) or None,
        "accepted_at": sanitize_text(invite.get("accepted_at"), max_length=80) or None,
        "revoked_at": sanitize_text(invite.get("revoked_at"), max_length=80) or None,
    }


async def _build_business_profile_response(
    profile: dict[str, Any] | None,
    client_id: str,
    *,
    owner_user_id: str | None = None,
    page: int = 1,
    per_page: int = 20,
) -> dict[str, Any]:
    base = _build_masked_business_profile(profile, client_id)
    safe_page = max(1, int(page or 1))
    safe_per_page = max(1, min(int(per_page or 20), 100))
    total = await count_business_profile_assets(client_id, owner_user_id)
    offset = (safe_page - 1) * safe_per_page
    assets = await list_business_profile_assets(client_id, owner_user_id, limit=safe_per_page, offset=offset)
    base["media_assets"] = [_serialize_business_profile_asset(item) for item in assets]
    base["media_total"] = total
    base["media_page"] = safe_page
    base["media_per_page"] = safe_per_page
    base["media_total_pages"] = max(1, (total + safe_per_page - 1) // safe_per_page)
    return base


def _audit_actor_label(current_client: dict[str, Any]) -> str:
    return (
        sanitize_text(current_client.get("name"), max_length=120)
        or sanitize_text(current_client.get("business_name"), max_length=120)
        or sanitize_text(current_client.get("client_id"), max_length=120)
        or "client"
    )


DEFAULT_PLATFORM_BRAND_NAME = sanitize_text(os.getenv("PLATFORM_BRAND_NAME"), max_length=80) or "TrendingAi"
DEFAULT_WIDGET_BRAND_NAME = f"{DEFAULT_PLATFORM_BRAND_NAME} Assistant"
DEFAULT_POWERED_BY_LABEL = f"Powered by {DEFAULT_PLATFORM_BRAND_NAME}"

async def _resolve_client_branding(
    client: dict[str, Any],
    *,
    billing: dict[str, Any] | None = None,
    profile: dict[str, Any] | None = None,
) -> dict[str, Any]:
    billing_snapshot = billing or await get_client_billing_snapshot(client["client_id"])
    profile_row = profile or await get_business_profile(client["client_id"]) or {}
    site_branding = await get_site_branding_snapshot()
    plan_code = sanitize_text(billing_snapshot.get("plan_code"), max_length=40) or "trial"
    branding_banned = bool(billing_snapshot.get("is_branding_banned"))
    custom_name_allowed = not branding_banned and plan_allows_custom_brand_name(plan_code)
    custom_logo_allowed = not branding_banned and plan_allows_custom_logo(plan_code)
    custom_favicon_allowed = not branding_banned and plan_allows_custom_favicon(plan_code)
    requested_display_name = sanitize_text(profile_row.get("brand_display_name"), max_length=120) or None
    base_business_name = sanitize_text(client.get("business_name"), max_length=200) or DEFAULT_WIDGET_BRAND_NAME
    display_name = requested_display_name if custom_name_allowed and requested_display_name else base_business_name
    if branding_banned:
        display_name = DEFAULT_WIDGET_BRAND_NAME

    site_logo_image_url = sanitize_text(site_branding.get("logo_image_url"), max_length=1000) or None
    site_favicon_image_url = sanitize_text(site_branding.get("favicon_image_url"), max_length=1000) or None
    logo_image_url = sanitize_text(profile_row.get("logo_image_url"), max_length=1000) if custom_logo_allowed else None
    favicon_image_url = sanitize_text(profile_row.get("favicon_image_url"), max_length=1000) if custom_favicon_allowed else None
    if not logo_image_url:
        logo_image_url = site_logo_image_url
    if not favicon_image_url and custom_favicon_allowed:
        favicon_image_url = logo_image_url
    if not favicon_image_url:
        favicon_image_url = site_favicon_image_url or logo_image_url

    watermark_required = branding_banned or plan_requires_trendingai_watermark(plan_code)
    return {
        "display_name": display_name,
        "logo_image_url": logo_image_url or None,
        "favicon_image_url": favicon_image_url or None,
        "watermark_required": watermark_required,
        "watermark_text": DEFAULT_POWERED_BY_LABEL if watermark_required else None,
        "branding_banned": branding_banned,
        "custom_name_allowed": custom_name_allowed,
        "custom_logo_allowed": custom_logo_allowed,
        "custom_favicon_allowed": custom_favicon_allowed,
        "plan_code": plan_code,
    }


async def _create_settings_audit_entry(current_client: dict[str, Any], action_type: str, note: str) -> None:
    try:
        await create_settings_audit_log(
            current_client["client_id"],
            action_type,
            _audit_actor_label(current_client),
            sanitize_text(note, max_length=2000),
        )
    except Exception:
        logger.exception("Unable to create settings audit log for %s", current_client.get("client_id"))

def _ensure_revision_match(expected_revision: str | None, current_revision: str, *, section_name: str) -> None:
    safe_expected = _normalize_revision(expected_revision)
    if safe_expected != current_revision:
        raise HTTPException(
            status_code=409,
            detail=f"{section_name} was updated in another tab or by another admin. Refresh once and save again.",
        )


async def _apply_client_account_settings(payload: "AccountSettingsPayload", current_client: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    latest_client = await get_client_by_id(current_client["client_id"]) or current_client
    _ensure_revision_match(payload.revision, _client_settings_revision(latest_client), section_name="Account settings")

    current_email = sanitize_text(latest_client.get("email"), max_length=255).lower() or None
    current_phone = sanitize_text(latest_client.get("phone_number"), max_length=40) or None
    next_email = current_email
    next_phone = current_phone
    changed_fields: list[str] = []

    if (payload.email or "").strip():
        validated_email = _validate_email(payload.email)
        if validated_email != current_email:
            existing_email_client = await get_client_by_email(validated_email)
            if existing_email_client and existing_email_client.get("client_id") != latest_client.get("client_id"):
                raise HTTPException(status_code=409, detail="Email is already registered.")
            next_email = validated_email
            changed_fields.append("email")

    if (payload.phone_number or "").strip():
        validated_phone = _validate_phone_number(payload.phone_number or "")
        if validated_phone != current_phone:
            existing_phone_client = await get_client_by_phone_number(validated_phone)
            if existing_phone_client and existing_phone_client.get("client_id") != latest_client.get("client_id"):
                raise HTTPException(status_code=409, detail="Phone number is already registered.")
            next_phone = validated_phone
            changed_fields.append("phone_number")

    next_password_hash: str | None = None
    if (payload.password or "").strip():
        next_password_hash = _hash_password(_validate_password(payload.password))
        changed_fields.append("password")

    next_m_pin_hash: str | None = None
    if (payload.m_pin or "").strip():
        next_m_pin_hash = _hash_m_pin(_validate_m_pin(payload.m_pin))
        changed_fields.append("m_pin")

    if not changed_fields:
        return latest_client, []

    current_password_hash = sanitize_text(latest_client.get("password_hash"), max_length=255) or None
    current_m_pin_hash = sanitize_text(latest_client.get("m_pin_hash"), max_length=255) or None
    changing_password_scope = any(field in changed_fields for field in {"email", "password"})
    changing_pin_scope = any(field in changed_fields for field in {"phone_number", "m_pin"})

    if changing_password_scope:
        password_verified = False
        if current_password_hash:
            if (payload.current_password or "").strip():
                password_verified, _ = _verify_password(payload.current_password or "", current_password_hash)
            if not password_verified:
                raise HTTPException(
                    status_code=403,
                    detail="Current password is required to change email or password.",
                )
        elif current_m_pin_hash:
            if (payload.current_m_pin or "").strip():
                password_verified, _ = _verify_m_pin(payload.current_m_pin or "", current_m_pin_hash)
            if not password_verified:
                raise HTTPException(
                    status_code=403,
                    detail="Current M-PIN is required until a password is configured.",
                )

    if changing_pin_scope:
        m_pin_verified = False
        if current_m_pin_hash:
            if (payload.current_m_pin or "").strip():
                m_pin_verified, _ = _verify_m_pin(payload.current_m_pin or "", current_m_pin_hash)
            if not m_pin_verified:
                raise HTTPException(
                    status_code=403,
                    detail="Current M-PIN is required to change mobile or M-PIN.",
                )
        elif current_password_hash:
            if (payload.current_password or "").strip():
                m_pin_verified, _ = _verify_password(payload.current_password or "", current_password_hash)
            if not m_pin_verified:
                raise HTTPException(
                    status_code=403,
                    detail="Current password is required until an M-PIN is configured.",
                )

    updated_client = await update_client_auth_credentials(
        latest_client["client_id"],
        phone_number=next_phone,
        email=next_email,
        password_hash=next_password_hash,
        m_pin_hash=next_m_pin_hash,
    )
    if not updated_client:
        raise HTTPException(status_code=404, detail="Client not found.")

    await invalidate_client_auth_cache(
        latest_client["client_id"],
        phone_number=next_phone,
        email=next_email,
        previous_phone_number=current_phone,
        previous_email=current_email,
    )
    return updated_client, list(dict.fromkeys(changed_fields))


def _widget_allowed_suffixes() -> set[str]:
    allowed: set[str] = set()
    for suffixes in WIDGET_ALLOWED_FILENAME_EXTENSIONS.values():
        allowed.update(suffixes)
    return allowed


def _staff_feature_for_path(path: str) -> str | None:
    normalized_path = (path or "").strip().lower()
    if normalized_path.startswith("/api/client/live-chat/"):
        return "live_chat"
    if normalized_path.startswith("/api/client/deepsight/"):
        return "deepsight"
    if normalized_path.startswith("/api/client/billing/"):
        return "billing"
    if normalized_path.startswith("/api/client/analytics") or normalized_path.startswith("/api/client/dashboard-overview"):
        return "analytics"
    if normalized_path.startswith("/api/client/leads") or normalized_path.startswith("/api/client/orders") or normalized_path.startswith("/api/client/scheduled-tasks"):
        return "analytics"
    if normalized_path.startswith("/api/client/knowledge") or normalized_path.startswith("/api/client/scrape"):
        return "knowledge"
    if normalized_path.startswith("/api/client/settings") or normalized_path.startswith("/api/client/business-profile") or normalized_path.startswith("/api/client/persona") or normalized_path.startswith("/api/client/integrations") or normalized_path.startswith("/api/client/widget-settings"):
        return "settings"
    if normalized_path.startswith(PRIMARY_CHAT_ROUTE_PREFIX):
        return PRIMARY_CHAT_FEATURE_KEY
    if normalized_path.startswith("/api/v1/client/invite-staff") or normalized_path.startswith("/api/v1/client/invites") or normalized_path.startswith("/api/v1/client/staff"):
        return "settings"
    return None


def _generate_widget_session_id() -> str:
    return f"sess_{uuid.uuid4().hex}"


def _normalize_widget_session_id(value: str | None) -> str:
    return sanitize_text(value, max_length=120) or ""


def _extract_widget_session_token(request: Request, fallback: str | None = None) -> str:
    authorization = (request.headers.get("authorization") or "").strip()
    if authorization.lower().startswith("bearer "):
        return sanitize_text(authorization[7:].strip(), max_length=2048) or ""
    header_token = (request.headers.get("x-widget-session-token") or "").strip()
    if header_token:
        return header_token
    if fallback:
        return fallback
    return sanitize_text(request.query_params.get("session_token"), max_length=2048) or ""


def _resolve_widget_session(client_id: str, session_id: str | None, session_token: str | None) -> tuple[str, str]:
    safe_session_id = _normalize_widget_session_id(session_id)
    safe_session_token = sanitize_text(session_token, max_length=2048) or ""
    if safe_session_id and safe_session_token:
        try:
            payload = decode_widget_session_token(safe_session_token)
            if payload.get("client_id") == client_id and payload.get("session_id") == safe_session_id:
                return safe_session_id, create_widget_session_token(client_id, safe_session_id)
        except HTTPException:
            pass
    resolved_session_id = _generate_widget_session_id()
    return resolved_session_id, create_widget_session_token(client_id, resolved_session_id)


def _require_widget_session(client_id: str, session_id: str | None, session_token: str | None) -> str:
    safe_session_id = _normalize_widget_session_id(session_id)
    safe_session_token = sanitize_text(session_token, max_length=2048) or ""
    if not safe_session_id or not safe_session_token:
        raise HTTPException(status_code=401, detail="Widget session token is required.")
    payload = decode_widget_session_token(safe_session_token)
    if payload.get("client_id") != client_id or payload.get("session_id") != safe_session_id:
        raise HTTPException(status_code=401, detail="Widget session is invalid.")
    return safe_session_id


def _parse_websocket_subprotocols(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def _extract_live_chat_ws_ticket(websocket: WebSocket) -> str:
    protocols = _parse_websocket_subprotocols(websocket.headers.get("sec-websocket-protocol"))
    for item in protocols:
        if item.startswith("rf-admin-ticket."):
            return item.removeprefix("rf-admin-ticket.")
    return ""


def _extract_live_actor_from_request(request: Request) -> tuple[str, str]:
    actor_id = sanitize_text(request.headers.get("x-live-actor-id"), max_length=120) or ""
    actor_label = sanitize_text(request.headers.get("x-live-actor-label"), max_length=120) or ""
    return actor_id, actor_label


def _live_actor_identity(current_client: dict[str, Any]) -> tuple[str, str]:
    auth_role = sanitize_text(current_client.get("auth_role"), max_length=20) or "client"
    if auth_role == "staff":
        staff_user_id = sanitize_text(current_client.get("staff_user_id"), max_length=100) or ""
        staff_name = sanitize_text(current_client.get("staff_name"), max_length=120) or sanitize_text(current_client.get("name"), max_length=120) or "Staff"
        return (f"staff:{staff_user_id}" if staff_user_id else "", staff_name)
    owner_label = sanitize_text(current_client.get("name"), max_length=120) or sanitize_text(current_client.get("business_name"), max_length=120) or "Owner"
    return f"owner:{sanitize_text(current_client.get('client_id'), max_length=100) or ''}", owner_label


def _extract_staff_user_id_from_actor(actor_id: str | None) -> str:
    safe_actor_id = sanitize_text(actor_id, max_length=160) or ""
    if safe_actor_id.startswith("staff:"):
        return sanitize_text(safe_actor_id.split(":", 1)[1], max_length=100) or ""
    return ""


def _staff_socket_key(client_id: str, staff_user_id: str) -> str:
    return f"{sanitize_text(client_id, max_length=100) or ''}:{sanitize_text(staff_user_id, max_length=100) or ''}"


def _sanitize_page_url(value: str | None) -> str:
    raw = (value or "").strip()
    if not raw:
        return ""
    lowered_raw = raw.lower()
    if any(lowered_raw.startswith(prefix) for prefix in PRIMARY_CHAT_ALIAS_PREFIXES):
        return PRIMARY_CHAT_CHANNEL_SLUG
    try:
        parsed = urlparse(raw)
    except ValueError:
        return sanitize_text(raw, max_length=255) or ""
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        return sanitize_text(parsed.path or raw, max_length=255) or ""

    safe_query_parts: list[str] = []
    sensitive_tokens = {"token", "auth", "password", "pass", "otp", "code", "email", "phone", "mobile", "name", "lead", "session", "key"}
    for raw_pair in (parsed.query or "").split("&"):
        if not raw_pair:
            continue
        key = raw_pair.split("=", 1)[0].strip().lower()
        if not key:
            continue
        if any(token in key for token in sensitive_tokens):
            safe_query_parts.append(f"{key}=redacted")
        else:
            safe_query_parts.append(key)

    query = "&".join(safe_query_parts[:6])
    sanitized = f"{parsed.scheme}://{parsed.netloc}{parsed.path or '/'}"
    if query:
        sanitized = f"{sanitized}?{query}"
    return sanitize_text(sanitized, max_length=255) or ""


def _sanitize_visitor_journey_entries(
    entries: Any,
    *,
    fallback_page_url: str = "",
    fallback_timestamp: str | None = None,
) -> list[dict[str, str]]:
    raw_entries = entries if isinstance(entries, list) else []
    if not raw_entries and fallback_page_url:
        raw_entries = [{"url": fallback_page_url, "at": fallback_timestamp or datetime.now(timezone.utc).isoformat()}]

    normalized_entries: list[dict[str, str]] = []
    for raw_entry in raw_entries[-30:]:
        if not isinstance(raw_entry, dict):
            continue
        safe_url = _sanitize_page_url(raw_entry.get("url") or raw_entry.get("pageUrl") or "")
        if not safe_url:
            continue
        raw_timestamp = (
            sanitize_text(
                raw_entry.get("at") or raw_entry.get("timestamp") or raw_entry.get("occurredAt"),
                max_length=80,
            )
            or ""
        )
        parsed_timestamp: datetime | None = None
        if raw_timestamp:
            try:
                parsed_timestamp = datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
            except ValueError:
                parsed_timestamp = None
        if parsed_timestamp is not None and parsed_timestamp.tzinfo is None:
            parsed_timestamp = parsed_timestamp.replace(tzinfo=timezone.utc)
        safe_timestamp = parsed_timestamp.astimezone(timezone.utc).isoformat() if parsed_timestamp else datetime.now(timezone.utc).isoformat()
        if normalized_entries and normalized_entries[-1]["url"] == safe_url:
            normalized_entries[-1]["at"] = safe_timestamp
            continue
        normalized_entries.append({"url": safe_url, "at": safe_timestamp})
    return normalized_entries[-30:]


def _deserialize_visitor_journey(value: Any) -> list[dict[str, str]]:
    if isinstance(value, list):
        return _sanitize_visitor_journey_entries(value)
    if not isinstance(value, str) or not value:
        return []
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return []
    return _sanitize_visitor_journey_entries(parsed)


def _extract_request_ip(request: Request) -> str:
    forwarded = sanitize_text(
        request.headers.get("cf-connecting-ip")
        or request.headers.get("x-real-ip")
        or request.headers.get("x-forwarded-for"),
        max_length=255,
    )
    if forwarded:
        return sanitize_text(forwarded.split(",")[0], max_length=128) or "unknown"
    return sanitize_text(request.client.host if request.client else "unknown", max_length=128) or "unknown"


async def _track_dashboard_security_event(
    client_id: str,
    *,
    request: Request,
    route_name: str,
    threshold: int = DASHBOARD_SECURITY_LOG_THRESHOLD,
) -> None:
    if not client_id or chat_memory_redis is None:
        return
    client_ip = _extract_request_ip(request)
    fingerprint = f"{client_id}:{route_name}:{client_ip}"
    counter_key = f"dashboard-security:{fingerprint}"
    logged_key = f"dashboard-security:logged:{fingerprint}"
    try:
        count = await increment_counter(
            chat_memory_redis,
            counter_key,
            ttl_seconds=DASHBOARD_SECURITY_WINDOW_SECONDS,
        )
        if count < threshold:
            return
        logged = await chat_memory_redis.set(
            logged_key,
            datetime.now(timezone.utc).isoformat(),
            nx=True,
            ex=DASHBOARD_SECURITY_WINDOW_SECONDS,
        )
        if not logged:
            return
        await create_dashboard_audit_log(
            client_id,
            f"dashboard.{route_name}.burst",
            "warn",
            f"High-frequency access detected from {client_ip} on {route_name}. count={count} window={DASHBOARD_SECURITY_WINDOW_SECONDS}s",
            fingerprint=fingerprint,
        )
    except Exception:
        logger.exception("Unable to track dashboard security event for %s", fingerprint)


async def _parse_analytics_ping_payload(request: Request) -> dict[str, Any]:
    content_type = (request.headers.get("content-type") or "").lower()
    if "application/json" in content_type:
        parsed = await request.json()
        return parsed if isinstance(parsed, dict) else {}
    if "application/x-www-form-urlencoded" in content_type or "multipart/form-data" in content_type:
        form = await request.form()
        return {key: value for key, value in form.items()}
    raw_body = await request.body()
    if not raw_body:
        return {}
    try:
        parsed = json.loads(raw_body.decode("utf-8", errors="ignore"))
        return parsed if isinstance(parsed, dict) else {}
    except ValueError:
        return {}


def _parse_browser_os(user_agent: str | None) -> tuple[str, str]:
    raw = (user_agent or "").strip().lower()
    if not raw:
        return "Unknown browser", "Unknown OS"

    browser = "Unknown browser"
    os_name = "Unknown OS"

    if "edg/" in raw:
        browser = "Edge"
    elif "chrome/" in raw and "edg/" not in raw:
        browser = "Chrome"
    elif "safari/" in raw and "chrome/" not in raw:
        browser = "Safari"
    elif "firefox/" in raw:
        browser = "Firefox"
    elif "opr/" in raw or "opera" in raw:
        browser = "Opera"

    if "windows" in raw:
        os_name = "Windows"
    elif "android" in raw:
        os_name = "Android"
    elif "iphone" in raw or "ipad" in raw or "ios" in raw:
        os_name = "iOS"
    elif "mac os x" in raw or "macintosh" in raw:
        os_name = "macOS"
    elif "linux" in raw:
        os_name = "Linux"

    return browser, os_name


def _resolve_geo_location(headers: Any) -> str:
    country = sanitize_text(
        headers.get("cf-ipcountry")
        or headers.get("x-vercel-ip-country")
        or headers.get("x-country-code"),
        max_length=32,
    )
    region = sanitize_text(headers.get("x-vercel-ip-country-region"), max_length=64)
    city = sanitize_text(headers.get("x-vercel-ip-city"), max_length=80)
    parts = [part for part in [city, region, country] if part]
    return ", ".join(parts[:3]) or "Unknown"


def _looks_like_jpeg(file_bytes: bytes) -> bool:
    return file_bytes.startswith(b"\xff\xd8\xff")


def _looks_like_png(file_bytes: bytes) -> bool:
    return file_bytes.startswith(b"\x89PNG\r\n\x1a\n")


def _looks_like_webp(file_bytes: bytes) -> bool:
    return len(file_bytes) >= 12 and file_bytes[:4] == b"RIFF" and file_bytes[8:12] == b"WEBP"


def _looks_like_pdf(file_bytes: bytes) -> bool:
    return file_bytes.startswith(b"%PDF-")


def _detected_image_mime_type(file_bytes: bytes) -> str | None:
    if _looks_like_jpeg(file_bytes):
        return "image/jpeg"
    if _looks_like_png(file_bytes):
        return "image/png"
    if _looks_like_webp(file_bytes):
        return "image/webp"
    return None


def _detected_widget_asset_type(file_bytes: bytes) -> str | None:
    image_type = _detected_image_mime_type(file_bytes)
    if image_type:
        return image_type
    if _looks_like_pdf(file_bytes):
        return "application/pdf"
    return None


def _extract_cloudinary_public_id(asset_url: str) -> tuple[str, str] | None:
    parsed = urlparse((asset_url or "").strip())
    if parsed.netloc.lower() != "res.cloudinary.com":
        return None
    path_parts = [part for part in parsed.path.split("/") if part]
    if len(path_parts) < 6:
        return None
    resource_type = path_parts[1].strip().lower()
    version_index = next((index for index, part in enumerate(path_parts) if part.startswith("v") and part[1:].isdigit()), -1)
    if version_index < 0 or version_index + 1 >= len(path_parts):
        return None
    public_parts = path_parts[version_index + 1 :]
    if not public_parts:
        return None
    last_segment = public_parts[-1]
    stem, dot, _suffix = last_segment.rpartition(".")
    public_parts[-1] = stem if dot else last_segment
    public_id = "/".join(part for part in public_parts if part)
    if not public_id.startswith("ai-agent/"):
        return None
    return public_id, resource_type or "image"


async def _delete_cloudinary_asset(asset_url: str, *, content_type: str | None = None) -> bool:
    parsed = _extract_cloudinary_public_id(asset_url)
    if not parsed:
        raise HTTPException(status_code=500, detail="Unable to determine uploaded asset identifier for cleanup.")
    public_id, detected_resource_type = parsed
    resource_type = "raw" if (content_type or "").strip().lower() == "application/pdf" else detected_resource_type
    result = await asyncio.to_thread(
        cloudinary.uploader.destroy,
        public_id,
        resource_type=resource_type,
        invalidate=True,
    )
    outcome = str((result or {}).get("result") or "").strip().lower()
    return outcome in {"ok", "not found"}


async def _upload_secure_image(file: UploadFile, client_id: str, folder_name: str) -> str:
    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Upload file is empty.")
    if len(file_bytes) > MAX_BUSINESS_PROFILE_IMAGE_UPLOAD_BYTES:
        raise HTTPException(status_code=400, detail="Image size must be 2MB or smaller.")

    provided_type = (file.content_type or "").lower().strip()
    detected_type = _detected_image_mime_type(file_bytes)
    if provided_type not in ALLOWED_IMAGE_MIME_TYPES or detected_type not in ALLOWED_IMAGE_MIME_TYPES or provided_type != detected_type:
        raise HTTPException(status_code=400, detail="Only JPEG, PNG, or WEBP images are allowed.")
    extension = Path((file.filename or "").strip()).suffix.lower()
    allowed_extensions = WIDGET_ALLOWED_FILENAME_EXTENSIONS.get(detected_type, set())
    ensure_safe_filename(file.filename, field_name="Image filename", allowed_extensions=allowed_extensions)
    if not extension or extension not in allowed_extensions:
        raise HTTPException(status_code=400, detail="Only .jpg, .jpeg, .png, or .webp images are allowed.")

    secure_public_id = uuid.uuid4().hex
    upload_result = await asyncio.to_thread(
        cloudinary.uploader.upload,
        file_bytes,
        resource_type="image",
        folder=f"ai-agent/{client_id}/{folder_name}",
        public_id=secure_public_id,
        overwrite=True,
    )
    secure_url = str(upload_result.get("secure_url") or "").strip()
    if not secure_url:
        raise HTTPException(status_code=500, detail="Image upload failed.")
    return secure_url


async def _upload_secure_widget_asset(file: UploadFile, client_id: str) -> tuple[str, str]:
    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Upload file is empty.")
    if len(file_bytes) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=400, detail="File size must be 5MB or smaller.")

    provided_type = (file.content_type or "").lower().strip()
    detected_type = _detected_widget_asset_type(file_bytes)
    allowed_types = ALLOWED_IMAGE_MIME_TYPES | {"application/pdf"}
    if provided_type not in allowed_types or detected_type not in allowed_types or provided_type != detected_type:
        raise HTTPException(status_code=400, detail="Only JPEG, PNG, WEBP, or PDF files are allowed.")
    extension = Path((file.filename or "").strip()).suffix.lower()
    allowed_extensions = WIDGET_ALLOWED_FILENAME_EXTENSIONS.get(detected_type, set())
    if not extension or extension not in allowed_extensions:
        raise HTTPException(status_code=400, detail="The uploaded file extension does not match the detected file type.")

    upload_result = await asyncio.to_thread(
        cloudinary.uploader.upload,
        file_bytes,
        resource_type="raw" if detected_type == "application/pdf" else "image",
        folder=f"ai-agent/{client_id}/widget-uploads",
        public_id=uuid.uuid4().hex,
        overwrite=True,
    )
    secure_url = str(upload_result.get("secure_url") or "").strip()
    if not secure_url:
        raise HTTPException(status_code=500, detail="File upload failed.")
    return secure_url, detected_type


async def _upload_business_profile_asset(file: UploadFile, client_id: str) -> tuple[str, str, str, bytes]:
    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Upload file is empty.")
    if len(file_bytes) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=400, detail="File size must be 5MB or smaller.")

    provided_type = (file.content_type or "").lower().strip()
    detected_type = _detected_widget_asset_type(file_bytes)
    allowed_types = ALLOWED_IMAGE_MIME_TYPES | {"application/pdf"}
    if provided_type not in allowed_types or detected_type not in allowed_types or provided_type != detected_type:
        raise HTTPException(status_code=400, detail="Only JPEG, PNG, WEBP, or PDF files are allowed.")
    if detected_type in ALLOWED_IMAGE_MIME_TYPES and len(file_bytes) > MAX_BUSINESS_PROFILE_IMAGE_UPLOAD_BYTES:
        raise HTTPException(status_code=400, detail="Image size must be 2MB or smaller.")

    extension = Path((file.filename or "").strip()).suffix.lower()
    allowed_extensions = WIDGET_ALLOWED_FILENAME_EXTENSIONS.get(detected_type, set())
    safe_filename = ensure_safe_filename(
        file.filename,
        field_name="Reference filename",
        allowed_extensions=allowed_extensions,
    )
    if not extension or extension not in allowed_extensions:
        raise HTTPException(status_code=400, detail="The uploaded file extension does not match the detected file type.")

    upload_result = await asyncio.to_thread(
        cloudinary.uploader.upload,
        file_bytes,
        resource_type="raw" if detected_type == "application/pdf" else "image",
        folder=f"ai-agent/{client_id}/profile-assets",
        public_id=uuid.uuid4().hex,
        overwrite=True,
    )
    secure_url = str(upload_result.get("secure_url") or "").strip()
    if not secure_url:
        raise HTTPException(status_code=500, detail="File upload failed.")
    return secure_url, detected_type, safe_filename, file_bytes


def _normalize_domain(value: str) -> str | None:
    parsed = urlparse((value or "").strip())
    hostname = (parsed.hostname or "").lower().strip()
    return hostname or None


async def _refresh_business_profile_knowledge(current_client: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    assets = await list_business_profile_assets(current_client["client_id"], limit=None)
    existing_chunks = await list_knowledge_chunks_by_source_type(current_client["client_id"], "business_profile")
    for chunk in existing_chunks:
        await delete_knowledge_record(chunk["id"])
    await delete_knowledge_chunks_by_source_type(current_client["client_id"], "business_profile")
    return await embed_knowledge(
        client_id=current_client["client_id"],
        text=_build_business_profile_memory(current_client, profile, assets),
        source="business-profile",
        source_type="business_profile",
    )


async def _process_knowledge_sync_job(job: dict[str, Any]) -> None:
    job_type = sanitize_text(job.get("job_type"), max_length=40) or ""
    client_id = sanitize_text(job.get("client_id"), max_length=100) or ""
    if not client_id:
        return

    if job_type == "business_profile_sync":
        current_client = await get_client_by_id(client_id)
        if not current_client:
            return
        profile = await get_business_profile(client_id) or {}
        await _refresh_business_profile_knowledge(current_client, profile)
        await _invalidate_client_read_caches(client_id, phone_number=current_client.get("phone_number"))
        return

    if job_type == "knowledge_embed":
        source_label = sanitize_text(job.get("source"), max_length=1000) or "manual-entry"
        source_type = sanitize_text(job.get("source_type"), max_length=40) or "text"
        sync_result = await embed_knowledge(
            client_id=client_id,
            text=sanitize_text(job.get("text"), max_length=140000) or "",
            source=source_label,
            source_type=source_type,
            extra_metadata=job.get("extra_metadata") if isinstance(job.get("extra_metadata"), dict) else None,
        )
        if sync_result.get("indexed_chunks", 0):
            await record_knowledge_source(
                client_id,
                source_type,
                source_label,
            )
            await recompute_knowledge_summary(client_id)
            await _record_knowledge_activity(
                client_id,
                activity_type="Training Sync",
                source_label=source_label,
                body=f"Indexed {int(sync_result.get('indexed_chunks') or 0)} knowledge chunk(s) from {source_type}.",
            )
        await _invalidate_client_read_caches(client_id, phone_number=sanitize_text(job.get("phone_number"), max_length=40))


async def _knowledge_sync_worker(worker_index: int) -> None:
    queue = _knowledge_sync_queue
    if queue is None:
        return
    while True:
        job = await queue.get()
        if job is None:
            queue.task_done()
            break
        try:
            await _process_knowledge_sync_job(job)
        except Exception as exc:  # noqa: BLE001
            await capture_system_exception(
                exc,
                severity="warning",
                metadata={
                    "source": "knowledge-sync-worker",
                    "worker_index": worker_index,
                    "client_id": job.get("client_id"),
                    "job_type": job.get("job_type"),
                },
                actor_scope="worker",
                actor_id=f"knowledge-sync-{worker_index}",
            )
            logger.error("Knowledge sync worker %s failed for client %s job %s", worker_index, job.get("client_id"), job.get("job_type"))
        finally:
            queue.task_done()


async def start_knowledge_sync_workers() -> None:
    global _knowledge_sync_queue
    if _knowledge_sync_workers:
        return
    _knowledge_sync_queue = asyncio.Queue(maxsize=KNOWLEDGE_SYNC_QUEUE_MAXSIZE)
    for index in range(KNOWLEDGE_SYNC_WORKERS):
        _knowledge_sync_workers.append(asyncio.create_task(_knowledge_sync_worker(index + 1)))


async def close_knowledge_sync_workers() -> None:
    global _knowledge_sync_queue
    queue = _knowledge_sync_queue
    if queue is None:
        return
    for _ in _knowledge_sync_workers:
        await queue.put(None)
    await asyncio.gather(*_knowledge_sync_workers, return_exceptions=True)
    _knowledge_sync_workers.clear()
    _knowledge_sync_queue = None


def get_knowledge_sync_stats() -> dict[str, int | bool]:
    queue = _knowledge_sync_queue
    return {
        "queue_enabled": queue is not None,
        "queue_depth": queue.qsize() if queue is not None else 0,
        "worker_count": len(_knowledge_sync_workers),
        "queue_capacity": KNOWLEDGE_SYNC_QUEUE_MAXSIZE,
    }


def enqueue_business_profile_sync(client_id: str) -> bool:
    queue = _knowledge_sync_queue
    job = {"job_type": "business_profile_sync", "client_id": client_id}
    if queue is None:
        asyncio.create_task(_process_knowledge_sync_job(job))
        return True
    try:
        queue.put_nowait(job)
        return True
    except asyncio.QueueFull:
        logger.warning("Knowledge sync queue full for client %s business profile sync", client_id)
        asyncio.create_task(_process_knowledge_sync_job(job))
        return False


def enqueue_knowledge_embed_job(
    *,
    client_id: str,
    phone_number: str | None,
    text: str,
    source: str,
    source_type: str,
    extra_metadata: dict[str, Any] | None = None,
) -> bool:
    queue = _knowledge_sync_queue
    job = {
        "job_type": "knowledge_embed",
        "client_id": client_id,
        "phone_number": phone_number,
        "text": text,
        "source": source,
        "source_type": source_type,
        "extra_metadata": extra_metadata or {},
    }
    if queue is None:
        asyncio.create_task(_process_knowledge_sync_job(job))
        return True
    try:
        queue.put_nowait(job)
        return True
    except asyncio.QueueFull:
        logger.warning("Knowledge sync queue full for client %s knowledge embed", client_id)
        asyncio.create_task(_process_knowledge_sync_job(job))
        return False


async def _enforce_business_profile_asset_quota(client_id: str, owner_user_id: str | None = None) -> None:
    asset_count = await count_business_profile_assets(client_id, owner_user_id)
    if asset_count >= MAX_BUSINESS_PROFILE_ASSETS_PER_CLIENT:
        raise HTTPException(
            status_code=400,
            detail=f"Reference file limit reached. Delete old files or keep uploads under {MAX_BUSINESS_PROFILE_ASSETS_PER_CLIENT} items.",
        )


async def _enforce_knowledge_quota(client_id: str, text: str) -> None:
    source_count, chunk_count = await asyncio.gather(
        count_knowledge_sources(client_id),
        count_knowledge_chunks(client_id),
    )
    if source_count >= MAX_KNOWLEDGE_SOURCES_PER_CLIENT:
        raise HTTPException(
            status_code=400,
            detail=f"Knowledge source limit reached. Keep total sources under {MAX_KNOWLEDGE_SOURCES_PER_CLIENT}.",
        )

    estimated_chunks = len(chunk_text(text))
    if estimated_chunks > MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD:
        raise HTTPException(
            status_code=400,
            detail=f"This upload is too large for one sync. Keep it under about {MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD} chunks or split it into smaller files.",
        )

    if chunk_count + estimated_chunks > MAX_KNOWLEDGE_CHUNKS_PER_CLIENT:
        raise HTTPException(
            status_code=400,
            detail=f"Knowledge chunk limit reached. Delete old knowledge or keep total chunks under {MAX_KNOWLEDGE_CHUNKS_PER_CLIENT}.",
        )


def _truncate_knowledge_text_to_chunk_budget(text: str, *, max_chunks: int) -> tuple[str, bool]:
    normalized = sanitize_text(text, max_length=200000) or ""
    if not normalized:
        return "", False
    chunks = chunk_text(normalized)
    if len(chunks) <= max_chunks:
        return normalized, False
    truncated = " ".join(chunks[:max_chunks]).strip()
    return truncated, True


def _find_lead(leads: list[dict[str, Any]], lead_id: str) -> dict[str, Any] | None:
    for lead in leads:
        if lead.get("id") == lead_id:
            return lead
    return None


def _safe_csv_cell(value: Any) -> str:
    text = sanitize_text("" if value is None else str(value), max_length=50_000)
    if text.startswith(("=", "+", "-", "@")):
        return f"'{text}"
    return text


def _build_leads_csv(leads: list[dict[str, Any]]) -> str:
    buffer = StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["Lead ID", "Session ID", "Name", "Phone", "Intent Summary", "Created At", "Updated At"])
    for lead in leads:
        writer.writerow(
            [
                _safe_csv_cell(lead.get("id")),
                _safe_csv_cell(lead.get("session_id")),
                _safe_csv_cell(lead.get("user_name")),
                _safe_csv_cell(lead.get("user_phone")),
                _safe_csv_cell(lead.get("intent_summary")),
                _safe_csv_cell(lead.get("created_at")),
                _safe_csv_cell(lead.get("updated_at")),
            ]
        )
    return buffer.getvalue()


async def _process_due_reminders() -> None:
    due_tasks = await list_due_scheduled_tasks()
    for task in due_tasks:
        dedupe_key = f"reminder:notified:{task['id']}"
        if await get_json_cache(dedupe_key):
            continue
        payload = {
            "type": "task_due",
            "taskId": task["id"],
            "leadId": task["lead_id"],
            "taskType": task.get("task_type"),
            "scheduledTime": task.get("scheduled_time"),
            "title": f"Reminder: {task.get('task_type', 'Follow-up')}",
            "message": f"Call {task.get('user_name') or 'lead'} now regarding {task.get('intent_summary') or 'follow-up'}.",
        }
        await _broadcast_to_admins(task["client_id"], payload)
        await set_json_cache(dedupe_key, {"sent": True}, REMINDER_DEDUPE_TTL_SECONDS)

cloudinary.config(
    cloud_name=os.getenv("CLOUDINARY_CLOUD_NAME"),
    api_key=os.getenv("CLOUDINARY_API_KEY"),
    api_secret=os.getenv("CLOUDINARY_API_SECRET"),
    secure=True,
)

@asynccontextmanager
async def lifespan(_: FastAPI):
    global STARTUP_ERROR

    async def _warmup() -> None:
        global STARTUP_ERROR
        try:
            log_event(logger, logging.INFO, "backend_warmup_started")
            await init_db()
            await start_realtime_broker_listener(_handle_realtime_envelope)
            await start_session_event_worker(_process_session_event)
            await start_crm_delivery_workers()
            await start_knowledge_sync_workers()
            await start_knowledge_crawl_workers(process_knowledge_crawl_job)
            if not SCHEDULER.running:
                SCHEDULER.add_job(_process_due_reminders, "interval", seconds=20, id="due-reminders", replace_existing=True)
                SCHEDULER.add_job(_archive_expired_internal_sops_job, "interval", minutes=30, id="archive-expired-internal-sops", replace_existing=True)
                if DEEPSIGHT_ANALYTICS_INLINE_FLUSH_ENABLED:
                    SCHEDULER.add_job(
                        flush_analytics_queue,
                        "interval",
                        seconds=DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS,
                        id="deepsight-analytics-flush",
                        replace_existing=True,
                    )
                SCHEDULER.start()
            STARTUP_READY.set()
            STARTUP_ERROR = None
            log_event(logger, logging.INFO, "backend_warmup_completed")
        except Exception as exc:  # noqa: BLE001
            STARTUP_ERROR = str(exc)
            record_background_failure("warmup")
            await capture_system_exception(exc, severity="critical", metadata={"source": "backend-warmup"}, actor_scope="worker", actor_id="warmup")
            log_exception(logger, "backend_warmup_failed", exc, startup_error=STARTUP_ERROR)

    warmup_task = asyncio.create_task(_warmup())
    try:
        await asyncio.wait_for(asyncio.shield(warmup_task), timeout=STARTUP_WARMUP_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        logger.warning("Backend warmup is continuing in the background after %s seconds.", STARTUP_WARMUP_TIMEOUT_SECONDS)
    yield
    if SCHEDULER.running:
        SCHEDULER.shutdown(wait=False)
    await close_crm_delivery_workers()
    await close_knowledge_crawl_workers()
    await close_knowledge_sync_workers()
    await close_session_event_worker()
    await close_redis_connection()
    await close_database_resources()
    await close_vector_resources()
    await close_realtime_resources()


app = FastAPI(title="Multi-Tenant AI Agent SaaS", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.state.limiter = slowapi_limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=ALLOWED_HOSTS)
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_origin_regex=None,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1000)



def _get_process_memory_mb() -> float | None:
    try:
        import resource  # type: ignore

        rss_kb = float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss or 0)
        if os.name == "posix" and rss_kb > 0:
            return round(rss_kb / 1024.0, 2)
    except Exception:
        return None
    return None


def _get_process_cpu_percent() -> float | None:
    try:
        elapsed_wall = max(time.perf_counter() - _PROCESS_CLOCK_BASELINE, 0.001)
        elapsed_cpu = max(time.process_time() - _PROCESS_CPU_BASELINE, 0.0)
        return round(min((elapsed_cpu / elapsed_wall) * 100.0, 100.0), 2)
    except Exception:
        return None


def _build_super_admin_runtime_health() -> dict[str, Any]:
    connection_stats = SOCKET_REGISTRY.stats()
    return {
        "system": {
            "cpu_percent": _get_process_cpu_percent(),
            "memory_mb": _get_process_memory_mb(),
            "service_name": SERVICE_NAME,
        },
        "websocket": {
            "connections": {
                **connection_stats,
            }
        },
        "runtime_metrics": snapshot_runtime_metrics(),
    }


@app.middleware("http")
async def attach_request_observability(request: Request, call_next):
    request_id = sanitize_text(request.headers.get("x-request-id"), max_length=120) or uuid.uuid4().hex
    request.state.request_id = request_id
    started_at = time.perf_counter()
    method = (request.method or "GET").upper()
    path = (request.url.path or "").strip() or "/"
    try:
        response = await call_next(request)
    except Exception as exc:
        duration_ms = max(int((time.perf_counter() - started_at) * 1000), 0)
        record_http_request(method=method, path=path, status_code=500, duration_ms=duration_ms, request_id=request_id)
        error_log = await capture_system_exception(
            exc,
            request=request,
            severity="critical",
            metadata={"source": "http-request", "duration_ms": duration_ms},
        )
        log_exception(
            logger,
            "api_request_unhandled_failure",
            exc,
            request_id=request_id,
            method=method,
            path=path,
            duration_ms=duration_ms,
            error_log_id=(error_log or {}).get("id"),
        )
        raise
    duration_ms = max(int((time.perf_counter() - started_at) * 1000), 0)
    response.headers.setdefault("X-Request-ID", request_id)
    response.headers.setdefault("X-Response-Time-Ms", str(duration_ms))
    record_http_request(
        method=method,
        path=path,
        status_code=int(getattr(response, "status_code", 200) or 200),
        duration_ms=duration_ms,
        request_id=request_id,
    )
    if duration_ms >= REQUEST_SLOW_LOG_THRESHOLD_MS:
        log_event(
            logger,
            logging.WARNING,
            "api_request_slow",
            request_id=request_id,
            method=method,
            path=path,
            status_code=getattr(response, "status_code", 200),
            duration_ms=duration_ms,
        )
    elif path.startswith("/api/") and int(getattr(response, "status_code", 200) or 200) >= 400:
        log_event(
            logger,
            logging.WARNING,
            "api_request_completed_with_error",
            request_id=request_id,
            method=method,
            path=path,
            status_code=getattr(response, "status_code", 200),
            duration_ms=duration_ms,
        )
    return response


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    response = await call_next(request)
    path = (request.url.path or "").strip().lower()
    is_public_widget_runtime_path = (
        path.startswith("/api/public/widget/")
        or path == "/api/public/site-branding"
        or path == "/api/analytics/ping"
        or path.startswith("/generate-audio")
    )

    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    response.headers.setdefault("Cross-Origin-Opener-Policy", "same-origin")
    response.headers.setdefault(
        "Cross-Origin-Resource-Policy",
        "cross-origin" if is_public_widget_runtime_path else "same-site",
    )
    response.headers.setdefault("Origin-Agent-Cluster", "?1")
    response.headers.setdefault("X-Permitted-Cross-Domain-Policies", "none")
    response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains; preload")

    if path.startswith("/api/") or path in {"/health", "/healthz", "/readyz", "/livez"}:
        response.headers.setdefault("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
        response.headers.setdefault("Cache-Control", "no-store")

    return response


@app.middleware("http")
async def enforce_universal_request_security(request: Request, call_next):
    path = (request.url.path or "").strip().lower()
    is_super_admin_request = path.startswith("/api/super-admin/") or path.startswith("/api/admin/")

    try:
        if path.startswith("/api/") and not is_super_admin_request:
            await rate_limit_request(request)
            ensure_query_params_safe(request)

            content_type = (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
            if request.method.upper() in {"POST", "PUT", "PATCH"} and content_type == "application/json":
                raw_body = await request.body()
                request._body = sanitize_json_body_bytes(raw_body, max_length=12000)
    except HTTPException as exc:
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)

    return await call_next(request)


@app.middleware("http")
async def public_widget_cors(request: Request, call_next):
    path = (request.url.path or "").strip().lower()
    if (
        path.startswith("/api/public/widget/")
        or path == "/api/public/site-branding"
        or path == "/api/analytics/ping"
        or path.startswith("/generate-audio")
    ):
        origin = (request.headers.get("origin") or "").strip().rstrip("/") or "*"
        headers = {
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Widget-Session-Token",
            "Access-Control-Allow-Origin": origin,
            "Cross-Origin-Resource-Policy": "cross-origin",
        }
        if origin != "*":
            headers["Vary"] = "Origin"
        if request.method == "OPTIONS":
            return Response(status_code=204, headers=headers)
        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
    return await call_next(request)


@app.middleware("http")
async def enforce_runtime_maintenance_mode(request: Request, call_next):
    path = (request.url.path or "").strip().lower()
    if request.method == "OPTIONS":
        return await call_next(request)
    if (
        path.startswith("/api/super-admin/")
        or path.startswith("/api/admin/")
        or path in {"/health", "/healthz", "/readyz", "/livez"}
        or path.startswith("/api/auth/")
    ):
        return await call_next(request)
    settings = await get_runtime_settings_snapshot()
    if bool(settings.get("MAINTENANCE_MODE")) and (
        path.startswith("/api/client/")
        or path.startswith("/api/public/widget/")
        or path.startswith("/generate-audio")
    ):
        return JSONResponse(
            {"detail": "System maintenance is in progress. Please try again shortly."},
            status_code=503,
        )
    return await call_next(request)


@app.middleware("http")
async def client_api_cors(request: Request, call_next):
    if request.url.path.startswith("/api/client/"):
        origin = _resolve_allowed_origin(request, allowed_origins=ALLOWED_ORIGINS)
        headers = _cors_headers_for_origin(origin, allow_credentials=True)
        if request.method == "OPTIONS":
            return Response(status_code=204, headers=headers)
        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
    return await call_next(request)


@app.middleware("http")
async def enforce_staff_api_permissions(request: Request, call_next):
    feature_name = _staff_feature_for_path(request.url.path)
    if not feature_name:
        return await call_next(request)
    authorization = (request.headers.get("authorization") or "").strip()
    if not authorization.lower().startswith("bearer "):
        return await call_next(request)
    token = authorization[7:].strip()
    if not token:
        return await call_next(request)
    try:
        current_client = await decode_access_token(token)
    except HTTPException:
        return await call_next(request)
    try:
        _ensure_staff_feature_access(current_client, feature_name)
    except HTTPException as exc:
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
    return await call_next(request)


@app.middleware("http")
async def enforce_plan_api_entitlements(request: Request, call_next):
    feature_name = path_plan_feature(request.method, request.url.path)
    if not feature_name:
        return await call_next(request)
    authorization = (request.headers.get("authorization") or "").strip()
    if not authorization.lower().startswith("bearer "):
        return await call_next(request)
    token = authorization[7:].strip()
    if not token:
        return await call_next(request)
    try:
        current_client = await decode_access_token(token)
    except HTTPException:
        return await call_next(request)
    try:
        billing = await _ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], feature_name, billing=billing)
    except HTTPException as exc:
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
    return await call_next(request)


_JSON_CACHE_LOCKS: dict[str, asyncio.Lock] = {}


async def _get_or_set_json_cache(key: str, ttl_seconds: int, loader) -> Any:
    cached_value = await get_json_cache(key)
    if cached_value is not None:
        return cached_value
    lock = _JSON_CACHE_LOCKS.setdefault(key, asyncio.Lock())
    async with lock:
        cached_value = await get_json_cache(key)
        if cached_value is not None:
            return cached_value
        value = loader()
        if inspect.isawaitable(value):
            value = await value
        await set_json_cache(key, value, ttl_seconds)
        return value


async def _release_distributed_cache_lock(lock_key: str, token: str) -> None:
    if chat_memory_redis is None:
        return
    try:
        current_value = await chat_memory_redis.get(lock_key)
        normalized = current_value.decode("utf-8", errors="ignore") if isinstance(current_value, bytes) else str(current_value or "")
        if normalized == token:
            await chat_memory_redis.delete(lock_key)
    except Exception:
        logger.exception("Unable to release distributed cache lock %s", lock_key)


async def _get_or_set_json_cache_distributed(key: str, ttl_seconds: int, loader, *, lock_timeout_ms: int = DASHBOARD_CACHE_LOCK_TIMEOUT_MS) -> Any:
    cached_value = await get_json_cache(key)
    if cached_value is not None:
        return cached_value

    local_lock = _JSON_CACHE_LOCKS.setdefault(key, asyncio.Lock())
    if chat_memory_redis is None:
        async with local_lock:
            cached_value = await get_json_cache(key)
            if cached_value is not None:
                return cached_value
            value = loader()
            if inspect.isawaitable(value):
                value = await value
            await set_json_cache(key, value, ttl_seconds)
            return value

    lock_key = f"lock:{key}"
    lock_token = str(uuid.uuid4())
    acquired = False
    try:
        acquired = bool(await chat_memory_redis.set(lock_key, lock_token, nx=True, px=lock_timeout_ms))
    except Exception:
        logger.exception("Unable to acquire distributed cache lock for %s", key)

    if not acquired:
        deadline = time.monotonic() + (lock_timeout_ms / 1000)
        while time.monotonic() < deadline:
            await asyncio.sleep(0.1)
            cached_value = await get_json_cache(key)
            if cached_value is not None:
                return cached_value

    async with local_lock:
        cached_value = await get_json_cache(key)
        if cached_value is not None:
            if acquired:
                await _release_distributed_cache_lock(lock_key, lock_token)
            return cached_value
        value = loader()
        if inspect.isawaitable(value):
            value = await value
        await set_json_cache(key, value, ttl_seconds)
        if acquired:
            await _release_distributed_cache_lock(lock_key, lock_token)
        return value


async def _invalidate_client_read_caches(
    client_id: str,
    *,
    phone_number: str | None = None,
    include_widget: bool = False,
) -> None:
    keys = [
        _cache_key_client_me(client_id),
        _cache_key_client_leads(client_id),
        _cache_key_client_analytics(client_id),
        _cache_key_client_dashboard(client_id),
        _cache_key_knowledge_jobs(client_id),
        _cache_key_knowledge_overview(client_id),
    ]
    for page in range(1, 11):
        for per_page in (10, 25, 50, 100):
            keys.append(_cache_key_knowledge_chunks(client_id, page, per_page))
            keys.append(_cache_key_manual_knowledge(client_id, page, per_page))
            keys.append(_cache_key_internal_sops(client_id, page, per_page))
    if include_widget:
        keys.append(_cache_key_widget_config(client_id))
    await delete_cache_values(keys)
    await invalidate_client_auth_cache(client_id, phone_number)


app.include_router(payment_router)
app.include_router(
    build_messaging_router(
        invalidate_client_read_caches=_invalidate_client_read_caches,
        validate_admin_text=_validate_admin_text,
        generate_ai_reply=generate_ai_reply,
    )
)


def _sanitize_internal_sop_text(value: str | None, *, field_name: str, max_length: int) -> str:
    raw = str(value or "")
    cleaned = bleach.clean(raw, tags=[], attributes={}, protocols=[], strip=True) if bleach else re.sub(r"<[^>]+>", " ", raw)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    normalized = _validate_admin_text(cleaned, field_name=field_name, max_length=max_length) or ""
    if not normalized:
        raise HTTPException(status_code=400, detail=f"{field_name} is required.")
    return normalized


def _sanitize_manual_knowledge_text(value: str | None, *, field_name: str, max_length: int) -> str:
    raw = str(value or "")
    cleaned = bleach.clean(raw, tags=[], attributes={}, protocols=[], strip=True) if bleach else re.sub(r"<[^>]+>", " ", raw)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    normalized = _validate_admin_text(cleaned, field_name=field_name, max_length=max_length) or ""
    if not normalized:
        raise HTTPException(status_code=400, detail=f"{field_name} is required.")
    return normalized


SENSITIVE_ACTIVITY_PATTERNS = [
    re.compile(r"(?i)\b(password|passwd|secret|api[_\s-]?key|access[_\s-]?token|refresh[_\s-]?token|client[_\s-]?secret)\b\s*[:=]\s*([^\s,;]+)"),
    re.compile(r"(?i)\b(sk-[A-Za-z0-9_-]{12,})\b"),
]


def _mask_sensitive_activity_text(value: str | None, *, max_length: int = 600) -> str:
    masked = sanitize_text(value, max_length=max_length) or ""
    for pattern in SENSITIVE_ACTIVITY_PATTERNS:
        masked = pattern.sub(lambda match: f"{match.group(1)}: ******" if match.lastindex and match.lastindex > 1 else "******", masked)
    return masked


async def _record_knowledge_activity(client_id: str, *, activity_type: str, source_label: str | None, body: str | None) -> None:
    try:
        await create_knowledge_activity_log(
            client_id,
            activity_type,
            _mask_sensitive_activity_text(source_label, max_length=255),
            _mask_sensitive_activity_text(body, max_length=1200),
        )
    except Exception:
        logger.exception("Unable to create knowledge activity log for %s", client_id)


async def _load_knowledge_overview(client_id: str) -> dict[str, Any]:
    summary = await get_knowledge_summary(client_id)
    if summary is None:
        summary = await recompute_knowledge_summary(client_id)
    recent_activity = await list_knowledge_activity_logs(client_id, limit=10)
    return {
        "counts": {
            "scanned_websites": int((summary or {}).get("scanned_websites") or 0),
            "uploaded_files": int((summary or {}).get("uploaded_files") or 0),
            "manual_entries": int((summary or {}).get("manual_entries") or 0),
            "internal_sops": int((summary or {}).get("internal_sops") or 0),
        },
        "recent_activity": [
            {
                "id": sanitize_text(item.get("id"), max_length=80) or "",
                "title": sanitize_text(item.get("activity_type"), max_length=50) or "knowledge",
                "source": sanitize_text(item.get("source_label"), max_length=255) or "Manual data",
                "body": _mask_sensitive_activity_text(item.get("body"), max_length=1200),
                "timestamp": sanitize_text(item.get("created_at"), max_length=80) or None,
            }
            for item in recent_activity
        ],
    }


def _build_pdf_quota_response(snapshot: dict[str, Any] | None) -> dict[str, Any]:
    data = snapshot or {}
    text_limit = int(data.get("monthly_text_limit") or 0)
    text_used = int(data.get("monthly_text_used") or 0)
    ocr_limit = int(data.get("monthly_ocr_limit") or 0)
    ocr_used = int(data.get("monthly_ocr_used") or 0)
    return {
        "monthly_text_limit": text_limit,
        "monthly_text_used": text_used,
        "monthly_text_remaining": max(text_limit - text_used, 0),
        "monthly_ocr_limit": ocr_limit,
        "monthly_ocr_used": ocr_used,
        "monthly_ocr_remaining": max(ocr_limit - ocr_used, 0),
        "quota_reset_date": sanitize_text(data.get("quota_reset_date"), max_length=80) or None,
    }


def _build_internal_sop_source(title: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
    return f"internal-sop://{slug or 'standard'}"


def _normalize_internal_sop_priority(value: str | None) -> str:
    normalized = sanitize_text(value, max_length=20) or "medium"
    normalized = normalized.strip().lower()
    if normalized not in {"high", "medium", "low"}:
        return "medium"
    return normalized


def _normalize_internal_sop_expiry(value: str | None) -> str | None:
    raw = sanitize_text(value, max_length=80)
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Expiry date must be a valid ISO date.") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


async def _load_client_leads(client_id: str) -> dict[str, Any]:
    items = await list_client_leads(client_id)
    normalized_items: list[dict[str, Any]] = []
    for item in items:
        normalized_item = dict(item)
        normalized_item["visitor_journey"] = _deserialize_visitor_journey(normalized_item.get("visitor_journey"))
        normalized_items.append(normalized_item)
    return {"items": normalized_items}


QUESTION_PREFIXES = (
    "what",
    "how",
    "when",
    "where",
    "why",
    "which",
    "who",
    "can",
    "could",
    "do",
    "does",
    "did",
    "is",
    "are",
    "will",
    "would",
    "price",
    "pricing",
    "cost",
    "kya",
    "kaise",
    "kab",
    "kahan",
    "kitna",
    "kitne",
    "kitni",
    "kyu",
    "kyun",
    "mujhe",
    "tell me",
    "i want to know",
    "looking for",
    "need",
)
QUESTION_IGNORED_PREFIXES = ("shared image:", "shared document:", "uploaded ")
ANALYTICS_QUESTION_WINDOW_DAYS = 30


def _parse_json_list(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if not isinstance(value, str) or not value.strip():
        return []
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return []
    return [item for item in parsed if isinstance(item, dict)] if isinstance(parsed, list) else []


def _is_recent_analytics_timestamp(value: str | None, *, window_days: int = ANALYTICS_QUESTION_WINDOW_DAYS) -> bool:
    parsed = _parse_iso_datetime(value)
    if parsed is None:
        return False
    return parsed >= datetime.now(timezone.utc) - timedelta(days=window_days)


def _extract_top_questions(histories: list[tuple[str, list[dict[str, Any]]]]) -> tuple[list[dict[str, Any]], int]:
    counts: Counter[str] = Counter()
    labels: dict[str, str] = {}
    session_map: dict[str, set[str]] = defaultdict(set)
    seen_messages: set[tuple[str, str, str]] = set()

    for session_id, history in histories:
        for entry in history:
            role = str(entry.get("role") or "").strip().lower()
            if role not in {"user", "visitor"}:
                continue

            raw_content = sanitize_text(entry.get("content"), max_length=500) or ""
            content = " ".join(raw_content.split()).strip()
            if len(content) < 8:
                continue

            lowered = content.lower()
            if lowered.startswith(QUESTION_IGNORED_PREFIXES):
                continue

            looks_like_question = (
                "?" in content
                or lowered.startswith(QUESTION_PREFIXES)
                or any(f" {prefix} " in lowered for prefix in (" price ", " pricing ", " cost ", " kya ", " kaise ", " kab ", " kitna "))
            )
            if not looks_like_question:
                continue

            normalized = re.sub(r"[^a-z0-9\s]", " ", lowered)
            normalized = " ".join(normalized.split())
            if len(normalized) < 6:
                continue

            created_at = sanitize_text(entry.get("created_at"), max_length=80) or ""
            dedupe_key = (session_id, normalized, created_at)
            if dedupe_key in seen_messages:
                continue
            seen_messages.add(dedupe_key)

            label = content.rstrip(" .!")
            if "?" not in label:
                label = f"{label}?"

            counts[normalized] += 1
            session_map[normalized].add(session_id)
            labels.setdefault(normalized, label)

    top_items: list[dict[str, Any]] = []
    for normalized, count in counts.most_common(5):
        top_items.append(
            {
                "question": labels.get(normalized, normalized),
                "count": count,
                "sessions": len(session_map.get(normalized, set())),
            }
        )
    return top_items, sum(counts.values())


async def _load_client_analytics(client_id: str) -> dict[str, Any]:
    lead_counts, leads, active_sessions = await asyncio.gather(
        list_lead_counts_for_last_7_days(client_id),
        list_client_leads(client_id),
        list_active_sessions(client_id),
    )

    histories: list[tuple[str, list[dict[str, Any]]]] = []
    lead_session_ids: set[str] = set()

    for lead in leads:
        session_id = sanitize_text(lead.get("session_id"), max_length=120) or ""
        if not session_id:
            continue
        activity_at = sanitize_text(lead.get("updated_at"), max_length=80) or sanitize_text(lead.get("created_at"), max_length=80)
        if activity_at and not _is_recent_analytics_timestamp(activity_at):
            continue
        history = _parse_json_list(lead.get("chat_history_dump"))
        if not history:
            continue
        histories.append((session_id, history))
        lead_session_ids.add(session_id)

    active_session_histories = await asyncio.gather(
        *(get_recent_messages(sanitize_text(session.get("session_id"), max_length=120) or "") for session in active_sessions if sanitize_text(session.get("session_id"), max_length=120)),
        return_exceptions=True,
    )

    active_session_ids = [sanitize_text(session.get("session_id"), max_length=120) or "" for session in active_sessions]
    for session_id, history_result in zip(active_session_ids, active_session_histories):
        if not session_id or session_id in lead_session_ids or isinstance(history_result, Exception):
            continue
        history = [item for item in history_result if isinstance(item, dict)] if isinstance(history_result, list) else []
        if history:
            histories.append((session_id, history))

    top_questions, tracked_questions = _extract_top_questions(histories)
    return {
        "items": lead_counts,
        "top_questions": top_questions,
        "summary": {
            "total_leads": len(leads),
            "active_sessions": len(active_sessions),
            "tracked_questions": tracked_questions,
            "analyzed_conversations": len(histories),
        },
    }


async def _load_dashboard_overview(client_id: str) -> dict[str, Any]:
    summary = await get_dashboard_summary_row(client_id)
    if summary is None:
        summary = await recompute_dashboard_summary_row(client_id)
    return {
        "total_leads": int((summary or {}).get("total_leads") or 0),
        "active_sessions": int((summary or {}).get("active_sessions") or 0),
        "knowledge_sources": int((summary or {}).get("knowledge_sources") or 0),
        "conversion_rate": int((summary or {}).get("conversion_rate") or 0),
        "recent_leads": list((summary or {}).get("recent_leads") or [])[:4],
        "updated_at": sanitize_text((summary or {}).get("updated_at"), max_length=80) or None,
    }


async def _load_deepsight_overview(client_id: str, *, billing_snapshot: dict[str, Any] | None) -> dict[str, Any]:
    history_days = get_effective_deepsight_history_days(billing_snapshot)
    active_visitors, active_count, queue_depth, last_flush_at, recent_logs = await asyncio.gather(
        list_deepsight_active_visitors(client_id, limit=18),
        count_deepsight_active_visitors(client_id),
        get_deepsight_queue_depth(),
        get_deepsight_last_flush_at(),
        list_recent_analytics_logs(client_id, limit=36, history_days=history_days),
    )
    recent_table = [
        {
            "id": row.get("id"),
            "session_id": sanitize_text(row.get("session_id"), max_length=120),
            "ip_address": sanitize_text(row.get("ip_address"), max_length=128),
            "url": sanitize_text(row.get("url"), max_length=2000),
            "path": sanitize_text(row.get("path"), max_length=500),
            "referrer": sanitize_text(row.get("referrer"), max_length=2000),
            "page_title": sanitize_text(row.get("page_title"), max_length=255),
            "host": sanitize_text(row.get("host"), max_length=255),
            "created_at": sanitize_text(row.get("created_at"), max_length=64),
        }
        for row in recent_logs
    ]
    return {
        "active_users": active_count,
        "queue_depth": queue_depth,
        "last_flush_at": last_flush_at,
        "active_visitors": active_visitors,
        "visitor_journey": recent_table,
        "top_pages": summarize_recent_pages(recent_table, limit=6),
    }


async def _load_client_deepsight_overview(client_id: str) -> dict[str, Any]:
    billing_snapshot = await sync_client_billing_state(client_id)
    return await _load_deepsight_overview(client_id, billing_snapshot=billing_snapshot)


async def _load_knowledge_chunks(client_id: str, page: int, per_page: int) -> dict[str, Any]:
    return await list_knowledge_chunks(client_id, page=page, per_page=per_page)


async def _load_internal_sops(client_id: str, page: int, per_page: int) -> dict[str, Any]:
    return await list_internal_sop_chunks(client_id, page=page, per_page=per_page)


async def _archive_expired_internal_sops_job() -> None:
    archived_ids = await archive_expired_internal_sops()
    if not archived_ids:
        return
    for chunk_id in archived_ids:
        try:
            await delete_knowledge_record(chunk_id)
        except Exception:  # noqa: BLE001
            logger.exception("Failed to remove expired internal SOP vector %s.", chunk_id)


async def _load_knowledge_jobs(client_id: str) -> dict[str, Any]:
    return {"items": await list_knowledge_crawl_jobs(client_id)}


async def _run_knowledge_crawl_job(job_id: str, client_id: str, safe_url: str, phone_number: str | None) -> None:
    await process_knowledge_crawl_job(
        {
            "job_id": job_id,
            "client_id": client_id,
            "source_url": safe_url,
            "phone_number": phone_number,
        }
    )


async def _serialize_client(client: dict[str, Any]) -> dict[str, Any]:
    return await _serialize_client_service(
        client,
        sanitize_text=sanitize_text,
        resolve_client_branding=_resolve_client_branding,
        client_settings_revision=_client_settings_revision,
        widget_settings_revision=_widget_settings_revision,
        safe_widget_color=_safe_widget_color,
    )


async def _ensure_client_access(current_client: dict[str, Any]) -> dict[str, Any]:
    billing = await sync_client_billing_state(current_client["client_id"])
    leads_limit = int(billing.get("leads_limit") or 0)
    if billing.get("billing_status") == "active" and leads_limit > 0:
        leads_used = await count_client_leads(current_client["client_id"])
        if leads_used >= leads_limit:
            raise HTTPException(
                status_code=402,
                detail={
                    "message": "Your lead limit has been reached. Please renew or upgrade your plan to continue.",
                    "billing": {
                        **billing,
                        "payment_required": True,
                        "access_blocked": True,
                        "blocked_reason": f"Lead limit reached ({leads_used}/{leads_limit}).",
                        "leads_limit": leads_limit,
                        "leads_used": leads_used,
                    },
                },
            )
    if billing.get("access_blocked"):
        raise HTTPException(
            status_code=402,
            detail={
                "message": "Your free trial or paid plan is inactive. Please renew billing to continue.",
                "billing": billing,
            },
        )
    return billing


def _require_workspace_owner(current_client: dict[str, Any]) -> None:
    if (sanitize_text(current_client.get("auth_role"), max_length=20) or "client") == "staff":
        raise HTTPException(status_code=403, detail="This action is only available to the workspace owner.")


def _ensure_staff_feature_access(current_client: dict[str, Any], feature_name: str) -> None:
    if (sanitize_text(current_client.get("auth_role"), max_length=20) or "client") != "staff":
        return
    permissions = get_staff_permissions(current_client.get("staff_permissions"))
    if permissions.get("live_chat_only"):
        allowed = feature_name in {"live_chat", "live_chat_takeover"}
        if not allowed:
            raise HTTPException(status_code=403, detail="Permission Denied")
    permission_key_map = {
        "analytics": "view_analytics",
        "knowledge": "access_knowledge_base",
        "billing": "manage_billing",
        "live_chat": "access_live_chat",
        "live_chat_takeover": "access_live_chat",
        "deepsight": "access_deepsight",
        PRIMARY_CHAT_FEATURE_KEY: PRIMARY_CHAT_PERMISSION_KEY,
        "settings": "access_settings",
    }
    permission_key = permission_key_map.get(feature_name)
    if permission_key and not permissions.get(permission_key, False):
        raise HTTPException(status_code=403, detail="Permission Denied")


def _raise_plan_upgrade_required(*, current_plan: str | None, required_plan: str, feature_name: str) -> None:
    _raise_plan_upgrade_required_external(
        current_plan=current_plan,
        required_plan=required_plan,
        feature_name=feature_name,
    )


async def check_plan_entitlement(
    client_id: str,
    feature_name: str,
    *,
    billing: dict[str, Any] | None = None,
    current_count: int | None = None,
) -> dict[str, Any]:
    return await require_plan_entitlement(
        client_id,
        feature_name,
        billing=billing,
        current_count=current_count,
    )


async def _count_used_website_links(client_id: str) -> int:
    indexed_count, pending_count = await asyncio.gather(
        count_knowledge_sources_by_type(client_id, "scrape"),
        count_pending_knowledge_crawl_jobs(client_id),
    )
    return max(int(indexed_count or 0), 0) + max(int(pending_count or 0), 0)


async def _count_used_pdf_sources(client_id: str) -> int:
    indexed_count, chunk_source_count = await asyncio.gather(
        count_knowledge_sources_by_type(client_id, "pdf"),
        count_distinct_knowledge_chunk_sources_by_type(client_id, "pdf"),
    )
    return max(int(indexed_count or 0), int(chunk_source_count or 0), 0)


async def _safe_send(websocket: WebSocket, payload: dict[str, Any]) -> None:
    try:
        await websocket.send_json(payload)
    except Exception:  # noqa: BLE001
        return


async def _assign_live_chat_session(
    client_id: str,
    session_id: str,
    *,
    staff_user_id: str | None,
    staff_name: str | None,
    assigned_by_actor_id: str | None = None,
) -> dict[str, str]:
    safe_session_id = sanitize_text(session_id, max_length=120) or ""
    safe_staff_user_id = sanitize_text(staff_user_id, max_length=100) or ""
    safe_staff_name = sanitize_text(staff_name, max_length=160) or ""
    actor_id = f"staff:{safe_staff_user_id}" if safe_staff_user_id else ""
    await set_assigned_staff(
        safe_session_id,
        safe_staff_user_id or None,
        safe_staff_name or None,
        actor_id=actor_id or None,
    )
    await upsert_chat_session_assignment(
        client_id,
        safe_session_id,
        assigned_staff_id=safe_staff_user_id or None,
        assigned_staff_name=safe_staff_name or None,
        assigned_by_actor_id=assigned_by_actor_id,
    )
    await delete_cache_values(
        [
            _cache_key_live_chat_sessions(client_id),
            _cache_key_live_chat_session_summary(client_id, safe_session_id),
        ]
    )
    return {
        "staff_user_id": safe_staff_user_id,
        "staff_name": safe_staff_name,
        "actor_id": actor_id,
    }


async def _list_live_chat_online_staff(client_id: str, *, force_refresh: bool = False) -> list[dict[str, Any]]:
    cache_key = _cache_key_live_chat_online_staff(client_id)
    if not force_refresh:
        cached = await get_json_cache(cache_key)
        if isinstance(cached, list):
            return cached
    items = await list_online_staff(client_id)
    filtered = [item for item in items if (sanitize_text(item.get("role"), max_length=40) or "staff") == "staff"]
    await set_json_cache(cache_key, filtered, LIVE_CHAT_ONLINE_STAFF_CACHE_TTL_SECONDS)
    return filtered


async def _pick_live_chat_assignee(client_id: str) -> dict[str, Any] | None:
    candidates = await _list_live_chat_online_staff(client_id, force_refresh=True)
    if not candidates:
        return None
    sessions = await list_active_sessions(client_id)
    load_map: dict[str, int] = defaultdict(int)
    for session in sessions:
        assigned_staff_id = sanitize_text(session.get("assigned_staff_id"), max_length=100) or ""
        if assigned_staff_id:
            load_map[assigned_staff_id] += 1
    candidates.sort(
        key=lambda item: (
            load_map.get(sanitize_text(item.get("staff_user_id"), max_length=100) or "", 0),
            sanitize_text(item.get("last_seen"), max_length=80) or "",
            sanitize_text(item.get("staff_name"), max_length=160) or "",
        )
    )
    return candidates[0] if candidates else None


async def _notify_specific_staff(client_id: str, staff_user_id: str, payload: dict[str, Any]) -> int:
    safe_key = _staff_socket_key(client_id, staff_user_id)
    stale_connections: set[WebSocket] = set()
    delivered = 0
    for socket in SOCKET_REGISTRY.iter_staff_sockets(safe_key):
        try:
            await socket.send_json(payload)
            delivered += 1
        except Exception:  # noqa: BLE001
            stale_connections.add(socket)
    for socket in stale_connections:
        SOCKET_REGISTRY.unregister_staff_socket(safe_key, socket)
        SOCKET_REGISTRY.drop_socket(socket)
    return delivered


async def _auto_assign_human_handoff(client_id: str, session_id: str, reason: str | None = None) -> dict[str, str] | None:
    candidate = await _pick_live_chat_assignee(client_id)
    if not candidate:
        return None
    assignment = await _assign_live_chat_session(
        client_id,
        session_id,
        staff_user_id=sanitize_text(candidate.get("staff_user_id"), max_length=100) or "",
        staff_name=sanitize_text(candidate.get("staff_name"), max_length=160) or "Staff",
        assigned_by_actor_id="system:auto-router",
    )
    await _notify_specific_staff(
        client_id,
        assignment["staff_user_id"],
        {
            "type": "handover_assignment",
            "sessionId": session_id,
            "content": sanitize_text(reason, max_length=255) or "Visitor requested human support.",
            "assignedStaffId": assignment["staff_user_id"],
            "assignedStaffName": assignment["staff_name"],
            "createdAt": datetime.now(timezone.utc).isoformat(),
        },
    )
    return assignment


async def _filter_sessions_for_current_client(current_client: dict[str, Any], sessions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if (sanitize_text(current_client.get("auth_role"), max_length=20) or "") != "staff":
        return sessions
    staff_user_id = sanitize_text(current_client.get("staff_user_id"), max_length=100) or ""
    return [item for item in sessions if (sanitize_text(item.get("assigned_staff_id"), max_length=100) or "") == staff_user_id]


async def _load_live_chat_sessions_snapshot(client_id: str, *, force_refresh: bool = False) -> list[dict[str, Any]]:
    cache_key = _cache_key_live_chat_sessions(client_id)
    if not force_refresh:
        cached = await get_json_cache(cache_key)
        if isinstance(cached, list):
            return cached
    sessions = await list_active_sessions(client_id)
    await set_json_cache(cache_key, sessions, LIVE_CHAT_SNAPSHOT_CACHE_TTL_SECONDS)
    return sessions


async def _load_live_chat_session_summary(client_id: str, session_id: str, *, force_refresh: bool = False) -> dict[str, Any] | None:
    cache_key = _cache_key_live_chat_session_summary(client_id, session_id)
    if not force_refresh:
        cached = await get_json_cache(cache_key)
        if isinstance(cached, dict):
            return cached
    item = await get_active_session_summary(client_id, session_id)
    if not item:
        await delete_cache_value(cache_key)
        return None
    await set_json_cache(cache_key, item, LIVE_CHAT_SNAPSHOT_CACHE_TTL_SECONDS)
    return item


async def _deliver_session_snapshot(client_id: str, *, force_refresh: bool) -> None:
    sessions = await _load_live_chat_sessions_snapshot(client_id, force_refresh=force_refresh)
    await _broadcast_session_event(client_id, {"type": "session_list", "sessions": sessions})


async def _deliver_admin_payload_local(client_id: str, payload: dict[str, Any]) -> int:
    stale_connections = set()
    delivered = 0
    for admin_socket in SOCKET_REGISTRY.iter_admin_sockets(client_id):
        try:
            socket_meta = SOCKET_REGISTRY.get_admin_meta(admin_socket)
            socket_payload = payload
            if (sanitize_text(socket_meta.get("auth_role"), max_length=20) or "") == "staff":
                staff_user_id = sanitize_text(socket_meta.get("staff_user_id"), max_length=100) or ""
                if payload.get("type") == "session_list":
                    socket_payload = {
                        **payload,
                        "sessions": [
                            item
                            for item in (payload.get("sessions") or [])
                            if (sanitize_text(item.get("assigned_staff_id"), max_length=100) or "") == staff_user_id
                        ],
                    }
                elif payload.get("type") == "session_upsert":
                    session = payload.get("session") or {}
                    assigned_staff_id = sanitize_text(session.get("assigned_staff_id"), max_length=100) or ""
                    if assigned_staff_id != staff_user_id:
                        continue
                elif payload.get("type") == "handover_assignment":
                    assigned_staff_id = sanitize_text(payload.get("assignedStaffId"), max_length=100) or ""
                    if assigned_staff_id != staff_user_id:
                        continue
                elif payload.get("type") != "session_remove" and payload.get("sessionId"):
                    session_snapshot = await _load_live_chat_session_summary(
                        client_id,
                        str(payload.get("sessionId") or ""),
                        force_refresh=False,
                    )
                    assigned_staff_id = sanitize_text((session_snapshot or {}).get("assigned_staff_id"), max_length=100) or ""
                    if assigned_staff_id != staff_user_id:
                        continue
            await admin_socket.send_json(socket_payload)
            delivered += 1
        except Exception:  # noqa: BLE001
            stale_connections.add(admin_socket)
    for socket in stale_connections:
        SOCKET_REGISTRY.unregister_admin(client_id, socket)
    return delivered


async def _deliver_visitor_payload_local(session_id: str, payload: dict[str, Any]) -> int:
    socket = SOCKET_REGISTRY.get_visitor_socket(session_id)
    if not socket:
        return 0
    try:
        await socket.send_json(payload)
        return 1
    except Exception:  # noqa: BLE001
        SOCKET_REGISTRY.unregister_visitor(session_id)
        return 0


async def _broadcast_session_event(client_id: str, payload: dict[str, Any], *, session_id: str | None = None) -> None:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_admin_payload_local(client_id, local_payload)

    await emit_session_event(client_id, payload, _local_delivery, session_id=session_id)


def _session_delta_task_key(client_id: str, session_id: str) -> str:
    return f"{client_id}:{session_id}"


async def _emit_session_delta_now(client_id: str, session_id: str, *, removed: bool = False) -> None:
    await delete_cache_value(_cache_key_live_chat_sessions(client_id))
    if removed:
        await delete_cache_value(_cache_key_live_chat_session_summary(client_id, session_id))
        await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
        return
    item = await _load_live_chat_session_summary(client_id, session_id, force_refresh=True)
    if not item:
        await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
        return
    await _broadcast_session_event(client_id, {"type": "session_upsert", "session": item}, session_id=session_id)


async def _broadcast_session_delta(client_id: str, session_id: str, *, removed: bool = False, immediate: bool = False) -> None:
    if immediate:
        await _emit_session_delta_now(client_id, session_id, removed=removed)
        return
    await schedule_delta(
        client_id,
        session_id,
        delay_seconds=LIVE_CHAT_SNAPSHOT_DEBOUNCE_SECONDS,
        removed=removed,
    )


def _session_disconnect_task_key(client_id: str, session_id: str) -> str:
    return f"{client_id}:{session_id}"


async def _cancel_session_disconnect_task(client_id: str, session_id: str) -> None:
    await cancel_disconnect(client_id, session_id)


async def _schedule_session_disconnect_broadcast(client_id: str, session_id: str) -> None:
    await cancel_disconnect(client_id, session_id)
    await schedule_disconnect(
        client_id,
        session_id,
        delay_seconds=LIVE_CHAT_DISCONNECT_GRACE_SECONDS,
    )


async def _send_session_snapshot(client_id: str, *, immediate: bool = False) -> None:
    if immediate:
        await _deliver_session_snapshot(client_id, force_refresh=True)
        return
    await schedule_snapshot(client_id, delay_seconds=LIVE_CHAT_SNAPSHOT_DEBOUNCE_SECONDS)


async def _process_session_event(payload: dict[str, Any]) -> None:
    event_kind = sanitize_text(payload.get("kind"), max_length=40) or ""
    client_id = sanitize_text(payload.get("client_id"), max_length=100) or ""
    session_id = sanitize_text(payload.get("session_id"), max_length=120) or ""
    if not client_id:
        return
    try:
        if event_kind == "snapshot":
            await _deliver_session_snapshot(client_id, force_refresh=True)
            return
        if event_kind == "delta" and session_id:
            await _emit_session_delta_now(client_id, session_id, removed=bool(payload.get("removed")))
            return
        if event_kind == "disconnect" and session_id:
            if SOCKET_REGISTRY.get_visitor_client_id(session_id) == client_id:
                return
            item = await _load_live_chat_session_summary(client_id, session_id, force_refresh=True)
            if item:
                await _broadcast_session_event(client_id, {"type": "session_upsert", "session": item}, session_id=session_id)
                return
            await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
    except Exception as exc:  # noqa: BLE001
        await capture_system_exception(
            exc,
            severity="warning",
            metadata={"source": "distributed-session-event", "client_id": client_id, "session_id": session_id, "event_kind": event_kind},
            actor_scope="worker",
            actor_id="distributed-session-events",
        )
        logger.error("Distributed session event processing failed for client %s session %s kind %s.", client_id, session_id, event_kind)


async def _broadcast_to_admins(client_id: str, payload: dict[str, Any]) -> None:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_admin_payload_local(client_id, local_payload)

    await emit_admin_event(client_id, payload, _local_delivery)


async def _run_deepsight_audit_background(client_id: str, target_url: str, actor_label: str) -> None:
    try:
        report = await audit_seo_url(target_url)
        await _broadcast_to_admins(
            client_id,
            {
                "type": "deepsight_audit_completed",
                "target_url": target_url,
                "actor_label": actor_label,
                "report": report,
                "completedAt": datetime.now(timezone.utc).isoformat(),
            },
        )
    except Exception as exc:  # noqa: BLE001
        await capture_system_exception(
            exc,
            severity="warning",
            metadata={"source": "deepsight-background-audit", "client_id": client_id, "target_url": target_url},
            actor_scope="worker",
            actor_id="deepsight-audit",
        )
        logger.error("DeepSight background audit failed for client %s target %s", client_id, target_url)
        await _broadcast_to_admins(
            client_id,
            {
                "type": "deepsight_audit_failed",
                "target_url": target_url,
                "actor_label": actor_label,
                "detail": str(exc),
                "completedAt": datetime.now(timezone.utc).isoformat(),
            },
        )


async def _notify_visitor(session_id: str, payload: dict[str, Any], *, client_id: str | None = None) -> int:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_visitor_payload_local(session_id, local_payload)

    return await emit_visitor_event(session_id, payload, _local_delivery, client_id=client_id)


async def _handle_realtime_envelope(envelope: dict[str, Any]) -> None:
    channel = sanitize_text(envelope.get("channel"), max_length=200) or ""
    payload = envelope.get("payload")
    if not channel or not isinstance(payload, dict):
        return
    if channel.startswith("client:") and channel.endswith(":admin"):
        parts = channel.split(":")
        if len(parts) >= 3:
            await _deliver_admin_payload_local(parts[1], payload)
        return
    if channel.startswith("client:") and channel.endswith(":sessions"):
        parts = channel.split(":")
        if len(parts) >= 3:
            await _deliver_admin_payload_local(parts[1], payload)
        return
    if channel.startswith("session:") and channel.endswith(":visitor"):
        parts = channel.split(":")
        if len(parts) >= 3:
            await _deliver_visitor_payload_local(parts[1], payload)


async def _ensure_human_owner_access(session_id: str, actor_id: str, actor_label: str | None = None, *, allow_claim: bool = False) -> None:
    if not actor_id:
        raise HTTPException(status_code=400, detail="Live actor identity is required.")
    owner = await get_human_owner(session_id)
    owner_actor_id = sanitize_text(owner.get("actor_id"), max_length=120) or ""
    if not owner_actor_id:
        if allow_claim:
            await claim_human_owner(session_id, actor_id, actor_label)
            return
        raise HTTPException(status_code=409, detail="This chat must be claimed before sending a human reply.")
    if owner_actor_id != actor_id:
        owner_label = sanitize_text(owner.get("actor_label"), max_length=120) or "another agent"
        raise HTTPException(status_code=409, detail=f"This chat is currently owned by {owner_label}.")


async def _ensure_live_chat_session_access(client_id: str, session_id: str) -> None:
    safe_session_id = sanitize_text(session_id, max_length=120) or ""
    if not safe_session_id:
        raise HTTPException(status_code=400, detail="Session is required.")

    if SOCKET_REGISTRY.get_visitor_client_id(safe_session_id) == client_id:
        return

    session_meta = await get_session_meta(safe_session_id)
    remembered_client_id = sanitize_text(session_meta.get("client_id"), max_length=100) or ""
    if remembered_client_id == client_id:
        return

    raise HTTPException(status_code=404, detail="Session not found.")


async def _ensure_staff_live_chat_assignment(current_client: dict[str, Any], session_id: str) -> None:
    if (sanitize_text(current_client.get("auth_role"), max_length=20) or "") != "staff":
        return
    assigned = await get_assigned_staff(session_id)
    assigned_staff_id = sanitize_text(assigned.get("staff_user_id"), max_length=100) or ""
    staff_user_id = sanitize_text(current_client.get("staff_user_id"), max_length=100) or ""
    if assigned_staff_id != staff_user_id:
        raise HTTPException(status_code=403, detail="Permission Denied")


async def _ensure_staff_actor_live_chat_assignment(session_id: str, actor_id: str | None) -> None:
    staff_user_id = _extract_staff_user_id_from_actor(actor_id)
    if not staff_user_id:
        return
    assigned = await get_assigned_staff(session_id)
    assigned_staff_id = sanitize_text(assigned.get("staff_user_id"), max_length=100) or ""
    if assigned_staff_id != staff_user_id:
        raise HTTPException(status_code=403, detail="Permission Denied")


async def _find_existing_live_chat_admin_message(session_id: str, client_message_id: str) -> dict[str, Any] | None:
    safe_client_message_id = sanitize_text(client_message_id, max_length=120) or ""
    if not safe_client_message_id:
        return None

    history = await get_recent_messages(session_id)
    for entry in reversed(history):
        if str(entry.get("role") or "") != "assistant":
            continue
        metadata = entry.get("metadata") if isinstance(entry.get("metadata"), dict) else {}
        if str(metadata.get("channel") or "") != "human":
            continue
        if str(metadata.get("client_message_id") or "") != safe_client_message_id:
            continue
        return {
            "type": "admin_message",
            "sessionId": session_id,
            "content": sanitize_text(entry.get("content"), max_length=4000) or "",
            "createdAt": sanitize_text(entry.get("created_at"), max_length=80) or datetime.now(timezone.utc).isoformat(),
            "clientMessageId": safe_client_message_id,
        }
    return None


async def _send_live_chat_admin_message(
    client_id: str,
    session_id: str,
    message: str,
    *,
    client_message_id: str | None = None,
    actor_id: str = "",
    actor_label: str | None = None,
) -> dict[str, Any]:
    safe_session_id = sanitize_text(session_id, max_length=120) or ""
    safe_message = _validate_admin_text(message, field_name="Live chat reply", max_length=4000) or ""
    safe_client_message_id = sanitize_text(client_message_id, max_length=120) or None
    if not safe_session_id or not safe_message:
        raise HTTPException(status_code=400, detail="Session and message are required.")
    await _ensure_human_owner_access(safe_session_id, actor_id, actor_label, allow_claim=True)

    if safe_client_message_id:
        existing_payload = await _find_existing_live_chat_admin_message(safe_session_id, safe_client_message_id)
        if existing_payload:
            await _broadcast_to_admins(client_id, existing_payload)
            await _broadcast_session_delta(client_id, safe_session_id)
            return existing_payload

    event_timestamp = datetime.now(timezone.utc).isoformat()
    pause_until = (datetime.now(timezone.utc) + timedelta(seconds=LIVE_CHAT_ADMIN_PAUSE_SECONDS)).isoformat()
    await set_human_mode(safe_session_id, True)
    await mark_human_activity(safe_session_id)
    await set_handover_request(safe_session_id, False)
    await set_ai_pause(safe_session_id, pause_until, actor_label=actor_label)
    if safe_client_message_id:
        await set_pending_seen_admin_message(safe_session_id, safe_client_message_id)
    await append_message(
        safe_session_id,
        "assistant",
        safe_message,
        {
            "channel": "human",
            "client_message_id": safe_client_message_id or "",
        },
    )
    delivered_count = await _notify_visitor(
        safe_session_id,
        {
            "type": "assistant",
            "content": safe_message,
            "createdAt": event_timestamp,
            "clientMessageId": safe_client_message_id,
        },
        client_id=client_id,
    )

    admin_payload = {
        "type": "admin_message",
        "sessionId": safe_session_id,
        "content": safe_message,
        "createdAt": event_timestamp,
        "clientMessageId": safe_client_message_id,
        "deliveryStatus": "delivered" if delivered_count > 0 else "sent",
    }
    await _broadcast_to_admins(client_id, admin_payload)
    await _broadcast_session_delta(client_id, safe_session_id)
    return admin_payload


def _parse_iso_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    log_exception(logger, "global_exception_handler", exc, request_path=request.url.path, request_method=request.method)
    if not bool(getattr(request.state, "system_error_logged", False)):
        await capture_system_exception(
            exc,
            request=request,
            severity="critical",
            metadata={"source": "global-exception-handler"},
        )
    return JSONResponse(status_code=500, content={"detail": "Something went wrong"})


# Auth, public catalog, super-admin, and staff-management routes are registered
# via modular router builders above to keep this file focused on hot-path APIs.
app.include_router(
    build_auth_router(
        service_name=SERVICE_NAME,
        startup_ready=STARTUP_READY,
        get_startup_error=lambda: STARTUP_ERROR,
        append_query_params=_append_query_params,
        invalidate_client_read_caches=_invalidate_client_read_caches,
        cache_key_client_me=_cache_key_client_me,
        cache_key_client_dashboard=_cache_key_client_dashboard,
        get_or_set_json_cache_distributed=_get_or_set_json_cache_distributed,
        dashboard_cache_ttl_seconds=DASHBOARD_CACHE_TTL_SECONDS,
        dashboard_cache_lock_timeout_ms=DASHBOARD_CACHE_LOCK_TIMEOUT_MS,
        serialize_client=_serialize_client,
        load_dashboard_overview=_load_dashboard_overview,
        ensure_client_access=_ensure_client_access,
        require_workspace_owner=_require_workspace_owner,
        check_plan_entitlement=check_plan_entitlement,
        track_dashboard_security_event=_track_dashboard_security_event,
    )
)
app.include_router(
    build_admin_router(
        invalidate_client_read_caches=_invalidate_client_read_caches,
        require_workspace_owner=_require_workspace_owner,
        ensure_client_access=_ensure_client_access,
        check_plan_entitlement=check_plan_entitlement,
        create_settings_audit_entry=_create_settings_audit_entry,
        serialize_staff_invite=_serialize_staff_invite,
        upload_secure_image=_upload_secure_image,
    )
)
app.include_router(
    build_super_admin_router(
        redis_client=chat_memory_redis,
        runtime_health_provider=_build_super_admin_runtime_health,
    )
)
app.include_router(
    build_client_realtime_router(
        deepsight_payload_model=DeepSightSeoAuditPayload,
        live_chat_payload_model=LiveChatAdminMessagePayload,
        session_payload_model=SessionPayload,
        transfer_payload_model=TransferChatPayload,
        ensure_client_access=_ensure_client_access,
        check_plan_entitlement=check_plan_entitlement,
        load_deepsight_overview=lambda client_id: _get_or_set_json_cache_distributed(
            _cache_key_client_deepsight_overview(client_id),
            DEEPSIGHT_OVERVIEW_CACHE_TTL_SECONDS,
            lambda: _load_client_deepsight_overview(client_id),
            lock_timeout_ms=DEEPSIGHT_OVERVIEW_CACHE_LOCK_TIMEOUT_MS,
        ),
        validate_admin_text=_validate_admin_text,
        audit_seo_url=audit_seo_url,
        run_deepsight_audit_background=_run_deepsight_audit_background,
        audit_actor_label=_audit_actor_label,
        live_actor_identity=_live_actor_identity,
        load_live_chat_sessions_snapshot=_load_live_chat_sessions_snapshot,
        filter_sessions_for_current_client=_filter_sessions_for_current_client,
        ensure_staff_feature_access=_ensure_staff_feature_access,
        list_live_chat_online_staff=_list_live_chat_online_staff,
        ensure_live_chat_session_access=_ensure_live_chat_session_access,
        ensure_staff_live_chat_assignment=_ensure_staff_live_chat_assignment,
        get_recent_messages=get_recent_messages,
        send_live_chat_admin_message=_send_live_chat_admin_message,
        assign_live_chat_session=_assign_live_chat_session,
        ensure_human_owner_access=_ensure_human_owner_access,
        set_human_mode=set_human_mode,
        set_handover_request=set_handover_request,
        mark_human_activity=mark_human_activity,
        claim_human_owner=claim_human_owner,
        release_human_owner=release_human_owner,
        set_ai_pause=set_ai_pause,
        append_message=append_message,
        notify_visitor=_notify_visitor,
        broadcast_to_admins=_broadcast_to_admins,
        broadcast_session_delta=_broadcast_session_delta,
        notify_specific_staff=_notify_specific_staff,
        live_chat_admin_pause_seconds=LIVE_CHAT_ADMIN_PAUSE_SECONDS,
    )
)
app.include_router(
    build_settings_router(
        get_current_client=get_current_client,
        rate_limit_request=rate_limit_request,
        slowapi_limiter=slowapi_limiter,
        ensure_client_access=_ensure_client_access,
        startup_ready=STARTUP_READY,
        get_startup_error=lambda: STARTUP_ERROR,
        chat_memory_redis=chat_memory_redis,
        get_realtime_mode=get_realtime_mode,
        scheduler=SCHEDULER,
        get_crm_delivery_stats=get_crm_delivery_stats,
        get_knowledge_sync_stats=get_knowledge_sync_stats,
        get_whatsapp_account=get_whatsapp_account,
        SettingsPayload=SettingsPayload,
        AccountSettingsPayload=AccountSettingsPayload,
        PersonaPayload=PersonaPayload,
        PersonaGeneratePayload=PersonaGeneratePayload,
        PersonaPreviewPayload=PersonaPreviewPayload,
        IntegrationPayload=IntegrationPayload,
        WidgetSettingsPayload=WidgetSettingsPayload,
        serialize_client=_serialize_client,
        ensure_revision_match=_ensure_revision_match,
        client_settings_revision=_client_settings_revision,
        update_client_profile=update_client_profile,
        validate_admin_text=_validate_admin_text,
        invalidate_client_read_caches=_invalidate_client_read_caches,
        create_settings_audit_entry=_create_settings_audit_entry,
        apply_client_account_settings=_apply_client_account_settings,
        cache_key_client_me=_cache_key_client_me,
        get_or_set_json_cache_distributed=_get_or_set_json_cache_distributed,
        revoke_client_auth_access=revoke_client_auth_access,
        set_cache_value=set_cache_value,
        delete_cache_value=delete_cache_value,
        update_persona_settings=update_persona_settings,
        cache_ttl_seconds=CACHE_TTL_SECONDS,
        rate_limit_persona_generation_request=rate_limit_persona_generation_request,
        generate_persona_blueprint_from_website=generate_persona_blueprint_from_website,
        generate_persona_preview=generate_persona_preview,
        check_plan_entitlement=check_plan_entitlement,
        update_integrations=update_integrations,
        ensure_safe_outbound_webhook_url=ensure_safe_outbound_webhook_url,
        normalize_domain=_normalize_domain,
        get_widget_preferences=get_widget_preferences,
        widget_settings_revision=_widget_settings_revision,
        update_widget_settings=update_widget_settings,
        get_business_profile=get_business_profile,
        business_profile_owner_user_id=_business_profile_owner_user_id,
        build_business_profile_response=_build_business_profile_response,
        resolve_client_branding=_resolve_client_branding,
        list_business_profile_assets=list_business_profile_assets,
        count_business_profile_assets=count_business_profile_assets,
        serialize_business_profile_asset=_serialize_business_profile_asset,
        require_workspace_owner=_require_workspace_owner,
        sanitize_business_profile_text=_sanitize_business_profile_text,
        rate_limit_business_profile_image_upload=rate_limit_business_profile_image_upload,
        upload_secure_image=_upload_secure_image,
        sanitize_brand_display_name=_sanitize_brand_display_name,
        create_business_profile_history=create_business_profile_history,
        upsert_business_profile=upsert_business_profile,
        trigger_business_profile_refresh=_trigger_business_profile_refresh,
        enforce_business_profile_asset_quota=_enforce_business_profile_asset_quota,
        upload_business_profile_asset=_upload_business_profile_asset,
        create_business_profile_asset=create_business_profile_asset,
        extract_knowledge_file=extract_knowledge_file,
        build_pdf_quota_payload=_build_pdf_quota_payload,
        get_business_profile_asset=get_business_profile_asset,
        delete_cloudinary_asset=_delete_cloudinary_asset,
        delete_business_profile_asset=delete_business_profile_asset,
    )
)
app.include_router(
    build_leads_router(
        get_current_client=get_current_client,
        rate_limit_request=rate_limit_request,
        ensure_client_access=_ensure_client_access,
        get_or_set_json_cache=_get_or_set_json_cache,
        cache_key_client_leads=_cache_key_client_leads,
        read_cache_medium_ttl_seconds=READ_CACHE_MEDIUM_TTL_SECONDS,
        load_client_leads=_load_client_leads,
        list_client_leads=list_client_leads,
        build_leads_csv=_build_leads_csv,
        sanitize_text=sanitize_text,
        check_plan_entitlement=check_plan_entitlement,
        validate_admin_text=_validate_admin_text,
        send_crm_lead=send_crm_lead,
        find_lead=_find_lead,
        list_activity_logs=list_activity_logs,
        update_lead_crm_fields=update_lead_crm_fields,
        invalidate_client_read_caches=_invalidate_client_read_caches,
        deserialize_visitor_journey=_deserialize_visitor_journey,
        create_activity_log=create_activity_log,
        list_scheduled_tasks=list_scheduled_tasks,
        create_scheduled_task=create_scheduled_task,
        broadcast_to_admins=_broadcast_to_admins,
        complete_scheduled_task=complete_scheduled_task,
        get_business_profile=get_business_profile,
        build_quote_pdf=_build_quote_pdf,
        get_client_by_id=get_client_by_id,
        get_order_by_id=get_order_by_id,
        build_order_pdf=_build_order_pdf,
        ActivityLogPayload=ActivityLogPayload,
        LeadCrmUpdatePayload=LeadCrmUpdatePayload,
        ScheduledTaskPayload=ScheduledTaskPayload,
    )
)
app.include_router(
    build_knowledge_router(
        get_current_client=get_current_client,
        rate_limit_request=rate_limit_request,
        ensure_client_access=_ensure_client_access,
        check_plan_entitlement=check_plan_entitlement,
        get_client_pdf_quota_snapshot=get_client_pdf_quota_snapshot,
        count_used_pdf_sources=_count_used_pdf_sources,
        count_used_website_links=_count_used_website_links,
        ensure_request_size_within_limit=_ensure_request_size_within_limit,
        max_knowledge_request_bytes=MAX_KNOWLEDGE_REQUEST_BYTES,
        coerce_uploaded_file=_coerce_uploaded_file,
        validate_admin_text=_validate_admin_text,
        sanitize_manual_knowledge_text=_sanitize_manual_knowledge_text,
        inspect_pdf_training_payload=inspect_pdf_training_payload,
        reserve_client_pdf_quota=reserve_client_pdf_quota,
        extract_pdf_training_payload=extract_pdf_training_payload,
        refund_client_pdf_quota=refund_client_pdf_quota,
        truncate_knowledge_text_to_chunk_budget=_truncate_knowledge_text_to_chunk_budget,
        max_knowledge_chunks_per_upload=MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD,
        enforce_knowledge_quota=_enforce_knowledge_quota,
        enqueue_knowledge_embed_job=enqueue_knowledge_embed_job,
        build_pdf_quota_payload=_build_pdf_quota_payload,
        knowledge_crawler_enabled=KNOWLEDGE_CRAWLER_ENABLED,
        knowledge_crawl_queue_available=knowledge_crawl_queue_available,
        ScrapePayload=ScrapePayload,
        create_knowledge_crawl_job=create_knowledge_crawl_job,
        enqueue_knowledge_crawl_job=enqueue_knowledge_crawl_job,
        run_knowledge_crawl_job=_run_knowledge_crawl_job,
        update_knowledge_crawl_job=update_knowledge_crawl_job,
        load_knowledge_jobs=_load_knowledge_jobs,
        get_knowledge_crawl_job=get_knowledge_crawl_job,
        get_or_set_json_cache=_get_or_set_json_cache,
        cache_key_knowledge_overview=_cache_key_knowledge_overview,
        read_cache_short_ttl_seconds=READ_CACHE_SHORT_TTL_SECONDS,
        load_knowledge_overview=_load_knowledge_overview,
        cache_key_internal_sops=_cache_key_internal_sops,
        list_internal_sop_chunks=list_internal_sop_chunks,
        InternalSopPayload=InternalSopPayload,
        sanitize_internal_sop_text=_sanitize_internal_sop_text,
        normalize_internal_sop_priority=_normalize_internal_sop_priority,
        normalize_internal_sop_expiry=_normalize_internal_sop_expiry,
        build_internal_sop_source=_build_internal_sop_source,
        invalidate_client_read_caches=_invalidate_client_read_caches,
        list_manual_knowledge_chunks=list_manual_knowledge_chunks,
        cache_key_manual_knowledge=_cache_key_manual_knowledge,
        list_file_knowledge_chunks=list_file_knowledge_chunks,
        KnowledgeChunkPayload=KnowledgeChunkPayload,
        get_manual_knowledge_chunk=get_manual_knowledge_chunk,
        update_knowledge_chunk_for_client=update_knowledge_chunk_for_client,
        update_knowledge_record=update_knowledge_record,
        record_knowledge_activity=_record_knowledge_activity,
        delete_knowledge_record=delete_knowledge_record,
        delete_knowledge_chunk_for_client=delete_knowledge_chunk_for_client,
        recompute_knowledge_summary=recompute_knowledge_summary,
        load_knowledge_chunks=_load_knowledge_chunks,
        get_knowledge_chunk=get_knowledge_chunk,
        clean_knowledge_chunk_text=_clean_knowledge_chunk_text,
        get_internal_sop_chunk=get_internal_sop_chunk,
        delete_knowledge_chunk=delete_knowledge_chunk,
    )
)
app.include_router(
    build_live_chat_ws_router(
        get_client_by_id=get_client_by_id,
        ensure_client_access=_ensure_client_access,
        safe_send=_safe_send,
        require_widget_session=_require_widget_session,
        sanitize_page_url=_sanitize_page_url,
        sanitize_visitor_journey_entries=_sanitize_visitor_journey_entries,
        sanitize_text=sanitize_text,
        parse_browser_os=_parse_browser_os,
        resolve_geo_location=_resolve_geo_location,
        rate_limit_websocket_connect=rate_limit_websocket_connect,
        reserve_websocket_slot=reserve_websocket_slot,
        release_websocket_slot=release_websocket_slot,
        websocket_widget_connection_limit=WEBSOCKET_WIDGET_CONNECTION_LIMIT,
        cancel_session_disconnect_task=_cancel_session_disconnect_task,
        socket_registry=SOCKET_REGISTRY,
        record_websocket_event=record_websocket_event,
        register_active_session=register_active_session,
        set_visitor_journey=set_visitor_journey,
        set_current_page=set_current_page,
        recompute_dashboard_summary_row=recompute_dashboard_summary_row,
        delete_cache_values=delete_cache_values,
        cache_key_client_dashboard=_cache_key_client_dashboard,
        broadcast_session_delta=_broadcast_session_delta,
        ensure_websocket_message_size=ensure_websocket_message_size,
        broadcast_to_admins=_broadcast_to_admins,
        get_human_mode=get_human_mode,
        get_ai_pause_until=get_ai_pause_until,
        parse_iso_datetime=_parse_iso_datetime,
        get_human_last_active=get_human_last_active,
        human_mode_idle_timeout_seconds=HUMAN_MODE_IDLE_TIMEOUT_SECONDS,
        human_mode_auto_resume_enabled=HUMAN_MODE_AUTO_RESUME_ENABLED,
        append_message=append_message,
        consume_pending_seen_admin_message=consume_pending_seen_admin_message,
        notify_visitor=_notify_visitor,
        set_human_mode=set_human_mode,
        set_handover_request=set_handover_request,
        release_human_owner=release_human_owner,
        set_ai_pause=set_ai_pause,
        rate_limit_websocket_message=rate_limit_websocket_message,
        ensure_safe_text_input=ensure_safe_text_input,
        generate_ai_reply=generate_ai_reply,
        auto_assign_human_handoff=_auto_assign_human_handoff,
        unregister_active_session=unregister_active_session,
        schedule_session_disconnect_broadcast=_schedule_session_disconnect_broadcast,
        record_background_failure=record_background_failure,
        extract_live_chat_ws_ticket=_extract_live_chat_ws_ticket,
        decode_live_chat_ws_ticket=decode_live_chat_ws_ticket,
        extract_staff_user_id_from_actor=_extract_staff_user_id_from_actor,
        mark_staff_online=mark_staff_online,
        cache_key_live_chat_online_staff=_cache_key_live_chat_online_staff,
        delete_cache_value=delete_cache_value,
        send_session_snapshot=_send_session_snapshot,
        mark_staff_activity=mark_staff_activity,
        ensure_staff_actor_live_chat_assignment=_ensure_staff_actor_live_chat_assignment,
        check_plan_entitlement=check_plan_entitlement,
        ensure_live_chat_session_access=_ensure_live_chat_session_access,
        assign_live_chat_session=_assign_live_chat_session,
        ensure_human_owner_access=_ensure_human_owner_access,
        mark_human_activity=mark_human_activity,
        claim_human_owner=claim_human_owner,
        live_chat_admin_pause_seconds=LIVE_CHAT_ADMIN_PAUSE_SECONDS,
        staff_socket_key=_staff_socket_key,
        mark_staff_offline=mark_staff_offline,
        send_live_chat_admin_message=_send_live_chat_admin_message,
    )
)
app.include_router(
    build_analytics_router(
        rate_limit_request=rate_limit_request,
        parse_analytics_ping_payload=_parse_analytics_ping_payload,
        sanitize_text=sanitize_text,
        sanitize_page_url=_sanitize_page_url,
        extract_request_ip=_extract_request_ip,
        enqueue_analytics_ping=enqueue_analytics_ping,
        register_active_visitor=register_active_visitor,
        delete_cache_value=delete_cache_value,
        cache_key_client_deepsight_overview=_cache_key_client_deepsight_overview,
        get_current_client=get_current_client,
        ensure_client_access=_ensure_client_access,
        get_or_set_json_cache=_get_or_set_json_cache,
        cache_key_client_analytics=_cache_key_client_analytics,
        read_cache_medium_ttl_seconds=READ_CACHE_MEDIUM_TTL_SECONDS,
        load_client_analytics=_load_client_analytics,
        slowapi_limiter=slowapi_limiter,
        track_dashboard_security_event=_track_dashboard_security_event,
        cache_key_client_dashboard=_cache_key_client_dashboard,
        dashboard_cache_ttl_seconds=DASHBOARD_CACHE_TTL_SECONDS,
        get_or_set_json_cache_distributed=_get_or_set_json_cache_distributed,
        dashboard_cache_lock_timeout_ms=DASHBOARD_CACHE_LOCK_TIMEOUT_MS,
        load_dashboard_overview=_load_dashboard_overview,
        DashboardOverviewPayload=DashboardOverviewPayload,
        list_client_site_health_events=list_client_site_health_events,
        list_client_site_health_pages=list_client_site_health_pages,
        get_client_site_health_summary=get_client_site_health_summary,
    )
)
app.include_router(
    build_health_router(
        startup_ready=STARTUP_READY,
        get_startup_error=lambda: STARTUP_ERROR,
        chat_memory_redis=chat_memory_redis,
        get_realtime_mode=get_realtime_mode,
        scheduler=SCHEDULER,
        rate_limit_request=rate_limit_request,
        get_current_super_admin=get_current_super_admin,
        snapshot_runtime_metrics=snapshot_runtime_metrics,
        sanitize_text=sanitize_text,
    )
)
app.include_router(
    build_public_widget_router(
        rate_limit_request=rate_limit_request,
        get_site_branding_snapshot=get_site_branding_snapshot,
        get_or_set_json_cache=_get_or_set_json_cache,
        cache_key_widget_config=_cache_key_widget_config,
        read_cache_long_ttl_seconds=READ_CACHE_LONG_TTL_SECONDS,
        get_client_by_id=get_client_by_id,
        get_client_billing_snapshot=get_client_billing_snapshot,
        get_business_profile=get_business_profile,
        resolve_client_branding=_resolve_client_branding,
        get_widget_preferences=get_widget_preferences,
        sanitize_text=sanitize_text,
        safe_widget_color=_safe_widget_color,
        resolve_widget_session=_resolve_widget_session,
        extract_widget_session_token=_extract_widget_session_token,
        rate_limit_session=rate_limit_session,
        require_widget_session=_require_widget_session,
        get_recent_messages=get_recent_messages,
        max_upload_bytes=MAX_UPLOAD_BYTES,
        ensure_safe_filename=ensure_safe_filename,
        widget_allowed_suffixes=_widget_allowed_suffixes,
        upload_secure_widget_asset=_upload_secure_widget_asset,
        create_widget_upload=create_widget_upload,
        append_message=append_message,
        create_or_update_site_health_event=create_or_update_site_health_event,
        extract_request_ip=_extract_request_ip,
    )
)
# ==============================================================
# WEBSOCKET FIXES APPLIED BELOW - NO OTHER CODE WAS TOUCHED
# ==============================================================


def create_app() -> FastAPI:
    return app


__all__ = ["app", "create_app"]

