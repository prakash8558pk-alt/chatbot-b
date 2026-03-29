import csv
import json
import os
import inspect
import asyncio
import base64
import hashlib
import hmac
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
from urllib.parse import parse_qsl, urlencode, urlparse, urlsplit, urlunsplit
from urllib.request import urlopen

import cloudinary
import cloudinary.uploader
import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import Depends, FastAPI, File, Form, HTTPException, Query, Request, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, RedirectResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel
from reportlab.lib.pagesizes import A4
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas

try:
    import bleach
except ImportError:  # pragma: no cover - production dependency fallback
    bleach = None

from ai_engine import AiUsageLimitReachedError, generate_ai_reply, generate_persona_preview, generate_tts_audio_bytes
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
    client_auth_setup_required,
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
    list_active_sessions,
    mark_human_activity,
    register_active_session,
    release_human_owner,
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
from database import (
    activate_paid_plan,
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
    create_widget_upload,
    delete_business_profile_asset,
    delete_knowledge_chunk_for_client,
    get_plan_leads_limit,
    get_plan_deepsight_history_days,
    delete_knowledge_chunks_by_source_type,
    delete_knowledge_chunk,
    ensure_client_billing,
    get_business_profile,
    get_bseb_result,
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
    get_order_by_id,
    get_pricing_catalog,
    get_super_admin_by_id,
    get_whatsapp_account,
    init_db,
    list_activity_logs,
    list_all_client_accounts,
    list_recent_analytics_logs,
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
    plan_has_live_realtime_view,
    plan_has_seo_scanner,
    record_knowledge_source,
    recompute_dashboard_summary_row,
    recompute_knowledge_summary,
    sync_client_billing_state,
    unblock_client_access,
    upsert_knowledge_base_item,
    upsert_bseb_result,
    upsert_business_profile,
    update_super_admin_credentials,
    upsert_whatsapp_account,
    update_knowledge_chunk,
    update_knowledge_chunk_for_client,
    update_knowledge_crawl_job,
    update_client_profile,
    update_client_auth_credentials,
    update_integrations,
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
from env_loader import load_backend_env
from knowledge_ingest import extract_knowledge_file, extract_pdf_training_payload, inspect_pdf_training_payload
from knowledge_crawl_queue import close_knowledge_crawl_workers, enqueue_knowledge_crawl_job, queue_available as knowledge_crawl_queue_available, start_knowledge_crawl_workers
from knowledge_crawl_service import process_knowledge_crawl_job
from payment import router as payment_router
from realtime import close_realtime_resources, emit_admin_event, emit_session_event, emit_visitor_event, get_realtime_mode
from scraper import generate_persona_blueprint_from_website
from seo_auditor import audit_seo_url
from security import (
    cleanse_untrusted_text,
    ensure_safe_filename,
    ensure_safe_outbound_webhook_url,
    ensure_safe_text_input,
    ensure_websocket_message_size,
    rate_limit_bseb_result_request,
    rate_limit_business_profile_image_upload,
    rate_limit_persona_generation_request,
    rate_limit_session,
    rate_limit_request,
    rate_limit_websocket_connect,
    rate_limit_websocket_message,
    release_websocket_slot,
    reserve_websocket_slot,
    sanitize_text,
    WEBSOCKET_ADMIN_CONNECTION_LIMIT,
    WEBSOCKET_WIDGET_CONNECTION_LIMIT,
)
from slowapi_config import limiter as slowapi_limiter
from vector_store import chunk_text, close_vector_resources, delete_knowledge_record, embed_knowledge, update_knowledge_record
from whatsapp import router as whatsapp_router
from whatsapp_inbox import router as whatsapp_inbox_router
from whatsapp_crypto import decrypt_whatsapp_payload, encrypt_whatsapp_payload, whatsapp_payload_encryption_enabled

load_backend_env()
logger = logging.getLogger(__name__)


def _append_query_params(url: str, **params: str) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    for key, value in params.items():
        query[key] = value
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))
CACHE_TTL_SECONDS = 60 * 60 * 24
READ_CACHE_SHORT_TTL_SECONDS = 60
READ_CACHE_MEDIUM_TTL_SECONDS = 180
READ_CACHE_LONG_TTL_SECONDS = 300
DASHBOARD_CACHE_TTL_SECONDS = 60
DASHBOARD_CACHE_LOCK_TIMEOUT_MS = 5000
AUTH_ME_CACHE_TTL_SECONDS = 60
DASHBOARD_SECURITY_WINDOW_SECONDS = 300
DASHBOARD_SECURITY_LOG_THRESHOLD = 24
LIVE_CHAT_SNAPSHOT_CACHE_TTL_SECONDS = 2
LIVE_CHAT_SNAPSHOT_DEBOUNCE_SECONDS = 0.25
LIVE_CHAT_ADMIN_PAUSE_SECONDS = 30 * 60
LIVE_CHAT_DISCONNECT_GRACE_SECONDS = 6
HUMAN_MODE_IDLE_TIMEOUT_SECONDS = int(os.getenv("HUMAN_MODE_IDLE_TIMEOUT_SECONDS", "120"))
HUMAN_MODE_AUTO_RESUME_ENABLED = os.getenv("HUMAN_MODE_AUTO_RESUME_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
REMINDER_DEDUPE_TTL_SECONDS = 60 * 60 * 6
WHATSAPP_GATEWAY_TIMEOUT_SECONDS = 60
WHATSAPP_SOCKET_TOKEN_TTL_SECONDS = 60 * 10
KNOWLEDGE_CRAWLER_ENABLED = os.getenv("KNOWLEDGE_CRAWLER_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
SERVICE_NAME = (os.getenv("SERVICE_NAME") or "fastapi-backend").strip() or "fastapi-backend"
BSEB_RESULT_API_URL = (os.getenv("BSEB_RESULT_API_URL") or "https://api.matricbiharboard.com/api/result").strip()
BSEB_RESULT_TIMEOUT_SECONDS = max(5.0, float(os.getenv("BSEB_RESULT_TIMEOUT_SECONDS", "12")))


def _parse_csv_env(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def _normalize_public_url(value: str | None) -> str:
    candidate = (value or "").strip().rstrip("/")
    if not candidate:
        return ""
    parsed = urlparse(candidate)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return ""
    return f"{parsed.scheme}://{parsed.netloc}"


def _extract_host_from_url(value: str | None) -> str:
    normalized_url = _normalize_public_url(value)
    if not normalized_url:
        return ""
    parsed = urlparse(normalized_url)
    return (parsed.hostname or "").strip().lower()


def _configured_public_urls() -> list[str]:
    env_keys = [
        "APP_PUBLIC_URL",
        "FRONTEND_PUBLIC_URL",
        "BACKEND_PUBLIC_URL",
        "PUBLIC_BACKEND_URL",
        "RENDER_EXTERNAL_URL",
    ]
    values = [_normalize_public_url(os.getenv(key)) for key in env_keys]
    values.extend(_normalize_public_url(item) for item in _parse_csv_env(os.getenv("FRONTEND_PUBLIC_URLS")))
    values.extend(_normalize_public_url(item) for item in _parse_csv_env(os.getenv("BACKEND_PUBLIC_URLS")))
    return [item for item in dict.fromkeys(values) if item]


def _load_allowed_origins() -> list[str]:
    defaults = [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:3001",
        "http://127.0.0.1:3001",
    ]
    configured = _configured_public_urls()
    extra = [_normalize_public_url(item) for item in _parse_csv_env(os.getenv("CORS_ALLOWED_ORIGINS"))]
    return [item for item in dict.fromkeys([*defaults, *configured, *extra]) if item]


def _load_allowed_hosts() -> list[str]:
    defaults = [
        "localhost",
        "127.0.0.1",
    ]
    configured_hosts = [_extract_host_from_url(item) for item in _configured_public_urls()]
    extra_hosts = [item.strip().lower() for item in _parse_csv_env(os.getenv("ALLOWED_HOSTS"))]
    return [item for item in dict.fromkeys([*defaults, *configured_hosts, *extra_hosts]) if item]


ALLOWED_ORIGINS = _load_allowed_origins()
ALLOWED_HOSTS = _load_allowed_hosts()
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


def _safe_widget_color(value: str | None) -> str:
    candidate = (value or "").strip()
    if len(candidate) == 7 and candidate.startswith("#") and all(character in "0123456789abcdefABCDEF" for character in candidate[1:]):
        return candidate
    return "#007bff"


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


def _sanitize_business_profile_text(value: str | None, *, field_name: str, max_length: int) -> str | None:
    if value is None:
        return None
    raw = str(value or "")
    cleaned = bleach.clean(raw, tags=[], attributes={}, protocols=[], strip=True) if bleach else re.sub(r"<[^>]+>", " ", raw)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return _validate_admin_text(cleaned, field_name=field_name, max_length=max_length)


def _bseb_clean_text(value: Any, *, max_length: int = 240) -> str:
    text = cleanse_untrusted_text(str(value or ""), max_length=max_length)
    return re.sub(r"\s+", " ", text).strip()


def _bseb_pick_value(payload: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in payload and payload.get(key) not in {None, ""}:
            return payload.get(key)
    return None


def _normalize_bseb_subjects(payload: dict[str, Any]) -> list[dict[str, Any]]:
    subject_candidates = [
        _bseb_pick_value(payload, "subjects", "subjects_data", "subjectMarks", "subject_wise_marks", "marks"),
    ]
    result_payload = payload.get("result")
    if isinstance(result_payload, dict):
        subject_candidates.append(_bseb_pick_value(result_payload, "subjects", "subjects_data", "subjectMarks", "subject_wise_marks", "marks"))
    subject_rows = next((candidate for candidate in subject_candidates if isinstance(candidate, list)), [])
    normalized_subjects: list[dict[str, Any]] = []
    for item in subject_rows:
        if not isinstance(item, dict):
            continue
        subject_name = _bseb_clean_text(
            _bseb_pick_value(item, "subject", "subject_name", "name", "paper", "paper_name"),
            max_length=160,
        )
        if not subject_name:
            continue
        theory = _bseb_clean_text(_bseb_pick_value(item, "theory", "theory_marks", "written", "marks_obtained"), max_length=40)
        practical = _bseb_clean_text(_bseb_pick_value(item, "practical", "ia", "internal_assessment", "practical_ia"), max_length=40)
        total = _bseb_clean_text(_bseb_pick_value(item, "total", "total_marks", "obtained"), max_length=40)
        normalized_subjects.append(
            {
                "subject": subject_name,
                "theory": theory or "-",
                "practical": practical or "-",
                "total": total or "-",
            }
        )
    return normalized_subjects


def _normalize_bseb_result_payload(payload: dict[str, Any], *, roll_code: str, roll_no: str) -> dict[str, Any]:
    result_payload = payload.get("result") if isinstance(payload.get("result"), dict) else {}
    source_payload = result_payload if isinstance(result_payload, dict) and result_payload else payload
    subjects = _normalize_bseb_subjects(payload)
    total_marks_raw = _bseb_pick_value(source_payload, "total_marks", "total", "grand_total", "obtained_total")
    try:
        total_marks = int(str(total_marks_raw).strip())
    except (TypeError, ValueError, AttributeError):
        total_marks = 0
    result_status = _bseb_clean_text(_bseb_pick_value(source_payload, "result_status", "status", "result"), max_length=80)
    division = _bseb_clean_text(_bseb_pick_value(source_payload, "division", "result_division", "division_status"), max_length=80)
    return {
        "roll_code": roll_code,
        "roll_no": roll_no,
        "name": _bseb_clean_text(_bseb_pick_value(source_payload, "name", "student_name", "studentName"), max_length=160),
        "father_name": _bseb_clean_text(_bseb_pick_value(source_payload, "father_name", "fathers_name", "fatherName"), max_length=160),
        "registration_no": _bseb_clean_text(_bseb_pick_value(source_payload, "registration_no", "registration", "registrationNumber"), max_length=80),
        "school_name": _bseb_clean_text(_bseb_pick_value(source_payload, "school_name", "school", "schoolName", "institution_name"), max_length=240),
        "result_status": result_status or "Pending",
        "division": division or result_status or "Pending",
        "total_marks": total_marks,
        "subjects": subjects,
    }


def _serialize_cached_bseb_result(cached_result: dict[str, Any]) -> dict[str, Any]:
    try:
        subjects = json.loads(str(cached_result.get("subjects_json") or "[]"))
    except (TypeError, ValueError, json.JSONDecodeError):
        subjects = []
    if not isinstance(subjects, list):
        subjects = []
    return {
        "roll_code": _bseb_clean_text(cached_result.get("roll_code"), max_length=40),
        "roll_no": _bseb_clean_text(cached_result.get("roll_no"), max_length=40),
        "name": _bseb_clean_text(cached_result.get("student_name"), max_length=160),
        "father_name": _bseb_clean_text(cached_result.get("father_name"), max_length=160),
        "registration_no": _bseb_clean_text(cached_result.get("registration_no"), max_length=80),
        "school_name": _bseb_clean_text(cached_result.get("school_name"), max_length=240),
        "result_status": _bseb_clean_text(cached_result.get("result_status"), max_length=80),
        "division": _bseb_clean_text(cached_result.get("division"), max_length=80),
        "total_marks": int(cached_result.get("total_marks") or 0),
        "subjects": [
            {
                "subject": _bseb_clean_text(item.get("subject"), max_length=160),
                "theory": _bseb_clean_text(item.get("theory"), max_length=40) or "-",
                "practical": _bseb_clean_text(item.get("practical"), max_length=40) or "-",
                "total": _bseb_clean_text(item.get("total"), max_length=40) or "-",
            }
            for item in subjects
            if isinstance(item, dict)
        ],
    }


async def _fetch_bseb_result_from_board(roll_code: str, roll_no: str) -> dict[str, Any]:
    params = {
        "roll_code": roll_code,
        "roll_no": roll_no,
        "rollCode": roll_code,
        "rollNo": roll_no,
    }
    timeout = httpx.Timeout(BSEB_RESULT_TIMEOUT_SECONDS)
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            response = await client.get(BSEB_RESULT_API_URL, params=params)
            response.raise_for_status()
            payload = response.json()
    except (httpx.TimeoutException, httpx.HTTPError, ValueError, json.JSONDecodeError) as exc:
        logger.warning("BSEB board request failed for roll_code=%s roll_no=%s: %s", roll_code, roll_no, exc)
        raise HTTPException(
            status_code=503,
            detail={"error": "Board server is currently busy. Please try after 5 minutes."},
        ) from exc
    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=503,
            detail={"error": "Board server is currently busy. Please try after 5 minutes."},
        )
    if str(_bseb_pick_value(payload, "status", "success")).strip().lower() in {"false", "0", "failed", "error"}:
        message = _bseb_clean_text(_bseb_pick_value(payload, "message", "detail", "error"), max_length=240)
        raise HTTPException(status_code=404, detail=message or "Result not found for the given roll code and roll number.")
    normalized = _normalize_bseb_result_payload(payload, roll_code=roll_code, roll_no=roll_no)
    if not normalized.get("name") and not normalized.get("subjects"):
        message = _bseb_clean_text(_bseb_pick_value(payload, "message", "detail", "error"), max_length=240)
        raise HTTPException(status_code=404, detail=message or "Result not found for the given roll code and roll number.")
    await upsert_bseb_result(
        roll_code=roll_code,
        roll_no=roll_no,
        student_name=normalized.get("name"),
        father_name=normalized.get("father_name"),
        registration_no=normalized.get("registration_no"),
        school_name=normalized.get("school_name"),
        result_status=normalized.get("result_status"),
        division=normalized.get("division"),
        total_marks=int(normalized.get("total_marks") or 0),
        subjects=normalized.get("subjects") or [],
        raw_response=payload,
    )
    return normalized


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


def _mask_secret(value: str | None, *, keep_last: int = 4, min_visible: int = 0) -> str:
    raw = sanitize_text(value, max_length=255)
    if not raw:
        return ""
    compact = "".join(character for character in raw if not character.isspace())
    if len(compact) <= max(keep_last, min_visible):
        return "*" * max(len(compact), 4)
    return f"{'*' * max(len(compact) - keep_last, 4)}{compact[-keep_last:]}"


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


def _mask_email(value: str | None) -> str:
    raw = sanitize_text(value, max_length=255)
    if not raw or "@" not in raw:
        return ""
    local, domain = raw.split("@", 1)
    if not local:
        return f"***@{domain}"
    visible = local[:1]
    return f"{visible}{'*' * max(len(local) - 1, 3)}@{domain}"


def _mask_upi_id(value: str | None) -> str:
    raw = sanitize_text(value, max_length=120)
    if not raw:
        return ""
    handle, sep, provider = raw.partition("@")
    if not sep:
        return _mask_secret(raw, keep_last=2)
    visible = handle[:1] if handle else ""
    return f"{visible}{'*' * max(len(handle) - 1, 3)}@{provider}"


def _build_masked_business_profile(profile: dict[str, Any] | None, client_id: str) -> dict[str, Any]:
    base = dict(profile or {"client_id": client_id})
    base["support_email_masked"] = _mask_email(base.get("support_email"))
    base["bank_account_number_masked"] = _mask_secret(base.get("bank_account_number"), keep_last=4)
    base["upi_id_masked"] = _mask_upi_id(base.get("upi_id"))
    base["whatsapp_number_masked"] = _mask_secret(base.get("whatsapp_number"), keep_last=4)
    base["has_qr_image"] = bool(base.get("qr_image_url"))
    base["has_logo_image"] = bool(base.get("logo_image_url"))
    return base


def _serialize_business_profile_asset(asset: dict[str, Any]) -> dict[str, Any]:
    asset_type = sanitize_text(asset.get("asset_type"), max_length=40) or "file"
    content_type = sanitize_text(asset.get("content_type"), max_length=100) or "application/octet-stream"
    original_name = sanitize_text(asset.get("original_name"), max_length=255) or "Uploaded file"
    description = sanitize_text(asset.get("description"), max_length=2000) or ""
    return {
        "id": sanitize_text(asset.get("id"), max_length=64) or "",
        "asset_url": sanitize_text(asset.get("asset_url"), max_length=1000) or "",
        "asset_type": asset_type,
        "content_type": content_type,
        "original_name": original_name,
        "description": description,
        "created_at": asset.get("created_at"),
        "is_image": asset_type == "image",
        "is_pdf": content_type == "application/pdf",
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


def _normalize_revision(value: str | None) -> str:
    return sanitize_text(value, max_length=120) or "legacy"


def _client_settings_revision(client: dict[str, Any] | None) -> str:
    if not client:
        return "legacy"
    return _normalize_revision(client.get("updated_at"))


def _widget_settings_revision(widget_preferences: dict[str, Any] | None, client: dict[str, Any] | None) -> str:
    if widget_preferences and widget_preferences.get("updated_at"):
        return _normalize_revision(widget_preferences.get("updated_at"))
    return _client_settings_revision(client)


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


def _resolve_allowed_origin(request: Request) -> str | None:
    origin = (request.headers.get("origin") or "").strip().rstrip("/")
    if not origin:
        return None
    return origin if origin in ALLOWED_ORIGINS else None


def _cors_headers_for_origin(origin: str | None, *, allow_credentials: bool) -> dict[str, str]:
    if not origin:
        return {}
    headers = {
        "Access-Control-Allow-Origin": origin,
        "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS",
        "Access-Control-Allow-Headers": "Authorization, Content-Type, Accept",
        "Vary": "Origin",
    }
    if allow_credentials:
        headers["Access-Control-Allow-Credentials"] = "true"
    return headers


def _cache_key_live_chat_sessions(client_id: str) -> str:
    return f"live-chat:sessions:{client_id}"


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


def _sanitize_page_url(value: str | None) -> str:
    raw = (value or "").strip()
    if not raw:
        return ""
    if raw.lower().startswith("whatsapp"):
        return "whatsapp"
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
        count = int(await chat_memory_redis.incr(counter_key) or 0)
        if count == 1:
            await chat_memory_redis.expire(counter_key, DASHBOARD_SECURITY_WINDOW_SECONDS)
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


def _get_whatsapp_gateway_url() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_URL") or "http://127.0.0.1:3011").strip().rstrip("/")


def _get_whatsapp_gateway_key() -> str:
    return (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()


def _urlsafe_b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("utf-8").rstrip("=")


def _get_whatsapp_socket_secret() -> str:
    return (
        os.getenv("WHATSAPP_SOCKET_SECRET")
        or os.getenv("WHATSAPP_INTERNAL_SECRET")
        or os.getenv("AUTH_SECRET")
        or os.getenv("NEXTAUTH_SECRET")
        or os.getenv("JWT_SECRET")
        or ""
    ).strip()


def _build_whatsapp_socket_token(client_id: str) -> str:
    secret = _get_whatsapp_socket_secret()
    if not secret:
        return ""
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    if not safe_client_id:
        return ""
    expires_at = int(time.time()) + WHATSAPP_SOCKET_TOKEN_TTL_SECONDS
    payload = f"{safe_client_id}:{expires_at}"
    signature = hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).digest()
    return _urlsafe_b64encode(f"{safe_client_id}:{expires_at}:{_urlsafe_b64encode(signature)}".encode("utf-8"))


def _format_whatsapp_gateway_error(response: httpx.Response, data: Any) -> str:
    raw_detail = ""
    if isinstance(data, dict):
        raw_detail = str(data.get("error") or data.get("detail") or "").strip()
    elif data is not None:
        raw_detail = str(data).strip()

    if not raw_detail:
        raw_detail = (response.text or "").strip()

    raw_preview = raw_detail[:400].lower()
    if response.status_code in {502, 503, 504} or raw_preview.startswith("<!doctype html") or "<html" in raw_preview:
        return "WhatsApp gateway is temporarily unavailable on Render. Please wait a minute and refresh."

    return sanitize_text(raw_detail, max_length=300) or "WhatsApp gateway request failed."


async def _call_whatsapp_gateway(
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    url = f"{_get_whatsapp_gateway_url()}{path}"
    headers: dict[str, str] = {}
    gateway_key = _get_whatsapp_gateway_key()
    if gateway_key:
        headers["x-gateway-key"] = gateway_key
    if extra_headers:
        headers.update({key: value for key, value in extra_headers.items() if value})
    payload = encrypt_whatsapp_payload(json_body)
    if json_body is not None and whatsapp_payload_encryption_enabled():
        headers["x-whatsapp-payload-encrypted"] = "1"
    try:
        async with httpx.AsyncClient(timeout=WHATSAPP_GATEWAY_TIMEOUT_SECONDS) as client:
            response = await client.request(method, url, params=params, json=payload, headers=headers)
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=503,
            detail="WhatsApp gateway is not reachable. Deploy the WhatsApp gateway service and set WHATSAPP_GATEWAY_URL correctly.",
        ) from exc
    try:
        data = response.json() if response.content else {}
    except ValueError:
        data = {"error": _format_whatsapp_gateway_error(response, response.text or "")}
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=_format_whatsapp_gateway_error(response, data))
    return data if isinstance(data, dict) else {}


def _build_gateway_forward_headers(request: Request | None = None) -> dict[str, str]:
    if request is None:
        return {}
    forwarded: dict[str, str] = {}
    request_id = sanitize_text(request.headers.get("x-request-id"), max_length=120)
    forwarded_for = sanitize_text(request.headers.get("x-forwarded-for"), max_length=255)
    forwarded_host = sanitize_text(request.headers.get("x-forwarded-host"), max_length=255)
    forwarded_proto = sanitize_text(request.headers.get("x-forwarded-proto"), max_length=30)
    if request_id:
        forwarded["x-request-id"] = request_id
    if forwarded_for:
        forwarded["x-forwarded-for"] = forwarded_for
    if forwarded_host:
        forwarded["x-forwarded-host"] = forwarded_host
    if forwarded_proto:
        forwarded["x-forwarded-proto"] = forwarded_proto
    return forwarded


def _serialize_whatsapp_account(account: dict[str, Any] | None, gateway_state: dict[str, Any] | None = None) -> dict[str, Any]:
    base = {
        "connection_status": "disconnected",
        "connected": False,
        "connected_phone": None,
        "qr_available": False,
        "qr_code_data_url": None,
        "last_qr_at": None,
        "last_error": None,
    }
    if account:
        base.update(
            {
                "connection_status": sanitize_text(account.get("connection_status"), max_length=40) or "disconnected",
                "connected": (sanitize_text(account.get("connection_status"), max_length=40) or "").lower() == "connected",
                "connected_phone": sanitize_text(account.get("connected_phone"), max_length=40) or None,
                "qr_available": bool(account.get("qr_available")),
                "last_qr_at": sanitize_text(account.get("last_qr_at"), max_length=80) or None,
                "last_error": sanitize_text(account.get("last_error"), max_length=500) or None,
            }
        )
    if gateway_state:
        status = sanitize_text(gateway_state.get("status"), max_length=40) or base["connection_status"]
        connected = bool(gateway_state.get("connected"))
        base.update(
            {
                "connection_status": status,
                "connected": connected,
                "connected_phone": sanitize_text(gateway_state.get("phone"), max_length=40) or base["connected_phone"],
                "qr_available": bool(gateway_state.get("qrCodeDataUrl")),
                "qr_code_data_url": sanitize_text(gateway_state.get("qrCodeDataUrl"), max_length=2_000_000) or None,
                "last_qr_at": sanitize_text(gateway_state.get("lastQrAt"), max_length=80) or base["last_qr_at"],
            }
        )
    return base


def _build_business_profile_memory(
    current_client: dict[str, Any],
    profile: dict[str, Any],
    assets: list[dict[str, Any]] | None = None,
) -> str:
    lines = [f"Business name: {sanitize_text(current_client.get('business_name'), max_length=200) or 'Business'}"]
    for label, value in (
        ("Owner/admin name", profile.get("admin_name")),
        ("WhatsApp number", _mask_secret(profile.get("whatsapp_number"), keep_last=4)),
        ("Office address", profile.get("office_address")),
        ("Support email", _mask_email(profile.get("support_email"))),
        ("Bank account number", _mask_secret(profile.get("bank_account_number"), keep_last=4)),
        ("IFSC code", profile.get("ifsc_code")),
        ("Bank name", profile.get("bank_name")),
        ("UPI ID", _mask_upi_id(profile.get("upi_id"))),
    ):
        safe_value = sanitize_text(value, max_length=1000)
        if safe_value:
            lines.append(f"{label}: {safe_value}")
    if assets:
        lines.append("Reference files and notes:")
        for asset in assets[:20]:
            safe_name = sanitize_text(asset.get("original_name"), max_length=255) or "Uploaded file"
            safe_description = sanitize_text(asset.get("description"), max_length=1500)
            extracted_text = sanitize_text(asset.get("extracted_text"), max_length=4000)
            asset_type = sanitize_text(asset.get("asset_type"), max_length=40) or "file"
            detail_parts = [f"File: {safe_name}", f"Type: {asset_type}"]
            if safe_description:
                detail_parts.append(f"Description: {safe_description}")
            if extracted_text:
                detail_parts.append(f"Extracted text: {extracted_text}")
            lines.append(" | ".join(detail_parts))
    return "\n".join(lines)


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
        except Exception:  # noqa: BLE001
            logger.exception(
                "Knowledge sync worker %s failed for client %s job %s",
                worker_index,
                job.get("client_id"),
                job.get("job_type"),
            )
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


def _build_quote_pdf(profile: dict[str, Any], lead: dict[str, Any]) -> bytes:
    buffer = BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=A4)
    width, height = A4
    y = height - 48

    pdf.setFont("Helvetica-Bold", 16)
    pdf.drawString(40, y, sanitize_text(profile.get("admin_name") or profile.get("company_name") or "Business", max_length=120))
    y -= 20
    pdf.setFont("Helvetica", 10)
    for line in (
        sanitize_text(profile.get("office_address"), max_length=200),
        sanitize_text(profile.get("support_email"), max_length=120),
        sanitize_text(profile.get("whatsapp_number"), max_length=40),
    ):
        if line:
            pdf.drawString(40, y, line)
            y -= 14

    y -= 12
    pdf.setFont("Helvetica-Bold", 14)
    pdf.drawString(40, y, "Quotation")
    y -= 24

    pdf.setFont("Helvetica", 11)
    qr_image_url = sanitize_text(profile.get("qr_image_url"), max_length=1000) or ""
    details = [
        ("Lead Name", lead.get("user_name") or "Unknown"),
        ("Phone", lead.get("user_phone") or "Unknown"),
        ("Service Needed", lead.get("intent_summary") or "Not specified"),
        ("UPI ID", profile.get("upi_id") or "Not configured"),
        ("Bank Account", profile.get("bank_account_number") or "Not configured"),
        ("IFSC", profile.get("ifsc_code") or "Not configured"),
    ]
    for label, value in details:
        pdf.drawString(40, y, f"{label}: {sanitize_text(str(value), max_length=400)}")
        y -= 18

    if qr_image_url:
        qr_image = _load_pdf_image(qr_image_url)
        if qr_image is not None:
            if y < 170:
                pdf.showPage()
                y = height - 60
            pdf.setFont("Helvetica-Bold", 11)
            pdf.drawString(40, y, "QR Code")
            y -= 12
            pdf.drawImage(qr_image, 40, y - 120, width=120, height=120, preserveAspectRatio=True, mask="auto")
            y -= 132
        else:
            pdf.drawString(40, y, "QR Code: Available in business profile")
            y -= 18

    pdf.showPage()
    pdf.save()
    return buffer.getvalue()


def _load_pdf_image(image_url: str) -> ImageReader | None:
    safe_url = sanitize_text(image_url, max_length=1000) or ""
    if not safe_url:
        return None
    try:
        with urlopen(safe_url, timeout=10) as response:  # noqa: S310
            return ImageReader(BytesIO(response.read()))
    except Exception:
        logger.exception("Unable to load PDF image from %s", safe_url)
        return None


def _build_order_pdf(profile: dict[str, Any], order: dict[str, Any]) -> bytes:
    details = {}
    try:
        details = json.loads(order.get("product_details") or "{}")
    except json.JSONDecodeError:
        details = {}

    buffer = BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=A4)
    width, height = A4
    y = height - 48
    pdf.setFont("Helvetica-Bold", 16)
    pdf.drawString(40, y, sanitize_text(profile.get("admin_name") or profile.get("company_name") or "Business", max_length=120))
    y -= 20
    pdf.setFont("Helvetica", 10)
    for line in (
        sanitize_text(profile.get("office_address"), max_length=200),
        sanitize_text(profile.get("support_email"), max_length=120),
        sanitize_text(profile.get("whatsapp_number"), max_length=40),
    ):
        if line:
            pdf.drawString(40, y, line)
            y -= 14
    y -= 12
    pdf.setFont("Helvetica-Bold", 14)
    pdf.drawString(40, y, "Order Confirmation")
    y -= 22
    pdf.setFont("Helvetica", 11)
    qr_image_url = sanitize_text(profile.get("qr_image_url"), max_length=1000) or ""
    for label, value in (
        ("Order ID", order.get("id")),
        ("Customer Name", details.get("customer_name") or "Unknown"),
        ("Customer Phone", details.get("customer_phone") or "Unknown"),
        ("Billing Email", details.get("billing_email") or "Not provided"),
        ("Billing Address", details.get("billing_address") or "Not provided"),
        ("Service / Product", details.get("service_needed") or details.get("request") or "Not specified"),
        ("Amount", order.get("total_amount") or "Pending quote"),
        ("Payment Status", order.get("payment_status") or "Pending"),
        ("UPI ID", profile.get("upi_id") or "Not configured"),
    ):
        pdf.drawString(40, y, f"{label}: {sanitize_text(str(value), max_length=400)}")
        y -= 18

    if qr_image_url:
        qr_image = _load_pdf_image(qr_image_url)
        if qr_image is not None:
            if y < 170:
                pdf.showPage()
                y = height - 60
            pdf.setFont("Helvetica-Bold", 11)
            pdf.drawString(40, y, "QR Code")
            y -= 12
            pdf.drawImage(qr_image, 40, y - 120, width=120, height=120, preserveAspectRatio=True, mask="auto")
            y -= 132
        else:
            pdf.drawString(40, y, "QR Code: Available in business profile")
            y -= 18
    pdf.showPage()
    pdf.save()
    return buffer.getvalue()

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
            await init_db()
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
            logger.info("Backend warmup completed.")
        except Exception as exc:  # noqa: BLE001
            STARTUP_ERROR = str(exc)
            logger.exception("Backend warmup failed.")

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
app.include_router(payment_router)
app.include_router(whatsapp_router)
app.include_router(whatsapp_inbox_router)

VISITOR_CONNECTIONS: dict[str, WebSocket] = {}
VISITOR_CLIENTS: dict[str, str] = {}
ADMIN_CONNECTIONS: dict[str, set[WebSocket]] = defaultdict(set)
SESSION_SNAPSHOT_TASKS: dict[str, asyncio.Task[None]] = {}
SESSION_SNAPSHOT_DIRTY: dict[str, bool] = defaultdict(bool)
SESSION_SNAPSHOT_LOCKS: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
SESSION_DISCONNECT_TASKS: dict[str, asyncio.Task[None]] = {}


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    response = await call_next(request)
    path = (request.url.path or "").strip().lower()

    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains; preload")

    if path.startswith("/api/") or path in {"/health"}:
        response.headers.setdefault("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
        response.headers.setdefault("Cache-Control", "no-store")

    return response


@app.middleware("http")
async def public_widget_cors(request: Request, call_next):
    if request.url.path.startswith("/api/public/widget/") or request.url.path.startswith("/generate-audio"):
        headers = {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Widget-Session-Token",
        }
        if request.method == "OPTIONS":
            return Response(status_code=204, headers=headers)
        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
    return await call_next(request)


@app.middleware("http")
async def client_api_cors(request: Request, call_next):
    if request.url.path.startswith("/api/client/"):
        origin = _resolve_allowed_origin(request)
        headers = _cors_headers_for_origin(origin, allow_credentials=True)
        if request.method == "OPTIONS":
            return Response(status_code=204, headers=headers)
        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
    return await call_next(request)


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
    revision: str | None = None


class ScrapePayload(BaseModel):
    url: str


class SessionPayload(BaseModel):
    session_id: str


class LiveChatAdminMessagePayload(BaseModel):
    session_id: str
    message: str
    client_message_id: str | None = None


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


class SuperAdminAccessPayload(BaseModel):
    plan_code: str = "pro"
    duration_months: int = 1
    action: str = "approve"
    note: str | None = None


class SuperAdminCredentialPayload(BaseModel):
    email: str
    name: str
    password: str | None = None


class PricingCatalogPayload(BaseModel):
    plans: list[dict[str, Any]]
    feature_rows: list[dict[str, Any]]


def _cache_key_client_me(client_id: str) -> str:
    return f"client:{client_id}:me"


def _cache_key_client_leads(client_id: str) -> str:
    return f"client:{client_id}:leads"


def _cache_key_client_analytics(client_id: str) -> str:
    return f"client:{client_id}:analytics"


def _cache_key_client_dashboard(client_id: str) -> str:
    return f"client:{client_id}:dashboard-overview"


def _cache_key_widget_config(client_id: str) -> str:
    return f"client:{client_id}:widget-config"


def _cache_key_knowledge_chunks(client_id: str, page: int, per_page: int) -> str:
    return f"client:{client_id}:knowledge-chunks:{page}:{per_page}"


def _cache_key_manual_knowledge(client_id: str, page: int, per_page: int) -> str:
    return f"client:{client_id}:manual-knowledge:{page}:{per_page}"


def _cache_key_internal_sops(client_id: str, page: int, per_page: int) -> str:
    return f"client:{client_id}:internal-sops:{page}:{per_page}"


def _cache_key_knowledge_jobs(client_id: str) -> str:
    return f"client:{client_id}:knowledge-jobs"


def _cache_key_knowledge_overview(client_id: str) -> str:
    return f"client:{client_id}:knowledge-overview"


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


def _require_internal_whatsapp_key(request: Request) -> None:
    internal_expected = (os.getenv("WHATSAPP_INTERNAL_SECRET") or "").strip()
    gateway_expected = (os.getenv("WHATSAPP_GATEWAY_KEY") or "").strip()
    provided_internal = (request.headers.get("x-whatsapp-internal-secret") or "").strip()
    provided_gateway = (request.headers.get("x-gateway-key") or "").strip()

    if not internal_expected and not gateway_expected:
        return

    if internal_expected and provided_internal == internal_expected:
        return

    if gateway_expected and provided_gateway == gateway_expected:
        return

    raise HTTPException(status_code=403, detail="Forbidden.")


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


async def _load_deepsight_overview(client_id: str, *, plan_code: str | None) -> dict[str, Any]:
    history_days = get_plan_deepsight_history_days(plan_code)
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
    raw_phone_number = sanitize_text(client.get("phone_number"), max_length=40) or None
    phone_number = None if raw_phone_number and raw_phone_number.startswith("email:") else raw_phone_number
    billing = await get_client_billing_snapshot(client["client_id"])
    widget_preferences = await get_widget_preferences(client["client_id"]) or {}
    whatsapp_account = await get_whatsapp_account(client["client_id"])
    client_revision = _client_settings_revision(client)
    widget_revision = _widget_settings_revision(widget_preferences, client)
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
        "widget_color": _safe_widget_color(client.get("widget_color")),
        "widget_welcome_msg": sanitize_text(client.get("widget_welcome_msg"), max_length=300) or None,
        "widget_teaser_mode": sanitize_text(widget_preferences.get("teaser_mode"), max_length=20) or "auto",
        "widget_teaser_title": sanitize_text(widget_preferences.get("teaser_title"), max_length=120) or None,
        "widget_teaser_text": sanitize_text(widget_preferences.get("teaser_text"), max_length=240) or None,
        "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
        "tone": sanitize_text(client.get("tone"), max_length=50),
        "guardrails": sanitize_text(client.get("guardrails"), max_length=1000) or None,
        "whatsapp": _serialize_whatsapp_account(whatsapp_account),
        "billing": effective_billing,
    }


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


def _raise_plan_upgrade_required(*, current_plan: str | None, required_plan: str, feature_name: str) -> None:
    normalized_current_plan = sanitize_text(current_plan, max_length=40) or "trial"
    raise HTTPException(
        status_code=403,
        detail=f"{feature_name} is locked on the {normalized_current_plan.upper()} plan. Upgrade to {required_plan.upper()} or above to continue.",
    )


def _ensure_deepsight_live_access(billing: dict[str, Any]) -> None:
    current_plan = billing.get("plan_code")
    if not plan_has_live_realtime_view(current_plan):
        _raise_plan_upgrade_required(
            current_plan=current_plan,
            required_plan="pro",
            feature_name="Live Real-Time View",
        )


def _ensure_deepsight_seo_access(billing: dict[str, Any]) -> None:
    current_plan = billing.get("plan_code")
    if not plan_has_seo_scanner(current_plan):
        _raise_plan_upgrade_required(
            current_plan=current_plan,
            required_plan="pro",
            feature_name="SEO Scanner",
        )


async def _safe_send(websocket: WebSocket, payload: dict[str, Any]) -> None:
    try:
        await websocket.send_json(payload)
    except Exception:  # noqa: BLE001
        return


async def _load_live_chat_sessions_snapshot(client_id: str, *, force_refresh: bool = False) -> list[dict[str, Any]]:
    cache_key = _cache_key_live_chat_sessions(client_id)
    if not force_refresh:
        cached = await get_json_cache(cache_key)
        if isinstance(cached, list):
            return cached
    sessions = await list_active_sessions(client_id)
    await set_json_cache(cache_key, sessions, LIVE_CHAT_SNAPSHOT_CACHE_TTL_SECONDS)
    return sessions


async def _deliver_session_snapshot(client_id: str, *, force_refresh: bool) -> None:
    async with SESSION_SNAPSHOT_LOCKS[client_id]:
        sessions = await _load_live_chat_sessions_snapshot(client_id, force_refresh=force_refresh)
        await _broadcast_session_event(client_id, {"type": "session_list", "sessions": sessions})


async def _deliver_admin_payload_local(client_id: str, payload: dict[str, Any]) -> int:
    stale_connections = set()
    delivered = 0
    for admin_socket in ADMIN_CONNECTIONS.get(client_id, set()):
        try:
            await admin_socket.send_json(payload)
            delivered += 1
        except Exception:  # noqa: BLE001
            stale_connections.add(admin_socket)
    for socket in stale_connections:
        ADMIN_CONNECTIONS[client_id].discard(socket)
    return delivered


async def _deliver_visitor_payload_local(session_id: str, payload: dict[str, Any]) -> int:
    socket = VISITOR_CONNECTIONS.get(session_id)
    if not socket:
        return 0
    try:
        await socket.send_json(payload)
        return 1
    except Exception:  # noqa: BLE001
        VISITOR_CONNECTIONS.pop(session_id, None)
        VISITOR_CLIENTS.pop(session_id, None)
        return 0


async def _broadcast_session_event(client_id: str, payload: dict[str, Any], *, session_id: str | None = None) -> None:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_admin_payload_local(client_id, local_payload)

    await emit_session_event(client_id, payload, _local_delivery, session_id=session_id)


async def _broadcast_session_delta(client_id: str, session_id: str, *, removed: bool = False) -> None:
    if removed:
        await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
        return
    item = await get_active_session_summary(client_id, session_id)
    if not item:
        await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
        return
    await _broadcast_session_event(client_id, {"type": "session_upsert", "session": item}, session_id=session_id)


def _session_disconnect_task_key(client_id: str, session_id: str) -> str:
    return f"{client_id}:{session_id}"


def _cancel_session_disconnect_task(client_id: str, session_id: str) -> None:
    task_key = _session_disconnect_task_key(client_id, session_id)
    existing_task = SESSION_DISCONNECT_TASKS.pop(task_key, None)
    if existing_task and not existing_task.done():
        existing_task.cancel()


def _schedule_session_disconnect_broadcast(client_id: str, session_id: str) -> None:
    _cancel_session_disconnect_task(client_id, session_id)
    task_key = _session_disconnect_task_key(client_id, session_id)

    async def _worker() -> None:
        try:
            await asyncio.sleep(LIVE_CHAT_DISCONNECT_GRACE_SECONDS)
            if VISITOR_CLIENTS.get(session_id) == client_id:
                return
            item = await get_active_session_summary(client_id, session_id)
            if item:
                await _broadcast_session_event(client_id, {"type": "session_upsert", "session": item}, session_id=session_id)
                return
            await _broadcast_session_event(client_id, {"type": "session_remove", "sessionId": session_id}, session_id=session_id)
        except asyncio.CancelledError:
            return
        except Exception:  # noqa: BLE001
            logger.exception("Live chat delayed disconnect broadcast failed for client %s session %s.", client_id, session_id)
        finally:
            SESSION_DISCONNECT_TASKS.pop(task_key, None)

    SESSION_DISCONNECT_TASKS[task_key] = asyncio.create_task(_worker())


async def _send_session_snapshot(client_id: str, *, immediate: bool = False) -> None:
    if immediate:
        SESSION_SNAPSHOT_DIRTY[client_id] = False
        await _deliver_session_snapshot(client_id, force_refresh=True)
        return

    SESSION_SNAPSHOT_DIRTY[client_id] = True
    existing_task = SESSION_SNAPSHOT_TASKS.get(client_id)
    if existing_task and not existing_task.done():
        return

    async def _worker() -> None:
        try:
            while SESSION_SNAPSHOT_DIRTY.get(client_id):
                SESSION_SNAPSHOT_DIRTY[client_id] = False
                await asyncio.sleep(LIVE_CHAT_SNAPSHOT_DEBOUNCE_SECONDS)
                if SESSION_SNAPSHOT_DIRTY.get(client_id):
                    continue
                await _deliver_session_snapshot(client_id, force_refresh=True)
        finally:
            SESSION_SNAPSHOT_TASKS.pop(client_id, None)

    SESSION_SNAPSHOT_TASKS[client_id] = asyncio.create_task(_worker())


async def _broadcast_to_admins(client_id: str, payload: dict[str, Any]) -> None:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_admin_payload_local(client_id, local_payload)

    await emit_admin_event(client_id, payload, _local_delivery)


async def _notify_visitor(session_id: str, payload: dict[str, Any], *, client_id: str | None = None) -> int:
    async def _local_delivery(local_payload: dict[str, Any]) -> int:
        return await _deliver_visitor_payload_local(session_id, local_payload)

    return await emit_visitor_event(session_id, payload, _local_delivery, client_id=client_id)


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

    if VISITOR_CLIENTS.get(safe_session_id) == client_id:
        return

    session_meta = await get_session_meta(safe_session_id)
    remembered_client_id = sanitize_text(session_meta.get("client_id"), max_length=100) or ""
    if remembered_client_id == client_id:
        return

    raise HTTPException(status_code=404, detail="Session not found.")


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
async def global_exception_handler(_: Request, __: Exception):
    return JSONResponse(status_code=500, content={"detail": "Internal Server Error"})


@app.get("/")
async def root_status() -> dict[str, str]:
    return {
        "status": "ok",
        "service": SERVICE_NAME,
    }


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {
        "status": "ok",
        "startup_ready": "true" if STARTUP_READY.is_set() else "false",
        "startup_error": sanitize_text(STARTUP_ERROR, max_length=300) or "",
    }


@app.get("/generate-audio", dependencies=[Depends(rate_limit_request)])
async def generate_audio(text: str = Query(..., min_length=1, max_length=500), current_client: dict = Depends(get_current_client)) -> Response:
    speech_text = sanitize_text(text, max_length=500).strip()
    if not speech_text:
        raise HTTPException(status_code=400, detail="Text is required.")
    try:
        await _ensure_client_access(current_client)
        audio_bytes = await generate_tts_audio_bytes(current_client["client_id"], speech_text)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except AiUsageLimitReachedError as exc:
        raise HTTPException(status_code=402, detail=str(exc)) from exc
    except Exception:  # noqa: BLE001
        logger.exception("TTS audio generation failed.")
        raise HTTPException(status_code=503, detail="Audio generation is unavailable right now.") from None

    return Response(
        content=audio_bytes,
        media_type="audio/mpeg",
        headers={
            "Cache-Control": "no-store, max-age=0",
            "Content-Disposition": 'inline; filename="reply.mp3"',
        },
    )


@app.post("/api/auth/check-phone", dependencies=[Depends(rate_limit_request)])
async def check_phone(payload: CheckPhonePayload) -> dict[str, bool]:
    return await check_phone_exists(payload)


@app.post("/api/auth/check-account", dependencies=[Depends(rate_limit_request)])
async def check_account(payload: CheckAccountPayload) -> dict[str, Any]:
    return await check_account_exists(payload)


@app.get("/api/auth/google/start", dependencies=[Depends(rate_limit_request)])
async def google_auth_start(
    request: Request,
    mode: str = Query("login"),
    redirect_uri: str | None = Query(None),
) -> RedirectResponse:
    callback_uri = str(request.url_for("google_auth_callback"))
    authorization_url = build_google_authorization_url(
        callback_uri=callback_uri,
        frontend_redirect_uri=redirect_uri or "",
        mode=mode,
    )
    return RedirectResponse(url=authorization_url, status_code=302)


@app.get("/api/auth/google/callback", name="google_auth_callback")
async def google_auth_callback(
    request: Request,
    state: str = Query(...),
    code: str | None = Query(None),
    error: str | None = Query(None),
) -> RedirectResponse:
    state_payload = decode_google_oauth_state(state)
    frontend_redirect_uri = state_payload["frontend_redirect_uri"]

    if error:
        return RedirectResponse(
            url=_append_query_params(
                frontend_redirect_uri,
                auth_error=sanitize_text(error, max_length=120) or "google_sign_in_failed",
            ),
            status_code=302,
        )

    if not code:
        return RedirectResponse(
            url=_append_query_params(frontend_redirect_uri, auth_error="missing_google_code"),
            status_code=302,
        )

    try:
        callback_uri = str(request.url_for("google_auth_callback"))
        google_profile = await exchange_google_code(code=code, callback_uri=callback_uri)
        auth_result = await login_or_register_google_user(
            email=str(google_profile.get("email") or ""),
            name=google_profile.get("name"),
        )
        exchange_code = await create_google_auth_exchange(auth_result)
        return RedirectResponse(
            url=_append_query_params(
                frontend_redirect_uri,
                code=exchange_code,
                client_id=auth_result["client_id"],
            ),
            status_code=302,
        )
    except HTTPException as exc:
        detail = sanitize_text(exc.detail if isinstance(exc.detail, str) else "google_sign_in_failed", max_length=160)
        return RedirectResponse(
            url=_append_query_params(frontend_redirect_uri, auth_error=detail or "google_sign_in_failed"),
            status_code=302,
        )
    except Exception as exc:
        logger.exception("Google OAuth callback failed during database/auth processing: %s", exc)
        detail = sanitize_text(str(exc), max_length=160) or "google_sign_in_failed"
        return RedirectResponse(
            url=_append_query_params(frontend_redirect_uri, auth_error=detail),
            status_code=302,
        )


@app.post("/api/auth/refresh", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
async def refresh_auth_session(payload: RefreshTokenPayload) -> dict[str, str]:
    return await refresh_client_session(payload.refresh_token)


@app.post("/api/auth/logout", dependencies=[Depends(rate_limit_request)])
async def logout_auth_session(
    payload: LogoutPayload,
    request: Request,
) -> dict[str, bool]:
    authorization = request.headers.get("authorization") or ""
    access_token = authorization.removeprefix("Bearer ").strip() if authorization.startswith("Bearer ") else None
    revoked_client_id = await logout_client(access_token, payload.refresh_token)
    if revoked_client_id:
        current_client = await get_client_by_id(revoked_client_id)
        await _invalidate_client_read_caches(
            revoked_client_id,
            phone_number=current_client.get("phone_number") if current_client else None,
            include_widget=True,
        )
    return {"ok": True}


@app.get("/api/auth/google/exchange", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
async def google_auth_exchange(code: str = Query(...)) -> dict[str, str]:
    result = await consume_google_auth_exchange(code)
    client = await get_client_by_id(result["client_id"])
    if not client:
        raise HTTPException(status_code=404, detail="Client not found.")
    return {
        "access_token": result["access_token"],
        "refresh_token": result["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


@app.post("/api/auth/register", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
async def register(payload: RegisterPayload) -> dict[str, str]:
    return await register_client(payload)


@app.post("/api/auth/login", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
async def login(payload: LoginPayload) -> dict[str, str]:
    return await login_client(payload)


@app.post("/api/super-admin/login", response_model=SuperAdminTokenResponse, dependencies=[Depends(rate_limit_request)])
async def super_admin_login(payload: SuperAdminLoginPayload) -> dict[str, str]:
    return await login_super_admin(payload)


@app.get("/api/super-admin/me", dependencies=[Depends(rate_limit_request)])
async def super_admin_me(current_admin: dict = Depends(get_current_super_admin)) -> dict:
    return {
        "id": current_admin["id"],
        "email": sanitize_text(current_admin.get("email"), max_length=255),
        "name": sanitize_text(current_admin.get("name"), max_length=120),
    }


@app.get("/api/super-admin/clients", dependencies=[Depends(rate_limit_request)])
async def super_admin_clients(current_admin: dict = Depends(get_current_super_admin)) -> dict:
    _ = current_admin
    return {"items": await list_all_client_accounts()}


@app.get("/api/super-admin/pricing-catalog", dependencies=[Depends(rate_limit_request)])
async def super_admin_pricing_catalog(current_admin: dict = Depends(get_current_super_admin)) -> dict:
    _ = current_admin
    return {"item": await get_pricing_catalog()}


@app.post("/api/super-admin/clients/{client_id}/access", dependencies=[Depends(rate_limit_request)])
async def super_admin_manage_access(
    client_id: str,
    payload: SuperAdminAccessPayload,
    current_admin: dict = Depends(get_current_super_admin),
) -> dict:
    _ = current_admin
    client = await get_client_by_id(client_id)
    if not client:
        raise HTTPException(status_code=404, detail="Client not found.")
    action = (payload.action or "approve").strip().lower()
    if action == "block":
        billing = await block_client_access(client_id, payload.note)
    elif action == "unblock":
        billing = await unblock_client_access(client_id)
    else:
        safe_duration = min(max(payload.duration_months, 1), 12)
        billing = await activate_paid_plan(client_id, payload.plan_code, safe_duration)
    await _invalidate_client_read_caches(client_id, phone_number=client.get("phone_number"))
    return {"client_id": client_id, "billing": billing}


@app.put("/api/super-admin/account", dependencies=[Depends(rate_limit_request)])
async def super_admin_update_account(
    payload: SuperAdminCredentialPayload,
    current_admin: dict = Depends(get_current_super_admin),
) -> dict:
    updated = await update_super_admin_credentials(
        current_admin["id"],
        email=payload.email,
        name=payload.name,
        password=payload.password,
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Super admin account not found.")
    return {
        "id": updated["id"],
        "email": sanitize_text(updated.get("email"), max_length=255),
        "name": sanitize_text(updated.get("name"), max_length=120),
    }


@app.put("/api/super-admin/pricing-catalog", dependencies=[Depends(rate_limit_request)])
async def super_admin_update_pricing_catalog(
    payload: PricingCatalogPayload,
    current_admin: dict = Depends(get_current_super_admin),
) -> dict:
    updated = await update_pricing_catalog(
        {"plans": payload.plans, "feature_rows": payload.feature_rows},
        updated_by=sanitize_text(current_admin.get("email"), max_length=120) or sanitize_text(current_admin.get("id"), max_length=120),
    )
    return {"item": updated}


@app.get("/api/public/pricing-catalog", dependencies=[Depends(rate_limit_request)])
async def public_pricing_catalog() -> dict:
    return {"item": await get_pricing_catalog()}


@app.get("/api/v1/bseb/result", dependencies=[Depends(rate_limit_bseb_result_request)])
async def get_bseb_result_route(
    roll_code: str = Query(..., min_length=4, max_length=12),
    roll_no: str = Query(..., min_length=4, max_length=16),
) -> dict:
    safe_roll_code = re.sub(r"\D+", "", str(roll_code or "")).strip()
    safe_roll_no = re.sub(r"\D+", "", str(roll_no or "")).strip()
    if not safe_roll_code or not safe_roll_no:
        raise HTTPException(status_code=400, detail="Roll Code and Roll Number must be numeric.")

    cached_result = await get_bseb_result(safe_roll_code, safe_roll_no)
    if cached_result:
        return {
            "source": "cache",
            "item": _serialize_cached_bseb_result(cached_result),
        }

    try:
        normalized = await _fetch_bseb_result_from_board(safe_roll_code, safe_roll_no)
    except HTTPException as exc:
        if exc.status_code == 503 and isinstance(exc.detail, dict):
            return JSONResponse(content=exc.detail, status_code=503)
        raise
    return {
        "source": "board",
        "item": normalized,
    }


@app.get("/api/auth/me", dependencies=[Depends(rate_limit_request)])
async def get_me(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await _track_dashboard_security_event(current_client["client_id"], request=request, route_name="auth-me", threshold=40)
    return await _get_or_set_json_cache_distributed(
        _cache_key_client_me(current_client["client_id"]),
        AUTH_ME_CACHE_TTL_SECONDS,
        lambda: _serialize_client(current_client),
        lock_timeout_ms=DASHBOARD_CACHE_LOCK_TIMEOUT_MS,
    )


@app.post("/api/auth/complete-google-setup", response_model=TokenResponse, dependencies=[Depends(rate_limit_request)])
async def complete_google_setup(payload: GoogleSetupPayload, current_client: dict = Depends(get_current_client)) -> dict[str, str]:
    result = await complete_google_client_setup(current_client, payload)
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"), include_widget=True)
    return result


@app.get("/api/client/billing/status", dependencies=[Depends(rate_limit_request)])
async def get_billing_status(current_client: dict = Depends(get_current_client)) -> dict:
    billing = await sync_client_billing_state(current_client["client_id"])
    return {"item": billing}


@app.get("/api/client/settings/health", dependencies=[Depends(rate_limit_request)])
async def get_settings_health(current_client: dict = Depends(get_current_client)) -> dict:
    whatsapp_account = await get_whatsapp_account(current_client["client_id"])
    return {
        "item": {
            "startup_ready": STARTUP_READY.is_set(),
            "startup_error": sanitize_text(STARTUP_ERROR, max_length=300) or None,
            "redis_configured": chat_memory_redis is not None,
            "realtime_backend": get_realtime_mode(),
            "scheduler_running": SCHEDULER.running,
            "crm_delivery": get_crm_delivery_stats(),
            "knowledge_sync": get_knowledge_sync_stats(),
            "whatsapp_connected": bool(whatsapp_account and (sanitize_text(whatsapp_account.get("connection_status"), max_length=40) or "").lower() == "connected"),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
    }


@app.put("/api/client/settings", dependencies=[Depends(rate_limit_request)])
async def save_settings(payload: SettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
    _ensure_revision_match(payload.revision, _client_settings_revision(current_client), section_name="Profile settings")
    updated_client = await update_client_profile(
        client_id=current_client["client_id"],
        business_name=_validate_admin_text(payload.business_name, field_name="Business name", max_length=200) or current_client["business_name"],
        phone=_validate_admin_text(payload.phone, field_name="Phone", max_length=40),
        telegram_chat_id=_validate_admin_text(payload.telegram_chat_id, field_name="Telegram chat ID", max_length=100),
    )
    if not updated_client:
        raise HTTPException(status_code=404, detail="Client not found.")
    await _invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
    changed_fields = ["business_name"]
    if payload.phone is not None:
        changed_fields.append("phone")
    if payload.telegram_chat_id is not None:
        changed_fields.append("telegram_chat_id")
    await _create_settings_audit_entry(current_client, "settings.profile.updated", f"Updated fields: {', '.join(changed_fields)}")
    return await _serialize_client(updated_client)


@app.put("/api/client/settings/account", dependencies=[Depends(rate_limit_request)])
async def save_account_settings(payload: AccountSettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    updated_client, changed_fields = await _apply_client_account_settings(payload, current_client)
    reauth_required = False
    if changed_fields:
        revoked_client = await revoke_client_auth_access(updated_client["client_id"], revoke_reason="credentials_updated")
        if revoked_client:
            updated_client = revoked_client
        reauth_required = True
        await _invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
        await _create_settings_audit_entry(
            current_client,
            "settings.account.updated",
            f"Updated account access fields: {', '.join(changed_fields)}",
        )
    serialized_client = await _serialize_client(updated_client)
    serialized_client["reauth_required"] = reauth_required
    return serialized_client



@app.put("/api/client/persona", dependencies=[Depends(rate_limit_request)])
async def save_persona(payload: PersonaPayload, current_client: dict = Depends(get_current_client)) -> dict:
    updated_client = await update_persona_settings(
        client_id=current_client["client_id"],
        system_prompt=_validate_admin_text(payload.system_prompt, field_name="System prompt", max_length=4000) or "You are a helpful AI assistant.",
        tone=_validate_admin_text(payload.tone, field_name="Tone", max_length=50) or "professional",
        guardrails=_validate_admin_text(payload.guardrails, field_name="Guardrails", max_length=1000),
    )
    if not updated_client:
        raise HTTPException(status_code=404, detail="Client not found.")
    cache_key = f"system_prompt_{current_client['client_id']}"
    if updated_client.get("system_prompt"):
        await set_cache_value(cache_key, updated_client["system_prompt"], CACHE_TTL_SECONDS)
    else:
        await delete_cache_value(cache_key)
    await _invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"))
    return await _serialize_client(updated_client)


@app.post("/api/client/persona/generate", dependencies=[Depends(rate_limit_request)])
async def generate_persona(payload: PersonaGeneratePayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await rate_limit_persona_generation_request(request)
    blueprint = await generate_persona_blueprint_from_website(
        _validate_admin_text(payload.url, field_name="Website URL", max_length=1000) or ""
    )
    return blueprint


@app.post("/api/client/persona/preview", dependencies=[Depends(rate_limit_request)])
async def preview_persona(payload: PersonaPreviewPayload, current_client: dict = Depends(get_current_client)) -> dict:
    reply = await generate_persona_preview(
        current_client["client_id"],
        _validate_admin_text(payload.message, field_name="Preview message", max_length=1000) or "",
        system_prompt=_validate_admin_text(payload.system_prompt, field_name="System prompt", max_length=4000) or "You are a helpful AI assistant.",
        tone=_validate_admin_text(payload.tone, field_name="Tone", max_length=50) or "professional",
        guardrails=_validate_admin_text(payload.guardrails, field_name="Guardrails", max_length=1000),
    )
    return {"reply": reply}


@app.put("/api/client/integrations", dependencies=[Depends(rate_limit_request)])
async def save_integrations(payload: IntegrationPayload, current_client: dict = Depends(get_current_client)) -> dict:
    _ensure_revision_match(payload.revision, _client_settings_revision(current_client), section_name="Integration settings")
    updated_client = await update_integrations(
        current_client["client_id"],
        ensure_safe_outbound_webhook_url(payload.crm_webhook_url, field_name="CRM webhook URL"),
        ensure_safe_outbound_webhook_url(payload.google_sheets_webhook_url, field_name="Google Sheets webhook URL"),
    )
    if not updated_client:
        raise HTTPException(status_code=404, detail="Client not found.")
    await _invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"))
    domains: list[str] = []
    crm_domain = _normalize_domain(payload.crm_webhook_url or "")
    sheets_domain = _normalize_domain(payload.google_sheets_webhook_url or "")
    if crm_domain:
        domains.append(f"crm={crm_domain}")
    if sheets_domain:
        domains.append(f"sheets={sheets_domain}")
    note = "Updated integration destinations."
    if domains:
        note = f"Updated integration destinations: {', '.join(domains)}"
    await _create_settings_audit_entry(current_client, "settings.integrations.updated", note)
    return await _serialize_client(updated_client)


@app.put("/api/client/widget-settings", dependencies=[Depends(rate_limit_request)])
async def save_widget_config(payload: WidgetSettingsPayload, current_client: dict = Depends(get_current_client)) -> dict:
    widget_preferences = await get_widget_preferences(current_client["client_id"]) or {}
    _ensure_revision_match(payload.revision, _widget_settings_revision(widget_preferences, current_client), section_name="Widget settings")
    updated_client = await update_widget_settings(
        client_id=current_client["client_id"],
        widget_color=payload.widget_color,
        widget_welcome_msg=_validate_admin_text(payload.widget_welcome_msg, field_name="Widget welcome message", max_length=300),
        widget_teaser_mode=payload.widget_teaser_mode,
        widget_teaser_title=_validate_admin_text(payload.widget_teaser_title, field_name="Widget teaser title", max_length=120),
        widget_teaser_text=_validate_admin_text(payload.widget_teaser_text, field_name="Widget teaser text", max_length=240),
        widget_welcome_mode=payload.widget_welcome_mode,
    )
    if not updated_client:
        raise HTTPException(status_code=404, detail="Client not found.")
    await _invalidate_client_read_caches(updated_client["client_id"], phone_number=updated_client.get("phone_number"), include_widget=True)
    await _create_settings_audit_entry(
        current_client,
        "settings.widget.updated",
        "Updated widget fields: color, welcome_msg, teaser_mode, teaser_title, teaser_text, welcome_mode",
    )
    return await _serialize_client(updated_client)


async def _get_client_whatsapp_status_payload(current_client: dict, request: Request | None = None) -> dict:
    try:
        account = await get_whatsapp_account(current_client["client_id"])
        gateway_state: dict[str, Any] | None = await _call_whatsapp_gateway(
            "GET",
            "/api/whatsapp/status",
            params={"clientId": current_client["client_id"]},
            extra_headers=_build_gateway_forward_headers(request),
        )
        item = _serialize_whatsapp_account(account, gateway_state)
        item["gateway_reachable"] = True
        item["realtime"] = {
            "socket_url": _get_whatsapp_gateway_url(),
            "socket_token": _build_whatsapp_socket_token(current_client["client_id"]),
            "client_id": current_client["client_id"],
        }
        return {"item": item}
    except HTTPException as exc:
        if exc.status_code < 500:
            raise
        account_payload = _serialize_whatsapp_account(locals().get("account"))
        account_payload["gateway_reachable"] = False
        account_payload["last_error"] = sanitize_text(str(exc.detail), max_length=500) or account_payload.get("last_error")
        account_payload["realtime"] = {
            "socket_url": _get_whatsapp_gateway_url(),
            "socket_token": _build_whatsapp_socket_token(current_client["client_id"]),
            "client_id": current_client["client_id"],
        }
        return {"item": account_payload}
    except Exception as exc:
        account_payload = _serialize_whatsapp_account(locals().get("account"))
        account_payload["gateway_reachable"] = False
        account_payload["last_error"] = sanitize_text(str(exc), max_length=500) or account_payload.get("last_error")
        account_payload["realtime"] = {
            "socket_url": _get_whatsapp_gateway_url(),
            "socket_token": _build_whatsapp_socket_token(current_client["client_id"]),
            "client_id": current_client["client_id"],
        }
        return {"item": account_payload}


@app.get("/api/client/whatsapp/status", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("30/minute")
async def get_client_whatsapp_status(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    return await _get_client_whatsapp_status_payload(current_client, request)


@app.get("/api/backend/client/whatsapp/status", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("30/minute")
async def get_backend_client_whatsapp_status(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    return await _get_client_whatsapp_status_payload(current_client, request)


@app.post("/api/client/whatsapp/init", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("8/minute")
async def init_client_whatsapp(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    profile = await get_business_profile(current_client["client_id"]) or {}
    result = await _call_whatsapp_gateway(
        "POST",
        "/api/whatsapp/init",
        json_body={
            "clientId": current_client["client_id"],
            "ownNumber": sanitize_text(profile.get("whatsapp_number"), max_length=40) or sanitize_text(current_client.get("phone_number"), max_length=40),
        },
    )
    await upsert_whatsapp_account(current_client["client_id"], connection_status="initializing", qr_available=False)
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"item": result}


@app.delete("/api/client/whatsapp/session", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("8/minute")
async def disconnect_client_whatsapp_session(
    request: Request,
    current_client: dict = Depends(get_current_client),
) -> dict:
    result = await _call_whatsapp_gateway(
        "DELETE",
        "/api/whatsapp/session",
        json_body={"clientId": current_client["client_id"]},
        extra_headers=_build_gateway_forward_headers(request),
    )
    await upsert_whatsapp_account(
        current_client["client_id"],
        connection_status="disconnected",
        connected_phone=None,
        qr_available=False,
        last_error="WhatsApp disconnected by admin. Reconnect to generate a fresh QR.",
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"item": result}


@app.get("/api/client/whatsapp/qr", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("20/minute")
async def get_client_whatsapp_qr(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    account = await get_whatsapp_account(current_client["client_id"])
    try:
        gateway_state = await _call_whatsapp_gateway(
            "GET",
            "/api/whatsapp/qr",
            params={"clientId": current_client["client_id"]},
        )
    except HTTPException as exc:
        if exc.status_code >= 500:
            item = _serialize_whatsapp_account(account)
            item["gateway_reachable"] = False
            item["last_error"] = sanitize_text(str(exc.detail), max_length=300) or item.get("last_error")
            return {"item": item}
        raise
    item = _serialize_whatsapp_account(account, gateway_state)
    item["gateway_reachable"] = True
    return {"item": item}


@app.post("/api/client/whatsapp/lead-alert", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("15/minute")
async def send_client_whatsapp_lead_alert(
    request: Request,
    payload: WhatsAppLeadAlertPayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    safe_message = _validate_admin_text(payload.message, field_name="Lead alert message", max_length=2000)
    if not safe_message:
        raise HTTPException(status_code=400, detail="Lead alert message is required.")
    result = await _call_whatsapp_gateway(
        "POST",
        "/api/whatsapp/lead-alert",
        json_body={
            "clientId": current_client["client_id"],
            "message": safe_message,
            "phoneNumber": _validate_admin_text(payload.phone_number, field_name="Phone number", max_length=40),
        },
    )
    return {"item": result}


@app.get("/api/client/business-profile", dependencies=[Depends(rate_limit_request)])
async def read_business_profile(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=20, ge=1, le=100),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    owner_user_id = _business_profile_owner_user_id(current_client)
    profile = await get_business_profile(current_client["client_id"], owner_user_id)
    return {"item": await _build_business_profile_response(profile, current_client["client_id"], page=page, per_page=per_page, owner_user_id=owner_user_id)}


@app.get("/api/client/business-profile/assets", dependencies=[Depends(rate_limit_request)])
async def get_business_profile_assets(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=20, ge=1, le=100),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    owner_user_id = _business_profile_owner_user_id(current_client)
    safe_page = max(1, int(page or 1))
    safe_per_page = max(1, min(int(per_page or 20), 100))
    total = await count_business_profile_assets(current_client["client_id"], owner_user_id)
    items = await list_business_profile_assets(
        current_client["client_id"],
        owner_user_id,
        limit=safe_per_page,
        offset=(safe_page - 1) * safe_per_page,
    )
    return {
        "items": [_serialize_business_profile_asset(item) for item in items],
        "page": safe_page,
        "per_page": safe_per_page,
        "total": total,
        "total_pages": max(1, (total + safe_per_page - 1) // safe_per_page),
    }


@app.put("/api/client/business-profile", dependencies=[Depends(rate_limit_request)])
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
    qr_code_image: UploadFile | None = File(default=None),
    business_logo: UploadFile | None = File(default=None),
) -> dict:
    await _ensure_client_access(current_client)
    owner_user_id = _business_profile_owner_user_id(current_client)
    existing_profile = await get_business_profile(current_client["client_id"], owner_user_id) or {}
    qr_image_url = existing_profile.get("qr_image_url")
    logo_image_url = existing_profile.get("logo_image_url")
    updated_fields: list[str] = []
    image_upload_count = int(qr_code_image is not None) + int(business_logo is not None)

    if image_upload_count:
        await rate_limit_business_profile_image_upload(
            request,
            client_id=current_client["client_id"],
            owner_user_id=owner_user_id,
            count=image_upload_count,
        )

    if qr_code_image is not None:
        qr_image_url = await _upload_secure_image(qr_code_image, current_client["client_id"], "payment")
        updated_fields.append("qr_code_image")
    if business_logo is not None:
        logo_image_url = await _upload_secure_image(business_logo, current_client["client_id"], "branding")
        updated_fields.append("business_logo")

    sanitized_admin_name = _sanitize_business_profile_text(admin_name, field_name="Admin name", max_length=120)
    sanitized_whatsapp_number = _sanitize_business_profile_text(whatsapp_number, field_name="WhatsApp number", max_length=40)
    sanitized_office_address = _sanitize_business_profile_text(office_address, field_name="Office address", max_length=500)
    sanitized_support_email = _sanitize_business_profile_text(support_email, field_name="Support email", max_length=255)
    sanitized_bank_account_number = _sanitize_business_profile_text(bank_account_number, field_name="Bank account number", max_length=80)
    sanitized_ifsc_code = _sanitize_business_profile_text(ifsc_code, field_name="IFSC code", max_length=30)
    sanitized_bank_name = _sanitize_business_profile_text(bank_name, field_name="Bank name", max_length=120)
    sanitized_upi_id = _sanitize_business_profile_text(upi_id, field_name="UPI ID", max_length=120)

    for field_name, value in (
        ("admin_name", sanitized_admin_name),
        ("whatsapp_number", sanitized_whatsapp_number),
        ("office_address", sanitized_office_address),
        ("support_email", sanitized_support_email),
        ("bank_account_number", sanitized_bank_account_number),
        ("ifsc_code", sanitized_ifsc_code),
        ("bank_name", sanitized_bank_name),
        ("upi_id", sanitized_upi_id),
    ):
        if value is not None:
            updated_fields.append(field_name)

    if existing_profile:
        await create_business_profile_history(
            current_client["client_id"],
            owner_user_id,
            existing_profile,
            changed_by_user_id=owner_user_id,
            change_reason="profile_update",
        )

    profile = await upsert_business_profile(
        current_client["client_id"],
        owner_user_id,
        admin_name=sanitized_admin_name,
        whatsapp_number=sanitized_whatsapp_number,
        office_address=sanitized_office_address,
        support_email=sanitized_support_email,
        bank_account_number=sanitized_bank_account_number,
        ifsc_code=sanitized_ifsc_code,
        bank_name=sanitized_bank_name,
        upi_id=sanitized_upi_id,
        qr_image_url=qr_image_url,
        logo_image_url=logo_image_url,
    )
    if not profile:
        raise HTTPException(status_code=500, detail="Unable to save business profile.")

    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    queued = await _trigger_business_profile_refresh(current_client, reason="profile_update")
    await _create_settings_audit_entry(
        current_client,
        "settings.business_profile.updated",
        f"Updated business profile fields: {', '.join(dict.fromkeys(updated_fields)) or 'no fields'}",
    )
    return {
        "item": await _build_business_profile_response(profile, current_client["client_id"], owner_user_id=owner_user_id),
        "status": "queued" if queued else "processing",
        "synced_chunks": 0,
        "warning": "Business profile AI sync queued in the background.",
    }


@app.post("/api/client/business-profile/assets", dependencies=[Depends(rate_limit_request)])
async def upload_business_profile_asset(
    request: Request,
    current_client: dict = Depends(get_current_client),
    file: UploadFile = File(...),
    description: str | None = Form(default=None),
) -> dict:
    await _ensure_client_access(current_client)
    owner_user_id = _business_profile_owner_user_id(current_client)
    await _enforce_business_profile_asset_quota(current_client["client_id"], owner_user_id)
    safe_description = _sanitize_business_profile_text(description, field_name="Reference description", max_length=2000)
    if (file.content_type or "").lower().strip() in ALLOWED_IMAGE_MIME_TYPES:
        await rate_limit_business_profile_image_upload(
            request,
            client_id=current_client["client_id"],
            owner_user_id=owner_user_id,
            count=1,
        )
    asset_url, content_type, safe_filename, file_bytes = await _upload_business_profile_asset(
        file,
        current_client["client_id"],
    )
    extracted_text = ""
    asset_type = "image" if content_type in ALLOWED_IMAGE_MIME_TYPES else "pdf"
    if content_type == "application/pdf":
        try:
            extracted_payload = extract_knowledge_file(file_bytes, safe_filename, content_type)
            extracted_text = sanitize_text(extracted_payload.get("text"), max_length=120000) or ""
        except ValueError:
            extracted_text = ""

    created_asset = await create_business_profile_asset(
        current_client["client_id"],
        owner_user_id,
        asset_url=asset_url,
        asset_type=asset_type,
        content_type=content_type,
        original_name=safe_filename,
        description=safe_description,
        extracted_text=extracted_text,
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    queued = await _trigger_business_profile_refresh(current_client, reason="asset_upload")
    await _create_settings_audit_entry(
        current_client,
        "settings.business_profile.asset_uploaded",
        f"Uploaded business profile asset: {safe_filename}",
    )
    return {
        "asset": _serialize_business_profile_asset(created_asset or {}),
        "media_assets": [_serialize_business_profile_asset(item) for item in await list_business_profile_assets(current_client["client_id"], owner_user_id, limit=20)],
        "status": "queued" if queued else "processing",
        "synced_chunks": 0,
        "warning": "Reference file queued for AI sync in the background.",
    }


@app.delete("/api/client/business-profile/assets/{asset_id}", dependencies=[Depends(rate_limit_request)])
async def remove_business_profile_asset(asset_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    owner_user_id = _business_profile_owner_user_id(current_client)
    existing_asset = await get_business_profile_asset(current_client["client_id"], owner_user_id, asset_id)
    if existing_asset is None:
        raise HTTPException(status_code=404, detail="Reference file not found.")
    deleted_from_cloudinary = await _delete_cloudinary_asset(
        str(existing_asset.get("asset_url") or ""),
        content_type=str(existing_asset.get("content_type") or ""),
    )
    if not deleted_from_cloudinary:
        raise HTTPException(status_code=502, detail="Remote asset cleanup failed.")
    deleted_asset = await delete_business_profile_asset(current_client["client_id"], owner_user_id, asset_id)
    if deleted_asset is None:
        raise HTTPException(status_code=500, detail="Reference file was cleaned remotely but could not be removed from the database.")
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    queued = await _trigger_business_profile_refresh(current_client, reason="asset_delete")
    await _create_settings_audit_entry(
        current_client,
        "settings.business_profile.asset_deleted",
        f"Deleted business profile asset: {sanitize_text(deleted_asset.get('original_name'), max_length=255) or asset_id}",
    )
    return {
        "status": "deleted",
        "asset_id": asset_id,
        "media_assets": [_serialize_business_profile_asset(item) for item in await list_business_profile_assets(current_client["client_id"], owner_user_id, limit=20)],
        "sync_status": "queued" if queued else "processing",
        "synced_chunks": 0,
        "warning": "AI sync queued in the background after delete.",
    }


@app.get("/api/client/leads", dependencies=[Depends(rate_limit_request)])
async def get_leads(current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    return await _get_or_set_json_cache(
        _cache_key_client_leads(current_client["client_id"]),
        READ_CACHE_MEDIUM_TTL_SECONDS,
        lambda: _load_client_leads(current_client["client_id"]),
    )


@app.get("/api/client/leads/export", dependencies=[Depends(rate_limit_request)])
async def export_leads_csv(current_client: dict = Depends(get_current_client)) -> Response:
    await _ensure_client_access(current_client)
    leads = await list_client_leads(current_client["client_id"])
    csv_content = _build_leads_csv(leads)
    business_slug = (sanitize_text(current_client.get("business_name"), max_length=80) or "resultfast").lower().replace(" ", "-")
    filename = f"{business_slug}-leads.csv"
    return Response(
        content=csv_content,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.post("/api/client/leads/test-webhook", dependencies=[Depends(rate_limit_request)])
async def test_leads_webhook(current_client: dict = Depends(get_current_client)) -> dict:
    webhook_url = _validate_admin_text(current_client.get("crm_webhook_url"), field_name="CRM webhook URL", max_length=1000)
    if not webhook_url:
        raise HTTPException(status_code=400, detail="Please save a webhook URL first.")

    leads = await list_client_leads(current_client["client_id"])
    latest_lead = leads[0] if leads else None
    now_iso = datetime.now(timezone.utc).isoformat()
    sample_lead = {
        "id": sanitize_text(latest_lead.get("id"), max_length=120) if latest_lead else "sample-lead",
        "client_id": current_client["client_id"],
        "session_id": sanitize_text(latest_lead.get("session_id"), max_length=120) if latest_lead else "sample-session",
        "user_name": sanitize_text(latest_lead.get("user_name"), max_length=120) if latest_lead else "Demo Visitor",
        "user_phone": sanitize_text(latest_lead.get("user_phone"), max_length=40) if latest_lead else "+91 98765 43210",
        "intent_summary": sanitize_text(latest_lead.get("intent_summary"), max_length=500) if latest_lead else "Test webhook lead from ResultFast dashboard",
        "created_at": sanitize_text(latest_lead.get("created_at"), max_length=80) if latest_lead else now_iso,
        "updated_at": sanitize_text(latest_lead.get("updated_at"), max_length=80) if latest_lead else now_iso,
        "source": "manual-test",
    }
    await send_crm_lead(current_client, sample_lead, event_type="lead.test", is_test=True)
    return {"ok": True, "message": "Webhook test sent successfully."}


@app.post("/api/client/leads/test-google-sheets", dependencies=[Depends(rate_limit_request)])
async def test_google_sheets_sync(current_client: dict = Depends(get_current_client)) -> dict:
    sheets_url = _validate_admin_text(current_client.get("google_sheets_webhook_url"), field_name="Google Sheets webhook URL", max_length=1000)
    if not sheets_url:
        raise HTTPException(status_code=400, detail="Please save a Google Sheets Apps Script URL first.")

    leads = await list_client_leads(current_client["client_id"])
    latest_lead = leads[0] if leads else None
    now_iso = datetime.now(timezone.utc).isoformat()
    sample_lead = {
        "id": sanitize_text(latest_lead.get("id"), max_length=120) if latest_lead else "sample-lead",
        "client_id": current_client["client_id"],
        "session_id": sanitize_text(latest_lead.get("session_id"), max_length=120) if latest_lead else "sample-session",
        "user_name": sanitize_text(latest_lead.get("user_name"), max_length=120) if latest_lead else "Demo Visitor",
        "user_phone": sanitize_text(latest_lead.get("user_phone"), max_length=40) if latest_lead else "+91 98765 43210",
        "intent_summary": sanitize_text(latest_lead.get("intent_summary"), max_length=500) if latest_lead else "Test Google Sheets sync from ResultFast dashboard",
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


@app.get("/api/client/leads/{lead_id}/activity", dependencies=[Depends(rate_limit_request)])
async def get_lead_activity(lead_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    leads = await list_client_leads(current_client["client_id"])
    lead = _find_lead(leads, lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found.")
    return {"items": await list_activity_logs(current_client["client_id"], lead_id)}


@app.put("/api/client/leads/{lead_id}", dependencies=[Depends(rate_limit_request)])
async def update_lead_crm(lead_id: str, payload: LeadCrmUpdatePayload, current_client: dict = Depends(get_current_client)) -> dict:
    leads = await list_client_leads(current_client["client_id"])
    lead = _find_lead(leads, lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found.")
    item = await update_lead_crm_fields(
        current_client["client_id"],
        lead_id,
        lead_status=_validate_admin_text(payload.lead_status, field_name="Lead status", max_length=40),
        admin_notes=_validate_admin_text(payload.admin_notes, field_name="Lead notes", max_length=4000),
    )
    await _invalidate_client_read_caches(current_client["client_id"])
    return {
        "item": {
            **dict(item or {}),
            "visitor_journey": _deserialize_visitor_journey((item or {}).get("visitor_journey")),
        }
    }


@app.post("/api/client/leads/activity", dependencies=[Depends(rate_limit_request)])
async def add_lead_activity(payload: ActivityLogPayload, current_client: dict = Depends(get_current_client)) -> dict:
    leads = await list_client_leads(current_client["client_id"])
    lead = _find_lead(leads, payload.lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found.")
    item = await create_activity_log(
        current_client["client_id"],
        payload.lead_id,
        _validate_admin_text(payload.action_type, field_name="Action type", max_length=50) or "Chat",
        _validate_admin_text(payload.note, field_name="Activity note", max_length=2000),
    )
    return {"item": item}


@app.get("/api/client/scheduled-tasks", dependencies=[Depends(rate_limit_request)])
async def get_scheduled_tasks(lead_id: str | None = Query(default=None), current_client: dict = Depends(get_current_client)) -> dict:
    safe_lead_id = _validate_admin_text(lead_id, field_name="Lead ID", max_length=100)
    return {"items": await list_scheduled_tasks(current_client["client_id"], safe_lead_id)}


@app.post("/api/client/scheduled-tasks", dependencies=[Depends(rate_limit_request)])
async def add_scheduled_task(payload: ScheduledTaskPayload, current_client: dict = Depends(get_current_client)) -> dict:
    leads = await list_client_leads(current_client["client_id"])
    lead = _find_lead(leads, payload.lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found.")
    item = await create_scheduled_task(
        current_client["client_id"],
        payload.lead_id,
        _validate_admin_text(payload.task_type, field_name="Task type", max_length=50) or "Follow_up_Call",
        _validate_admin_text(payload.scheduled_time, field_name="Scheduled time", max_length=100) or "",
    )
    await _broadcast_to_admins(
        current_client["client_id"],
        {
            "type": "task_created",
            "leadId": payload.lead_id,
            "task": item,
        },
    )
    return {"item": item}


@app.post("/api/client/scheduled-tasks/{task_id}/complete", dependencies=[Depends(rate_limit_request)])
async def mark_task_complete(task_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    task = await complete_scheduled_task(task_id)
    if not task or task.get("client_id") != current_client["client_id"]:
        raise HTTPException(status_code=404, detail="Task not found.")
    return {"item": task}


@app.get("/api/client/leads/{lead_id}/quotation", dependencies=[Depends(rate_limit_request)])
async def generate_quote_pdf(lead_id: str, current_client: dict = Depends(get_current_client)) -> Response:
    leads = await list_client_leads(current_client["client_id"])
    lead = _find_lead(leads, lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found.")
    profile = await get_business_profile(current_client["client_id"])
    if not profile:
        raise HTTPException(status_code=400, detail="Business profile is not configured.")
    pdf_bytes = _build_quote_pdf(profile, lead)
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f"inline; filename=quotation-{lead_id}.pdf"},
    )


@app.get("/api/client/orders/{order_id}/invoice/public")
async def generate_order_invoice_public(order_id: str, client_id: str = Query(...)) -> Response:
    client = await get_client_by_id(client_id)
    if not client:
        raise HTTPException(status_code=404, detail="Client not found.")
    order = await get_order_by_id(client_id, order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found.")
    profile = await get_business_profile(client_id)
    if not profile:
        raise HTTPException(status_code=400, detail="Business profile is not configured.")
    pdf_bytes = _build_order_pdf(profile, order)
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f"inline; filename=order-{order_id}.pdf"},
    )


@app.post("/api/analytics/ping", dependencies=[Depends(rate_limit_request)])
async def deepsight_analytics_ping(request: Request) -> dict[str, bool]:
    payload = await _parse_analytics_ping_payload(request)
    client_id = sanitize_text(payload.get("client_id"), max_length=100) or ""
    if not client_id:
        raise HTTPException(status_code=400, detail="Client ID is required.")
    session_id = sanitize_text(payload.get("session_id"), max_length=120) or str(uuid.uuid4())
    page_url = _sanitize_page_url(payload.get("url"))
    if not page_url or page_url == "whatsapp":
        raise HTTPException(status_code=400, detail="Valid URL is required.")
    referrer = _sanitize_page_url(payload.get("referrer"))
    user_agent = sanitize_text(payload.get("user_agent") or request.headers.get("user-agent"), max_length=1000) or ""
    page_title = sanitize_text(payload.get("page_title"), max_length=255) or ""
    ip_address = _extract_request_ip(request)
    created_at = datetime.now(timezone.utc).isoformat()
    await enqueue_analytics_ping(
        {
            "client_id": client_id,
            "session_id": session_id,
            "ip_address": ip_address,
            "url": page_url,
            "referrer": referrer,
            "user_agent": user_agent,
            "page_title": page_title,
            "created_at": created_at,
        }
    )
    await register_active_visitor(
        client_id=client_id,
        session_id=session_id,
        ip_address=ip_address,
        url=page_url,
        referrer=referrer,
        user_agent=user_agent,
        page_title=page_title,
    )
    return {"ok": True}


@app.get("/api/client/analytics", dependencies=[Depends(rate_limit_request)])
async def get_analytics(current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    return await _get_or_set_json_cache(
        _cache_key_client_analytics(current_client["client_id"]),
        READ_CACHE_MEDIUM_TTL_SECONDS,
        lambda: _load_client_analytics(current_client["client_id"]),
    )


@app.get("/api/client/deepsight/overview", dependencies=[Depends(rate_limit_request)])
async def get_deepsight_overview(current_client: dict = Depends(get_current_client)) -> dict:
    billing = await _ensure_client_access(current_client)
    _ensure_deepsight_live_access(billing)
    return await _load_deepsight_overview(current_client["client_id"], plan_code=billing.get("plan_code"))


@app.post("/api/client/deepsight/audit", dependencies=[Depends(rate_limit_request)])
async def run_deepsight_audit(payload: DeepSightSeoAuditPayload, current_client: dict = Depends(get_current_client)) -> dict:
    billing = await _ensure_client_access(current_client)
    _ensure_deepsight_seo_access(billing)
    target_url = _validate_admin_text(payload.url, field_name="Audit URL", max_length=2000) or ""
    if not target_url:
        raise HTTPException(status_code=400, detail="Audit URL is required.")
    try:
        report = await audit_seo_url(target_url)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Unable to fetch the audit target: {exc}") from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"item": report}


@app.get("/api/client/dashboard-overview", dependencies=[Depends(rate_limit_request)])
@slowapi_limiter.limit("20/minute")
async def get_dashboard_overview(request: Request, current_client: dict = Depends(get_current_client)) -> DashboardOverviewPayload:
    await _ensure_client_access(current_client)
    await _track_dashboard_security_event(current_client["client_id"], request=request, route_name="dashboard-overview")
    payload = await _get_or_set_json_cache_distributed(
        _cache_key_client_dashboard(current_client["client_id"]),
        DASHBOARD_CACHE_TTL_SECONDS,
        lambda: _load_dashboard_overview(current_client["client_id"]),
        lock_timeout_ms=DASHBOARD_CACHE_LOCK_TIMEOUT_MS,
    )
    return DashboardOverviewPayload(**payload)


@app.post("/api/client/live-chat/ws-ticket", dependencies=[Depends(rate_limit_request)])
async def create_live_chat_websocket_ticket(request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    actor_id, actor_label = _extract_live_actor_from_request(request)
    if not actor_id:
        raise HTTPException(status_code=400, detail="Live actor identity is required.")
    return {"ticket": create_live_chat_ws_ticket(current_client["client_id"], actor_id, actor_label)}


@app.get("/healthz")
async def healthz() -> dict[str, Any]:
    redis_connected = chat_memory_redis is not None
    startup_ready = STARTUP_READY.is_set()
    return {
        "status": "ok" if startup_ready else "warming",
        "startup_ready": startup_ready,
        "startup_error": STARTUP_ERROR,
        "redis_configured": redis_connected,
        "realtime_backend": get_realtime_mode(),
        "scheduler_running": SCHEDULER.running,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/client/live-chat/sessions", dependencies=[Depends(rate_limit_request)])
async def get_live_chat_sessions(current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    return {"items": await _load_live_chat_sessions_snapshot(current_client["client_id"], force_refresh=False)}


@app.get("/api/client/live-chat/history", dependencies=[Depends(rate_limit_request)])
async def get_live_chat_history(session_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    await _ensure_live_chat_session_access(current_client["client_id"], session_id)
    return {"items": await get_recent_messages(session_id)}


@app.post("/api/client/live-chat/send", dependencies=[Depends(rate_limit_request)])
async def send_live_chat_message(payload: LiveChatAdminMessagePayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    await _ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
    actor_id, actor_label = _extract_live_actor_from_request(request)
    item = await _send_live_chat_admin_message(
        current_client["client_id"],
        payload.session_id,
        payload.message,
        client_message_id=payload.client_message_id,
        actor_id=actor_id,
        actor_label=actor_label,
    )
    return {"item": item}


@app.post("/api/client/live-chat/takeover", dependencies=[Depends(rate_limit_request)])
async def takeover_session(payload: SessionPayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    await _ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
    actor_id, actor_label = _extract_live_actor_from_request(request)
    if not actor_id:
        raise HTTPException(status_code=400, detail="Live actor identity is required.")
    await _ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=True)
    pause_until = (datetime.now(timezone.utc) + timedelta(seconds=LIVE_CHAT_ADMIN_PAUSE_SECONDS)).isoformat()
    await set_human_mode(payload.session_id, True)
    await set_handover_request(payload.session_id, False)
    await mark_human_activity(payload.session_id)
    await claim_human_owner(payload.session_id, actor_id, actor_label)
    await set_ai_pause(payload.session_id, pause_until, actor_label=actor_label)
    system_message = "An agent has joined the chat."
    await append_message(payload.session_id, "system", system_message, {"channel": "system"})
    
    # Send as 'assistant' to the visitor so they actually see the message
    await _notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_client["client_id"])
    await _broadcast_to_admins(current_client["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
    await _broadcast_session_delta(current_client["client_id"], payload.session_id)
    return {"status": "ok"}


@app.post("/api/client/live-chat/release", dependencies=[Depends(rate_limit_request)])
async def release_session(payload: SessionPayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    await _ensure_live_chat_session_access(current_client["client_id"], payload.session_id)
    actor_id, actor_label = _extract_live_actor_from_request(request)
    await _ensure_human_owner_access(payload.session_id, actor_id, actor_label, allow_claim=False)
    await set_human_mode(payload.session_id, False)
    await set_handover_request(payload.session_id, False)
    await release_human_owner(payload.session_id)
    await set_ai_pause(payload.session_id, None, actor_label=actor_label)
    system_message = "The AI assistant has resumed the chat."
    await append_message(payload.session_id, "system", system_message, {"channel": "system"})
    
    # Send as 'assistant' to the visitor so they actually see the message
    await _notify_visitor(payload.session_id, {"type": "assistant", "content": system_message}, client_id=current_client["client_id"])
    await _broadcast_to_admins(current_client["client_id"], {"type": "system", "sessionId": payload.session_id, "content": system_message})
    await _broadcast_session_delta(current_client["client_id"], payload.session_id)
    return {"status": "ok"}
@app.get("/api/public/widget/{client_id}", dependencies=[Depends(rate_limit_request)])
async def get_widget_config(
    request: Request,
    client_id: str,
    session_id: str = Query(default=""),
    session_token: str = Query(default=""),
) -> dict:
    async def load_widget_config() -> dict:
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        widget_preferences = await get_widget_preferences(client_id) or {}
        safe_business_name = sanitize_text(client["business_name"], max_length=200) or "Business"
        return {
            "primary_color": _safe_widget_color(client.get("widget_color")),
            "widget_color": _safe_widget_color(client.get("widget_color")),
            "widget_welcome_msg": sanitize_text(client.get("widget_welcome_msg"), max_length=300) or f"Hi, welcome to {safe_business_name}. How can I help you today?",
            "business_name": safe_business_name,
            "widget_teaser_mode": sanitize_text(widget_preferences.get("teaser_mode"), max_length=20) or "auto",
            "widget_teaser_title": sanitize_text(widget_preferences.get("teaser_title"), max_length=120) or None,
            "widget_teaser_text": sanitize_text(widget_preferences.get("teaser_text"), max_length=240) or None,
            "widget_welcome_mode": sanitize_text(widget_preferences.get("welcome_mode"), max_length=20) or "smart",
        }

    payload = await _get_or_set_json_cache(
        _cache_key_widget_config(client_id),
        READ_CACHE_LONG_TTL_SECONDS,
        load_widget_config,
    )
    resolved_session_id, resolved_session_token = _resolve_widget_session(
        client_id,
        session_id,
        _extract_widget_session_token(request, session_token),
    )
    if resolved_session_id:
        await rate_limit_session(resolved_session_id, "widget-config")
    return {
        **payload,
        "session_id": resolved_session_id,
        "session_token": resolved_session_token,
    }


@app.get("/api/public/widget/{client_id}/history", dependencies=[Depends(rate_limit_request)])
async def get_widget_history(request: Request, client_id: str, session_id: str = Query(default=""), session_token: str = Query(default="")) -> dict:
    safe_session_id = _require_widget_session(client_id, session_id, _extract_widget_session_token(request, session_token))
    await rate_limit_session(safe_session_id, "widget-history")
    client = await get_client_by_id(client_id)
    if not client:
        raise HTTPException(status_code=404, detail="Client not found.")
    history = await get_recent_messages(safe_session_id)
    return {"items": history[-24:]}


@app.post("/api/public/widget/{client_id}/upload", dependencies=[Depends(rate_limit_request)])
async def upload_widget_asset(
    request: Request,
    client_id: str,
    file: UploadFile = File(...),
    session_id: str = Form(default=""),
    session_token: str = Form(default=""),
) -> dict:
    client = await get_client_by_id(client_id)
    if not client:
        raise HTTPException(status_code=404, detail="Client not found.")
    content_length = request.headers.get("content-length")
    if content_length and content_length.isdigit() and int(content_length) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=400, detail="File size must be 5MB or smaller.")
    safe_session_id = _require_widget_session(client_id, session_id, _extract_widget_session_token(request, session_token))
    await rate_limit_session(safe_session_id, "widget-upload")
    safe_filename = ensure_safe_filename(file.filename, field_name="Upload filename", allowed_extensions=_widget_allowed_suffixes())
    asset_url, asset_type = await _upload_secure_widget_asset(file, client_id)
    if safe_session_id:
        await create_widget_upload(
            client_id=client_id,
            session_id=safe_session_id,
            asset_url=asset_url,
            asset_type=asset_type,
            original_name=safe_filename,
        )
        await append_message(
            safe_session_id,
            "system",
            f"Visitor uploaded a file: {safe_filename}",
            {"asset_url": asset_url, "asset_type": asset_type, "channel": "upload"},
        )
    return {
        "url": asset_url,
        "content_type": asset_type,
        "filename": safe_filename,
    }

@app.post("/api/client/knowledge", dependencies=[Depends(rate_limit_request)])
async def upload_knowledge(
    request: Request,
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    _ensure_request_size_within_limit(request, max_bytes=MAX_KNOWLEDGE_REQUEST_BYTES)
    uploaded_file: UploadFile | None = None
    raw_text: str | None = None
    raw_source_url: str | None = None
    content_type = (request.headers.get("content-type") or "").strip().lower()
    content_length_header = (request.headers.get("content-length") or "").strip()
    body_size_untrusted = not content_length_header.isdigit()

    if content_type.startswith("application/json"):
        raw_body = await request.body()
        if body_size_untrusted:
            _ensure_request_size_within_limit(request, max_bytes=MAX_KNOWLEDGE_REQUEST_BYTES, raw_body=raw_body)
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
            _ensure_request_size_within_limit(request, max_bytes=MAX_KNOWLEDGE_REQUEST_BYTES, raw_body=raw_body)
        try:
            form = await request.form()
        except Exception:
            form = None
        if form is not None:
            uploaded_file = _coerce_uploaded_file(form.get("file"))
            form_text = form.get("text")
            form_source_url = form.get("source_url")
            raw_text = form_text if isinstance(form_text, str) else None
            raw_source_url = form_source_url if isinstance(form_source_url, str) else None
    else:
        raw_body = await request.body()
        _ensure_request_size_within_limit(request, max_bytes=MAX_KNOWLEDGE_REQUEST_BYTES, raw_body=raw_body)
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
                uploaded_file = _coerce_uploaded_file(form.get("file"))
                form_text = form.get("text")
                form_source_url = form.get("source_url")
                raw_text = form_text if isinstance(form_text, str) else None
                raw_source_url = form_source_url if isinstance(form_source_url, str) else None

    asset_url = _validate_admin_text(raw_source_url, field_name="Source URL", max_length=1000) or ""
    extracted_text = (_sanitize_manual_knowledge_text(raw_text, field_name="Knowledge text", max_length=20000) if raw_text is not None else "")
    source_type = "manual"
    source_label = asset_url or "manual-entry"
    uploaded_filename: str | None = None
    upload_warnings: list[str] = []
    quota_snapshot = await get_client_pdf_quota_snapshot(current_client["client_id"])
    updated_quota_snapshot = quota_snapshot
    charged_text_pages = 0
    charged_ocr_pages = 0
    quota_usage = {
        "text_processed": 0,
        "ocr_processed": 0,
        "text_skipped": 0,
        "ocr_skipped": 0,
        "total_pages": 0,
        "processed_pages": 0,
    }

    if not (raw_text or "").strip() and uploaded_file is None:
        logger.warning(
            "Knowledge upload rejected as incomplete. content_type=%s client_id=%s has_text=%s has_source_url=%s",
            content_type or "missing",
            current_client["client_id"],
            bool((raw_text or "").strip()),
            bool(asset_url),
        )
        raise HTTPException(status_code=400, detail="Incomplete Knowledge Data")

    if uploaded_file is not None:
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
        extracted_warning = sanitize_text(extracted_file.get("warning"), max_length=240)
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
        extracted_text = (
            f"{extracted_file['source_label']}\n\n"
            f"{extracted_file['text']}\n\n"
            f"{extracted_text}"
        ).strip()

    extracted_text, was_truncated = _truncate_knowledge_text_to_chunk_budget(
        extracted_text,
        max_chunks=MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD,
    )
    if was_truncated:
        upload_warnings.append(
            f"Large knowledge input trimmed to the first {MAX_KNOWLEDGE_CHUNKS_PER_UPLOAD} chunks for faster AI sync."
        )

    if not extracted_text and asset_url:
        extracted_text = f"Knowledge reference from {asset_url}"
    if not extracted_text:
        raise HTTPException(status_code=400, detail="Knowledge payload empty. Provide text, a source URL, or a file.")
    try:
        await _enforce_knowledge_quota(current_client["client_id"], extracted_text)
        logger.debug(
            "Knowledge upload accepted content_type=%s client_id=%s source_type=%s",
            content_type or "missing",
            current_client["client_id"],
            source_type,
        )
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
            "quota": _build_pdf_quota_payload(updated_quota_snapshot),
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
    except Exception as exc:  # noqa: BLE001
        if charged_text_pages or charged_ocr_pages:
            await refund_client_pdf_quota(
                current_client["client_id"],
                text_pages=charged_text_pages,
                ocr_pages=charged_ocr_pages,
            )
        logger.exception("Knowledge queue enqueue failed for client %s.", current_client["client_id"])
        raise HTTPException(status_code=500, detail="Knowledge save failed before background sync could start.") from exc


@app.post("/api/client/scrape", dependencies=[Depends(rate_limit_request)])
async def scrape_knowledge(payload: ScrapePayload, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    if not KNOWLEDGE_CRAWLER_ENABLED:
        raise HTTPException(status_code=410, detail="Knowledge crawler has been disabled. Use file upload or manual knowledge instead.")
    safe_url = _validate_admin_text(payload.url, field_name="Target website URL", max_length=1000)
    if not knowledge_crawl_queue_available():
        raise HTTPException(status_code=503, detail="Knowledge crawl queue is not configured.")
    try:
        job = await create_knowledge_crawl_job(current_client["client_id"], safe_url or "")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    queued = await enqueue_knowledge_crawl_job(
        {
            "job_id": job["id"],
            "client_id": current_client["client_id"],
            "source_url": safe_url or "",
            "phone_number": current_client.get("phone_number"),
        }
    )
    if not queued:
        await update_knowledge_crawl_job(job["id"], status="failed", summary="Unable to enqueue crawl job.")
        raise HTTPException(status_code=503, detail="Website scan queue is not available right now.")
    return {
        "job_id": job["id"],
        "status": "pending",
        "source": safe_url or "",
        "detected_category": "queued",
        "indexed_chunks": 0,
        "warning": "Added to queue.",
    }


@app.get("/api/client/knowledge/jobs", dependencies=[Depends(rate_limit_request)])
async def get_knowledge_jobs(current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    if not KNOWLEDGE_CRAWLER_ENABLED:
        return {"items": [], "disabled": True, "message": "Knowledge crawler has been disabled."}
    return await _load_knowledge_jobs(current_client["client_id"])


@app.get("/api/client/scrape/status/{job_id}", dependencies=[Depends(rate_limit_request)])
@app.get("/api/scan/status/{job_id}", dependencies=[Depends(rate_limit_request)])
async def get_scrape_status(job_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    item = await get_knowledge_crawl_job(current_client["client_id"], job_id)
    if not item:
        raise HTTPException(status_code=404, detail="Scan job not found.")
    return {"item": item}


@app.get("/api/client/knowledge/overview", dependencies=[Depends(rate_limit_request)])
async def get_knowledge_overview(current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    return await _get_or_set_json_cache(
        _cache_key_knowledge_overview(current_client["client_id"]),
        READ_CACHE_SHORT_TTL_SECONDS,
        lambda: _load_knowledge_overview(current_client["client_id"]),
    )


@app.get("/api/client/knowledge/internal-sops", dependencies=[Depends(rate_limit_request)])
async def get_internal_sops(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=10, ge=1, le=50),
    search: str | None = Query(default=None),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    return await _get_or_set_json_cache(
        f"{_cache_key_internal_sops(current_client['client_id'], page, per_page)}:{sanitize_text(search, max_length=120) or ''}",
        READ_CACHE_SHORT_TTL_SECONDS,
        lambda: list_internal_sop_chunks(current_client["client_id"], page=page, per_page=per_page, search=search),
    )


@app.post("/api/client/knowledge/internal-sops", dependencies=[Depends(rate_limit_request)])
async def save_internal_sop(
    payload: InternalSopPayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    safe_title = _sanitize_internal_sop_text(payload.title, field_name="SOP title", max_length=180)
    safe_details = _sanitize_internal_sop_text(payload.details, field_name="SOP details", max_length=12000)
    safe_category = _sanitize_internal_sop_text(payload.category or "General", field_name="SOP category", max_length=120)
    safe_priority = _normalize_internal_sop_priority(payload.priority)
    safe_expiry = _normalize_internal_sop_expiry(payload.expiry_date)
    combined_text = f"SOP Title: {safe_title}\n\n{safe_details}"
    await _enforce_knowledge_quota(current_client["client_id"], combined_text)

    try:
        queued = enqueue_knowledge_embed_job(
            client_id=current_client["client_id"],
            phone_number=current_client.get("phone_number"),
            text=combined_text,
            source=_build_internal_sop_source(safe_title),
            source_type="internal_sop",
            extra_metadata={
                "sop_title": safe_title,
                "sop_category": safe_category,
                "sop_priority": safe_priority,
                "sop_expires_at": safe_expiry,
            },
        )
        await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
        return {
            "status": "queued" if queued else "processing",
            "source_label": safe_title,
            "source_type": "internal_sop",
            "indexed_chunks": 0,
            "priority": safe_priority,
            "category": safe_category,
            "expiry_date": safe_expiry,
            "warning": "Internal SOP queued for AI sync in the background.",
        }
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.exception("Internal SOP save failed for client %s.", current_client["client_id"])
        raise HTTPException(status_code=500, detail="Internal SOP save failed before background sync could start.") from exc


@app.get("/api/client/knowledge/manual", dependencies=[Depends(rate_limit_request)])
async def get_manual_knowledge(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=10, ge=1, le=50),
    search: str | None = Query(default=None),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    normalized_search = sanitize_text(search, max_length=120) or ""
    return await _get_or_set_json_cache(
        f"{_cache_key_manual_knowledge(current_client['client_id'], page, per_page)}:{normalized_search}",
        READ_CACHE_SHORT_TTL_SECONDS,
        lambda: list_manual_knowledge_chunks(current_client["client_id"], page=page, per_page=per_page, search=search),
    )


@app.get("/api/client/knowledge/files", dependencies=[Depends(rate_limit_request)])
async def get_file_knowledge(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=10, ge=1, le=50),
    search: str | None = Query(default=None),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    items_payload, quota_snapshot = await asyncio.gather(
        list_file_knowledge_chunks(current_client["client_id"], page=page, per_page=per_page, search=search),
        get_client_pdf_quota_snapshot(current_client["client_id"]),
    )
    return {
        **items_payload,
        "quota": _build_pdf_quota_payload(quota_snapshot),
    }


@app.put("/api/client/knowledge/manual/{chunk_id}", dependencies=[Depends(rate_limit_request)])
async def save_manual_knowledge_chunk(
    chunk_id: str,
    payload: KnowledgeChunkPayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    chunk = await get_manual_knowledge_chunk(current_client["client_id"], chunk_id)
    if not chunk:
        raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
    try:
        updated_chunk = await update_knowledge_chunk_for_client(
            current_client["client_id"],
            chunk_id,
            source_url=_validate_admin_text(payload.source_url, field_name="Source URL", max_length=1000),
            chunk_text=_sanitize_manual_knowledge_text(payload.chunk_text, field_name="Chunk text", max_length=6000),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated_chunk:
        raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
    vector_synced = await update_knowledge_record(updated_chunk)
    await _record_knowledge_activity(
        current_client["client_id"],
        activity_type="Manual Knowledge",
        source_label=updated_chunk.get("source_url"),
        body="Manual knowledge entry updated.",
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"item": updated_chunk, "vector_synced": vector_synced}


@app.delete("/api/client/knowledge/manual/{chunk_id}", dependencies=[Depends(rate_limit_request)])
async def remove_manual_knowledge_chunk(chunk_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    chunk = await get_manual_knowledge_chunk(current_client["client_id"], chunk_id)
    if not chunk:
        raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
    vector_deleted = await delete_knowledge_record(chunk_id)
    deleted = await delete_knowledge_chunk_for_client(current_client["client_id"], chunk_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Manual knowledge item not found.")
    await recompute_knowledge_summary(current_client["client_id"])
    await _record_knowledge_activity(
        current_client["client_id"],
        activity_type="Manual Knowledge",
        source_label=deleted.get("source_url"),
        body="Manual knowledge entry deleted.",
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"status": "deleted", "vector_deleted": vector_deleted}


@app.get("/api/client/knowledge/chunks", dependencies=[Depends(rate_limit_request)])
async def get_knowledge_chunks(
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=25, ge=1, le=100),
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    return await _load_knowledge_chunks(current_client["client_id"], page, per_page)


@app.put("/api/client/knowledge/chunks/{chunk_id}", dependencies=[Depends(rate_limit_request)])
async def save_knowledge_chunk(
    chunk_id: str,
    payload: KnowledgeChunkPayload,
    current_client: dict = Depends(get_current_client),
) -> dict:
    await _ensure_client_access(current_client)
    chunk = await get_knowledge_chunk(chunk_id)
    if not chunk or chunk.get("client_id") != current_client["client_id"]:
        raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
    try:
        updated_chunk = await update_knowledge_chunk_for_client(
            current_client["client_id"],
            chunk_id,
            source_url=_validate_admin_text(payload.source_url, field_name="Source URL", max_length=1000),
            chunk_text=_clean_knowledge_chunk_text(payload.chunk_text),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated_chunk:
        raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
    vector_synced = await update_knowledge_record(updated_chunk)
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"item": updated_chunk, "vector_synced": vector_synced}


@app.delete("/api/client/knowledge/internal-sops/{chunk_id}", dependencies=[Depends(rate_limit_request)])
async def remove_internal_sop(chunk_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    chunk = await get_internal_sop_chunk(current_client["client_id"], chunk_id)
    if not chunk:
        raise HTTPException(status_code=404, detail="Internal SOP not found.")
    vector_deleted = await delete_knowledge_record(chunk_id)
    await delete_knowledge_chunk(chunk_id)
    await recompute_knowledge_summary(current_client["client_id"])
    await _record_knowledge_activity(
        current_client["client_id"],
        activity_type="Internal SOP",
        source_label=chunk.get("sop_title") or chunk.get("source_url"),
        body="Internal SOP deleted.",
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"status": "deleted", "vector_deleted": vector_deleted}


@app.delete("/api/client/knowledge/chunks/{chunk_id}", dependencies=[Depends(rate_limit_request)])
async def remove_knowledge_chunk(chunk_id: str, current_client: dict = Depends(get_current_client)) -> dict:
    await _ensure_client_access(current_client)
    chunk = await get_knowledge_chunk(chunk_id)
    if not chunk or chunk.get("client_id") != current_client["client_id"]:
        raise HTTPException(status_code=404, detail="Knowledge chunk not found.")
    vector_deleted = await delete_knowledge_record(chunk_id)
    deleted_chunk = await delete_knowledge_chunk_for_client(current_client["client_id"], chunk_id)
    await recompute_knowledge_summary(current_client["client_id"])
    await _record_knowledge_activity(
        current_client["client_id"],
        activity_type="Knowledge",
        source_label=(deleted_chunk or chunk).get("source_url"),
        body="Knowledge item deleted.",
    )
    await _invalidate_client_read_caches(current_client["client_id"], phone_number=current_client.get("phone_number"))
    return {"status": "deleted", "vector_deleted": vector_deleted}


@app.post("/api/internal/whatsapp/status-sync")
async def sync_whatsapp_status(request: Request) -> dict:
    _require_internal_whatsapp_key(request)
    raw_payload = await request.json()
    payload = WhatsAppStatusSyncPayload(**decrypt_whatsapp_payload(raw_payload))
    item = await upsert_whatsapp_account(
        sanitize_text(payload.client_id, max_length=100) or "",
        connection_status=sanitize_text(payload.status, max_length=40) or "disconnected",
        connected_phone=sanitize_text(payload.phone, max_length=40),
        qr_available=bool(payload.qr_available),
        last_qr_at=sanitize_text(payload.last_qr_at, max_length=80),
        last_error=sanitize_text(payload.last_error, max_length=500),
    )
    if payload.client_id:
        client = await get_client_by_id(payload.client_id)
        await _invalidate_client_read_caches(payload.client_id, phone_number=client.get("phone_number") if client else None)
    return {"item": item}


@app.post("/api/internal/whatsapp/ai-reply")
async def generate_whatsapp_ai_reply(payload: WhatsAppInboundPayload, request: Request) -> dict:
    _require_internal_whatsapp_key(request)
    client_id = sanitize_text(payload.client_id, max_length=100) or ""
    user_message = _validate_admin_text(payload.message, field_name="WhatsApp message", max_length=4000) or ""
    session_id = sanitize_text(payload.session_id, max_length=120) or ""
    if not client_id or not user_message or not session_id:
        raise HTTPException(status_code=400, detail="client_id, session_id, and message are required.")
    result = await generate_ai_reply(
        client_id=client_id,
        session_id=session_id,
        user_message=user_message,
        page_url=sanitize_text(payload.page_url, max_length=255) or "whatsapp",
    )
    return {
        "reply": result.get("reply") or "",
        "handover_requested": bool(result.get("handover_requested")),
        "handover_reason": result.get("handover_reason"),
    }


# ==============================================================
# WEBSOCKET FIXES APPLIED BELOW - NO OTHER CODE WAS TOUCHED
# ==============================================================

@app.websocket("/ws/chat/{client_id}/{session_id}")
async def chat_socket(websocket: WebSocket, client_id: str, session_id: str, token: str = Query(default="")) -> None:
    current_client = await get_client_by_id(client_id)
    if not current_client:
        await websocket.close(code=1008)
        return
    try:
        await _ensure_client_access(current_client)
    except HTTPException:
        await websocket.close(code=1008)
        return

    await websocket.accept()
    try:
        raw_auth_message = await asyncio.wait_for(websocket.receive_text(), timeout=5)
        ensure_websocket_message_size(raw_auth_message)
        auth_payload = json.loads(raw_auth_message)
        if not isinstance(auth_payload, dict) or auth_payload.get("type") != "auth":
            raise HTTPException(status_code=401, detail="Widget auth payload is required.")
        widget_token = sanitize_text(auth_payload.get("token") or auth_payload.get("sessionToken") or token, max_length=2048) or ""
        safe_session_id = _require_widget_session(client_id, session_id, widget_token)
        initial_page_url = _sanitize_page_url(auth_payload.get("pageUrl", ""))
        initial_visitor_journey = _sanitize_visitor_journey_entries(
            auth_payload.get("visitorJourney"),
            fallback_page_url=initial_page_url,
            fallback_timestamp=sanitize_text(auth_payload.get("occurredAt"), max_length=80) or None,
        )
    except (asyncio.TimeoutError, json.JSONDecodeError, HTTPException):
        await _safe_send(websocket, {"type": "auth_error", "content": "Widget authentication failed."})
        await websocket.close(code=1008)
        return

    client_ip = websocket.client.host if websocket.client else "unknown"
    user_agent = sanitize_text(websocket.headers.get("user-agent"), max_length=255)
    browser_name, os_name = _parse_browser_os(user_agent)
    geo_location = _resolve_geo_location(websocket.headers)
    if not await rate_limit_websocket_connect(
        websocket,
        f"widget:{client_id}:{safe_session_id}",
        fingerprint=f"widget:{client_id}:{safe_session_id}",
    ):
        return
    if not await reserve_websocket_slot("widget-session", safe_session_id, WEBSOCKET_WIDGET_CONNECTION_LIMIT):
        await websocket.close(code=1013)
        return
    if not await reserve_websocket_slot("widget-ip", client_ip, 5):
        await websocket.close(code=1013)
        await release_websocket_slot("widget-session", safe_session_id)
        return
    _cancel_session_disconnect_task(client_id, safe_session_id)
    VISITOR_CONNECTIONS[safe_session_id] = websocket
    VISITOR_CLIENTS[safe_session_id] = client_id
    try:
        await register_active_session(
            client_id,
            safe_session_id,
            "widget",
            client_ip=client_ip,
            user_agent=user_agent,
            browser_name=browser_name,
            os_name=os_name,
            geo_location=geo_location,
        )
        if initial_visitor_journey:
            await set_visitor_journey(safe_session_id, initial_visitor_journey)
        elif initial_page_url:
            await set_current_page(safe_session_id, initial_page_url)
        try:
            await recompute_dashboard_summary_row(client_id)
        except Exception:  # noqa: BLE001
            logger.exception("Dashboard summary refresh failed after widget session connect for client %s.", client_id)
        await delete_cache_values([_cache_key_client_dashboard(client_id)])
        await _broadcast_session_delta(client_id, safe_session_id)
        await _safe_send(websocket, {"type": "auth_ok", "sessionId": safe_session_id})
    except Exception:  # noqa: BLE001
        logger.exception("Widget websocket setup failed for client %s session %s.", client_id, safe_session_id)
        await _safe_send(websocket, {"type": "auth_error", "content": "Widget session setup failed."})
        await websocket.close(code=1011)
        await release_websocket_slot("widget-session", safe_session_id)
        await release_websocket_slot("widget-ip", client_ip)
        VISITOR_CONNECTIONS.pop(safe_session_id, None)
        VISITOR_CLIENTS.pop(safe_session_id, None)
        return

    try:
        while True:
            raw_message = await websocket.receive_text()
            try:
                try:
                    ensure_websocket_message_size(raw_message)
                except HTTPException:
                    await _safe_send(websocket, {"type": "system", "content": "Message too large. Please keep it shorter."})
                    continue
                try:
                    payload = json.loads(raw_message)
                except json.JSONDecodeError:
                    payload = {"type": "message", "message": raw_message}

                message_type = payload.get("type", "message")
                if message_type not in {"message", "ping", "page_view", "typing", "auth"}:
                    await _safe_send(websocket, {"type": "system", "content": "Unsupported widget event."})
                    continue

                if message_type == "auth":
                    continue

                if message_type == "ping":
                    await websocket.send_json({"type": "pong"})
                    continue

                if message_type == "typing":
                    await _broadcast_to_admins(
                        client_id,
                        {
                            "type": "visitor_typing",
                            "sessionId": safe_session_id,
                            "active": bool(payload.get("active", True)),
                            "createdAt": datetime.now(timezone.utc).isoformat(),
                        },
                    )
                    continue

                if message_type == "page_view":
                    try:
                        sanitized_page_url = _sanitize_page_url(payload.get("pageUrl", ""))
                        sanitized_journey = _sanitize_visitor_journey_entries(
                            payload.get("visitorJourney"),
                            fallback_page_url=sanitized_page_url,
                            fallback_timestamp=sanitize_text(payload.get("occurredAt"), max_length=80) or None,
                        )
                        if sanitized_journey:
                            await set_visitor_journey(safe_session_id, sanitized_journey)
                        elif sanitized_page_url:
                            await set_current_page(safe_session_id, sanitized_page_url)
                        await _broadcast_session_delta(client_id, safe_session_id)
                    except Exception:  # noqa: BLE001
                        logger.exception("Page view sync failed for client %s session %s.", client_id, safe_session_id)
                    continue

                user_message = ensure_safe_text_input(payload.get("message"), field_name="Widget live chat message", max_length=4000)
                if not user_message:
                    continue
                event_timestamp = datetime.now(timezone.utc).isoformat()

                try:
                    rate_limited_ok = await rate_limit_websocket_message(
                        websocket,
                        safe_session_id,
                        fingerprint=f"widget:{client_id}:{safe_session_id}",
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("Websocket rate-limit check failed for client %s session %s.", client_id, safe_session_id)
                    rate_limited_ok = True
                if not rate_limited_ok:
                    await _notify_visitor(
                        safe_session_id,
                        {"type": "assistant", "content": "You are sending messages too fast. Please wait a moment."},
                        client_id=client_id,
                    )
                    continue

                try:
                    await _broadcast_to_admins(
                        client_id,
                        {
                            "type": "visitor_message",
                            "sessionId": safe_session_id,
                            "content": user_message,
                            "pageUrl": _sanitize_page_url(payload.get("pageUrl")),
                            "clientIp": client_ip,
                            "createdAt": event_timestamp,
                        },
                    )
                    await _broadcast_session_delta(client_id, safe_session_id)
                except Exception:  # noqa: BLE001
                    logger.exception("Admin mirror failed for client %s session %s.", client_id, safe_session_id)

                try:
                    human_mode = await get_human_mode(safe_session_id)
                    ai_pause_until = await get_ai_pause_until(safe_session_id)
                except Exception:  # noqa: BLE001
                    logger.exception("Human mode lookup failed for client %s session %s.", client_id, safe_session_id)
                    human_mode = False
                    ai_pause_until = None
                parsed_pause_until = _parse_iso_datetime(ai_pause_until)
                if parsed_pause_until is not None and parsed_pause_until > datetime.now(timezone.utc):
                    human_mode = True

                if human_mode:
                    human_mode_active = True
                    try:
                        last_human_active = await get_human_last_active(safe_session_id)
                        parsed_last_human_active = _parse_iso_datetime(last_human_active)
                        pause_expired = parsed_pause_until is not None and parsed_pause_until <= datetime.now(timezone.utc)
                        if pause_expired:
                            human_mode_active = False
                        if parsed_last_human_active is not None:
                            idle_seconds = (datetime.now(timezone.utc) - parsed_last_human_active).total_seconds()
                            if idle_seconds >= HUMAN_MODE_IDLE_TIMEOUT_SECONDS and (pause_expired or parsed_pause_until is None):
                                human_mode_active = False
                    except Exception:  # noqa: BLE001
                        logger.exception("Human mode idle check failed for client %s session %s.", client_id, safe_session_id)

                    try:
                        await append_message(safe_session_id, "user", user_message, {"page_url": _sanitize_page_url(payload.get("pageUrl")), "channel": "human"})
                        seen_message_id = await consume_pending_seen_admin_message(safe_session_id)
                        if seen_message_id:
                            await _broadcast_to_admins(
                                client_id,
                                {
                                    "type": "message_status",
                                    "sessionId": safe_session_id,
                                    "clientMessageId": seen_message_id,
                                    "status": "seen",
                                    "createdAt": event_timestamp,
                                },
                            )
                    except Exception:  # noqa: BLE001
                        logger.exception("Human-mode message append failed for client %s session %s.", client_id, safe_session_id)
                    if not ADMIN_CONNECTIONS.get(client_id) or not human_mode_active:
                        try:
                            should_auto_resume = HUMAN_MODE_AUTO_RESUME_ENABLED and not human_mode_active
                            if should_auto_resume:
                                await set_human_mode(safe_session_id, False)
                                await set_handover_request(safe_session_id, False)
                                await release_human_owner(safe_session_id)
                                await set_ai_pause(safe_session_id, None)
                                auto_resume_message = "The AI assistant has resumed because the human agent was inactive."
                                await append_message(safe_session_id, "system", auto_resume_message, {"channel": "system"})
                                await _broadcast_to_admins(
                                    client_id,
                                    {
                                        "type": "system",
                                        "sessionId": safe_session_id,
                                        "content": auto_resume_message,
                                        "createdAt": event_timestamp,
                                    },
                                )
                            else:
                                await set_handover_request(safe_session_id, True, "Human follow-up is pending.")
                                wait_message = "A human agent has been notified and will reply shortly."
                                await append_message(safe_session_id, "system", wait_message, {"channel": "system"})
                                await _notify_visitor(
                                    safe_session_id,
                                    {"type": "assistant", "content": wait_message, "createdAt": event_timestamp},
                                    client_id=client_id,
                                )
                                await _broadcast_to_admins(
                                    client_id,
                                    {
                                        "type": "system",
                                        "sessionId": safe_session_id,
                                        "content": wait_message,
                                        "createdAt": event_timestamp,
                                    },
                                )
                            await _broadcast_session_delta(client_id, safe_session_id)
                        except Exception:  # noqa: BLE001
                            logger.exception("Human mode reset failed for client %s session %s.", client_id, safe_session_id)
                    else:
                        system_message = "A human agent is handling this conversation. Please wait for their reply."
                        try:
                            await append_message(safe_session_id, "system", system_message, {"channel": "system"})
                            await _notify_visitor(
                                safe_session_id,
                                {"type": "assistant", "content": system_message, "createdAt": event_timestamp},
                                client_id=client_id,
                            )
                            await _broadcast_to_admins(
                                client_id,
                                {"type": "system", "sessionId": safe_session_id, "content": system_message, "createdAt": event_timestamp},
                            )
                            await _broadcast_session_delta(client_id, safe_session_id)
                        except Exception:  # noqa: BLE001
                            logger.exception("Human handoff notify failed for client %s session %s.", client_id, safe_session_id)
                        continue

                try:
                    await _broadcast_to_admins(
                        client_id,
                        {
                            "type": "assistant_typing",
                            "sessionId": safe_session_id,
                            "active": True,
                            "createdAt": event_timestamp,
                        },
                    )

                    async def _emit_ai_stream(stream_payload: dict[str, Any]) -> None:
                        await _notify_visitor(safe_session_id, stream_payload, client_id=client_id)
                        await _broadcast_to_admins(
                            client_id,
                            {
                                **stream_payload,
                                "sessionId": safe_session_id,
                            },
                        )

                    result = await generate_ai_reply(
                        client_id=client_id,
                        session_id=safe_session_id,
                        user_message=user_message,
                        page_url=_sanitize_page_url(payload.get("pageUrl")),
                        client_ip=client_ip,
                        emit_stream=_emit_ai_stream,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("AI reply generation failed for client %s session %s.", client_id, safe_session_id)
                    result = {
                        "reply": "I'm having trouble responding right now. Please try again in a moment.",
                        "lead_captured": False,
                        "streamed": False,
                    }
                finally:
                    await _broadcast_to_admins(
                        client_id,
                        {
                            "type": "assistant_typing",
                            "sessionId": safe_session_id,
                            "active": False,
                            "createdAt": datetime.now(timezone.utc).isoformat(),
                        },
                    )

                try:
                    if not result.get("streamed"):
                        assistant_timestamp = datetime.now(timezone.utc).isoformat()
                        await _notify_visitor(
                            safe_session_id,
                            {
                                "type": "assistant",
                                "content": result["reply"],
                                "leadCaptured": result["lead_captured"],
                                "createdAt": assistant_timestamp,
                            },
                            client_id=client_id,
                        )
                        await _broadcast_to_admins(
                            client_id,
                            {
                                "type": "assistant_message",
                                "sessionId": safe_session_id,
                                "content": result["reply"],
                                "leadCaptured": result["lead_captured"],
                                "createdAt": assistant_timestamp,
                            },
                        )
                    if result.get("handover_requested"):
                        handover_message = result.get("handover_reason") or "Visitor may need a human agent."
                        await set_handover_request(safe_session_id, True, handover_message)
                        await append_message(safe_session_id, "system", f"Handover alert: {handover_message}", {"channel": "system"})
                        await _broadcast_to_admins(
                            client_id,
                            {
                                "type": "handover_alert",
                                "sessionId": safe_session_id,
                                "content": handover_message,
                                "createdAt": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                    else:
                        await set_handover_request(safe_session_id, False)
                    await _broadcast_session_delta(client_id, safe_session_id)
                except Exception:  # noqa: BLE001
                    logger.exception("Assistant mirror failed for client %s session %s.", client_id, safe_session_id)
            except Exception:  # noqa: BLE001
                logger.exception("Widget websocket message loop failed for client %s session %s.", client_id, safe_session_id)
                await _safe_send(
                    websocket,
                    {
                        "type": "assistant",
                        "content": "I'm still connected, but something went wrong on my side. Please try again.",
                    },
                )
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001
        logger.exception("Widget websocket disconnected unexpectedly for client %s session %s.", client_id, safe_session_id)
    finally:
        VISITOR_CONNECTIONS.pop(safe_session_id, None)
        VISITOR_CLIENTS.pop(safe_session_id, None)
        await release_websocket_slot("widget-session", safe_session_id)
        await release_websocket_slot("widget-ip", client_ip)
        try:
            session_removed = await unregister_active_session(client_id, safe_session_id)
            try:
                await recompute_dashboard_summary_row(client_id)
            except Exception:  # noqa: BLE001
                logger.exception("Dashboard summary refresh failed after widget session disconnect for client %s.", client_id)
            await delete_cache_values([_cache_key_client_dashboard(client_id)])
            if session_removed:
                _schedule_session_disconnect_broadcast(client_id, safe_session_id)
            else:
                await _broadcast_session_delta(client_id, safe_session_id)
        except Exception:  # noqa: BLE001
            logger.exception("Widget websocket cleanup failed for client %s session %s.", client_id, safe_session_id)


@app.websocket("/ws/admin/{client_id}")
async def admin_socket(websocket: WebSocket, client_id: str) -> None:
    try:
        ticket = _extract_live_chat_ws_ticket(websocket)
        ticket_payload = decode_live_chat_ws_ticket(ticket)
        if ticket_payload["client_id"] != client_id:
            raise HTTPException(status_code=403, detail="Client mismatch.")
    except HTTPException:
        await websocket.close(code=1008)
        return

    actor_fingerprint = f"admin:{client_id}:{ticket_payload['actor_id']}"
    if not await rate_limit_websocket_connect(websocket, f"admin:{client_id}", fingerprint=actor_fingerprint):
        return
    if not await reserve_websocket_slot("admin-client", client_id, WEBSOCKET_ADMIN_CONNECTION_LIMIT):
        await websocket.close(code=1013)
        return
    await websocket.accept(subprotocol="rf-admin-v1")
    ADMIN_CONNECTIONS[client_id].add(websocket)
    try:
        await _send_session_snapshot(client_id, immediate=True)
        await websocket.send_json({"type": "system", "content": "Admin live chat connected."})
    except Exception:  # noqa: BLE001
        logger.exception("Admin websocket setup failed for client %s.", client_id)

    try:
        while True:
            raw_message = await websocket.receive_text()
            try:
                try:
                    ensure_websocket_message_size(raw_message)
                except HTTPException:
                    await _safe_send(websocket, {"type": "system", "content": "Message too large. Please keep it shorter."})
                    continue
                try:
                    rate_limited_ok = await rate_limit_websocket_message(
                        websocket,
                        actor_fingerprint,
                        fingerprint=actor_fingerprint,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("Admin websocket rate-limit check failed for client %s.", client_id)
                    rate_limited_ok = True
                if not rate_limited_ok:
                    continue

                try:
                    payload = json.loads(raw_message)
                except json.JSONDecodeError:
                    await websocket.send_json({"type": "system", "content": "Invalid admin payload."})
                    continue

                message_type = payload.get("type")
                session_id = payload.get("sessionId")
                if message_type == "ping":
                    await websocket.send_json({"type": "pong", "createdAt": datetime.now(timezone.utc).isoformat()})
                    continue
                if message_type == "admin_typing" and session_id:
                    await _broadcast_to_admins(
                        client_id,
                        {
                            "type": "admin_typing",
                            "sessionId": session_id,
                            "active": bool(payload.get("active", True)),
                            "actorId": ticket_payload["actor_id"],
                            "actorLabel": ticket_payload.get("actor_label"),
                            "createdAt": datetime.now(timezone.utc).isoformat(),
                        },
                    )
                    continue
                if message_type not in {"takeover", "release", "admin_message"}:
                    await websocket.send_json({"type": "system", "content": "Unsupported admin event."})
                    continue

                if message_type == "takeover" and session_id:
                    system_message = "An agent has joined the chat."
                    event_timestamp = datetime.now(timezone.utc).isoformat()
                    await _ensure_human_owner_access(
                        session_id,
                        ticket_payload["actor_id"],
                        ticket_payload.get("actor_label"),
                        allow_claim=True,
                    )
                    pause_until = (datetime.now(timezone.utc) + timedelta(seconds=LIVE_CHAT_ADMIN_PAUSE_SECONDS)).isoformat()
                    await set_human_mode(session_id, True)
                    await set_handover_request(session_id, False)
                    await mark_human_activity(session_id)
                    await claim_human_owner(session_id, ticket_payload["actor_id"], ticket_payload.get("actor_label"))
                    await set_ai_pause(session_id, pause_until, actor_label=ticket_payload.get("actor_label"))
                    await append_message(session_id, "system", system_message, {"channel": "system"})
                    await _notify_visitor(session_id, {"type": "assistant", "content": system_message, "createdAt": event_timestamp}, client_id=client_id)
                    await _broadcast_to_admins(
                        client_id,
                        {"type": "system", "sessionId": session_id, "content": system_message, "createdAt": event_timestamp},
                    )
                    await _broadcast_session_delta(client_id, session_id)

                elif message_type == "release" and session_id:
                    system_message = "The AI assistant has resumed the chat."
                    event_timestamp = datetime.now(timezone.utc).isoformat()
                    await _ensure_human_owner_access(
                        session_id,
                        ticket_payload["actor_id"],
                        ticket_payload.get("actor_label"),
                        allow_claim=False,
                    )
                    await set_human_mode(session_id, False)
                    await set_handover_request(session_id, False)
                    await release_human_owner(session_id)
                    await set_ai_pause(session_id, None, actor_label=ticket_payload.get("actor_label"))
                    await append_message(session_id, "system", system_message, {"channel": "system"})
                    await _notify_visitor(session_id, {"type": "assistant", "content": system_message, "createdAt": event_timestamp}, client_id=client_id)
                    await _broadcast_to_admins(
                        client_id,
                        {"type": "system", "sessionId": session_id, "content": system_message, "createdAt": event_timestamp},
                    )
                    await _broadcast_session_delta(client_id, session_id)

                elif message_type == "admin_message" and session_id:
                    message = sanitize_text(payload.get("message"), max_length=4000)
                    client_message_id = sanitize_text(payload.get("clientMessageId"), max_length=120)
                    if not message:
                        continue
                    await _ensure_live_chat_session_access(client_id, session_id)
                    await _send_live_chat_admin_message(
                        client_id,
                        session_id,
                        message,
                        client_message_id=client_message_id,
                        actor_id=ticket_payload["actor_id"],
                        actor_label=ticket_payload.get("actor_label"),
                    )
            except Exception:  # noqa: BLE001
                logger.exception("Admin websocket message loop failed for client %s.", client_id)
                await _safe_send(websocket, {"type": "system", "content": "Live chat hit a temporary error. Please retry."})
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001
        logger.exception("Admin websocket disconnected unexpectedly for client %s.", client_id)
    finally:
        ADMIN_CONNECTIONS[client_id].discard(websocket)
        await release_websocket_slot("admin-client", client_id)
        try:
            await _send_session_snapshot(client_id)
        except Exception:  # noqa: BLE001
            logger.exception("Admin websocket cleanup failed for client %s.", client_id)
