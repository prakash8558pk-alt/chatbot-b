import json
import math
import os
import re
import secrets
import sqlite3
import uuid
import asyncio
import hashlib
import logging
from asyncio import Lock
from datetime import datetime, timedelta, timezone
from typing import Any, Sequence
from urllib.parse import urlsplit

from env_loader import load_backend_env
from logging_utils import get_logger, log_event, log_exception
from passlib.context import CryptContext
from security import anonymize_ip_address, sanitize_text, scrub_sensitive_data

try:
    import libsql_client
except ImportError:
    libsql_client = None

load_backend_env()
logger = get_logger(__name__)


def _env_flag(name: str, default: bool) -> bool:
    raw = str(os.getenv(name, "1" if default else "0")).strip().lower()
    return raw in {"1", "true", "yes", "on"}

TURSO_DATABASE_URL = os.getenv("TURSO_DATABASE_URL", "")
TURSO_AUTH_TOKEN = os.getenv("TURSO_AUTH_TOKEN", "")
REMOTE_DB_TIMEOUT_SECONDS = float(os.getenv("REMOTE_DB_TIMEOUT_SECONDS", "12"))
DB_SLOW_QUERY_THRESHOLD_MS = max(50, int(os.getenv("DB_SLOW_QUERY_THRESHOLD_MS", "400")))
APP_ENVIRONMENT = (
    os.getenv("ENVIRONMENT")
    or os.getenv("APP_ENV")
    or os.getenv("NODE_ENV")
    or ""
).strip().lower()
IS_DEVELOPMENT_ENV = APP_ENVIRONMENT == "development"
LOCAL_SQLITE_ENABLED = _env_flag("LOCAL_SQLITE_ENABLED", IS_DEVELOPMENT_ENV)
LOCAL_SQLITE_PATH = os.getenv("LOCAL_SQLITE_PATH") or os.path.join(
    os.path.dirname(__file__),
    ".local",
    "trainingai.dev.sqlite3",
)

DB_INIT_LOCK = Lock()
LOCAL_DB_QUERY_LOCK = Lock()
PDF_QUOTA_LOCKS_GUARD = Lock()
PDF_QUOTA_LOCKS: dict[str, Lock] = {}
AI_MESSAGE_LOCKS_GUARD = Lock()
AI_MESSAGE_LOCKS: dict[str, Lock] = {}
REMOTE_CLIENT = None
LOCAL_SQLITE_CONNECTION: sqlite3.Connection | None = None
SUPER_ADMIN_PASSWORD_CONTEXT = CryptContext(schemes=["pbkdf2_sha256", "bcrypt"], deprecated="auto")
DEFAULT_SUPER_ADMIN_EMAIL = os.getenv("SUPER_ADMIN_EMAIL", "")
DEFAULT_SUPER_ADMIN_PASSWORD = os.getenv("SUPER_ADMIN_PASSWORD", "")
DEFAULT_SUPER_ADMIN_NAME = os.getenv("SUPER_ADMIN_NAME", "Primary Super Admin")
DEV_LOCAL_CLIENT_EMAIL = os.getenv("DEV_LOCAL_CLIENT_EMAIL", "dev-owner@trainingai.local")
DEV_LOCAL_CLIENT_PHONE = os.getenv("DEV_LOCAL_CLIENT_PHONE", "+919999999999")
DEV_LOCAL_CLIENT_NAME = os.getenv("DEV_LOCAL_CLIENT_NAME", "Local Dev Owner")
DEV_LOCAL_CLIENT_BUSINESS = os.getenv("DEV_LOCAL_CLIENT_BUSINESS", "TrainingAI Local Workspace")
DEV_LOCAL_CLIENT_PASSWORD = os.getenv("DEV_LOCAL_CLIENT_PASSWORD", "LocalDev@123")
DEV_LOCAL_CLIENT_MPIN = os.getenv("DEV_LOCAL_CLIENT_MPIN", "123456")
DEV_LOCAL_SUPER_ADMIN_EMAIL = os.getenv("DEV_LOCAL_SUPER_ADMIN_EMAIL", "dev-admin@trainingai.local")
DEV_LOCAL_SUPER_ADMIN_PASSWORD = os.getenv("DEV_LOCAL_SUPER_ADMIN_PASSWORD", "LocalAdmin@123")
DEV_LOCAL_SUPER_ADMIN_NAME = os.getenv("DEV_LOCAL_SUPER_ADMIN_NAME", "Local Super Admin")
TRIAL_DAYS = 7
PLAN_PRICES = {
    "trial": 0,
    "starter": 199,
    "basic": 499,
    "pro": 999,
    "scale": 1999,
}
PDF_MONTHLY_TEXT_LIMIT_DEFAULT = 50
PDF_MONTHLY_OCR_LIMIT_DEFAULT = 10
PDF_QUOTA_RESET_DAYS = 30
AI_MESSAGE_RESET_DAYS = 30
STAFF_DEFAULT_PERMISSIONS = {
    "view_analytics": False,
    "access_knowledge_base": False,
    "manage_billing": False,
    "access_live_chat": True,
    "access_deepsight": False,
    "access_whatsapp": False,
    "access_settings": False,
    "live_chat_only": True,
}
PLAN_CODE_ALIASES = {
    "free": "trial",
    "trial": "trial",
    "starter": "starter",
    "basic": "basic",
    "monthly": "basic",
    "pro": "pro",
    "quarterly": "pro",
    "scale": "scale",
    "half_yearly": "scale",
    "yearly": "scale",
    "agency": "scale",
}

DEFAULT_PRICING_CATALOG = {
    "plans": [
        {
            "code": "starter",
            "name": "Starter",
            "price_inr": 199,
            "period_label": "/ month",
            "badge": "",
            "description": "For first launch and lightweight websites.",
            "cta_label": "Start Now",
            "checkout_enabled": True,
        },
        {
            "code": "basic",
            "name": "Basic",
            "price_inr": 499,
            "period_label": "/ month",
            "badge": "",
            "description": "For growing websites that need leads plus human visibility.",
            "cta_label": "Select Plan",
            "checkout_enabled": True,
        },
        {
            "code": "pro",
            "name": "Pro",
            "price_inr": 999,
            "period_label": "/ month",
            "badge": "Most Popular",
            "description": "For serious businesses that want live activity, journey, and better conversion tools.",
            "cta_label": "Top Choice",
            "checkout_enabled": True,
            "highlighted": True,
        },
        {
            "code": "scale",
            "name": "Scale",
            "price_inr": 1999,
            "period_label": "/ month",
            "badge": "",
            "description": "For high-volume operations, deeper analytics, and full unlock.",
            "cta_label": "Upgrade",
            "checkout_enabled": True,
        },
    ],
    "feature_rows": [
        {"label": "Traffic", "values": {"starter": "5,000 / month", "basic": "25,000 / month", "pro": "1,00,000 / month", "scale": "5,00,000 / month"}},
        {"label": "AI Messages", "values": {"starter": "100 messages", "basic": "500 messages", "pro": "2,000 messages", "scale": "5,000 messages"}},
        {"label": "Leads Capture", "values": {"starter": "Name, Email", "basic": "Name, Email, Phone", "pro": "Full Details + CSV", "scale": "Full Details + CSV"}},
        {"label": "Live Real-Time View", "values": {"starter": "No", "basic": "No", "pro": "Live Active Users", "scale": "Full Live Pulse + OS Map"}},
        {"label": "Visitor Journey", "values": {"starter": "No", "basic": "No", "pro": "Live Page Flow", "scale": "Full History Tracking"}},
        {"label": "Visitor Context (IP, Geo)", "values": {"starter": "No", "basic": "No", "pro": "Yes", "scale": "Yes"}},
        {"label": "DeepSight & SEO Scanner", "values": {"starter": "3 day history", "basic": "7 day history", "pro": "30 day history + audit", "scale": "90 day history + SEO scanner"}},
        {"label": "Human Handoff (Live Chat)", "values": {"starter": "AI only", "basic": "Human takeover", "pro": "Priority live chat", "scale": "Multi-agent support"}},
        {"label": "Knowledge Base", "values": {"starter": "1 website link", "basic": "3 links + 1 PDF", "pro": "10 links + 5 PDFs", "scale": "50 links / PDFs + SOPs"}},
        {"label": "Webhooks Sync", "values": {"starter": "No", "basic": "No", "pro": "Connected", "scale": "Connected"}},
        {"label": "CRM Integrations", "values": {"starter": "No", "basic": "No", "pro": "Limited", "scale": "Fully unlocked"}},
        {"label": "TrendingAI Watermark", "values": {"starter": "Visible", "basic": "Visible", "pro": "Visible", "scale": "Removed"}},
        {"label": "Team Members", "values": {"starter": "1 Admin", "basic": "1 Admin", "pro": "3 Team Members", "scale": "Unlimited Members"}},
        {"label": "Languages", "values": {"starter": "1 language", "basic": "1 language", "pro": "50+ languages", "scale": "50+ languages"}},
        {"label": "Auto Popup", "values": {"starter": "No", "basic": "No", "pro": "Smart auto-popup", "scale": "Custom time triggers"}},
        {"label": "Chat History", "values": {"starter": "7 days", "basic": "30 days", "pro": "6 months", "scale": "Lifetime"}},
        {"label": "Support", "values": {"starter": "Email", "basic": "Email", "pro": "Priority", "scale": "Manager"}},
    ],
    "global_discounts": {
        "6": {"enabled": False, "type": "percent", "value": 0, "label": ""},
        "12": {"enabled": False, "type": "percent", "value": 0, "label": ""},
    },
    "updated_at": None,
}


class DatabaseExecutionError(RuntimeError):
    pass


class _LocalSQLiteRow:
    def __init__(self, mapping: dict[str, Any]):
        self._mapping = mapping

    def asdict(self) -> dict[str, Any]:
        return dict(self._mapping)


class _LocalSQLiteResult:
    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        last_insert_rowid: int | None = None,
        rows_affected: int = 0,
    ) -> None:
        self.rows = [_LocalSQLiteRow(row) for row in rows or []]
        self.last_insert_rowid = last_insert_rowid
        self.rows_affected = rows_affected


def _coerce_local_sqlite_param(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=True, default=str)
    return value


def _ensure_local_sqlite_connection_sync() -> sqlite3.Connection:
    global LOCAL_SQLITE_CONNECTION
    if LOCAL_SQLITE_CONNECTION is not None:
        return LOCAL_SQLITE_CONNECTION
    os.makedirs(os.path.dirname(LOCAL_SQLITE_PATH), exist_ok=True)
    connection = sqlite3.connect(LOCAL_SQLITE_PATH, check_same_thread=False)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode = WAL")
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 5000")
    LOCAL_SQLITE_CONNECTION = connection
    return connection


async def _ensure_local_sqlite_connection() -> sqlite3.Connection:
    global LOCAL_SQLITE_CONNECTION
    if LOCAL_SQLITE_CONNECTION is not None:
        return LOCAL_SQLITE_CONNECTION
    async with DB_INIT_LOCK:
        if LOCAL_SQLITE_CONNECTION is not None:
            return LOCAL_SQLITE_CONNECTION
        return await asyncio.to_thread(_ensure_local_sqlite_connection_sync)


def _execute_local_sqlite_sync(query: str, params: Sequence[Any]) -> _LocalSQLiteResult:
    connection = _ensure_local_sqlite_connection_sync()
    cursor = connection.execute(query, tuple(_coerce_local_sqlite_param(item) for item in params))
    try:
        rows = [dict(row) for row in cursor.fetchall()] if cursor.description else []
        rows_affected = int(cursor.rowcount if cursor.rowcount is not None and cursor.rowcount >= 0 else 0)
        last_insert_rowid = int(cursor.lastrowid or 0) or None
        connection.commit()
        return _LocalSQLiteResult(
            rows=rows,
            last_insert_rowid=last_insert_rowid,
            rows_affected=rows_affected,
        )
    finally:
        cursor.close()


async def _local_execute(query: str, params: Sequence[Any] = ()) -> _LocalSQLiteResult:
    await _ensure_local_sqlite_connection()
    async with LOCAL_DB_QUERY_LOCK:
        started_at = datetime.now(timezone.utc)
        try:
            result = await asyncio.to_thread(_execute_local_sqlite_sync, query, params)
            duration_ms = max(int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000), 0)
            if duration_ms >= DB_SLOW_QUERY_THRESHOLD_MS:
                log_event(
                    logger,
                    logging.WARNING,
                    "db_query_slow",
                    backend="sqlite",
                    duration_ms=duration_ms,
                    query=_compact_query(query),
                )
            return result
        except sqlite3.Error as exc:
            error_message = str(exc).strip() or "Local SQLite query failed."
            log_exception(
                logger,
                "db_query_failed",
                exc,
                backend="sqlite",
                query=_compact_query(query),
                params=scrub_sensitive_data(list(params), max_length=1000),
                error=scrub_sensitive_data(error_message, max_length=1000),
            )
            raise DatabaseExecutionError(error_message) from exc

CLIENT_COLUMN_MIGRATIONS = {
    ("clients", "name"): "ALTER TABLE clients ADD COLUMN name TEXT",
    ("clients", "email"): "ALTER TABLE clients ADD COLUMN email TEXT",
    ("clients", "password_hash"): "ALTER TABLE clients ADD COLUMN password_hash TEXT",
    ("clients", "phone_number"): "ALTER TABLE clients ADD COLUMN phone_number TEXT",
    ("clients", "m_pin_hash"): "ALTER TABLE clients ADD COLUMN m_pin_hash TEXT",
    ("clients", "created_at"): "ALTER TABLE clients ADD COLUMN created_at TEXT",
    ("clients", "subscription_status"): "ALTER TABLE clients ADD COLUMN subscription_status TEXT NOT NULL DEFAULT 'trial'",
    ("clients", "crm_webhook_url"): "ALTER TABLE clients ADD COLUMN crm_webhook_url TEXT",
    ("clients", "google_sheets_webhook_url"): "ALTER TABLE clients ADD COLUMN google_sheets_webhook_url TEXT",
    ("clients", "widget_color"): "ALTER TABLE clients ADD COLUMN widget_color TEXT NOT NULL DEFAULT '#007bff'",
    ("client_billing", "subscription_term_months"): "ALTER TABLE client_billing ADD COLUMN subscription_term_months INTEGER NOT NULL DEFAULT 0",
    ("clients", "widget_welcome_msg"): "ALTER TABLE clients ADD COLUMN widget_welcome_msg TEXT",
    ("clients", "tone"): "ALTER TABLE clients ADD COLUMN tone TEXT NOT NULL DEFAULT 'professional'",
    ("clients", "guardrails"): "ALTER TABLE clients ADD COLUMN guardrails TEXT",
    ("clients", "updated_at"): "ALTER TABLE clients ADD COLUMN updated_at TEXT",
    ("clients", "auth_revoked_after"): "ALTER TABLE clients ADD COLUMN auth_revoked_after TEXT",
    ("leads", "visitor_journey"): "ALTER TABLE leads ADD COLUMN visitor_journey TEXT",
    ("leads", "lead_status"): "ALTER TABLE leads ADD COLUMN lead_status TEXT NOT NULL DEFAULT 'follow_up'",
    ("leads", "admin_notes"): "ALTER TABLE leads ADD COLUMN admin_notes TEXT",
    ("leads", "current_page"): "ALTER TABLE leads ADD COLUMN current_page TEXT",
    ("leads", "client_ip"): "ALTER TABLE leads ADD COLUMN client_ip TEXT",
    ("leads", "browser_name"): "ALTER TABLE leads ADD COLUMN browser_name TEXT",
    ("leads", "os_name"): "ALTER TABLE leads ADD COLUMN os_name TEXT",
    ("leads", "geo_location"): "ALTER TABLE leads ADD COLUMN geo_location TEXT",
    ("leads", "time_on_site_seconds"): "ALTER TABLE leads ADD COLUMN time_on_site_seconds INTEGER",
    ("whatsapp_accounts", "connection_status"): "ALTER TABLE whatsapp_accounts ADD COLUMN connection_status TEXT NOT NULL DEFAULT 'disconnected'",
    ("whatsapp_accounts", "connected_phone"): "ALTER TABLE whatsapp_accounts ADD COLUMN connected_phone TEXT",
    ("whatsapp_accounts", "qr_available"): "ALTER TABLE whatsapp_accounts ADD COLUMN qr_available INTEGER NOT NULL DEFAULT 0",
    ("whatsapp_accounts", "last_qr_at"): "ALTER TABLE whatsapp_accounts ADD COLUMN last_qr_at TEXT",
    ("whatsapp_accounts", "last_error"): "ALTER TABLE whatsapp_accounts ADD COLUMN last_error TEXT",
    ("whatsapp_accounts", "updated_at"): "ALTER TABLE whatsapp_accounts ADD COLUMN updated_at TEXT",
    ("knowledge_chunks", "sop_title"): "ALTER TABLE knowledge_chunks ADD COLUMN sop_title TEXT",
    ("knowledge_chunks", "sop_category"): "ALTER TABLE knowledge_chunks ADD COLUMN sop_category TEXT",
    ("knowledge_chunks", "sop_priority"): "ALTER TABLE knowledge_chunks ADD COLUMN sop_priority TEXT NOT NULL DEFAULT 'medium'",
    ("knowledge_chunks", "sop_expires_at"): "ALTER TABLE knowledge_chunks ADD COLUMN sop_expires_at TEXT",
    ("knowledge_chunks", "archived_at"): "ALTER TABLE knowledge_chunks ADD COLUMN archived_at TEXT",
    ("knowledge_chunks", "chunk_hash"): "ALTER TABLE knowledge_chunks ADD COLUMN chunk_hash TEXT",
    ("business_profile", "owner_user_id"): "ALTER TABLE business_profile ADD COLUMN owner_user_id TEXT",
    ("business_profile", "brand_display_name"): "ALTER TABLE business_profile ADD COLUMN brand_display_name TEXT",
    ("business_profile", "favicon_image_url"): "ALTER TABLE business_profile ADD COLUMN favicon_image_url TEXT",
    ("business_profile_assets", "owner_user_id"): "ALTER TABLE business_profile_assets ADD COLUMN owner_user_id TEXT",
    ("profile_history", "owner_user_id"): "ALTER TABLE profile_history ADD COLUMN owner_user_id TEXT",
    ("profile_history", "changed_by_user_id"): "ALTER TABLE profile_history ADD COLUMN changed_by_user_id TEXT",
    ("profile_history", "change_reason"): "ALTER TABLE profile_history ADD COLUMN change_reason TEXT",
    ("profile_history", "snapshot_json"): "ALTER TABLE profile_history ADD COLUMN snapshot_json TEXT",
    ("client_billing", "monthly_text_limit"): f"ALTER TABLE client_billing ADD COLUMN monthly_text_limit INTEGER NOT NULL DEFAULT {PDF_MONTHLY_TEXT_LIMIT_DEFAULT}",
    ("client_billing", "monthly_text_used"): "ALTER TABLE client_billing ADD COLUMN monthly_text_used INTEGER NOT NULL DEFAULT 0",
    ("client_billing", "monthly_ocr_limit"): f"ALTER TABLE client_billing ADD COLUMN monthly_ocr_limit INTEGER NOT NULL DEFAULT {PDF_MONTHLY_OCR_LIMIT_DEFAULT}",
    ("client_billing", "monthly_ocr_used"): "ALTER TABLE client_billing ADD COLUMN monthly_ocr_used INTEGER NOT NULL DEFAULT 0",
    ("client_billing", "quota_reset_date"): "ALTER TABLE client_billing ADD COLUMN quota_reset_date TEXT",
    ("client_billing", "ai_message_count"): "ALTER TABLE client_billing ADD COLUMN ai_message_count INTEGER NOT NULL DEFAULT 0",
    ("client_billing", "ai_message_reset_date"): "ALTER TABLE client_billing ADD COLUMN ai_message_reset_date TEXT",
    ("client_billing", "is_branding_banned"): "ALTER TABLE client_billing ADD COLUMN is_branding_banned INTEGER NOT NULL DEFAULT 0",
    ("client_billing", "gateway_customer_id"): "ALTER TABLE client_billing ADD COLUMN gateway_customer_id TEXT",
    ("client_billing", "gateway_subscription_id"): "ALTER TABLE client_billing ADD COLUMN gateway_subscription_id TEXT",
    ("client_billing", "last_transaction_id"): "ALTER TABLE client_billing ADD COLUMN last_transaction_id TEXT",
    ("client_billing", "payment_gateway_used"): "ALTER TABLE client_billing ADD COLUMN payment_gateway_used TEXT",
    ("users", "password_hash"): "ALTER TABLE users ADD COLUMN password_hash TEXT",
    ("users", "auth_revoked_after"): "ALTER TABLE users ADD COLUMN auth_revoked_after TEXT",
    ("users", "is_active"): "ALTER TABLE users ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1",
    ("users", "updated_at"): "ALTER TABLE users ADD COLUMN updated_at TEXT",
    ("users", "invite_id"): "ALTER TABLE users ADD COLUMN invite_id TEXT",
    ("users", "permissions"): "ALTER TABLE users ADD COLUMN permissions TEXT",
    ("users", "last_login_at"): "ALTER TABLE users ADD COLUMN last_login_at TEXT",
    ("client_billing", "is_manual_override"): "ALTER TABLE client_billing ADD COLUMN is_manual_override INTEGER NOT NULL DEFAULT 0",
    ("client_billing", "custom_limits"): "ALTER TABLE client_billing ADD COLUMN custom_limits TEXT",
    ("client_billing", "assigned_discount"): "ALTER TABLE client_billing ADD COLUMN assigned_discount TEXT",
    ("widget_preferences", "allowed_domains"): "ALTER TABLE widget_preferences ADD COLUMN allowed_domains TEXT",
    ("widget_preferences", "health_monitor_enabled"): "ALTER TABLE widget_preferences ADD COLUMN health_monitor_enabled INTEGER NOT NULL DEFAULT 0",
}

SAFE_TABLE_NAMES = {
    "clients",
    "leads",
    "clients_new",
    "knowledge_sources",
    "knowledge_chunks",
    "knowledge_crawl_jobs",
    "knowledge_summary",
    "dashboard_summary",
    "knowledge_activity_logs",
    "analytics_logs",
    "dashboard_audit_logs",
    "system_error_logs",
    "pricing_catalog",
    "app_runtime_settings",
    "business_profile",
    "business_profile_assets",
    "profile_history",
    "widget_preferences",
    "widget_uploads",
    "staff_invites",
    "whatsapp_accounts",
    "whatsapp_chat_settings",
    "client_billing",
    "cashfree_payments",
    "ai_usage_events",
    "users",
    "super_admins",
    "auth_token_denylist",
    "auth_refresh_tokens",
    "auth_failed_attempts",
    "auth_exchange_codes",
    "request_rate_limits",
    "persona_generation_cache",
    "activity_logs",
    "settings_audit_logs",
    "scheduled_tasks",
    "knowledge_base",
    "orders",
    "staff_login_events",
    "chat_session_assignments",
    "site_health_events",
}

TABLE_SCHEMA_INTROSPECTION_QUERIES = {
    table_name: f"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '{table_name}'"
    for table_name in SAFE_TABLE_NAMES
}

TABLE_COUNT_QUERIES = {
    table_name: f"SELECT COUNT(*) AS total FROM {table_name}"
    for table_name in SAFE_TABLE_NAMES
}


def _safe_table_name(table_name: str) -> str:
    if table_name not in SAFE_TABLE_NAMES:
        raise ValueError("Unsupported table name.")
    return table_name


def _digits_only(value: str | None) -> str:
    return "".join(character for character in str(value or "") if character.isdigit())


def _normalize_lead_status(value: str | None) -> str:
    normalized = sanitize_text(value, max_length=40) or "follow_up"
    normalized = normalized.strip().lower().replace(" ", "_")
    if normalized in {"followup", "follow-up"}:
        normalized = "follow_up"
    if normalized not in {"interested", "not_interested", "follow_up"}:
        return "follow_up"
    return normalized


def _parse_json_records(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if not isinstance(value, str) or not value.strip():
        return []
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return []
    return [item for item in parsed if isinstance(item, dict)] if isinstance(parsed, list) else []


def _merge_record_lists(
    existing_items: list[dict[str, Any]],
    incoming_items: list[dict[str, Any]],
    *,
    max_items: int,
) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in [*existing_items, *incoming_items]:
        payload = json.dumps(item, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        if payload in seen:
            continue
        seen.add(payload)
        merged.append(item)
    return merged[-max_items:]


async def _ensure_remote_client():
    global REMOTE_CLIENT
    if LOCAL_SQLITE_ENABLED:
        await _ensure_local_sqlite_connection()
        return None
    if REMOTE_CLIENT is not None:
        return REMOTE_CLIENT
    async with DB_INIT_LOCK:
        if LOCAL_SQLITE_ENABLED:
            await _ensure_local_sqlite_connection()
            return None
        if REMOTE_CLIENT is not None:
            return REMOTE_CLIENT
        if not TURSO_DATABASE_URL:
            raise DatabaseExecutionError("TURSO_DATABASE_URL is required when LOCAL_SQLITE_ENABLED is false.")
        if libsql_client is None:
            raise DatabaseExecutionError("libsql_client is required to connect to Turso.")
        REMOTE_CLIENT = libsql_client.create_client(
            TURSO_DATABASE_URL,
            auth_token=TURSO_AUTH_TOKEN or None,
        )
        return REMOTE_CLIENT


def _compact_query(query: str) -> str:
    return " ".join((query or "").split())


def _extract_remote_error_message(exc: Exception) -> str:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        text = str(current).strip()
        if text and text not in {"'result'", "result"}:
            return text
        response = getattr(current, "response", None)
        if isinstance(response, dict):
            error = response.get("error") or response.get("message") or response.get("detail")
            if error:
                return str(error).strip()
        current = current.__cause__ or current.__context__
    return "Remote database query failed."


async def _remote_execute(query: str, params: Sequence[Any] = ()):
    if LOCAL_SQLITE_ENABLED:
        return await _local_execute(query, params)
    remote_client = await _ensure_remote_client()
    started_at = datetime.now(timezone.utc)
    try:
        result = await asyncio.wait_for(remote_client.execute(query, list(params)), timeout=REMOTE_DB_TIMEOUT_SECONDS)
        duration_ms = max(int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000), 0)
        if duration_ms >= DB_SLOW_QUERY_THRESHOLD_MS:
            log_event(
                logger,
                logging.WARNING,
                "db_query_slow",
                backend="turso",
                duration_ms=duration_ms,
                query=_compact_query(query),
            )
        return result
    except Exception as exc:
        error_message = _extract_remote_error_message(exc)
        log_exception(
            logger,
            "db_query_failed",
            exc,
            backend="turso",
            query=_compact_query(query),
            params=scrub_sensitive_data(list(params), max_length=1000),
            error=scrub_sensitive_data(error_message, max_length=1000),
        )
        raise DatabaseExecutionError(error_message) from exc

async def fetch_one(query: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    result = await _remote_execute(query, params)
    if not result.rows:
        return None
    return result.rows[0].asdict()


async def fetch_all(query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    result = await _remote_execute(query, params)
    return [row.asdict() for row in result.rows]


async def execute(query: str, params: Sequence[Any] = ()) -> int:
    result = await _remote_execute(query, params)
    return int(result.last_insert_rowid or result.rows_affected or 0)


async def count_rows_for_table(table_name: str) -> int:
    safe_table_name = _safe_table_name(table_name)
    row = await fetch_one(TABLE_COUNT_QUERIES[safe_table_name], ())
    return int((row or {}).get("total") or 0)


async def _get_table_columns(table_name: str) -> set[str]:
    safe_table_name = _safe_table_name(table_name)
    row = await fetch_one(TABLE_SCHEMA_INTROSPECTION_QUERIES[safe_table_name], ())
    create_sql = str((row or {}).get("sql") or "")
    if not create_sql:
        return set()

    match = re.search(r"\((.*)\)", create_sql, flags=re.S)
    body = match.group(1) if match else create_sql
    columns: set[str] = set()
    for part in body.split(","):
        candidate = part.strip()
        if not candidate:
            continue
        upper_candidate = candidate.upper()
        if upper_candidate.startswith(("PRIMARY ", "FOREIGN ", "UNIQUE ", "CHECK ", "CONSTRAINT ")):
            continue
        column_match = re.match(r'^"?([A-Za-z_][A-Za-z0-9_]*)"?\s+', candidate)
        if column_match:
            columns.add(column_match.group(1))
    return columns


def normalize_phone_number(value: str | None) -> str | None:
    digits = "".join(character for character in (value or "") if character.isdigit())
    if not digits:
        return None
    if len(digits) == 10:
        return f"+91{digits}"
    if len(digits) == 12 and digits.startswith("91"):
        return f"+{digits}"
    if len(digits) >= 11:
        return f"+{digits}"
    return None


def _normalize_business_name(value: str) -> str:
    return sanitize_text(value, max_length=200) or "Business"


def _normalize_name(value: str | None) -> str:
    return sanitize_text(value, max_length=120) or "User"


def _normalize_text(value: str | None, *, max_length: int) -> str | None:
    normalized = sanitize_text(value, max_length=max_length)
    return normalized or None


def _normalize_owner_user_id(value: str | None, *, fallback_client_id: str | None = None) -> str:
    return sanitize_text(value or fallback_client_id, max_length=100) or sanitize_text(fallback_client_id, max_length=100) or ""


def _normalize_tone(value: str | None) -> str:
    tone = (value or "professional").strip().lower()
    if tone not in {"professional", "friendly", "humorous"}:
        return "professional"
    return tone


def _normalize_widget_color(value: str | None) -> str:
    candidate = (value or "").strip()
    if len(candidate) == 7 and candidate.startswith("#") and all(character in "0123456789abcdefABCDEF" for character in candidate[1:]):
        return candidate
    return "#007bff"


def _normalize_widget_mode(value: str | None) -> str:
    candidate = (value or "auto").strip().lower()
    if candidate not in {"auto", "custom"}:
        return "auto"
    return candidate


def _normalize_welcome_mode(value: str | None) -> str:
    candidate = (value or "smart").strip().lower()
    if candidate not in {"smart", "custom"}:
        return "smart"
    return candidate


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat()


def _parse_datetime(value: str | None) -> datetime | None:
    candidate = (value or "").strip()
    if not candidate:
        return None
    try:
        parsed = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _normalize_plan_code(value: str | None) -> str:
    candidate = (value or "").strip().lower()
    return PLAN_CODE_ALIASES.get(candidate, "trial")


def _normalize_allowed_domains(value: Any) -> list[str]:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                parsed_value = json.loads(stripped)
            except Exception:  # noqa: BLE001
                parsed_value = None
            if isinstance(parsed_value, list):
                raw_items = [str(item) for item in parsed_value]
            else:
                raw_items = re.split(r"[\n,]+", value)
        else:
            raw_items = re.split(r"[\n,]+", value)
    elif isinstance(value, (list, tuple, set)):
        raw_items = [str(item) for item in value]
    else:
        raw_items = []
        parsed_json = None
        if value:
            try:
                parsed_json = json.loads(str(value))
            except Exception:  # noqa: BLE001
                parsed_json = None
        if isinstance(parsed_json, list):
            raw_items = [str(item) for item in parsed_json]
    seen: set[str] = set()
    domains: list[str] = []
    for item in raw_items:
        candidate = (item or "").strip().lower()
        if not candidate:
            continue
        if "://" in candidate:
            try:
                candidate = (urlsplit(candidate).hostname or "").strip().lower()
            except ValueError:
                candidate = ""
        candidate = candidate.lstrip(".")
        if candidate.startswith("www."):
            candidate = candidate[4:]
        candidate = re.sub(r"[^a-z0-9.\-]", "", candidate)
        if not candidate or "." not in candidate or candidate in seen:
            continue
        seen.add(candidate)
        domains.append(candidate[:255])
    return domains


def _normalize_site_health_url(value: str | None) -> str:
    candidate = scrub_sensitive_data(value or "", max_length=1200).strip()
    if not candidate:
        return ""
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return ""
    if parts.scheme not in {"http", "https"}:
        return ""
    host = (parts.hostname or "").strip().lower()
    if not host:
        return ""
    path = parts.path or "/"
    normalized = f"{parts.scheme}://{host}{path}"
    return normalized[:1000]


def _normalize_site_health_path(value: str | None) -> str:
    safe_url = _normalize_site_health_url(value)
    if not safe_url:
        return "/"
    try:
        path = urlsplit(safe_url).path or "/"
    except ValueError:
        path = "/"
    return path[:500]


def _normalize_site_health_severity(value: str | None) -> str:
    candidate = sanitize_text(value, max_length=20) or ""
    lowered = candidate.lower()
    if lowered in {"critical", "warning", "info"}:
        return lowered
    return "warning"


def _normalize_site_health_browser(value: str | None) -> str | None:
    safe = sanitize_text(value, max_length=120) or None
    return safe


def _site_health_fingerprint(*, event_type: str, page_path: str, metric_name: str | None, script_url: str | None, line_number: int | None, message: str | None, browser_name: str | None, device_type: str | None) -> str:
    basis = "|".join(
        [
            event_type or "",
            page_path or "",
            metric_name or "",
            script_url or "",
            str(line_number or 0),
            scrub_sensitive_data(message or "", max_length=400),
            browser_name or "",
            device_type or "",
        ]
    )
    return hashlib.sha256(basis.encode("utf-8", errors="ignore")).hexdigest()


async def _ensure_column(table_name: str, column_name: str) -> None:
    statement = CLIENT_COLUMN_MIGRATIONS.get((table_name, column_name))
    if statement is None:
        raise ValueError(f"Unsupported migration target: {table_name}.{column_name}")
    existing_columns = await _get_table_columns(table_name)
    if column_name in existing_columns:
        return
    try:
        await execute(statement)
    except Exception:
        refreshed_columns = await _get_table_columns(table_name)
        if column_name in refreshed_columns:
            return
        raise


async def _table_has_column(table_name: str, column_name: str) -> bool:
    return column_name in await _get_table_columns(table_name)


async def _migrate_clients_schema() -> None:
    columns = await _get_table_columns("clients")
    if not columns:
        return

    if {"phone_number", "client_id", "business_name", "name", "m_pin_hash"}.issubset(columns) and "phone" not in columns:
        return

    phone_source = "phone_number" if "phone_number" in columns else "phone" if "phone" in columns else "NULL"
    client_id_source = "client_id" if "client_id" in columns else "''"
    business_name_source = "business_name" if "business_name" in columns else "'Business'"
    name_source = "name" if "name" in columns else "'User'"
    m_pin_source = "m_pin_hash" if "m_pin_hash" in columns else "''"
    email_source = "email" if "email" in columns else "NULL"
    password_source = "password_hash" if "password_hash" in columns else "NULL"
    telegram_source = "telegram_chat_id" if "telegram_chat_id" in columns else "NULL"
    prompt_source = "system_prompt" if "system_prompt" in columns else "'You are a helpful AI assistant.'"
    created_source = "created_at" if "created_at" in columns else "CURRENT_TIMESTAMP"
    subscription_source = "subscription_status" if "subscription_status" in columns else "'trial'"
    crm_source = "crm_webhook_url" if "crm_webhook_url" in columns else "NULL"
    sheets_source = "google_sheets_webhook_url" if "google_sheets_webhook_url" in columns else "NULL"
    widget_color_source = "widget_color" if "widget_color" in columns else "'#007bff'"
    welcome_source = "widget_welcome_msg" if "widget_welcome_msg" in columns else "NULL"
    tone_source = "tone" if "tone" in columns else "'professional'"
    guardrails_source = "guardrails" if "guardrails" in columns else "NULL"
    updated_source = "updated_at" if "updated_at" in columns else "CURRENT_TIMESTAMP"

    await execute("DROP TABLE IF EXISTS clients_new")
    await execute(
        """
        CREATE TABLE clients_new (
            phone_number TEXT PRIMARY KEY,
            client_id TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            business_name TEXT NOT NULL,
            m_pin_hash TEXT NOT NULL,
            email TEXT,
            password_hash TEXT,
            telegram_chat_id TEXT,
            system_prompt TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            subscription_status TEXT NOT NULL DEFAULT 'trial',
            crm_webhook_url TEXT,
            google_sheets_webhook_url TEXT,
            widget_color TEXT NOT NULL DEFAULT '#007bff',
            widget_welcome_msg TEXT,
            tone TEXT NOT NULL DEFAULT 'professional',
            guardrails TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        f"""
        INSERT INTO clients_new (
            phone_number,
            client_id,
            name,
            business_name,
            m_pin_hash,
            email,
            password_hash,
            telegram_chat_id,
            system_prompt,
            created_at,
            subscription_status,
            crm_webhook_url,
            google_sheets_webhook_url,
            widget_color,
            widget_welcome_msg,
            tone,
            guardrails,
            updated_at
        )
        SELECT
            COALESCE(NULLIF({phone_source}, ''), 'migrated_' || client_id),
            {client_id_source},
            COALESCE(NULLIF({name_source}, ''), 'User'),
            {business_name_source},
            COALESCE({m_pin_source}, ''),
            {email_source},
            {password_source},
            {telegram_source},
            {prompt_source},
            {created_source},
            {subscription_source},
            {crm_source},
            {sheets_source},
            {widget_color_source},
            {welcome_source},
            {tone_source},
            {guardrails_source},
            {updated_source}
        FROM clients
        """
    )
    await execute("DROP TABLE clients")
    await execute("ALTER TABLE clients_new RENAME TO clients")


async def init_db() -> None:
    log_event(
        logger,
        logging.INFO,
        "db_init_started",
        backend="sqlite" if LOCAL_SQLITE_ENABLED else "turso",
        local_sqlite_enabled=LOCAL_SQLITE_ENABLED,
    )
    remote_client = await _ensure_remote_client()
    await execute(
        """
        CREATE TABLE IF NOT EXISTS clients (
            phone_number TEXT PRIMARY KEY,
            client_id TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            business_name TEXT NOT NULL,
            m_pin_hash TEXT NOT NULL,
            email TEXT,
            password_hash TEXT,
            telegram_chat_id TEXT,
            system_prompt TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            subscription_status TEXT NOT NULL DEFAULT 'trial',
            crm_webhook_url TEXT,
            google_sheets_webhook_url TEXT,
            widget_color TEXT NOT NULL DEFAULT '#007bff',
            widget_welcome_msg TEXT,
            tone TEXT NOT NULL DEFAULT 'professional',
            guardrails TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            auth_revoked_after TEXT
        )
        """
    )
    if remote_client is None:
        await _migrate_clients_schema()
    await _ensure_column("clients", "name")
    await _ensure_column("clients", "email")
    await _ensure_column("clients", "password_hash")
    await _ensure_column("clients", "phone_number")
    await _ensure_column("clients", "m_pin_hash")
    await _ensure_column("clients", "created_at")
    await _ensure_column("clients", "subscription_status")
    await _ensure_column("clients", "crm_webhook_url")
    await _ensure_column("clients", "google_sheets_webhook_url")
    await _ensure_column("clients", "widget_color")
    await _ensure_column("clients", "widget_welcome_msg")
    await _ensure_column("clients", "tone")
    await _ensure_column("clients", "guardrails")
    await _ensure_column("clients", "updated_at")
    await _ensure_column("clients", "auth_revoked_after")
    await execute(
        """
        CREATE TABLE IF NOT EXISTS leads (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            user_name TEXT,
            user_phone TEXT,
            intent_summary TEXT,
            chat_history_dump TEXT NOT NULL,
            visitor_journey TEXT,
            lead_status TEXT NOT NULL DEFAULT 'follow_up',
            admin_notes TEXT,
            current_page TEXT,
            client_ip TEXT,
            browser_name TEXT,
            os_name TEXT,
            geo_location TEXT,
            time_on_site_seconds INTEGER,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(client_id, session_id),
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await _ensure_column("leads", "visitor_journey")
    await _ensure_column("leads", "lead_status")
    await _ensure_column("leads", "admin_notes")
    await _ensure_column("leads", "current_page")
    await _ensure_column("leads", "client_ip")
    await _ensure_column("leads", "browser_name")
    await _ensure_column("leads", "os_name")
    await _ensure_column("leads", "geo_location")
    await _ensure_column("leads", "time_on_site_seconds")
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_sources (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            source_type TEXT NOT NULL,
            source_label TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_chunks (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            source_url TEXT,
            source_type TEXT NOT NULL DEFAULT 'manual',
            chunk_text TEXT NOT NULL,
            chunk_hash TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await _ensure_column("knowledge_chunks", "sop_title")
    await _ensure_column("knowledge_chunks", "sop_category")
    await _ensure_column("knowledge_chunks", "sop_priority")
    await _ensure_column("knowledge_chunks", "sop_expires_at")
    await _ensure_column("knowledge_chunks", "archived_at")
    await _ensure_column("knowledge_chunks", "chunk_hash")
    await execute(
        """
        CREATE INDEX IF NOT EXISTS idx_knowledge_chunks_client_created_at
        ON knowledge_chunks (client_id, created_at DESC)
        """
    )
    await execute(
        """
        CREATE INDEX IF NOT EXISTS idx_knowledge_chunks_client_source_created_at
        ON knowledge_chunks (client_id, source_url, created_at DESC)
        """
    )
    await execute(
        """
        CREATE INDEX IF NOT EXISTS idx_knowledge_chunks_client_source_type_created_at
        ON knowledge_chunks (client_id, source_type, created_at DESC)
        """
    )
    await execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_knowledge_chunks_client_chunk_hash_unique
        ON knowledge_chunks (client_id, chunk_hash)
        WHERE chunk_hash IS NOT NULL AND trim(chunk_hash) <> ''
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_crawl_jobs (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            source_url TEXT NOT NULL,
            status TEXT NOT NULL,
            summary TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_summary (
            client_id TEXT PRIMARY KEY,
            scanned_websites INTEGER NOT NULL DEFAULT 0,
            uploaded_files INTEGER NOT NULL DEFAULT 0,
            manual_entries INTEGER NOT NULL DEFAULT 0,
            internal_sops INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS dashboard_summary (
            client_id TEXT PRIMARY KEY,
            total_leads INTEGER NOT NULL DEFAULT 0,
            active_sessions INTEGER NOT NULL DEFAULT 0,
            knowledge_sources INTEGER NOT NULL DEFAULT 0,
            conversion_rate INTEGER NOT NULL DEFAULT 0,
            recent_leads_json TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_activity_logs (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            activity_type TEXT NOT NULL,
            source_label TEXT,
            body TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS dashboard_audit_logs (
            id TEXT PRIMARY KEY,
            client_id TEXT,
            event_type TEXT NOT NULL,
            severity TEXT NOT NULL DEFAULT 'warn',
            fingerprint TEXT,
            note TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS system_error_logs (
            id TEXT PRIMARY KEY,
            severity TEXT NOT NULL DEFAULT 'critical',
            error_type TEXT,
            root_cause TEXT NOT NULL,
            file_path TEXT,
            line_number INTEGER,
            stack_trace TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            request_path TEXT,
            request_method TEXT,
            request_id TEXT,
            actor_scope TEXT,
            actor_id TEXT,
            metadata_json TEXT,
            occurrence_count INTEGER NOT NULL DEFAULT 1,
            first_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            resolved_at TEXT
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS pricing_catalog (
            catalog_key TEXT PRIMARY KEY,
            catalog_json TEXT NOT NULL,
            updated_by TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS app_runtime_settings (
            setting_key TEXT PRIMARY KEY,
            setting_value TEXT NOT NULL,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS analytics_logs (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            ip_address TEXT,
            url TEXT NOT NULL,
            path TEXT,
            referrer TEXT,
            user_agent TEXT,
            page_title TEXT,
            host TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS business_profile (
            client_id TEXT PRIMARY KEY,
            owner_user_id TEXT,
            admin_name TEXT,
            whatsapp_number TEXT,
            office_address TEXT,
            support_email TEXT,
            bank_account_number TEXT,
            ifsc_code TEXT,
            bank_name TEXT,
            upi_id TEXT,
            qr_image_url TEXT,
            logo_image_url TEXT,
            brand_display_name TEXT,
            favicon_image_url TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS business_profile_assets (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            owner_user_id TEXT,
            asset_url TEXT NOT NULL,
            asset_type TEXT NOT NULL,
            content_type TEXT NOT NULL,
            original_name TEXT,
            description TEXT,
            extracted_text TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS profile_history (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            owner_user_id TEXT,
            changed_by_user_id TEXT,
            change_reason TEXT,
            snapshot_json TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS widget_preferences (
            client_id TEXT PRIMARY KEY,
            teaser_mode TEXT NOT NULL DEFAULT 'auto',
            teaser_title TEXT,
            teaser_text TEXT,
            welcome_mode TEXT NOT NULL DEFAULT 'smart',
            allowed_domains TEXT,
            health_monitor_enabled INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS widget_uploads (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            asset_url TEXT NOT NULL,
            asset_type TEXT NOT NULL,
            original_name TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS site_health_events (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            page_url TEXT NOT NULL,
            page_path TEXT NOT NULL,
            event_type TEXT NOT NULL,
            severity TEXT NOT NULL DEFAULT 'warning',
            metric_name TEXT,
            metric_value REAL,
            metric_unit TEXT,
            browser_name TEXT,
            device_type TEXT,
            script_url TEXT,
            line_number INTEGER,
            column_number INTEGER,
            message TEXT,
            stack_trace TEXT,
            fingerprint TEXT NOT NULL,
            anonymized_ip TEXT,
            metadata_json TEXT,
            first_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            occurrence_count INTEGER NOT NULL DEFAULT 1,
            resolved_at TEXT,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute("CREATE INDEX IF NOT EXISTS idx_site_health_events_client_last_seen ON site_health_events (client_id, last_seen_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_site_health_events_client_page ON site_health_events (client_id, page_path)")
    await execute("CREATE INDEX IF NOT EXISTS idx_site_health_events_client_fingerprint ON site_health_events (client_id, fingerprint)")
    await execute(
        """
        CREATE TABLE IF NOT EXISTS whatsapp_accounts (
            client_id TEXT PRIMARY KEY,
            connection_status TEXT NOT NULL DEFAULT 'disconnected',
            connected_phone TEXT,
            qr_available INTEGER NOT NULL DEFAULT 0,
            last_qr_at TEXT,
            last_error TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS whatsapp_chat_settings (
            client_id TEXT NOT NULL,
            phone_number TEXT NOT NULL,
            is_ai_active INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (client_id, phone_number),
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await _ensure_column("whatsapp_accounts", "connection_status")
    await _ensure_column("whatsapp_accounts", "connected_phone")
    await _ensure_column("whatsapp_accounts", "qr_available")
    await _ensure_column("whatsapp_accounts", "last_qr_at")
    await _ensure_column("whatsapp_accounts", "last_error")
    await _ensure_column("whatsapp_accounts", "updated_at")
    await _ensure_column("business_profile", "owner_user_id")
    await _ensure_column("business_profile", "brand_display_name")
    await _ensure_column("business_profile", "favicon_image_url")
    await _ensure_column("business_profile_assets", "owner_user_id")
    await _ensure_column("profile_history", "owner_user_id")
    await _ensure_column("profile_history", "changed_by_user_id")
    await _ensure_column("profile_history", "change_reason")
    await _ensure_column("profile_history", "snapshot_json")
    await _ensure_column("widget_preferences", "allowed_domains")
    await _ensure_column("widget_preferences", "health_monitor_enabled")
    await execute("UPDATE business_profile SET owner_user_id = client_id WHERE owner_user_id IS NULL OR owner_user_id = ''")
    await execute("UPDATE business_profile_assets SET owner_user_id = client_id WHERE owner_user_id IS NULL OR owner_user_id = ''")
    await execute(
        """
        CREATE TABLE IF NOT EXISTS client_billing (
            client_id TEXT PRIMARY KEY,
            plan_code TEXT NOT NULL DEFAULT 'trial',
            billing_status TEXT NOT NULL DEFAULT 'trial_active',
            subscription_term_months INTEGER NOT NULL DEFAULT 0,
            trial_started_at TEXT,
            trial_ends_at TEXT,
            current_period_start TEXT,
            current_period_end TEXT,
            monthly_text_limit INTEGER NOT NULL DEFAULT 50,
            monthly_text_used INTEGER NOT NULL DEFAULT 0,
            monthly_ocr_limit INTEGER NOT NULL DEFAULT 10,
            monthly_ocr_used INTEGER NOT NULL DEFAULT 0,
            quota_reset_date TEXT,
            ai_message_count INTEGER NOT NULL DEFAULT 0,
            ai_message_reset_date TEXT,
            is_branding_banned INTEGER NOT NULL DEFAULT 0,
            payment_required INTEGER NOT NULL DEFAULT 0,
            access_blocked INTEGER NOT NULL DEFAULT 0,
            blocked_reason TEXT,
            approved_months INTEGER NOT NULL DEFAULT 0,
            last_payment_at TEXT,
            gateway_customer_id TEXT,
            gateway_subscription_id TEXT,
            last_transaction_id TEXT,
            payment_gateway_used TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await _ensure_column("client_billing", "monthly_text_limit")
    await _ensure_column("client_billing", "monthly_text_used")
    await _ensure_column("client_billing", "monthly_ocr_limit")
    await _ensure_column("client_billing", "monthly_ocr_used")
    await _ensure_column("client_billing", "quota_reset_date")
    await _ensure_column("client_billing", "ai_message_count")
    await _ensure_column("client_billing", "ai_message_reset_date")
    await _ensure_column("client_billing", "is_branding_banned")
    await _ensure_column("client_billing", "gateway_customer_id")
    await _ensure_column("client_billing", "gateway_subscription_id")
    await _ensure_column("client_billing", "last_transaction_id")
    await _ensure_column("client_billing", "payment_gateway_used")
    await _ensure_column("client_billing", "subscription_term_months")
    await _ensure_column("client_billing", "is_manual_override")
    await _ensure_column("client_billing", "custom_limits")
    await _ensure_column("client_billing", "assigned_discount")
    reset_default_iso = _to_iso(_utc_now() + timedelta(days=PDF_QUOTA_RESET_DAYS))
    ai_reset_default_iso = _to_iso(_utc_now() + timedelta(days=AI_MESSAGE_RESET_DAYS))
    await execute(
        """
        UPDATE client_billing
        SET quota_reset_date = COALESCE(quota_reset_date, ?),
            subscription_term_months = COALESCE(subscription_term_months, 0),
            monthly_text_limit = COALESCE(monthly_text_limit, ?),
            monthly_text_used = COALESCE(monthly_text_used, 0),
            monthly_ocr_limit = COALESCE(monthly_ocr_limit, ?),
            monthly_ocr_used = COALESCE(monthly_ocr_used, 0),
            ai_message_count = COALESCE(ai_message_count, 0),
            ai_message_reset_date = COALESCE(ai_message_reset_date, ?),
            is_branding_banned = COALESCE(is_branding_banned, 0)
        """,
        (reset_default_iso, PDF_MONTHLY_TEXT_LIMIT_DEFAULT, PDF_MONTHLY_OCR_LIMIT_DEFAULT, ai_reset_default_iso),
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS cashfree_payments (
            id TEXT PRIMARY KEY,
            cf_order_id TEXT NOT NULL UNIQUE,
            client_id TEXT NOT NULL,
            plan_tier TEXT NOT NULL,
            order_amount INTEGER NOT NULL,
            payment_source TEXT NOT NULL DEFAULT 'cashfree',
            paid_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS ai_usage_events (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            actor_user_id TEXT,
            provider TEXT NOT NULL,
            model_name TEXT NOT NULL,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (actor_user_id) REFERENCES users (id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            role TEXT NOT NULL,
            name TEXT NOT NULL,
            email TEXT,
            password_hash TEXT,
            auth_revoked_after TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            invite_id TEXT,
            permissions TEXT,
            last_login_at TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS staff_invites (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            invited_by_user_id TEXT,
            email TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'staff',
            invite_token TEXT NOT NULL UNIQUE,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            expires_at TEXT NOT NULL,
            accepted_at TEXT,
            revoked_at TEXT,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS staff_login_events (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            actor_role TEXT NOT NULL DEFAULT 'staff',
            email TEXT,
            ip_address TEXT,
            user_agent TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS chat_session_assignments (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            assigned_staff_id TEXT,
            assigned_staff_name TEXT,
            assigned_by_actor_id TEXT,
            assigned_at TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(client_id, session_id),
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (assigned_staff_id) REFERENCES users (id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS super_admins (
            id TEXT PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            password_hash TEXT NOT NULL,
            name TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS auth_token_denylist (
            jti TEXT PRIMARY KEY,
            token_type TEXT NOT NULL,
            client_id TEXT,
            expires_at TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS auth_refresh_tokens (
            jti TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            family_id TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            replaced_by_jti TEXT,
            revoked_at TEXT,
            revoke_reason TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_used_at TEXT,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS auth_failed_attempts (
            scope_key TEXT PRIMARY KEY,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            window_expires_at TEXT NOT NULL,
            locked_until TEXT,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS auth_exchange_codes (
            code TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            access_token TEXT NOT NULL,
            refresh_token TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            used_at TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS request_rate_limits (
            scope_key TEXT PRIMARY KEY,
            hit_count INTEGER NOT NULL DEFAULT 0,
            window_expires_at TEXT NOT NULL,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS persona_generation_cache (
            normalized_domain TEXT PRIMARY KEY,
            source_url TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            generated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS activity_logs (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            lead_id TEXT NOT NULL,
            action_type TEXT NOT NULL,
            note TEXT,
            timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (lead_id) REFERENCES leads (id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS settings_audit_logs (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            action_type TEXT NOT NULL,
            actor_label TEXT,
            note TEXT,
            timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS scheduled_tasks (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            lead_id TEXT NOT NULL,
            task_type TEXT NOT NULL,
            scheduled_time TEXT NOT NULL,
            is_completed INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (lead_id) REFERENCES leads (id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_base (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            url TEXT NOT NULL,
            type TEXT NOT NULL,
            extracted_data TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1,
            last_crawled TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(client_id, url),
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    await execute(
        """
        CREATE TABLE IF NOT EXISTS orders (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            lead_id TEXT,
            product_details TEXT NOT NULL,
            total_amount REAL,
            payment_status TEXT NOT NULL DEFAULT 'Pending',
            order_status TEXT NOT NULL DEFAULT 'Active',
            invoice_pdf_url TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id),
            FOREIGN KEY (lead_id) REFERENCES leads (id)
        )
        """
    )
    await ensure_super_admin_account(
        email=DEFAULT_SUPER_ADMIN_EMAIL,
        password=DEFAULT_SUPER_ADMIN_PASSWORD,
        name=DEFAULT_SUPER_ADMIN_NAME,
    )
    await ensure_local_development_seed_data()
    await ensure_client_uniqueness_constraints()
    await ensure_auth_security_indexes()
    await execute("CREATE INDEX IF NOT EXISTS idx_analytics_logs_client_created ON analytics_logs(client_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_analytics_logs_client_session_created ON analytics_logs(client_id, session_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_ai_usage_events_created_at ON ai_usage_events(created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_ai_usage_events_client_created_at ON ai_usage_events(client_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_ai_usage_events_actor_created_at ON ai_usage_events(actor_user_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_leads_client_active_updated_created ON leads(client_id, is_active, updated_at DESC, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_leads_client_created_at ON leads(client_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_knowledge_sources_client_type ON knowledge_sources(client_id, source_type)")
    await execute("CREATE INDEX IF NOT EXISTS idx_dashboard_summary_updated_at ON dashboard_summary(updated_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_dashboard_audit_logs_client_created ON dashboard_audit_logs(client_id, created_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_system_error_logs_last_seen ON system_error_logs(last_seen_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_system_error_logs_active ON system_error_logs(resolved_at, severity, last_seen_at DESC)")
    await execute("CREATE INDEX IF NOT EXISTS idx_system_error_logs_fingerprint ON system_error_logs(fingerprint, resolved_at)")
    await ensure_pricing_catalog()
    log_event(
        logger,
        logging.INFO,
        "db_init_completed",
        backend="sqlite" if LOCAL_SQLITE_ENABLED else "turso",
        local_sqlite_enabled=LOCAL_SQLITE_ENABLED,
    )


async def create_client(
    phone_number: str | None,
    business_name: str,
    name: str,
    m_pin_hash: str,
    email: str | None = None,
    password_hash: str | None = None,
    telegram_chat_id: str | None = None,
) -> dict[str, Any]:
    client_id = str(uuid.uuid4())
    normalized_phone_number = normalize_phone_number(phone_number) if phone_number else None
    if not normalized_phone_number:
        normalized_phone_number = f"email:{client_id}"
    normalized_business_name = _normalize_business_name(business_name)
    normalized_name = _normalize_name(name)
    default_prompt = (
        f"You are the AI sales assistant for {normalized_business_name}. "
        "Answer clearly, stay helpful, and try to collect the visitor's name and phone number "
        "when it is natural and relevant."
    )
    columns = await _get_table_columns("clients")
    phone_column = "phone_number" if "phone_number" in columns else "phone" if "phone" in columns else "phone_number"

    insert_values: list[tuple[str, Any]] = [
        (phone_column, normalized_phone_number),
        ("client_id", client_id),
        ("name", normalized_name),
        ("business_name", normalized_business_name),
    ]

    if "m_pin_hash" in columns:
        insert_values.append(("m_pin_hash", m_pin_hash))
    if "email" in columns:
        insert_values.append(("email", _normalize_text(email, max_length=255)))
    if "password_hash" in columns:
        insert_values.append(("password_hash", _normalize_text(password_hash, max_length=255)))
    if "telegram_chat_id" in columns:
        insert_values.append(("telegram_chat_id", _normalize_text(telegram_chat_id, max_length=100)))
    if "system_prompt" in columns:
        insert_values.append(("system_prompt", default_prompt))
    if "subscription_status" in columns:
        insert_values.append(("subscription_status", "trial"))
    if "widget_color" in columns:
        insert_values.append(("widget_color", "#007bff"))
    if "widget_welcome_msg" in columns:
        insert_values.append(("widget_welcome_msg", f"Hi, welcome to {normalized_business_name}. How can I help you today?"))
    if "tone" in columns:
        insert_values.append(("tone", "professional"))
    if "guardrails" in columns:
        insert_values.append(("guardrails", "Do not fabricate pricing, policies, or competitor claims."))
    if "updated_at" in columns:
        insert_values.append(("updated_at", datetime.now(timezone.utc).replace(microsecond=0).isoformat()))

    insert_columns = ",\n            ".join(column for column, _ in insert_values)
    placeholders = ", ".join("?" for _ in insert_values)
    await execute(
        f"""
        INSERT INTO clients (
            {insert_columns}
        )
        VALUES ({placeholders})
        """,
        tuple(value for _, value in insert_values),
    )
    client = await get_client_by_id(client_id)
    if client is None:
        raise ValueError("Unable to create client.")
    try:
        await ensure_client_billing(client["client_id"])
    except Exception:
        logger.exception("Client billing bootstrap failed right after create_client for %s", client["client_id"])
    return client


async def ensure_local_development_seed_data() -> None:
    if not LOCAL_SQLITE_ENABLED or not IS_DEVELOPMENT_ENV:
        return

    admin_email = DEFAULT_SUPER_ADMIN_EMAIL or DEV_LOCAL_SUPER_ADMIN_EMAIL
    admin_password = DEFAULT_SUPER_ADMIN_PASSWORD or DEV_LOCAL_SUPER_ADMIN_PASSWORD
    admin_name = DEFAULT_SUPER_ADMIN_NAME or DEV_LOCAL_SUPER_ADMIN_NAME
    await ensure_super_admin_account(admin_email, admin_password, admin_name)

    client = await get_client_by_email(DEV_LOCAL_CLIENT_EMAIL)
    if client is None:
        client = await create_client(
            DEV_LOCAL_CLIENT_PHONE,
            DEV_LOCAL_CLIENT_BUSINESS,
            DEV_LOCAL_CLIENT_NAME,
            SUPER_ADMIN_PASSWORD_CONTEXT.hash(DEV_LOCAL_CLIENT_MPIN),
            email=DEV_LOCAL_CLIENT_EMAIL,
            password_hash=SUPER_ADMIN_PASSWORD_CONTEXT.hash(DEV_LOCAL_CLIENT_PASSWORD),
        )
    if client:
        await ensure_client_billing(str(client.get("client_id") or ""))


async def get_client_by_phone_number(phone_number: str) -> dict[str, Any] | None:
    normalized = normalize_phone_number(phone_number)
    if not normalized:
        return None
    columns = await _get_table_columns("clients")
    if not columns:
        return None

    last_ten_digits = normalized[-10:]
    candidates = [
        normalized,
        last_ten_digits,
        f"91{last_ten_digits}",
        f"+91{last_ten_digits}",
    ]
    seen: set[str] = set()
    deduped_candidates = []
    for candidate in candidates:
        cleaned = (candidate or "").strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            deduped_candidates.append(cleaned)

    params: list[str] = []
    normalized_last_ten = last_ten_digits
    padded_candidates = [*deduped_candidates[:4], "", "", "", ""]
    padded_candidates = padded_candidates[:4]
    if "phone_number" in columns and "phone" in columns:
        params.extend(
            [
                *padded_candidates,
                *padded_candidates,
                normalized_last_ten,
                normalized_last_ten,
            ]
        )
        query = """
        SELECT *
        FROM clients
        WHERE phone_number IN (?, ?, ?, ?)
           OR phone IN (?, ?, ?, ?)
           OR substr(replace(replace(replace(phone_number, '+', ''), ' ', ''), '-', ''), -10) = ?
           OR substr(replace(replace(replace(phone, '+', ''), ' ', ''), '-', ''), -10) = ?
        """
    elif "phone_number" in columns:
        params.extend([*padded_candidates, normalized_last_ten])
        query = """
        SELECT *
        FROM clients
        WHERE phone_number IN (?, ?, ?, ?)
           OR substr(replace(replace(replace(phone_number, '+', ''), ' ', ''), '-', ''), -10) = ?
        """
    elif "phone" in columns:
        params.extend([*padded_candidates, normalized_last_ten])
        query = """
        SELECT *
        FROM clients
        WHERE phone IN (?, ?, ?, ?)
           OR substr(replace(replace(replace(phone, '+', ''), ' ', ''), '-', ''), -10) = ?
        """
    else:
        return None
    rows = await fetch_all(query, tuple(params))
    if not rows:
        return None

    def _score(row: dict[str, Any]) -> tuple[int, int, str]:
        row_phone = str(row.get("phone_number") or row.get("phone") or "").strip()
        normalized_row_phone = normalize_phone_number(row_phone) or ""
        exact_match = 0 if row_phone in deduped_candidates or normalized_row_phone == normalized else 1
        last_ten_match = 0 if normalized_row_phone[-10:] == normalized_last_ten else 1
        placeholder_penalty = 1 if row_phone.startswith("email:") else 0
        created_at = str(row.get("created_at") or "")
        return (exact_match + last_ten_match + placeholder_penalty, placeholder_penalty, created_at)

    rows.sort(key=_score)
    return rows[0]


async def get_client_by_email(email: str) -> dict[str, Any] | None:
    normalized_email = _normalize_text((email or "").strip().lower(), max_length=255)
    if not normalized_email:
        return None
    return await fetch_one("SELECT * FROM clients WHERE lower(email) = ?", (normalized_email,))


async def get_client_by_id(client_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM clients WHERE client_id = ?", (client_id,))


async def get_client_billing(client_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM client_billing WHERE client_id = ?", (client_id,))


def get_plan_leads_limit(plan_code: str | None) -> int:
    normalized = _normalize_plan_code(plan_code)
    if normalized == "starter":
        return 50
    if normalized == "basic":
        return 150
    if normalized == "pro":
        return 500
    if normalized == "scale":
        return 2000
    return 0


def get_plan_ai_message_limit(plan_code: str | None) -> int:
    normalized = _normalize_plan_code(plan_code)
    if normalized in {"trial", "starter"}:
        return 100
    if normalized == "basic":
        return 500
    if normalized == "pro":
        return 2000
    if normalized == "scale":
        return 5000
    return 0


def get_plan_deepsight_history_days(plan_code: str | None) -> int:
    normalized = _normalize_plan_code(plan_code)
    if normalized in {"trial", "starter"}:
        return 3
    if normalized == "basic":
        return 7
    if normalized == "pro":
        return 30
    if normalized == "scale":
        return 90
    return 0


def plan_has_live_realtime_view(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"pro", "scale"}


def plan_has_seo_scanner(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"pro", "scale"}


def get_plan_website_link_limit(plan_code: str | None) -> int:
    normalized = _normalize_plan_code(plan_code)
    if normalized in {"trial", "starter"}:
        return 1
    if normalized == "basic":
        return 3
    if normalized == "pro":
        return 10
    if normalized == "scale":
        return 50
    return 0


def get_plan_pdf_limit(plan_code: str | None) -> int:
    normalized = _normalize_plan_code(plan_code)
    if normalized in {"trial", "starter"}:
        return 1
    if normalized == "basic":
        return 1
    if normalized == "pro":
        return 5
    if normalized == "scale":
        return 50
    return 0


def get_plan_knowledge_source_limit(plan_code: str | None) -> int:
    return get_plan_website_link_limit(plan_code)


def plan_has_live_chat_takeover(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"basic", "pro", "scale"}


def plan_has_crm_integrations(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"pro", "scale"}


def get_plan_team_seat_limit(plan_code: str | None) -> int | None:
    normalized = _normalize_plan_code(plan_code)
    if normalized in {"trial", "starter"}:
        return 1
    if normalized == "basic":
        return 1
    if normalized == "pro":
        return 3
    if normalized == "scale":
        return None
    return 1


def plan_allows_custom_brand_name(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"pro", "scale"}


def plan_allows_custom_logo(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"pro", "scale"}


def plan_allows_custom_favicon(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) == "scale"


def plan_requires_trendingai_watermark(plan_code: str | None) -> bool:
    return _normalize_plan_code(plan_code) in {"trial", "starter", "basic", "pro"}


def _normalize_staff_permissions(value: Any) -> dict[str, bool]:
    parsed: dict[str, Any] = {}
    if isinstance(value, str) and value.strip():
        try:
            decoded = json.loads(value)
            if isinstance(decoded, dict):
                parsed = decoded
        except (TypeError, ValueError):
            parsed = {}
    elif isinstance(value, dict):
        parsed = value
    normalized = {key: bool(parsed.get(key, default)) for key, default in STAFF_DEFAULT_PERMISSIONS.items()}
    if normalized["live_chat_only"]:
        normalized["access_live_chat"] = True
    return normalized


def get_staff_permissions(value: Any) -> dict[str, bool]:
    return _normalize_staff_permissions(value)


def _normalize_custom_limits(value: Any) -> dict[str, Any]:
    if isinstance(value, str) and value.strip():
        try:
            decoded = json.loads(value)
            if isinstance(decoded, dict):
                value = decoded
        except (TypeError, ValueError):
            value = {}
    if not isinstance(value, dict):
        return {}
    normalized: dict[str, Any] = {}
    for key in (
        "ai_message_limit",
        "knowledge_website_limit",
        "knowledge_pdf_limit",
        "deepsight_history_days",
        "team_seat_limit",
        "daily_ai_token_limit",
        "daily_ai_user_token_limit",
    ):
        if key in value:
            try:
                normalized[key] = max(0, int(value.get(key) or 0))
            except (TypeError, ValueError):
                continue
    for key in (
        "allow_live_realtime_view",
        "allow_seo_scanner",
        "allow_live_chat_takeover",
        "allow_crm_integrations",
        "allow_webhooks",
        "allow_api_integrations",
        "allow_custom_brand_name",
        "allow_custom_logo",
        "allow_custom_favicon",
        "lifetime_access",
        "bypass_persona_generation_limit",
    ):
        if key in value:
            normalized[key] = bool(value.get(key))
    return normalized


def _normalize_assigned_discount(value: Any) -> dict[str, Any]:
    if isinstance(value, str) and value.strip():
        try:
            decoded = json.loads(value)
            if isinstance(decoded, dict):
                value = decoded
        except (TypeError, ValueError):
            value = {}
    if not isinstance(value, dict):
        return {}
    normalized: dict[str, Any] = {
        "enabled": bool(value.get("enabled")),
        "duration_months": max(1, int(value.get("duration_months") or 1)),
        "type": "percent" if str(value.get("type") or "").strip().lower() == "percent" else "flat",
        "value": max(0, int(value.get("value") or 0)),
        "label": sanitize_text(value.get("label"), max_length=120) or "",
    }
    return normalized


def _sanitize_pricing_catalog_text(value: Any, *, max_length: int = 220) -> str:
    return sanitize_text(value, max_length=max_length) or ""


def _normalize_pricing_catalog(payload: dict[str, Any] | None) -> dict[str, Any]:
    source = payload if isinstance(payload, dict) else {}
    default_plans = DEFAULT_PRICING_CATALOG["plans"]
    default_rows = DEFAULT_PRICING_CATALOG["feature_rows"]
    plan_codes = [str(item["code"]) for item in default_plans]

    incoming_plan_map = {
        _sanitize_pricing_catalog_text(item.get("code"), max_length=40): item
        for item in (source.get("plans") if isinstance(source.get("plans"), list) else [])
        if isinstance(item, dict)
    }
    plans: list[dict[str, Any]] = []
    for default_plan in default_plans:
        incoming_plan = incoming_plan_map.get(default_plan["code"], {})
        plans.append(
            {
                "code": default_plan["code"],
                "name": _sanitize_pricing_catalog_text(incoming_plan.get("name") or default_plan["name"], max_length=60) or default_plan["name"],
                "price_inr": max(0, int(incoming_plan.get("price_inr") or default_plan["price_inr"])),
                "period_label": _sanitize_pricing_catalog_text(incoming_plan.get("period_label") or default_plan["period_label"], max_length=40) or default_plan["period_label"],
                "badge": _sanitize_pricing_catalog_text(incoming_plan.get("badge") or default_plan.get("badge"), max_length=60),
                "description": _sanitize_pricing_catalog_text(incoming_plan.get("description") or default_plan["description"], max_length=220) or default_plan["description"],
                "cta_label": _sanitize_pricing_catalog_text(incoming_plan.get("cta_label") or default_plan["cta_label"], max_length=60) or default_plan["cta_label"],
                "checkout_enabled": bool(incoming_plan.get("checkout_enabled", default_plan.get("checkout_enabled", True))),
                "highlighted": bool(incoming_plan.get("highlighted", default_plan.get("highlighted", False))),
            }
        )

    incoming_row_map = {
        _sanitize_pricing_catalog_text(item.get("label"), max_length=120): item
        for item in (source.get("feature_rows") if isinstance(source.get("feature_rows"), list) else [])
        if isinstance(item, dict)
    }
    feature_rows: list[dict[str, Any]] = []
    for default_row in default_rows:
        incoming_row = incoming_row_map.get(default_row["label"], {})
        incoming_values = incoming_row.get("values") if isinstance(incoming_row.get("values"), dict) else {}
        normalized_values = {
            code: _sanitize_pricing_catalog_text(incoming_values.get(code) or default_row["values"].get(code), max_length=120)
            or default_row["values"].get(code, "")
            for code in plan_codes
        }
        if default_row["label"] == "TrendingAI Watermark":
            normalized_values = dict(default_row["values"])
        feature_rows.append(
            {
                "label": _sanitize_pricing_catalog_text(incoming_row.get("label") or default_row["label"], max_length=120) or default_row["label"],
                "values": normalized_values,
            }
        )

    default_global_discounts = DEFAULT_PRICING_CATALOG.get("global_discounts") if isinstance(DEFAULT_PRICING_CATALOG.get("global_discounts"), dict) else {}
    incoming_global_discounts = source.get("global_discounts") if isinstance(source.get("global_discounts"), dict) else {}
    normalized_global_discounts: dict[str, dict[str, Any]] = {}
    for duration_key, fallback in default_global_discounts.items():
        incoming_discount = incoming_global_discounts.get(duration_key) if isinstance(incoming_global_discounts.get(duration_key), dict) else {}
        normalized_global_discounts[str(duration_key)] = _normalize_assigned_discount({**fallback, **incoming_discount})

    return {
        "plans": plans,
        "feature_rows": feature_rows,
        "global_discounts": normalized_global_discounts,
        "updated_at": _sanitize_pricing_catalog_text(source.get("updated_at"), max_length=80) or None,
    }


def _build_billing_snapshot(row: dict[str, Any] | None) -> dict[str, Any]:
    now = _utc_now()
    trial_ends_at = _parse_datetime((row or {}).get("trial_ends_at"))
    current_period_end = _parse_datetime((row or {}).get("current_period_end"))
    access_blocked = bool((row or {}).get("access_blocked"))
    payment_required = bool((row or {}).get("payment_required"))
    billing_status = sanitize_text((row or {}).get("billing_status"), max_length=50) or "trial_active"
    custom_limits = _normalize_custom_limits((row or {}).get("custom_limits"))
    assigned_discount = _normalize_assigned_discount((row or {}).get("assigned_discount"))
    lifetime_access = bool(custom_limits.get("lifetime_access"))
    active_until = None if lifetime_access else (current_period_end or trial_ends_at)
    if access_blocked:
        billing_status = "blocked"
        payment_required = True
    elif lifetime_access:
        billing_status = "active"
        payment_required = False
    elif current_period_end and current_period_end >= now:
        billing_status = "active"
        payment_required = False
    elif trial_ends_at and trial_ends_at >= now:
        billing_status = "trial_active"
        payment_required = False
    else:
        billing_status = "payment_due"
        payment_required = True
    days_remaining = 0
    if active_until:
        days_remaining = max(0, math.ceil((active_until - now).total_seconds() / 86400))
    normalized_plan_code = _normalize_plan_code((row or {}).get("plan_code"))
    return {
        "plan_code": normalized_plan_code,
        "subscription_term_months": max(int((row or {}).get("subscription_term_months") or 0), 0),
        "billing_status": billing_status,
        "trial_started_at": (row or {}).get("trial_started_at"),
        "trial_ends_at": (row or {}).get("trial_ends_at"),
        "current_period_start": (row or {}).get("current_period_start"),
        "current_period_end": (row or {}).get("current_period_end"),
        "payment_required": payment_required,
        "access_blocked": access_blocked or billing_status == "payment_due",
        "blocked_reason": sanitize_text((row or {}).get("blocked_reason"), max_length=255) or None,
        "approved_months": int((row or {}).get("approved_months") or 0),
        "last_payment_at": (row or {}).get("last_payment_at"),
        "days_remaining": days_remaining,
        "active_until": _to_iso(active_until),
        "lifetime_access": lifetime_access,
        "plan_price_inr": PLAN_PRICES.get(normalized_plan_code, 0),
        "leads_limit": get_plan_leads_limit(normalized_plan_code),
        "monthly_text_limit": int((row or {}).get("monthly_text_limit") or PDF_MONTHLY_TEXT_LIMIT_DEFAULT),
        "monthly_text_used": int((row or {}).get("monthly_text_used") or 0),
        "monthly_ocr_limit": int((row or {}).get("monthly_ocr_limit") or PDF_MONTHLY_OCR_LIMIT_DEFAULT),
        "monthly_ocr_used": int((row or {}).get("monthly_ocr_used") or 0),
        "quota_reset_date": (row or {}).get("quota_reset_date") or _to_iso(now + timedelta(days=PDF_QUOTA_RESET_DAYS)),
        "ai_message_limit": int(custom_limits.get("ai_message_limit") or get_plan_ai_message_limit(normalized_plan_code)),
        "ai_message_count": int((row or {}).get("ai_message_count") or 0),
        "ai_message_reset_date": (row or {}).get("ai_message_reset_date") or _to_iso(now + timedelta(days=AI_MESSAGE_RESET_DAYS)),
        "is_branding_banned": bool((row or {}).get("is_branding_banned") or 0),
        "is_manual_override": bool((row or {}).get("is_manual_override") or 0),
        "custom_limits": custom_limits,
        "assigned_discount": assigned_discount,
    }


async def _get_ai_message_lock(client_id: str) -> Lock:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    async with AI_MESSAGE_LOCKS_GUARD:
        lock = AI_MESSAGE_LOCKS.get(normalized_client_id)
        if lock is None:
            lock = Lock()
            AI_MESSAGE_LOCKS[normalized_client_id] = lock
        return lock


def _ai_message_reset_base_time(row: dict[str, Any] | None) -> datetime:
    now = _utc_now()
    for field_name in ("current_period_start", "trial_started_at", "updated_at", "created_at"):
        candidate = _parse_datetime((row or {}).get(field_name))
        if candidate:
            return candidate
    return now


async def _ensure_ai_message_window(client_id: str, row: dict[str, Any] | None = None) -> dict[str, Any]:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    existing = row or await get_client_billing(normalized_client_id)
    if not existing:
        await ensure_client_billing(normalized_client_id)
        existing = await get_client_billing(normalized_client_id)
    if not existing:
        raise ValueError("Unable to initialize billing for AI usage tracking.")

    now = _utc_now()
    reset_date = _parse_datetime(existing.get("ai_message_reset_date"))
    next_reset = reset_date
    if next_reset is None:
        next_reset = _ai_message_reset_base_time(existing) + timedelta(days=AI_MESSAGE_RESET_DAYS)

    if next_reset <= now:
        next_reset = now + timedelta(days=AI_MESSAGE_RESET_DAYS)
        await execute(
            """
            UPDATE client_billing
            SET ai_message_count = 0,
                ai_message_reset_date = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE client_id = ?
            """,
            (_to_iso(next_reset), normalized_client_id),
        )
        existing = await get_client_billing(normalized_client_id)
        if not existing:
            raise ValueError("Unable to refresh AI usage tracking.")
    elif not existing.get("ai_message_reset_date"):
        await execute(
            """
            UPDATE client_billing
            SET ai_message_reset_date = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE client_id = ?
            """,
            (_to_iso(next_reset), normalized_client_id),
        )
        existing = await get_client_billing(normalized_client_id)
        if not existing:
            raise ValueError("Unable to refresh AI usage tracking.")
    return existing


async def ensure_client_billing(client_id: str) -> dict[str, Any]:
    existing = await get_client_billing(client_id)
    if existing:
        return _build_billing_snapshot(existing)
    trial_started_at = _utc_now()
    trial_ends_at = trial_started_at + timedelta(days=TRIAL_DAYS)
    quota_reset_date = trial_started_at + timedelta(days=PDF_QUOTA_RESET_DAYS)
    ai_message_reset_date = trial_started_at + timedelta(days=AI_MESSAGE_RESET_DAYS)
    await execute(
        """
        INSERT INTO client_billing (
            client_id,
            plan_code,
            billing_status,
            subscription_term_months,
            trial_started_at,
            trial_ends_at,
            monthly_text_limit,
            monthly_text_used,
            monthly_ocr_limit,
            monthly_ocr_used,
            quota_reset_date,
            ai_message_count,
            ai_message_reset_date,
            payment_required,
            access_blocked,
            approved_months,
            updated_at
        )
        VALUES (?, 'trial', 'trial_active', 0, ?, ?, ?, 0, ?, 0, ?, 0, ?, 0, 0, 0, CURRENT_TIMESTAMP)
        """,
        (
            client_id,
            _to_iso(trial_started_at),
            _to_iso(trial_ends_at),
            PDF_MONTHLY_TEXT_LIMIT_DEFAULT,
            PDF_MONTHLY_OCR_LIMIT_DEFAULT,
            _to_iso(quota_reset_date),
            _to_iso(ai_message_reset_date),
        ),
    )
    created = await get_client_billing(client_id)
    return _build_billing_snapshot(created)


async def get_client_billing_snapshot(client_id: str) -> dict[str, Any]:
    existing = await get_client_billing(client_id)
    if not existing:
        return await ensure_client_billing(client_id)
    return _build_billing_snapshot(existing)


async def sync_client_billing_state(client_id: str) -> dict[str, Any]:
    existing = await get_client_billing(client_id)
    if not existing:
        return await ensure_client_billing(client_id)
    snapshot = _build_billing_snapshot(existing)
    await execute(
        """
        UPDATE client_billing
        SET billing_status = ?, payment_required = ?, access_blocked = ?, blocked_reason = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            snapshot["billing_status"],
            1 if snapshot["payment_required"] else 0,
            1 if snapshot["access_blocked"] else 0,
            snapshot["blocked_reason"] or ("Trial expired. Upgrade required." if snapshot["billing_status"] == "payment_due" else None),
            client_id,
        ),
    )
    refreshed = await get_client_billing(client_id)
    snapshot = _build_billing_snapshot(refreshed)
    subscription_status = "trial"
    if snapshot["billing_status"] == "active":
        subscription_status = snapshot["plan_code"]
    elif snapshot["billing_status"] == "blocked":
        subscription_status = "blocked"
    elif snapshot["billing_status"] == "payment_due":
        subscription_status = "payment_due"
    await update_subscription_status(client_id, subscription_status)
    return snapshot


async def get_client_ai_message_snapshot(client_id: str) -> dict[str, Any]:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    existing = await _ensure_ai_message_window(normalized_client_id)
    snapshot = _build_billing_snapshot(existing)
    return {
        "plan_code": snapshot["plan_code"],
        "ai_message_limit": int(snapshot.get("ai_message_limit") or 0),
        "ai_message_count": int(snapshot.get("ai_message_count") or 0),
        "ai_message_remaining": max(int(snapshot.get("ai_message_limit") or 0) - int(snapshot.get("ai_message_count") or 0), 0),
        "ai_message_reset_date": snapshot.get("ai_message_reset_date"),
    }


async def increment_ai_message_count(client_id: str, *, amount: int = 1) -> dict[str, Any]:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    safe_amount = max(int(amount or 0), 1)
    lock = await _get_ai_message_lock(normalized_client_id)
    async with lock:
        existing = await _ensure_ai_message_window(normalized_client_id)
        current_count = int(existing.get("ai_message_count") or 0)
        next_count = current_count + safe_amount
        await execute(
            """
            UPDATE client_billing
            SET ai_message_count = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE client_id = ?
            """,
            (next_count, normalized_client_id),
        )
        refreshed = await _ensure_ai_message_window(normalized_client_id)
        snapshot = _build_billing_snapshot(refreshed)
        return {
            "plan_code": snapshot["plan_code"],
            "ai_message_limit": int(snapshot.get("ai_message_limit") or 0),
            "ai_message_count": int(snapshot.get("ai_message_count") or 0),
            "ai_message_remaining": max(int(snapshot.get("ai_message_limit") or 0) - int(snapshot.get("ai_message_count") or 0), 0),
            "ai_message_reset_date": snapshot.get("ai_message_reset_date"),
        }


async def get_client_pdf_quota_snapshot(client_id: str) -> dict[str, Any]:
    existing = await get_client_billing(client_id)
    if not existing:
        await ensure_client_billing(client_id)
        existing = await get_client_billing(client_id)
    if not existing:
        return {
            "monthly_text_limit": PDF_MONTHLY_TEXT_LIMIT_DEFAULT,
            "monthly_text_used": 0,
            "monthly_ocr_limit": PDF_MONTHLY_OCR_LIMIT_DEFAULT,
            "monthly_ocr_used": 0,
            "quota_reset_date": _to_iso(_utc_now() + timedelta(days=PDF_QUOTA_RESET_DAYS)),
        }
    quota_reset_date = _parse_datetime(existing.get("quota_reset_date")) or (_utc_now() + timedelta(days=PDF_QUOTA_RESET_DAYS))
    now = _utc_now()
    if quota_reset_date <= now:
        next_reset = now + timedelta(days=PDF_QUOTA_RESET_DAYS)
        await execute(
            """
            UPDATE client_billing
            SET monthly_text_used = 0,
                monthly_ocr_used = 0,
                quota_reset_date = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE client_id = ?
            """,
            (_to_iso(next_reset), client_id),
        )
        existing = await get_client_billing(client_id) or existing
    snapshot = _build_billing_snapshot(existing)
    return {
        "monthly_text_limit": int(snapshot.get("monthly_text_limit") or PDF_MONTHLY_TEXT_LIMIT_DEFAULT),
        "monthly_text_used": int(snapshot.get("monthly_text_used") or 0),
        "monthly_ocr_limit": int(snapshot.get("monthly_ocr_limit") or PDF_MONTHLY_OCR_LIMIT_DEFAULT),
        "monthly_ocr_used": int(snapshot.get("monthly_ocr_used") or 0),
        "quota_reset_date": snapshot.get("quota_reset_date"),
    }


async def _get_pdf_quota_lock(client_id: str) -> Lock:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    async with PDF_QUOTA_LOCKS_GUARD:
        lock = PDF_QUOTA_LOCKS.get(safe_client_id)
        if lock is None:
            lock = Lock()
            PDF_QUOTA_LOCKS[safe_client_id] = lock
        return lock


async def reserve_client_pdf_quota(client_id: str, *, text_pages: int, ocr_pages: int) -> dict[str, Any]:
    lock = await _get_pdf_quota_lock(client_id)
    async with lock:
        snapshot = await get_client_pdf_quota_snapshot(client_id)
        available_text = max(0, int(snapshot["monthly_text_limit"]) - int(snapshot["monthly_text_used"]))
        available_ocr = max(0, int(snapshot["monthly_ocr_limit"]) - int(snapshot["monthly_ocr_used"]))
        reserved_text = min(max(text_pages, 0), available_text)
        reserved_ocr = min(max(ocr_pages, 0), available_ocr)
        if reserved_text or reserved_ocr:
            await execute(
                """
                UPDATE client_billing
                SET monthly_text_used = ?,
                    monthly_ocr_used = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE client_id = ?
                """,
                (
                    int(snapshot["monthly_text_used"]) + reserved_text,
                    int(snapshot["monthly_ocr_used"]) + reserved_ocr,
                    client_id,
                ),
            )
        return {
            "reserved_text_pages": reserved_text,
            "reserved_ocr_pages": reserved_ocr,
            "quota": await get_client_pdf_quota_snapshot(client_id),
        }


async def refund_client_pdf_quota(client_id: str, *, text_pages: int, ocr_pages: int) -> dict[str, Any]:
    lock = await _get_pdf_quota_lock(client_id)
    async with lock:
        snapshot = await get_client_pdf_quota_snapshot(client_id)
        next_text_used = max(0, int(snapshot["monthly_text_used"]) - max(text_pages, 0))
        next_ocr_used = max(0, int(snapshot["monthly_ocr_used"]) - max(ocr_pages, 0))
        await execute(
            """
            UPDATE client_billing
            SET monthly_text_used = ?,
                monthly_ocr_used = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE client_id = ?
            """,
            (next_text_used, next_ocr_used, client_id),
        )
        return await get_client_pdf_quota_snapshot(client_id)


async def consume_client_pdf_quota(client_id: str, *, text_pages: int, ocr_pages: int) -> dict[str, Any]:
    snapshot = await get_client_pdf_quota_snapshot(client_id)
    next_text_used = min(int(snapshot["monthly_text_limit"]), int(snapshot["monthly_text_used"]) + max(text_pages, 0))
    next_ocr_used = min(int(snapshot["monthly_ocr_limit"]), int(snapshot["monthly_ocr_used"]) + max(ocr_pages, 0))
    await execute(
        """
        UPDATE client_billing
        SET monthly_text_used = ?,
            monthly_ocr_used = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (next_text_used, next_ocr_used, client_id),
    )
    return await get_client_pdf_quota_snapshot(client_id)


async def activate_paid_plan(client_id: str, plan_code: str, months: int) -> dict[str, Any]:
    safe_plan_code = _normalize_plan_code(plan_code)
    safe_months = max(months, 1)
    now = _utc_now()
    current = await get_client_billing(client_id)
    if not current:
        await ensure_client_billing(client_id)
        current = await get_client_billing(client_id)
    current_period_end = _parse_datetime((current or {}).get("current_period_end"))
    base_time = current_period_end if current_period_end and current_period_end > now else now
    next_end = base_time + timedelta(days=30 * safe_months)
    await execute(
        """
        UPDATE client_billing
        SET plan_code = ?, billing_status = 'active', subscription_term_months = ?, current_period_start = ?, current_period_end = ?, payment_required = 0,
            access_blocked = 0, blocked_reason = NULL, approved_months = ?, last_payment_at = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (safe_plan_code, safe_months, _to_iso(now), _to_iso(next_end), safe_months, _to_iso(now), client_id),
    )
    await update_subscription_status(client_id, safe_plan_code)
    return await sync_client_billing_state(client_id)


def _build_manual_subscription_limits(existing: dict[str, Any] | None = None) -> dict[str, Any]:
    current = _normalize_custom_limits(existing)
    return {
        **current,
        "ai_message_limit": max(int(current.get("ai_message_limit") or 0), 1_000_000),
        "knowledge_website_limit": max(int(current.get("knowledge_website_limit") or 0), 100_000),
        "knowledge_pdf_limit": max(int(current.get("knowledge_pdf_limit") or 0), 100_000),
        "deepsight_history_days": max(int(current.get("deepsight_history_days") or 0), 3650),
        "team_seat_limit": max(int(current.get("team_seat_limit") or 0), 100_000),
        "daily_ai_token_limit": max(int(current.get("daily_ai_token_limit") or 0), 5_000_000),
        "daily_ai_user_token_limit": max(int(current.get("daily_ai_user_token_limit") or 0), 1_000_000),
        "allow_live_realtime_view": True,
        "allow_seo_scanner": True,
        "allow_live_chat_takeover": True,
        "allow_crm_integrations": True,
        "allow_webhooks": True,
        "allow_api_integrations": True,
        "allow_custom_brand_name": True,
        "allow_custom_logo": True,
        "allow_custom_favicon": True,
        "bypass_persona_generation_limit": True,
    }


async def grant_manual_subscription_override(
    client_id: str,
    *,
    plan_code: str,
    duration_months: int = 1,
    lifetime: bool = False,
    complimentary: bool = False,
    reset_usage: bool = True,
) -> dict[str, Any]:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    if not safe_client_id:
        raise ValueError("Client id is required.")
    await ensure_client_billing(safe_client_id)
    current = await get_client_billing(safe_client_id)
    safe_plan_code = _normalize_plan_code(plan_code)
    safe_duration = max(int(duration_months or 1), 1)
    now = _utc_now()
    current_limits = _normalize_custom_limits((current or {}).get("custom_limits"))
    custom_limits = _build_manual_subscription_limits(current_limits)
    custom_limits["lifetime_access"] = bool(lifetime)
    assigned_discount = _normalize_assigned_discount((current or {}).get("assigned_discount"))
    if complimentary:
        assigned_discount = {
            "enabled": True,
            "type": "percent",
            "value": 100,
            "label": "Super Admin Complimentary",
            "duration_months": 12 if lifetime else safe_duration,
        }
    current_period_end = None if lifetime else _to_iso(now + timedelta(days=30 * safe_duration))
    approved_months = 9999 if lifetime else safe_duration
    ai_reset_date = _to_iso(now + timedelta(days=AI_MESSAGE_RESET_DAYS))
    quota_reset_date = _to_iso(now + timedelta(days=PDF_QUOTA_RESET_DAYS))
    await execute(
        """
        UPDATE client_billing
        SET plan_code = ?,
            billing_status = 'active',
            subscription_term_months = ?,
            current_period_start = ?,
            current_period_end = ?,
            payment_required = 0,
            access_blocked = 0,
            blocked_reason = NULL,
            approved_months = ?,
            last_payment_at = ?,
            is_manual_override = 1,
            custom_limits = ?,
            assigned_discount = ?,
            ai_message_count = ?,
            ai_message_reset_date = ?,
            monthly_text_used = ?,
            monthly_ocr_used = ?,
            quota_reset_date = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            safe_plan_code,
            0 if lifetime else safe_duration,
            _to_iso(now),
            current_period_end,
            approved_months,
            _to_iso(now),
            json.dumps(custom_limits, ensure_ascii=True),
            json.dumps(assigned_discount, ensure_ascii=True),
            0 if reset_usage else int((current or {}).get("ai_message_count") or 0),
            ai_reset_date,
            0 if reset_usage else int((current or {}).get("monthly_text_used") or 0),
            0 if reset_usage else int((current or {}).get("monthly_ocr_used") or 0),
            quota_reset_date,
            safe_client_id,
        ),
    )
    await update_subscription_status(safe_client_id, safe_plan_code)
    return await sync_client_billing_state(safe_client_id)


async def update_client_payment_gateway_state(
    client_id: str,
    *,
    payment_gateway_used: str | None = None,
    gateway_customer_id: str | None = None,
    gateway_subscription_id: str | None = None,
    last_transaction_id: str | None = None,
) -> dict[str, Any]:
    await ensure_client_billing(client_id)
    await execute(
        """
        UPDATE client_billing
        SET payment_gateway_used = COALESCE(?, payment_gateway_used),
            gateway_customer_id = COALESCE(?, gateway_customer_id),
            gateway_subscription_id = COALESCE(?, gateway_subscription_id),
            last_transaction_id = COALESCE(?, last_transaction_id),
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            sanitize_text(payment_gateway_used, max_length=40) or None,
            sanitize_text(gateway_customer_id, max_length=160) or None,
            sanitize_text(gateway_subscription_id, max_length=160) or None,
            sanitize_text(last_transaction_id, max_length=160) or None,
            client_id,
        ),
    )
    return await sync_client_billing_state(client_id)


async def apply_client_billing_overrides(
    client_id: str,
    *,
    plan_code: str | None = None,
    current_period_end: str | None = None,
    custom_limits: dict[str, Any] | None = None,
    assigned_discount: dict[str, Any] | None = None,
    is_manual_override: bool | None = None,
) -> dict[str, Any]:
    await ensure_client_billing(client_id)
    current = await get_client_billing(client_id)
    effective_plan_code = _normalize_plan_code(plan_code or (current or {}).get("plan_code"))
    normalized_custom_limits = _normalize_custom_limits(custom_limits if custom_limits is not None else (current or {}).get("custom_limits"))
    normalized_discount = _normalize_assigned_discount(assigned_discount if assigned_discount is not None else (current or {}).get("assigned_discount"))
    next_period_end = _normalize_text(current_period_end, max_length=80) or _normalize_text((current or {}).get("current_period_end"), max_length=80)
    next_override = (
        1
        if (is_manual_override if is_manual_override is not None else bool((current or {}).get("is_manual_override")))
        else 0
    )
    await execute(
        """
        UPDATE client_billing
        SET plan_code = ?,
            subscription_term_months = ?,
            current_period_end = ?,
            custom_limits = ?,
            assigned_discount = ?,
            is_manual_override = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            effective_plan_code,
            max(int((current or {}).get("subscription_term_months") or 0), 0),
            next_period_end,
            json.dumps(normalized_custom_limits, ensure_ascii=True),
            json.dumps(normalized_discount, ensure_ascii=True),
            next_override,
            client_id,
        ),
    )
    await update_subscription_status(client_id, effective_plan_code)
    return await sync_client_billing_state(client_id)


async def block_client_access(client_id: str, reason: str | None) -> dict[str, Any]:
    await ensure_client_billing(client_id)
    await execute(
        """
        UPDATE client_billing
        SET access_blocked = 1, payment_required = 1, billing_status = 'blocked', blocked_reason = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (_normalize_text(reason, max_length=255) or "Blocked by super admin.", client_id),
    )
    await update_subscription_status(client_id, "blocked")
    return await sync_client_billing_state(client_id)


async def unblock_client_access(client_id: str) -> dict[str, Any]:
    await ensure_client_billing(client_id)
    await execute(
        """
        UPDATE client_billing
        SET access_blocked = 0, blocked_reason = NULL, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (client_id,),
    )
    snapshot = await sync_client_billing_state(client_id)
    if snapshot["billing_status"] == "active":
        await update_subscription_status(client_id, snapshot["plan_code"])
    elif snapshot["billing_status"] == "trial_active":
        await update_subscription_status(client_id, "trial")
    return snapshot


async def list_all_client_accounts() -> list[dict[str, Any]]:
    lead_count_subquery = "SELECT client_id, COUNT(*) AS total FROM leads GROUP BY client_id"
    if await _table_has_column("leads", "is_active"):
        lead_count_subquery = "SELECT client_id, COUNT(*) AS total FROM leads WHERE is_active = 1 GROUP BY client_id"
    try:
        rows = await fetch_all(
            """
            SELECT
                clients.client_id,
                clients.name,
                clients.business_name,
                clients.phone_number,
                clients.email,
                clients.subscription_status,
                client_billing.plan_code,
                client_billing.billing_status,
                client_billing.trial_ends_at,
                client_billing.current_period_end,
                client_billing.payment_required,
                client_billing.access_blocked,
                client_billing.blocked_reason,
                client_billing.approved_months,
                client_billing.last_payment_at,
                client_billing.is_manual_override,
                client_billing.custom_limits,
                client_billing.assigned_discount,
                client_billing.monthly_text_limit,
                client_billing.monthly_text_used,
                client_billing.monthly_ocr_limit,
                client_billing.monthly_ocr_used,
                client_billing.quota_reset_date,
                client_billing.ai_message_count,
                client_billing.ai_message_reset_date,
                client_billing.is_branding_banned,
                client_billing.current_period_start,
                client_billing.updated_at,
                latest_payment.cf_order_id AS last_cf_order_id,
                latest_payment.order_amount AS last_payment_amount,
                latest_payment.payment_source AS last_payment_source,
                latest_payment.paid_at AS last_paid_at,
                latest_login.created_at AS last_staff_login_at,
                business_profile.brand_display_name,
                business_profile.logo_image_url,
                COALESCE(lead_counts.total, 0) AS lead_count,
                COALESCE(ai_usage.total_tokens, 0) AS ai_tokens_today,
                COALESCE(ai_usage.prompt_tokens, 0) AS ai_prompt_tokens_today,
                COALESCE(ai_usage.completion_tokens, 0) AS ai_completion_tokens_today,
                COALESCE(ai_usage.event_count, 0) AS ai_events_today
            FROM clients
            LEFT JOIN client_billing ON client_billing.client_id = clients.client_id
            LEFT JOIN (
                SELECT p1.client_id, p1.cf_order_id, p1.order_amount, p1.payment_source, p1.paid_at
                FROM cashfree_payments p1
                INNER JOIN (
                    SELECT client_id, MAX(paid_at) AS latest_paid_at
                    FROM cashfree_payments
                    GROUP BY client_id
                ) p2 ON p2.client_id = p1.client_id AND p2.latest_paid_at = p1.paid_at
            ) latest_payment ON latest_payment.client_id = clients.client_id
            LEFT JOIN (
                SELECT client_id, MAX(created_at) AS created_at
                FROM staff_login_events
                GROUP BY client_id
            ) latest_login ON latest_login.client_id = clients.client_id
            LEFT JOIN business_profile ON business_profile.client_id = clients.client_id
            LEFT JOIN (
                """
            + lead_count_subquery
            + """
            ) lead_counts ON lead_counts.client_id = clients.client_id
            LEFT JOIN (
                SELECT
                    client_id,
                    COUNT(*) AS event_count,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
                    COALESCE(SUM(completion_tokens), 0) AS completion_tokens
                FROM ai_usage_events
                WHERE datetime(created_at) >= datetime('now', 'start of day')
                GROUP BY client_id
            ) ai_usage ON ai_usage.client_id = clients.client_id
            ORDER BY datetime(client_billing.updated_at) DESC, clients.business_name ASC
            """
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("Falling back to simplified super-admin client query: %s", exc)
        try:
            rows = await fetch_all(
                """
                SELECT
                    clients.client_id,
                    clients.name,
                    clients.business_name,
                    clients.phone_number,
                    clients.email,
                    clients.subscription_status,
                    client_billing.plan_code,
                    client_billing.billing_status,
                    client_billing.trial_ends_at,
                    client_billing.current_period_end,
                    client_billing.payment_required,
                    client_billing.access_blocked,
                    client_billing.blocked_reason,
                    client_billing.approved_months,
                    client_billing.last_payment_at,
                    client_billing.is_manual_override,
                    client_billing.custom_limits,
                    client_billing.assigned_discount,
                    client_billing.monthly_text_limit,
                    client_billing.monthly_text_used,
                    client_billing.monthly_ocr_limit,
                    client_billing.monthly_ocr_used,
                    client_billing.quota_reset_date,
                    client_billing.ai_message_count,
                    client_billing.ai_message_reset_date,
                    client_billing.is_branding_banned,
                    client_billing.current_period_start,
                    client_billing.updated_at,
                    business_profile.brand_display_name,
                    business_profile.logo_image_url,
                    0 AS lead_count,
                    0 AS ai_tokens_today,
                    0 AS ai_prompt_tokens_today,
                    0 AS ai_completion_tokens_today,
                    0 AS ai_events_today,
                    NULL AS last_cf_order_id,
                    NULL AS last_payment_amount,
                    NULL AS last_payment_source,
                    NULL AS last_paid_at,
                    NULL AS last_staff_login_at
                FROM clients
                LEFT JOIN client_billing ON client_billing.client_id = clients.client_id
                LEFT JOIN business_profile ON business_profile.client_id = clients.client_id
                ORDER BY datetime(client_billing.updated_at) DESC, clients.business_name ASC
                """
            )
        except Exception as fallback_exc:  # noqa: BLE001
            logger.exception("Falling back to minimal super-admin client query: %s", fallback_exc)
            rows = await fetch_all(
                """
                SELECT
                    clients.client_id,
                    clients.name,
                    clients.business_name,
                    clients.phone_number,
                    clients.email,
                    clients.subscription_status,
                    NULL AS plan_code,
                    NULL AS billing_status,
                    NULL AS trial_ends_at,
                    NULL AS current_period_end,
                    0 AS payment_required,
                    0 AS access_blocked,
                    NULL AS blocked_reason,
                    NULL AS approved_months,
                    NULL AS last_payment_at,
                    0 AS is_manual_override,
                    NULL AS custom_limits,
                    NULL AS assigned_discount,
                    0 AS monthly_text_limit,
                    0 AS monthly_text_used,
                    0 AS monthly_ocr_limit,
                    0 AS monthly_ocr_used,
                    NULL AS quota_reset_date,
                    0 AS ai_message_count,
                    NULL AS ai_message_reset_date,
                    0 AS is_branding_banned,
                    NULL AS current_period_start,
                    NULL AS updated_at,
                    NULL AS brand_display_name,
                    NULL AS logo_image_url,
                    0 AS lead_count,
                    0 AS ai_tokens_today,
                    0 AS ai_prompt_tokens_today,
                    0 AS ai_completion_tokens_today,
                    0 AS ai_events_today,
                    NULL AS last_cf_order_id,
                    NULL AS last_payment_amount,
                    NULL AS last_payment_source,
                    NULL AS last_paid_at,
                    NULL AS last_staff_login_at
                FROM clients
                ORDER BY clients.business_name ASC, clients.name ASC
                """
            )
    items: list[dict[str, Any]] = []
    for row in rows:
        client_id = sanitize_text(row.get("client_id"), max_length=100) or ""
        billing_snapshot = _build_billing_snapshot(row)
        plan_price_inr = float((billing_snapshot or {}).get("plan_price_inr") or row.get("last_payment_amount") or 0)
        ai_tokens_today = int(row.get("ai_tokens_today") or 0)
        ai_cost_today_inr = round((ai_tokens_today / 1000.0) * AI_COST_PER_1K_TOKENS_INR, 2)
        ai_cost_run_rate_monthly_inr = round(ai_cost_today_inr * 30, 2)
        infra_cost_monthly_inr = round(INFRA_COST_PER_CLIENT_MONTHLY_INR, 2)
        estimated_monthly_profit_inr = round(plan_price_inr - ai_cost_run_rate_monthly_inr - infra_cost_monthly_inr, 2)
        is_paid_plan = plan_price_inr > 0
        ai_message_limit = int((billing_snapshot or {}).get("ai_message_limit") or 0)
        ai_message_count = int((billing_snapshot or {}).get("ai_message_count") or 0)
        monthly_message_burn_percent = round((ai_message_count / ai_message_limit) * 100, 2) if ai_message_limit > 0 else 0.0
        daily_token_limit = int(((billing_snapshot or {}).get("custom_limits") or {}).get("daily_ai_token_limit") or 0)
        daily_token_burn_percent = round((ai_tokens_today / daily_token_limit) * 100, 2) if daily_token_limit > 0 else None
        bot_display_name = (
            sanitize_text(row.get("brand_display_name"), max_length=120)
            or sanitize_text(row.get("business_name"), max_length=120)
            or "Bot"
        )
        items.append(
            {
                **row,
                "billing": billing_snapshot,
                "last_staff_login_at": row.get("last_staff_login_at"),
                "bot_display_name": bot_display_name,
                "bot_logo_image_url": sanitize_text(row.get("logo_image_url"), max_length=1000) or None,
                "usage_analytics": {
                    "lead_count": int(row.get("lead_count") or 0),
                    "tokens_used_today": ai_tokens_today,
                    "token_cost_today_inr": ai_cost_today_inr,
                    "ai_cost_run_rate_monthly_inr": ai_cost_run_rate_monthly_inr,
                    "plan_revenue_monthly_inr": round(plan_price_inr, 2),
                    "infra_cost_monthly_inr": infra_cost_monthly_inr,
                    "estimated_monthly_profit_inr": estimated_monthly_profit_inr,
                    "loss_making": is_paid_plan and estimated_monthly_profit_inr < 0,
                    "monthly_message_burn_percent": monthly_message_burn_percent,
                    "daily_token_limit": daily_token_limit,
                    "daily_token_burn_percent": daily_token_burn_percent,
                    "top_bots": [
                        {
                            "name": bot_display_name,
                            "lead_count": int(row.get("lead_count") or 0),
                            "tokens_used_today": ai_tokens_today,
                            "token_cost_today_inr": ai_cost_today_inr,
                        }
                    ],
                },
            }
        )
    return items


async def get_client_by_email(email: str | None) -> dict[str, Any] | None:
    candidate = _normalize_text((email or "").strip().lower(), max_length=255)
    if not candidate:
        return None
    return await fetch_one("SELECT * FROM clients WHERE lower(email) = ?", (candidate,))


async def find_client_by_phone(phone: str | None) -> dict[str, Any] | None:
    if not phone:
        return None
    return await get_client_by_phone_number(phone)


def _client_duplicate_phone_key(row: dict[str, Any]) -> str | None:
    return normalize_phone_number(str(row.get("phone_number") or row.get("phone") or "").strip())


def _client_duplicate_email_key(row: dict[str, Any]) -> str | None:
    return _normalize_text(str(row.get("email") or "").strip().lower(), max_length=255)


async def _count_client_activity_records(client_id: str) -> int:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    if not normalized_client_id:
        return 0
    activity_tables = (
        "leads",
        "users",
        "knowledge_sources",
        "knowledge_chunks",
        "analytics_logs",
        "dashboard_audit_logs",
        "ai_usage_events",
        "whatsapp_accounts",
        "staff_invites",
        "staff_login_events",
        "orders",
    )
    total = 0
    for table_name in activity_tables:
        row = await fetch_one(
            f"SELECT COUNT(*) AS total FROM {table_name} WHERE client_id = ?",
            (normalized_client_id,),
        )
        total += int((row or {}).get("total") or 0)
    return total


async def _delete_inactive_duplicate_client(client_id: str) -> None:
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    if not normalized_client_id:
        return
    cleanup_tables = (
        "client_billing",
        "business_profile",
        "business_profile_assets",
        "profile_history",
        "widget_preferences",
        "dashboard_summary",
        "knowledge_summary",
        "knowledge_activity_logs",
        "analytics_logs",
        "dashboard_audit_logs",
        "ai_usage_events",
        "cashfree_payments",
        "orders",
        "staff_invites",
        "staff_login_events",
        "chat_session_assignments",
        "whatsapp_accounts",
        "whatsapp_chat_settings",
        "users",
        "leads",
        "knowledge_sources",
        "knowledge_chunks",
        "auth_refresh_tokens",
    )
    for table_name in cleanup_tables:
        try:
            await execute(f"DELETE FROM {table_name} WHERE client_id = ?", (normalized_client_id,))
        except Exception as exc:
            logger.warning(
                "Unable to clean duplicate client dependency %s for client_id=%s: %s",
                table_name,
                normalized_client_id,
                str(exc).strip() or exc,
            )
    await execute("DELETE FROM clients WHERE client_id = ?", (normalized_client_id,))


async def cleanup_duplicate_client_registrations(
    *,
    email: str | None = None,
    phone_number: str | None = None,
) -> dict[str, int]:
    normalized_email = _normalize_text((email or "").strip().lower(), max_length=255)
    normalized_phone = normalize_phone_number(phone_number) if phone_number else None
    columns = await _get_table_columns("clients")
    if not columns:
        return {"groups": 0, "deleted": 0, "skipped": 0}
    phone_source = "phone_number" if "phone_number" in columns else "phone" if "phone" in columns else "NULL"
    email_source = "email" if "email" in columns else "NULL"
    password_source = "password_hash" if "password_hash" in columns else "NULL"
    business_source = "business_name" if "business_name" in columns else "NULL"
    created_source = "created_at" if "created_at" in columns else "CURRENT_TIMESTAMP"
    updated_source = "updated_at" if "updated_at" in columns else "CURRENT_TIMESTAMP"
    rows = await fetch_all(
        f"""
        SELECT
            client_id,
            {phone_source} AS phone_number,
            {email_source} AS email,
            {password_source} AS password_hash,
            {business_source} AS business_name,
            {created_source} AS created_at,
            {updated_source} AS updated_at
        FROM clients
        """,
        (),
    )
    if not rows:
        return {"groups": 0, "deleted": 0, "skipped": 0}

    duplicate_groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        email_key = _client_duplicate_email_key(row)
        phone_key = _client_duplicate_phone_key(row)
        if normalized_email and email_key != normalized_email and normalized_phone and phone_key != normalized_phone:
            continue
        if normalized_email and email_key == normalized_email:
            duplicate_groups.setdefault(f"email:{normalized_email}", []).append(row)
        elif normalized_phone and phone_key == normalized_phone:
            duplicate_groups.setdefault(f"phone:{normalized_phone}", []).append(row)
        elif not normalized_email and not normalized_phone:
            if email_key:
                duplicate_groups.setdefault(f"email:{email_key}", []).append(row)
            if phone_key:
                duplicate_groups.setdefault(f"phone:{phone_key}", []).append(row)

    deleted = 0
    skipped = 0
    processed_groups = 0
    for group_key, group_rows in duplicate_groups.items():
        unique_rows = list({str(row.get("client_id") or ""): row for row in group_rows if row.get("client_id")}.values())
        if len(unique_rows) <= 1:
            continue
        processed_groups += 1
        activity_cache: dict[str, int] = {}
        annotated_rows: list[tuple[dict[str, Any], int]] = []
        for row in unique_rows:
            client_id = str(row.get("client_id") or "")
            activity_count = await _count_client_activity_records(client_id)
            activity_cache[client_id] = activity_count
            annotated_rows.append((row, activity_count))

        def _canonical_sort_key(item: tuple[dict[str, Any], int]) -> tuple[int, int, int, int, str]:
            row, activity_count = item
            row_phone = str(row.get("phone_number") or row.get("phone") or "").strip()
            placeholder_penalty = 1 if row_phone.startswith("email:") else 0
            password_penalty = 0 if str(row.get("password_hash") or "").strip() else 1
            business_penalty = 0 if str(row.get("business_name") or "").strip() else 1
            created_at = str(row.get("created_at") or "9999-12-31T23:59:59+00:00")
            return (
                0 if activity_count > 0 else 1,
                placeholder_penalty,
                password_penalty,
                business_penalty,
                created_at,
            )

        annotated_rows.sort(key=_canonical_sort_key)
        keep_client_id = str(annotated_rows[0][0].get("client_id") or "")
        for row, _activity_count in annotated_rows[1:]:
            client_id = str(row.get("client_id") or "")
            if not client_id or client_id == keep_client_id:
                continue
            if activity_cache.get(client_id, 0) > 0:
                skipped += 1
                logger.warning(
                    "Skipped deleting duplicate client with activity for %s: client_id=%s",
                    group_key,
                    client_id,
                )
                continue
            await _delete_inactive_duplicate_client(client_id)
            deleted += 1
            logger.info("Deleted inactive duplicate client for %s: client_id=%s", group_key, client_id)

    return {"groups": processed_groups, "deleted": deleted, "skipped": skipped}


async def get_system_prompt(client_id: str) -> str:
    client = await get_client_by_id(client_id)
    if not client:
        return "You are a helpful AI assistant."
    return str(client["system_prompt"])


async def update_client_profile(
    client_id: str,
    business_name: str,
    phone: str | None,
    telegram_chat_id: str | None,
) -> dict[str, Any] | None:
    current_client = await get_client_by_id(client_id)
    if not current_client:
        return None
    normalized_phone = normalize_phone_number(phone) or current_client["phone_number"]
    await execute(
        """
        UPDATE clients
        SET business_name = ?, phone_number = ?, telegram_chat_id = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            _normalize_business_name(business_name),
            normalized_phone,
            _normalize_text(telegram_chat_id, max_length=100),
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def complete_client_auth_setup(
    client_id: str,
    *,
    name: str,
    business_name: str,
    phone_number: str | None = None,
    password_hash: str | None = None,
    m_pin_hash: str | None = None,
) -> dict[str, Any] | None:
    current_client = await get_client_by_id(client_id)
    if not current_client:
        return None

    normalized_phone = normalize_phone_number(phone_number) if phone_number else None
    next_phone = normalized_phone or current_client.get("phone_number")
    if isinstance(next_phone, str) and next_phone.startswith("email:") and normalized_phone is None:
        next_phone = current_client.get("phone_number")

    await execute(
        """
        UPDATE clients
        SET name = ?,
            business_name = ?,
            phone_number = ?,
            password_hash = COALESCE(?, password_hash),
            m_pin_hash = COALESCE(?, m_pin_hash),
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            _normalize_name(name),
            _normalize_business_name(business_name),
            next_phone,
            _normalize_text(password_hash, max_length=255),
            _normalize_text(m_pin_hash, max_length=255),
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def update_client_auth_credentials(
    client_id: str,
    *,
    phone_number: str | None = None,
    email: str | None = None,
    password_hash: str | None = None,
    m_pin_hash: str | None = None,
) -> dict[str, Any] | None:
    current_client = await get_client_by_id(client_id)
    if not current_client:
        return None

    normalized_phone = normalize_phone_number(phone_number) if phone_number else None
    next_phone = normalized_phone or current_client.get("phone_number")
    if not next_phone:
        next_phone = f"email:{client_id}"

    await execute(
        """
        UPDATE clients
        SET phone_number = ?,
            email = COALESCE(?, email),
            password_hash = COALESCE(?, password_hash),
            m_pin_hash = COALESCE(?, m_pin_hash),
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            next_phone,
            _normalize_text((email or "").strip().lower(), max_length=255),
            _normalize_text(password_hash, max_length=255),
            _normalize_text(m_pin_hash, max_length=255),
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def revoke_client_auth_sessions(client_id: str, *, revoke_reason: str) -> dict[str, Any] | None:
    normalized_client_id = _normalize_text(client_id, max_length=64)
    if not normalized_client_id:
        return None

    revoked_at = _to_iso(_utc_now()) or _to_iso(_utc_now())
    await execute(
        """
        UPDATE clients
        SET auth_revoked_after = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            revoked_at,
            normalized_client_id,
        ),
    )
    await execute(
        """
        UPDATE auth_refresh_tokens
        SET revoked_at = COALESCE(revoked_at, CURRENT_TIMESTAMP),
            revoke_reason = COALESCE(?, revoke_reason)
        WHERE client_id = ? AND revoked_at IS NULL
        """,
        (
            _normalize_text(revoke_reason, max_length=120) or "credentials_updated",
            normalized_client_id,
        ),
    )
    return await get_client_by_id(normalized_client_id)


async def get_pricing_catalog() -> dict[str, Any]:
    try:
        row = await fetch_one("SELECT * FROM pricing_catalog WHERE catalog_key = 'default'", ())
        if not row:
            return _normalize_pricing_catalog(DEFAULT_PRICING_CATALOG)
        raw_json = str(row.get("catalog_json") or "").strip()
        payload: dict[str, Any] | None = None
        if raw_json:
            try:
                payload = json.loads(raw_json)
            except (TypeError, ValueError):
                payload = None
        catalog = _normalize_pricing_catalog(payload)
        catalog["updated_at"] = row.get("updated_at") or catalog.get("updated_at")
        return catalog
    except Exception:
        logger.exception("Unable to load pricing catalog from database. Falling back to default catalog.")
        return _normalize_pricing_catalog(DEFAULT_PRICING_CATALOG)


async def ensure_pricing_catalog() -> dict[str, Any]:
    row = await fetch_one("SELECT catalog_key FROM pricing_catalog WHERE catalog_key = 'default'", ())
    if row:
        return await get_pricing_catalog()
    payload = _normalize_pricing_catalog(DEFAULT_PRICING_CATALOG)
    await execute(
        """
        INSERT INTO pricing_catalog (catalog_key, catalog_json, updated_by)
        VALUES ('default', ?, ?)
        """,
        (
            json.dumps(payload, ensure_ascii=True),
            "system",
        ),
    )
    return await get_pricing_catalog()


async def update_pricing_catalog(payload: dict[str, Any], *, updated_by: str | None = None) -> dict[str, Any]:
    normalized = _normalize_pricing_catalog(payload)
    await execute(
        """
        INSERT INTO pricing_catalog (catalog_key, catalog_json, updated_by, updated_at)
        VALUES ('default', ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(catalog_key) DO UPDATE SET
            catalog_json = excluded.catalog_json,
            updated_by = excluded.updated_by,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            json.dumps(normalized, ensure_ascii=True),
            _sanitize_pricing_catalog_text(updated_by, max_length=120) or "admin",
        ),
    )
    return await get_pricing_catalog()


def _normalize_runtime_setting_value(value: Any) -> str:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=True)
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    return str(value)


def _coerce_runtime_setting(raw_value: Any, default: Any = None) -> Any:
    if raw_value in {None, ""}:
        return default
    if isinstance(default, bool):
        return str(raw_value).strip().lower() in {"1", "true", "yes", "on"}
    if isinstance(default, int):
        try:
            return int(raw_value)
        except (TypeError, ValueError):
            return default
    if isinstance(default, float):
        try:
            return float(raw_value)
        except (TypeError, ValueError):
            return default
    if isinstance(default, (dict, list)):
        try:
            decoded = json.loads(str(raw_value))
            return decoded if isinstance(decoded, type(default)) else default
        except (TypeError, ValueError, json.JSONDecodeError):
            return default
    return raw_value


def _env_int(name: str, default: int = 0) -> int:
    try:
        return int(str(os.getenv(name) or default).strip() or default)
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float = 0.0) -> float:
    try:
        return float(str(os.getenv(name) or default).strip() or default)
    except (TypeError, ValueError):
        return default


DEFAULT_RUNTIME_SETTINGS: dict[str, Any] = {
    "GLOBAL_AI_STOP": str(os.getenv("GLOBAL_AI_STOP") or "").strip().lower() in {"1", "true", "yes", "on"},
    "MAINTENANCE_MODE": str(os.getenv("MAINTENANCE_MODE") or "").strip().lower() in {"1", "true", "yes", "on"},
    "GLOBAL_DAILY_AI_TOKEN_LIMIT": max(0, _env_int("GLOBAL_DAILY_AI_TOKEN_LIMIT", 0)),
    "GLOBAL_DAILY_AI_USER_TOKEN_LIMIT": max(0, _env_int("GLOBAL_DAILY_AI_USER_TOKEN_LIMIT", 0)),
}
DEFAULT_SITE_BRANDING_SETTINGS: dict[str, str] = {
    "SITE_BRAND_DISPLAY_NAME": _normalize_text(os.getenv("SITE_BRAND_DISPLAY_NAME"), max_length=120) or "",
    "SITE_BRAND_LOGO_IMAGE_URL": _normalize_text(os.getenv("SITE_BRAND_LOGO_IMAGE_URL"), max_length=1000) or "",
    "SITE_BRAND_FAVICON_IMAGE_URL": _normalize_text(os.getenv("SITE_BRAND_FAVICON_IMAGE_URL"), max_length=1000) or "",
}
AI_COST_PER_1K_TOKENS_INR = max(0.0, _env_float("AI_COST_PER_1K_TOKENS_INR", 0.12))
INFRA_COST_PER_CLIENT_MONTHLY_INR = max(0.0, _env_float("INFRA_COST_PER_CLIENT_MONTHLY_INR", 49.0))


async def get_runtime_setting(setting_key: str, default: Any = None) -> Any:
    safe_key = sanitize_text(setting_key, max_length=120) or ""
    if not safe_key:
        return default
    row = await fetch_one("SELECT setting_value FROM app_runtime_settings WHERE setting_key = ?", (safe_key,))
    if not row:
        return default
    return _coerce_runtime_setting(row.get("setting_value"), default)


async def set_runtime_setting(setting_key: str, value: Any) -> None:
    safe_key = sanitize_text(setting_key, max_length=120) or ""
    if not safe_key:
        raise ValueError("Invalid runtime setting key.")
    normalized = _normalize_runtime_setting_value(value)
    await execute(
        """
        INSERT INTO app_runtime_settings (setting_key, setting_value, updated_at)
        VALUES (?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(setting_key) DO UPDATE SET
            setting_value = excluded.setting_value,
            updated_at = CURRENT_TIMESTAMP
        """,
        (safe_key, normalized),
    )


async def get_runtime_settings_snapshot() -> dict[str, Any]:
    rows = await fetch_all("SELECT setting_key, setting_value FROM app_runtime_settings", ())
    snapshot: dict[str, Any] = {}
    for key, default in DEFAULT_RUNTIME_SETTINGS.items():
        stored = next((row.get("setting_value") for row in rows if str(row.get("setting_key") or "") == key), None)
        snapshot[key] = _coerce_runtime_setting(stored, default)
    return snapshot


async def get_site_branding_snapshot() -> dict[str, Any]:
    rows = await fetch_all("SELECT setting_key, setting_value FROM app_runtime_settings", ())
    snapshot: dict[str, Any] = {}
    for key, default in DEFAULT_SITE_BRANDING_SETTINGS.items():
        stored = next((row.get("setting_value") for row in rows if str(row.get("setting_key") or "") == key), None)
        snapshot[key] = sanitize_text(stored if stored is not None else default, max_length=1000 if "URL" in key else 120) or ""
    return {
        "display_name": sanitize_text(snapshot.get("SITE_BRAND_DISPLAY_NAME"), max_length=120) or "",
        "logo_image_url": sanitize_text(snapshot.get("SITE_BRAND_LOGO_IMAGE_URL"), max_length=1000) or None,
        "favicon_image_url": sanitize_text(snapshot.get("SITE_BRAND_FAVICON_IMAGE_URL"), max_length=1000) or None,
    }


async def set_site_branding_snapshot(
    *,
    display_name: str | None,
    logo_image_url: str | None,
    favicon_image_url: str | None,
) -> dict[str, Any]:
    await set_runtime_setting("SITE_BRAND_DISPLAY_NAME", _normalize_text(display_name, max_length=120) or "")
    await set_runtime_setting("SITE_BRAND_LOGO_IMAGE_URL", _normalize_text(logo_image_url, max_length=1000) or "")
    await set_runtime_setting("SITE_BRAND_FAVICON_IMAGE_URL", _normalize_text(favicon_image_url, max_length=1000) or "")
    return await get_site_branding_snapshot()


async def log_ai_usage_event(
    client_id: str,
    *,
    provider: str,
    model_name: str,
    total_tokens: int,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    actor_user_id: str | None = None,
) -> dict[str, Any] | None:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    if not safe_client_id:
        return None
    safe_actor_user_id = sanitize_text(actor_user_id, max_length=120) or None
    usage_id = f"aiuse_{uuid.uuid4().hex}"
    await execute(
        """
        INSERT INTO ai_usage_events (
            id,
            client_id,
            actor_user_id,
            provider,
            model_name,
            prompt_tokens,
            completion_tokens,
            total_tokens
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            usage_id,
            safe_client_id,
            safe_actor_user_id,
            sanitize_text(provider, max_length=40) or "openai",
            sanitize_text(model_name, max_length=120) or "unknown",
            max(0, int(prompt_tokens or 0)),
            max(0, int(completion_tokens or 0)),
            max(0, int(total_tokens or 0)),
        ),
    )
    return await fetch_one("SELECT * FROM ai_usage_events WHERE id = ?", (usage_id,))


async def get_ai_usage_summary_today(*, client_id: str | None = None, actor_user_id: str | None = None) -> dict[str, Any]:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    safe_actor_user_id = sanitize_text(actor_user_id, max_length=120) or ""
    if safe_client_id and safe_actor_user_id:
        query = """
        SELECT
            COUNT(*) AS event_count,
            COALESCE(SUM(total_tokens), 0) AS total_tokens,
            COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
            COALESCE(SUM(completion_tokens), 0) AS completion_tokens
        FROM ai_usage_events
        WHERE datetime(created_at) >= datetime('now', 'start of day')
          AND client_id = ?
          AND actor_user_id = ?
        """
        args: tuple[Any, ...] = (safe_client_id, safe_actor_user_id)
    elif safe_client_id:
        query = """
        SELECT
            COUNT(*) AS event_count,
            COALESCE(SUM(total_tokens), 0) AS total_tokens,
            COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
            COALESCE(SUM(completion_tokens), 0) AS completion_tokens
        FROM ai_usage_events
        WHERE datetime(created_at) >= datetime('now', 'start of day')
          AND client_id = ?
        """
        args = (safe_client_id,)
    elif safe_actor_user_id:
        query = """
        SELECT
            COUNT(*) AS event_count,
            COALESCE(SUM(total_tokens), 0) AS total_tokens,
            COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
            COALESCE(SUM(completion_tokens), 0) AS completion_tokens
        FROM ai_usage_events
        WHERE datetime(created_at) >= datetime('now', 'start of day')
          AND actor_user_id = ?
        """
        args = (safe_actor_user_id,)
    else:
        query = """
        SELECT
            COUNT(*) AS event_count,
            COALESCE(SUM(total_tokens), 0) AS total_tokens,
            COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
            COALESCE(SUM(completion_tokens), 0) AS completion_tokens
        FROM ai_usage_events
        WHERE datetime(created_at) >= datetime('now', 'start of day')
        """
        args = ()
    row = await fetch_one(query, args)
    return {
        "event_count": int((row or {}).get("event_count") or 0),
        "total_tokens": int((row or {}).get("total_tokens") or 0),
        "prompt_tokens": int((row or {}).get("prompt_tokens") or 0),
        "completion_tokens": int((row or {}).get("completion_tokens") or 0),
    }


async def ensure_client_uniqueness_constraints() -> None:
    try:
        await cleanup_duplicate_client_registrations()
    except Exception as exc:
        logger.warning("Unable to clean duplicate client registrations before indexes: %s", str(exc).strip() or exc)
    statements = [
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_clients_email_unique
        ON clients(lower(email))
        WHERE email IS NOT NULL AND trim(email) <> ''
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_clients_phone_lookup
        ON clients(phone_number)
        """,
    ]
    for statement in statements:
        try:
            await execute(statement)
        except Exception as exc:
            logger.warning("Unable to ensure client uniqueness/index statement: %s", str(exc).strip() or exc)


async def ensure_auth_security_indexes() -> None:
    statements = [
        """
        CREATE INDEX IF NOT EXISTS idx_auth_denylist_expires_at
        ON auth_token_denylist(expires_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_auth_refresh_client
        ON auth_refresh_tokens(client_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_auth_refresh_family
        ON auth_refresh_tokens(family_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_auth_refresh_expires_at
        ON auth_refresh_tokens(expires_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_auth_failed_attempts_updated_at
        ON auth_failed_attempts(updated_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_auth_exchange_expires_at
        ON auth_exchange_codes(expires_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_request_rate_limits_updated_at
        ON request_rate_limits(updated_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_persona_generation_cache_updated_at
        ON persona_generation_cache(updated_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_business_profile_assets_client_owner_created_at
        ON business_profile_assets(client_id, owner_user_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_profile_history_client_owner_created_at
        ON profile_history(client_id, owner_user_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_staff_invites_client_status_created_at
        ON staff_invites(client_id, status, created_at DESC)
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_staff_invites_client_email_active
        ON staff_invites(client_id, lower(email))
        WHERE status IN ('pending', 'accepted')
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email_unique
        ON users(lower(email))
        WHERE email IS NOT NULL AND email <> ''
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_users_client_role_created_at
        ON users(client_id, role, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_staff_login_events_client_created_at
        ON staff_login_events(client_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_staff_login_events_user_created_at
        ON staff_login_events(user_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_chat_session_assignments_client_session
        ON chat_session_assignments(client_id, session_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_chat_session_assignments_staff_updated
        ON chat_session_assignments(assigned_staff_id, updated_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_knowledge_activity_logs_client_created_at
        ON knowledge_activity_logs(client_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_knowledge_summary_updated_at
        ON knowledge_summary(updated_at)
        """,
    ]
    for statement in statements:
        try:
            await execute(statement)
        except Exception as exc:
            logger.warning("Unable to ensure auth security index statement: %s", str(exc).strip() or exc)


async def add_token_to_denylist(
    jti: str,
    *,
    token_type: str,
    expires_at: datetime,
    client_id: str | None = None,
) -> None:
    normalized_jti = sanitize_text(jti, max_length=120)
    if not normalized_jti:
        return
    await execute(
        """
        INSERT INTO auth_token_denylist (jti, token_type, client_id, expires_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(jti) DO UPDATE SET
            token_type = excluded.token_type,
            client_id = COALESCE(excluded.client_id, auth_token_denylist.client_id),
            expires_at = excluded.expires_at
        """,
        (
            normalized_jti,
            sanitize_text(token_type, max_length=20) or "access",
            sanitize_text(client_id, max_length=64) or None,
            _to_iso(expires_at) or _to_iso(_utc_now()),
        ),
    )


async def is_token_denied(jti: str) -> bool:
    normalized_jti = sanitize_text(jti, max_length=120)
    if not normalized_jti:
        return False
    row = await fetch_one("SELECT expires_at FROM auth_token_denylist WHERE jti = ?", (normalized_jti,))
    if not row:
        return False
    expires_at = _parse_datetime(str(row.get("expires_at") or ""))
    if expires_at is None:
        return True
    if expires_at <= _utc_now():
        try:
            await execute("DELETE FROM auth_token_denylist WHERE jti = ?", (normalized_jti,))
        except Exception:
            logger.warning("Unable to clean expired denylist token for jti=%s", normalized_jti)
        return False
    return True


async def store_refresh_token(
    *,
    jti: str,
    client_id: str,
    family_id: str,
    expires_at: datetime,
) -> None:
    await execute(
        """
        INSERT INTO auth_refresh_tokens (jti, client_id, family_id, expires_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(jti) DO UPDATE SET
            client_id = excluded.client_id,
            family_id = excluded.family_id,
            expires_at = excluded.expires_at,
            revoked_at = NULL,
            revoke_reason = NULL
        """,
        (
            sanitize_text(jti, max_length=120) or "",
            sanitize_text(client_id, max_length=64) or "",
            sanitize_text(family_id, max_length=120) or "",
            _to_iso(expires_at) or _to_iso(_utc_now()),
        ),
    )


async def get_refresh_token_record(jti: str) -> dict[str, Any] | None:
    normalized_jti = sanitize_text(jti, max_length=120)
    if not normalized_jti:
        return None
    return await fetch_one("SELECT * FROM auth_refresh_tokens WHERE jti = ?", (normalized_jti,))


async def mark_refresh_token_used(
    jti: str,
    *,
    replaced_by_jti: str | None = None,
    revoke_reason: str | None = None,
    revoke: bool = False,
) -> dict[str, Any] | None:
    normalized_jti = sanitize_text(jti, max_length=120)
    if not normalized_jti:
        return None
    revoked_at = _to_iso(_utc_now()) if revoke else None
    await execute(
        """
        UPDATE auth_refresh_tokens
        SET last_used_at = CURRENT_TIMESTAMP,
            replaced_by_jti = COALESCE(?, replaced_by_jti),
            revoked_at = COALESCE(?, revoked_at),
            revoke_reason = COALESCE(?, revoke_reason)
        WHERE jti = ?
        """,
        (
            sanitize_text(replaced_by_jti, max_length=120) or None,
            revoked_at,
            sanitize_text(revoke_reason, max_length=120) or None,
            normalized_jti,
        ),
    )
    return await get_refresh_token_record(normalized_jti)


async def revoke_refresh_token_family(family_id: str, *, revoke_reason: str) -> None:
    normalized_family_id = sanitize_text(family_id, max_length=120)
    if not normalized_family_id:
        return
    await execute(
        """
        UPDATE auth_refresh_tokens
        SET revoked_at = COALESCE(revoked_at, CURRENT_TIMESTAMP),
            revoke_reason = COALESCE(?, revoke_reason)
        WHERE family_id = ? AND revoked_at IS NULL
        """,
        (
            sanitize_text(revoke_reason, max_length=120) or "revoked",
            normalized_family_id,
        ),
    )


async def create_auth_exchange_code(
    *,
    client_id: str,
    access_token: str,
    refresh_token: str,
    expires_at: datetime,
) -> str:
    code = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO auth_exchange_codes (code, client_id, access_token, refresh_token, expires_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            code,
            sanitize_text(client_id, max_length=64) or "",
            sanitize_text(access_token, max_length=4000) or "",
            sanitize_text(refresh_token, max_length=4000) or "",
            _to_iso(expires_at) or _to_iso(_utc_now()),
        ),
    )
    return code


async def consume_auth_exchange_code(code: str) -> dict[str, Any] | None:
    normalized_code = sanitize_text(code, max_length=120)
    if not normalized_code:
        return None
    row = await fetch_one("SELECT * FROM auth_exchange_codes WHERE code = ?", (normalized_code,))
    if not row:
        return None
    expires_at = _parse_datetime(str(row.get("expires_at") or ""))
    used_at = _parse_datetime(str(row.get("used_at") or ""))
    if used_at is not None or expires_at is None or expires_at <= _utc_now():
        try:
            await execute("DELETE FROM auth_exchange_codes WHERE code = ?", (normalized_code,))
        except Exception:
            logger.warning("Unable to delete expired auth exchange code for code=%s", normalized_code)
        return None
    await execute(
        "UPDATE auth_exchange_codes SET used_at = CURRENT_TIMESTAMP WHERE code = ?",
        (normalized_code,),
    )
    return row


async def get_auth_failed_attempt_state(scope_key: str) -> dict[str, Any] | None:
    normalized_scope_key = sanitize_text(scope_key, max_length=255)
    if not normalized_scope_key:
        return None
    row = await fetch_one("SELECT * FROM auth_failed_attempts WHERE scope_key = ?", (normalized_scope_key,))
    if not row:
        return None
    expires_at = _parse_datetime(str(row.get("window_expires_at") or ""))
    if expires_at is not None and expires_at <= _utc_now():
        await execute("DELETE FROM auth_failed_attempts WHERE scope_key = ?", (normalized_scope_key,))
        return None
    return row


async def record_auth_failed_attempt(scope_key: str, *, window_seconds: int, max_attempts: int, lock_seconds: int | None = None) -> dict[str, Any]:
    normalized_scope_key = sanitize_text(scope_key, max_length=255)
    now = _utc_now()
    current = await get_auth_failed_attempt_state(normalized_scope_key)
    if current:
        attempt_count = int(current.get("attempt_count") or 0) + 1
        expires_at = _parse_datetime(str(current.get("window_expires_at") or "")) or (now + timedelta(seconds=window_seconds))
    else:
        attempt_count = 1
        expires_at = now + timedelta(seconds=window_seconds)
    effective_lock_seconds = int(lock_seconds or window_seconds)
    locked_until = (now + timedelta(seconds=effective_lock_seconds)) if attempt_count >= max_attempts else None
    await execute(
        """
        INSERT INTO auth_failed_attempts (scope_key, attempt_count, window_expires_at, locked_until, updated_at)
        VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(scope_key) DO UPDATE SET
            attempt_count = excluded.attempt_count,
            window_expires_at = excluded.window_expires_at,
            locked_until = excluded.locked_until,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            normalized_scope_key,
            attempt_count,
            _to_iso(expires_at) or _to_iso(now),
            _to_iso(locked_until),
        ),
    )
    return {
        "scope_key": normalized_scope_key,
        "attempt_count": attempt_count,
        "window_expires_at": _to_iso(expires_at),
        "locked_until": _to_iso(locked_until),
    }


async def clear_auth_failed_attempts(scope_key: str) -> None:
    normalized_scope_key = sanitize_text(scope_key, max_length=255)
    if not normalized_scope_key:
        return
    await execute("DELETE FROM auth_failed_attempts WHERE scope_key = ?", (normalized_scope_key,))


async def increment_rate_limit_counter(scope_key: str, *, window_seconds: int) -> int:
    normalized_scope_key = sanitize_text(scope_key, max_length=255)
    now = _utc_now()
    row = await fetch_one("SELECT * FROM request_rate_limits WHERE scope_key = ?", (normalized_scope_key,))
    expires_at = _parse_datetime(str((row or {}).get("window_expires_at") or ""))
    if row and expires_at is not None and expires_at > now:
        hit_count = int(row.get("hit_count") or 0) + 1
        next_expiry = expires_at
    else:
        hit_count = 1
        next_expiry = now + timedelta(seconds=window_seconds)
    await execute(
        """
        INSERT INTO request_rate_limits (scope_key, hit_count, window_expires_at, updated_at)
        VALUES (?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(scope_key) DO UPDATE SET
            hit_count = excluded.hit_count,
            window_expires_at = excluded.window_expires_at,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            normalized_scope_key,
            hit_count,
            _to_iso(next_expiry) or _to_iso(now),
        ),
    )
    return hit_count


async def get_persona_generation_cache(normalized_domain: str, *, max_age_hours: int = 48) -> dict[str, Any] | None:
    safe_domain = sanitize_text(normalized_domain, max_length=255).strip().lower()
    if not safe_domain:
        return None
    row = await fetch_one(
        "SELECT * FROM persona_generation_cache WHERE normalized_domain = ?",
        (safe_domain,),
    )
    if not row:
        return None
    updated_at = _parse_datetime(str(row.get("updated_at") or row.get("generated_at") or ""))
    now = _utc_now()
    if updated_at is None or updated_at < now - timedelta(hours=max_age_hours):
        return None
    payload_text = str(row.get("payload_json") or "").strip()
    if not payload_text:
        return None
    try:
        payload = json.loads(payload_text)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    return payload


async def upsert_persona_generation_cache(normalized_domain: str, source_url: str, payload: dict[str, Any]) -> None:
    safe_domain = sanitize_text(normalized_domain, max_length=255).strip().lower()
    safe_source_url = sanitize_text(source_url, max_length=1000).strip()
    if not safe_domain or not safe_source_url or not isinstance(payload, dict):
        return
    payload_json = json.dumps(payload, ensure_ascii=True, default=str)
    await execute(
        """
        INSERT INTO persona_generation_cache (normalized_domain, source_url, payload_json, generated_at, updated_at)
        VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        ON CONFLICT(normalized_domain) DO UPDATE SET
            source_url = excluded.source_url,
            payload_json = excluded.payload_json,
            updated_at = CURRENT_TIMESTAMP
        """,
        (safe_domain, safe_source_url, payload_json),
    )


async def update_persona_settings(
    client_id: str,
    system_prompt: str,
    tone: str | None,
    guardrails: str | None,
) -> dict[str, Any] | None:
    await execute(
        """
        UPDATE clients
        SET system_prompt = ?, tone = ?, guardrails = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            sanitize_text(system_prompt, max_length=4000) or "You are a helpful AI assistant.",
            _normalize_tone(tone),
            _normalize_text(guardrails, max_length=1000),
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def update_widget_settings(
    client_id: str,
    widget_color: str,
    widget_welcome_msg: str | None,
    widget_teaser_mode: str | None = None,
    widget_teaser_title: str | None = None,
    widget_teaser_text: str | None = None,
    widget_welcome_mode: str | None = None,
    widget_allowed_domains: list[str] | str | None = None,
    health_monitor_enabled: bool | None = None,
) -> dict[str, Any] | None:
    await execute(
        """
        UPDATE clients
        SET widget_color = ?, widget_welcome_msg = ?
        WHERE client_id = ?
        """,
        (
            _normalize_widget_color(widget_color),
            _normalize_text(widget_welcome_msg, max_length=300),
            client_id,
        ),
    )
    await execute(
        """
        INSERT INTO widget_preferences (client_id, teaser_mode, teaser_title, teaser_text, welcome_mode, updated_at)
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id) DO UPDATE SET
            teaser_mode = excluded.teaser_mode,
            teaser_title = excluded.teaser_title,
            teaser_text = excluded.teaser_text,
            welcome_mode = excluded.welcome_mode,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            client_id,
            _normalize_widget_mode(widget_teaser_mode),
            _normalize_text(widget_teaser_title, max_length=120),
            _normalize_text(widget_teaser_text, max_length=240),
            _normalize_welcome_mode(widget_welcome_mode),
        ),
    )
    safe_domains = _normalize_allowed_domains(widget_allowed_domains)
    await execute(
        """
        UPDATE widget_preferences
        SET allowed_domains = ?, health_monitor_enabled = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (
            json.dumps(safe_domains, ensure_ascii=True),
            1 if health_monitor_enabled else 0,
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def get_widget_preferences(client_id: str) -> dict[str, Any] | None:
    row = await fetch_one("SELECT * FROM widget_preferences WHERE client_id = ?", (client_id,))
    if not row:
        return None
    return {
        **row,
        "allowed_domains": _normalize_allowed_domains(row.get("allowed_domains")),
        "health_monitor_enabled": bool(row.get("health_monitor_enabled")),
    }


async def create_widget_upload(
    client_id: str,
    session_id: str,
    asset_url: str,
    asset_type: str,
    original_name: str | None = None,
) -> dict[str, Any] | None:
    upload_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO widget_uploads (id, client_id, session_id, asset_url, asset_type, original_name)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            upload_id,
            client_id,
            sanitize_text(session_id, max_length=120) or session_id,
            _normalize_text(asset_url, max_length=1000),
            sanitize_text(asset_type, max_length=80) or "application/octet-stream",
            _normalize_text(original_name, max_length=255),
        ),
    )
    return await fetch_one("SELECT * FROM widget_uploads WHERE id = ?", (upload_id,))


async def list_recent_widget_uploads(client_id: str, session_id: str, limit: int = 8) -> list[dict[str, Any]]:
    safe_limit = min(max(limit, 1), 20)
    return await fetch_all(
        """
        SELECT *
        FROM widget_uploads
        WHERE client_id = ? AND session_id = ?
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ?
        """,
        (
            client_id,
            sanitize_text(session_id, max_length=120) or session_id,
            safe_limit,
        ),
    )


async def get_whatsapp_account(client_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM whatsapp_accounts WHERE client_id = ?", (client_id,))


async def get_latest_connected_whatsapp_client() -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT clients.*
        FROM whatsapp_accounts
        JOIN clients ON clients.client_id = whatsapp_accounts.client_id
        WHERE lower(whatsapp_accounts.connection_status) = 'connected'
        ORDER BY datetime(whatsapp_accounts.updated_at) DESC, whatsapp_accounts.updated_at DESC
        LIMIT 1
        """
    )


async def get_latest_client_with_leads() -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT clients.*
        FROM leads
        JOIN clients ON clients.client_id = leads.client_id
        ORDER BY datetime(COALESCE(leads.updated_at, leads.created_at)) DESC, leads.created_at DESC
        LIMIT 1
        """
    )


async def upsert_whatsapp_account(
    client_id: str,
    *,
    connection_status: str,
    connected_phone: str | None = None,
    qr_available: bool = False,
    last_qr_at: str | None = None,
    last_error: str | None = None,
) -> dict[str, Any] | None:
    await _ensure_column("whatsapp_accounts", "connection_status")
    await _ensure_column("whatsapp_accounts", "connected_phone")
    await _ensure_column("whatsapp_accounts", "qr_available")
    await _ensure_column("whatsapp_accounts", "last_qr_at")
    await _ensure_column("whatsapp_accounts", "last_error")
    await _ensure_column("whatsapp_accounts", "updated_at")
    await execute(
        """
        INSERT INTO whatsapp_accounts (
            client_id,
            connection_status,
            connected_phone,
            qr_available,
            last_qr_at,
            last_error,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id) DO UPDATE SET
            connection_status = excluded.connection_status,
            connected_phone = excluded.connected_phone,
            qr_available = excluded.qr_available,
            last_qr_at = excluded.last_qr_at,
            last_error = excluded.last_error,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            client_id,
            _normalize_text(connection_status, max_length=40) or "disconnected",
            _normalize_text(connected_phone, max_length=40),
            1 if qr_available else 0,
            _normalize_text(last_qr_at, max_length=80),
            _normalize_text(last_error, max_length=500),
        ),
    )
    return await get_whatsapp_account(client_id)


async def get_whatsapp_chat_setting(client_id: str, phone_number: str) -> dict[str, Any] | None:
    return await fetch_one(
        "SELECT * FROM whatsapp_chat_settings WHERE client_id = ? AND phone_number = ?",
        (_normalize_text(client_id, max_length=100), normalize_phone_number(phone_number)),
    )


async def list_whatsapp_chat_settings(client_id: str) -> list[dict[str, Any]]:
    return await fetch_all(
        """
        SELECT *
        FROM whatsapp_chat_settings
        WHERE client_id = ?
        ORDER BY datetime(updated_at) DESC, phone_number ASC
        """,
        (_normalize_text(client_id, max_length=100),),
    )


async def upsert_whatsapp_chat_setting(client_id: str, phone_number: str, is_ai_active: bool) -> dict[str, Any] | None:
    normalized_phone = normalize_phone_number(phone_number)
    if not normalized_phone:
        return None
    await execute(
        """
        INSERT INTO whatsapp_chat_settings (client_id, phone_number, is_ai_active, updated_at)
        VALUES (?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id, phone_number) DO UPDATE SET
            is_ai_active = excluded.is_ai_active,
            updated_at = CURRENT_TIMESTAMP
        """,
        (_normalize_text(client_id, max_length=100), normalized_phone, 1 if is_ai_active else 0),
    )
    return await get_whatsapp_chat_setting(client_id, normalized_phone)


async def update_integrations(
    client_id: str,
    crm_webhook_url: str | None,
    google_sheets_webhook_url: str | None,
) -> dict[str, Any] | None:
    await execute(
        "UPDATE clients SET crm_webhook_url = ?, google_sheets_webhook_url = ?, updated_at = CURRENT_TIMESTAMP WHERE client_id = ?",
        (
            (crm_webhook_url or "").strip() or None,
            (google_sheets_webhook_url or "").strip() or None,
            client_id,
        ),
    )
    return await get_client_by_id(client_id)


async def update_subscription_status(client_id: str, subscription_status: str) -> dict[str, Any] | None:
    await execute(
        "UPDATE clients SET subscription_status = ? WHERE client_id = ?",
        (sanitize_text(subscription_status, max_length=50) or "trial", client_id),
    )
    return await get_client_by_id(client_id)


async def ensure_super_admin_account(email: str, password: str, name: str) -> dict[str, Any] | None:
    safe_email = _normalize_text(email, max_length=255)
    safe_name = _normalize_name(name)
    safe_password = (password or "").strip()
    if not safe_email or not safe_password:
        return None
    existing = await fetch_one("SELECT * FROM super_admins WHERE email = ?", (safe_email,))
    if existing:
        if not existing.get("password_hash"):
            password_hash = SUPER_ADMIN_PASSWORD_CONTEXT.hash(safe_password)
            await execute(
                """
                UPDATE super_admins
                SET password_hash = ?, name = ?, is_active = 1, updated_at = CURRENT_TIMESTAMP
                WHERE email = ?
                """,
                (password_hash, safe_name, safe_email),
            )
            return await fetch_one("SELECT * FROM super_admins WHERE email = ?", (safe_email,))
        return existing
    admin_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO super_admins (id, email, password_hash, name, is_active)
        VALUES (?, ?, ?, ?, 1)
        """,
        (admin_id, safe_email, SUPER_ADMIN_PASSWORD_CONTEXT.hash(safe_password), safe_name),
    )
    return await fetch_one("SELECT * FROM super_admins WHERE id = ?", (admin_id,))


async def get_super_admin_by_email(email: str) -> dict[str, Any] | None:
    safe_email = _normalize_text(email, max_length=255)
    if not safe_email:
        return None
    return await fetch_one("SELECT * FROM super_admins WHERE email = ?", (safe_email,))


async def get_super_admin_by_id(admin_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM super_admins WHERE id = ?", (sanitize_text(admin_id, max_length=100),))


def verify_super_admin_password(password: str, password_hash: str | None) -> bool:
    if not password_hash or not password:
        return False
    return SUPER_ADMIN_PASSWORD_CONTEXT.verify(password, password_hash)


async def update_super_admin_credentials(admin_id: str, *, email: str, password: str | None, name: str) -> dict[str, Any] | None:
    existing = await get_super_admin_by_id(admin_id)
    if not existing:
        return None
    safe_email = _normalize_text(email, max_length=255) or existing["email"]
    safe_name = _normalize_name(name) or existing["name"]
    if password:
        password_hash = SUPER_ADMIN_PASSWORD_CONTEXT.hash(password.strip())
        await execute(
            """
            UPDATE super_admins
            SET email = ?, password_hash = ?, name = ?, updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (safe_email, password_hash, safe_name, admin_id),
        )
    else:
        await execute(
            """
            UPDATE super_admins
            SET email = ?, name = ?, updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (safe_email, safe_name, admin_id),
        )
    return await get_super_admin_by_id(admin_id)


async def list_client_leads(client_id: str) -> list[dict[str, Any]]:
    has_updated_at = await _table_has_column("leads", "updated_at")
    has_is_active = await _table_has_column("leads", "is_active")
    if has_updated_at and has_is_active:
        query = "SELECT * FROM leads WHERE client_id = ? AND is_active = 1 ORDER BY datetime(updated_at) DESC, datetime(created_at) DESC"
    elif has_updated_at:
        query = "SELECT * FROM leads WHERE client_id = ? ORDER BY datetime(updated_at) DESC, datetime(created_at) DESC"
    elif has_is_active:
        query = "SELECT * FROM leads WHERE client_id = ? AND is_active = 1 ORDER BY datetime(created_at) DESC"
    else:
        query = "SELECT * FROM leads WHERE client_id = ? ORDER BY datetime(created_at) DESC"
    return await fetch_all(query, (client_id,))


async def list_recent_client_leads(client_id: str, limit: int = 4) -> list[dict[str, Any]]:
    safe_limit = min(max(limit, 1), 20)
    has_updated_at = await _table_has_column("leads", "updated_at")
    has_is_active = await _table_has_column("leads", "is_active")
    if has_updated_at and has_is_active:
        query = "SELECT * FROM leads WHERE client_id = ? AND is_active = 1 ORDER BY datetime(updated_at) DESC, datetime(created_at) DESC LIMIT ?"
    elif has_updated_at:
        query = "SELECT * FROM leads WHERE client_id = ? ORDER BY datetime(updated_at) DESC, datetime(created_at) DESC LIMIT ?"
    elif has_is_active:
        query = "SELECT * FROM leads WHERE client_id = ? AND is_active = 1 ORDER BY datetime(created_at) DESC LIMIT ?"
    else:
        query = "SELECT * FROM leads WHERE client_id = ? ORDER BY datetime(created_at) DESC LIMIT ?"
    return await fetch_all(query, (client_id, safe_limit))


async def count_client_leads(client_id: str) -> int:
    query = "SELECT COUNT(*) AS total FROM leads WHERE client_id = ?"
    if await _table_has_column("leads", "is_active"):
        query += " AND is_active = 1"
    row = await fetch_one(query, (client_id,))
    return int(row["total"]) if row and row.get("total") is not None else 0


async def record_knowledge_source(client_id: str, source_type: str, source_label: str) -> dict[str, Any] | None:
    normalized_type = sanitize_text(source_type, max_length=50) or "manual"
    normalized_label = sanitize_text(source_label, max_length=500) or "manual-entry"
    source_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO knowledge_sources (id, client_id, source_type, source_label)
        VALUES (?, ?, ?, ?)
        """,
        (source_id, client_id, normalized_type, normalized_label),
    )
    return await fetch_one("SELECT * FROM knowledge_sources WHERE id = ?", (source_id,))


async def get_knowledge_summary(client_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM knowledge_summary WHERE client_id = ?", (client_id,))


async def recompute_knowledge_summary(client_id: str) -> dict[str, Any] | None:
    scanned_row = await fetch_one("SELECT COUNT(*) AS total FROM knowledge_sources WHERE client_id = ? AND source_type = 'scrape'", (client_id,))
    manual_row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type IN ('manual', 'text')
        """,
        (client_id,),
    )
    uploaded_row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type NOT IN ('manual', 'text', 'scrape', 'business_profile', 'internal_sop')
        """,
        (client_id,),
    )
    sop_row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url LIKE 'internal-sop://%'
          AND (archived_at IS NULL OR archived_at = '')
          AND (sop_expires_at IS NULL OR datetime(sop_expires_at) > CURRENT_TIMESTAMP)
        """,
        (client_id,),
    )
    await execute(
        """
        INSERT INTO knowledge_summary (client_id, scanned_websites, uploaded_files, manual_entries, internal_sops, updated_at)
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id) DO UPDATE SET
            scanned_websites = excluded.scanned_websites,
            uploaded_files = excluded.uploaded_files,
            manual_entries = excluded.manual_entries,
            internal_sops = excluded.internal_sops,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            client_id,
            int((scanned_row or {}).get("total") or 0),
            int((uploaded_row or {}).get("total") or 0),
            int((manual_row or {}).get("total") or 0),
            int((sop_row or {}).get("total") or 0),
        ),
    )
    summary = await get_knowledge_summary(client_id)
    try:
        await recompute_dashboard_summary_row(client_id, knowledge_summary_override=summary)
    except Exception:
        logger.exception("Unable to refresh dashboard summary after knowledge summary update for %s", client_id)
    return summary


def _serialize_dashboard_recent_leads(items: list[dict[str, Any]] | None) -> str:
    compact_items: list[dict[str, Any]] = []
    for item in items or []:
        compact_items.append(
            {
                "id": sanitize_text(item.get("id"), max_length=80) or "",
                "session_id": sanitize_text(item.get("session_id"), max_length=120) or "",
                "user_name": _normalize_text(item.get("user_name"), max_length=120),
                "user_phone": _normalize_text(item.get("user_phone"), max_length=40),
                "created_at": _normalize_text(item.get("created_at"), max_length=80),
            }
        )
    return json.dumps(compact_items[:4], ensure_ascii=True, separators=(",", ":"))


def _parse_dashboard_recent_leads(value: Any) -> list[dict[str, Any]]:
    parsed = _parse_json_records(value)
    return [
        {
            "id": sanitize_text(item.get("id"), max_length=80) or "",
            "session_id": sanitize_text(item.get("session_id"), max_length=120) or "",
            "user_name": _normalize_text(item.get("user_name"), max_length=120),
            "user_phone": _normalize_text(item.get("user_phone"), max_length=40),
            "created_at": _normalize_text(item.get("created_at"), max_length=80),
        }
        for item in parsed[:4]
    ]


def _calculate_dashboard_conversion_rate(total_leads: int, active_sessions: int) -> int:
    safe_total_leads = max(int(total_leads or 0), 0)
    safe_active_sessions = max(int(active_sessions or 0), 0)
    denominator = max(safe_total_leads + (safe_active_sessions * 3), 1)
    return min(100, round((safe_total_leads / denominator) * 100)) if safe_total_leads else 0


async def get_dashboard_summary_row(client_id: str) -> dict[str, Any] | None:
    row = await fetch_one("SELECT * FROM dashboard_summary WHERE client_id = ?", (client_id,))
    if not row:
        return None
    row = dict(row)
    row["recent_leads"] = _parse_dashboard_recent_leads(row.get("recent_leads_json"))
    return row


async def upsert_dashboard_summary_row(
    client_id: str,
    *,
    total_leads: int,
    active_sessions: int,
    knowledge_sources: int,
    recent_leads: list[dict[str, Any]] | None,
) -> dict[str, Any] | None:
    safe_total_leads = max(int(total_leads or 0), 0)
    safe_active_sessions = max(int(active_sessions or 0), 0)
    safe_knowledge_sources = max(int(knowledge_sources or 0), 0)
    conversion_rate = _calculate_dashboard_conversion_rate(safe_total_leads, safe_active_sessions)
    await execute(
        """
        INSERT INTO dashboard_summary (
            client_id,
            total_leads,
            active_sessions,
            knowledge_sources,
            conversion_rate,
            recent_leads_json,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id) DO UPDATE SET
            total_leads = excluded.total_leads,
            active_sessions = excluded.active_sessions,
            knowledge_sources = excluded.knowledge_sources,
            conversion_rate = excluded.conversion_rate,
            recent_leads_json = excluded.recent_leads_json,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            client_id,
            safe_total_leads,
            safe_active_sessions,
            safe_knowledge_sources,
            conversion_rate,
            _serialize_dashboard_recent_leads(recent_leads),
        ),
    )
    return await get_dashboard_summary_row(client_id)


async def recompute_dashboard_summary_row(
    client_id: str,
    *,
    knowledge_summary_override: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    from chat_memory import count_active_sessions

    total_leads, active_sessions, recent_leads = await asyncio.gather(
        count_client_leads(client_id),
        count_active_sessions(client_id),
        list_recent_client_leads(client_id, limit=4),
    )
    knowledge_summary = knowledge_summary_override if knowledge_summary_override is not None else await get_knowledge_summary(client_id)
    if knowledge_summary is None:
        knowledge_summary = {
            "scanned_websites": 0,
            "uploaded_files": 0,
            "manual_entries": 0,
            "internal_sops": 0,
        }
    knowledge_sources = sum(
        int((knowledge_summary or {}).get(field) or 0)
        for field in ("scanned_websites", "uploaded_files", "manual_entries", "internal_sops")
    )
    return await upsert_dashboard_summary_row(
        client_id,
        total_leads=total_leads,
        active_sessions=active_sessions,
        knowledge_sources=knowledge_sources,
        recent_leads=recent_leads,
    )


async def create_dashboard_audit_log(
    client_id: str | None,
    event_type: str,
    severity: str,
    note: str | None,
    *,
    fingerprint: str | None = None,
) -> dict[str, Any] | None:
    log_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO dashboard_audit_logs (id, client_id, event_type, severity, fingerprint, note)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            log_id,
            _normalize_text(client_id, max_length=100),
            sanitize_text(event_type, max_length=80) or "dashboard.event",
            sanitize_text(severity, max_length=20) or "warn",
            _normalize_text(fingerprint, max_length=180),
            _normalize_text(note, max_length=2000),
        ),
    )
    return await fetch_one("SELECT * FROM dashboard_audit_logs WHERE id = ?", (log_id,))


def _parse_system_error_log_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    parsed = dict(row)
    try:
        parsed["metadata"] = json.loads(str(parsed.get("metadata_json") or "{}"))
    except json.JSONDecodeError:
        parsed["metadata"] = {}
    parsed["status"] = "resolved" if parsed.get("resolved_at") else "active"
    return parsed


async def create_system_error_log(
    *,
    severity: str,
    error_type: str | None,
    root_cause: str,
    file_path: str | None,
    line_number: int | None,
    stack_trace: str,
    fingerprint: str,
    request_path: str | None = None,
    request_method: str | None = None,
    request_id: str | None = None,
    actor_scope: str | None = None,
    actor_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    safe_fingerprint = sanitize_text(fingerprint, max_length=255) or ""
    if not safe_fingerprint:
        return None
    existing = await fetch_one(
        "SELECT * FROM system_error_logs WHERE fingerprint = ? AND resolved_at IS NULL ORDER BY datetime(last_seen_at) DESC LIMIT 1",
        (safe_fingerprint,),
    )
    safe_metadata = scrub_sensitive_data(metadata or {}, max_length=4000)
    if existing:
        await execute(
            """
            UPDATE system_error_logs
            SET severity = ?,
                error_type = ?,
                root_cause = ?,
                file_path = ?,
                line_number = ?,
                stack_trace = ?,
                request_path = ?,
                request_method = ?,
                request_id = ?,
                actor_scope = ?,
                actor_id = ?,
                metadata_json = ?,
                occurrence_count = occurrence_count + 1,
                last_seen_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (
                sanitize_text(severity, max_length=20) or "critical",
                sanitize_text(error_type, max_length=120),
                scrub_sensitive_data(root_cause, max_length=1000),
                sanitize_text(file_path, max_length=500),
                int(line_number or 0) or None,
                scrub_sensitive_data(stack_trace, max_length=12000),
                sanitize_text(request_path, max_length=255),
                sanitize_text(request_method, max_length=20),
                sanitize_text(request_id, max_length=120),
                sanitize_text(actor_scope, max_length=40),
                sanitize_text(actor_id, max_length=120),
                safe_metadata,
                existing["id"],
            ),
        )
        return _parse_system_error_log_row(await fetch_one("SELECT * FROM system_error_logs WHERE id = ?", (existing["id"],)))

    log_id = f"err_{uuid.uuid4().hex}"
    await execute(
        """
        INSERT INTO system_error_logs (
            id,
            severity,
            error_type,
            root_cause,
            file_path,
            line_number,
            stack_trace,
            fingerprint,
            request_path,
            request_method,
            request_id,
            actor_scope,
            actor_id,
            metadata_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            log_id,
            sanitize_text(severity, max_length=20) or "critical",
            sanitize_text(error_type, max_length=120),
            scrub_sensitive_data(root_cause, max_length=1000),
            sanitize_text(file_path, max_length=500),
            int(line_number or 0) or None,
            scrub_sensitive_data(stack_trace, max_length=12000),
            safe_fingerprint,
            sanitize_text(request_path, max_length=255),
            sanitize_text(request_method, max_length=20),
            sanitize_text(request_id, max_length=120),
            sanitize_text(actor_scope, max_length=40),
            sanitize_text(actor_id, max_length=120),
            safe_metadata,
        ),
    )
    return _parse_system_error_log_row(await fetch_one("SELECT * FROM system_error_logs WHERE id = ?", (log_id,)))


async def list_system_error_logs(
    *,
    severity: str | None = None,
    search: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    status: str = "active",
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    where_clauses = ["1 = 1"]
    params: list[Any] = []
    if status == "active":
        where_clauses.append("resolved_at IS NULL")
    elif status == "resolved":
        where_clauses.append("resolved_at IS NOT NULL")
    safe_severity = sanitize_text(severity, max_length=20) or ""
    if safe_severity:
        where_clauses.append("lower(severity) = ?")
        params.append(safe_severity.lower())
    safe_search = scrub_sensitive_data(search or "", max_length=120).strip()
    if safe_search:
        like_value = f"%{safe_search.lower()}%"
        where_clauses.append("(lower(root_cause) LIKE ? OR lower(file_path) LIKE ? OR lower(stack_trace) LIKE ?)")
        params.extend([like_value, like_value, like_value])
    safe_date_from = sanitize_text(date_from, max_length=40) or ""
    if safe_date_from:
        where_clauses.append("datetime(last_seen_at) >= datetime(?)")
        params.append(safe_date_from)
    safe_date_to = sanitize_text(date_to, max_length=40) or ""
    if safe_date_to:
        where_clauses.append("datetime(last_seen_at) <= datetime(?)")
        params.append(safe_date_to)
    offset = max(page - 1, 0) * max(page_size, 1)
    where_sql = " AND ".join(where_clauses)
    total_row = await fetch_one(f"SELECT COUNT(*) AS total FROM system_error_logs WHERE {where_sql}", tuple(params))
    rows = await fetch_all(
        f"""
        SELECT *
        FROM system_error_logs
        WHERE {where_sql}
        ORDER BY
            CASE severity
                WHEN 'critical' THEN 0
                WHEN 'warning' THEN 1
                ELSE 2
            END,
            datetime(last_seen_at) DESC,
            id DESC
        LIMIT ? OFFSET ?
        """,
        (*params, max(page_size, 1), offset),
    )
    active_row = await fetch_one("SELECT COUNT(*) AS total FROM system_error_logs WHERE resolved_at IS NULL", ())
    resolved_row = await fetch_one("SELECT COUNT(*) AS total FROM system_error_logs WHERE resolved_at IS NOT NULL", ())
    total = int((total_row or {}).get("total") or 0)
    return {
        "items": [_parse_system_error_log_row(row) for row in rows if row],
        "total": total,
        "page": max(page, 1),
        "page_size": max(page_size, 1),
        "total_pages": max(math.ceil(total / max(page_size, 1)), 1),
        "active_count": int((active_row or {}).get("total") or 0),
        "resolved_count": int((resolved_row or {}).get("total") or 0),
    }


async def resolve_system_error_log(log_id: str) -> dict[str, Any] | None:
    safe_log_id = sanitize_text(log_id, max_length=120) or ""
    if not safe_log_id:
        return None
    await execute(
        """
        UPDATE system_error_logs
        SET resolved_at = CURRENT_TIMESTAMP
        WHERE id = ? AND resolved_at IS NULL
        """,
        (safe_log_id,),
    )
    return _parse_system_error_log_row(await fetch_one("SELECT * FROM system_error_logs WHERE id = ?", (safe_log_id,)))


def _parse_site_health_event_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    metadata_raw = row.get("metadata_json")
    metadata: dict[str, Any] = {}
    if isinstance(metadata_raw, str) and metadata_raw.strip():
        try:
            parsed = json.loads(metadata_raw)
        except Exception:  # noqa: BLE001
            parsed = {}
        if isinstance(parsed, dict):
            metadata = parsed
    return {
        **row,
        "metric_value": float(row.get("metric_value") or 0) if row.get("metric_value") is not None else None,
        "line_number": int(row.get("line_number") or 0) or None,
        "column_number": int(row.get("column_number") or 0) or None,
        "occurrence_count": int(row.get("occurrence_count") or 0),
        "metadata": metadata,
        "is_active": not bool(row.get("resolved_at")),
    }


async def create_or_update_site_health_event(
    *,
    client_id: str,
    page_url: str,
    event_type: str,
    severity: str,
    metric_name: str | None = None,
    metric_value: float | int | None = None,
    metric_unit: str | None = None,
    browser_name: str | None = None,
    device_type: str | None = None,
    script_url: str | None = None,
    line_number: int | None = None,
    column_number: int | None = None,
    message: str | None = None,
    stack_trace: str | None = None,
    fingerprint: str | None = None,
    ip_address: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    safe_page_url = _normalize_site_health_url(page_url)
    if not safe_client_id or not safe_page_url:
        return None
    safe_page_path = _normalize_site_health_path(safe_page_url)
    safe_event_type = sanitize_text(event_type, max_length=40) or "js_error"
    safe_severity = _normalize_site_health_severity(severity)
    safe_metric_name = sanitize_text(metric_name, max_length=80) or None
    safe_script_url = _normalize_site_health_url(script_url) if script_url else None
    safe_message = scrub_sensitive_data(message or "", max_length=2000) or None
    safe_stack_trace = scrub_sensitive_data(stack_trace or "", max_length=12000) or None
    safe_browser_name = _normalize_site_health_browser(browser_name)
    safe_device_type = sanitize_text(device_type, max_length=40) or None
    safe_fingerprint = sanitize_text(fingerprint, max_length=255) or _site_health_fingerprint(
        event_type=safe_event_type,
        page_path=safe_page_path,
        metric_name=safe_metric_name,
        script_url=safe_script_url,
        line_number=int(line_number or 0) or None,
        message=safe_message,
        browser_name=safe_browser_name,
        device_type=safe_device_type,
    )
    safe_metadata = scrub_sensitive_data(metadata or {}, max_length=4000)
    existing = await fetch_one(
        """
        SELECT *
        FROM site_health_events
        WHERE client_id = ? AND fingerprint = ? AND resolved_at IS NULL
        ORDER BY datetime(last_seen_at) DESC
        LIMIT 1
        """,
        (safe_client_id, safe_fingerprint),
    )
    if existing:
        await execute(
            """
            UPDATE site_health_events
            SET page_url = ?,
                page_path = ?,
                severity = ?,
                metric_name = ?,
                metric_value = ?,
                metric_unit = ?,
                browser_name = ?,
                device_type = ?,
                script_url = ?,
                line_number = ?,
                column_number = ?,
                message = ?,
                stack_trace = ?,
                anonymized_ip = ?,
                metadata_json = ?,
                occurrence_count = occurrence_count + 1,
                last_seen_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (
                safe_page_url,
                safe_page_path,
                safe_severity,
                safe_metric_name,
                float(metric_value) if metric_value is not None else None,
                sanitize_text(metric_unit, max_length=20),
                safe_browser_name,
                safe_device_type,
                safe_script_url,
                int(line_number or 0) or None,
                int(column_number or 0) or None,
                safe_message,
                safe_stack_trace,
                anonymize_ip_address(ip_address),
                safe_metadata,
                existing["id"],
            ),
        )
        return _parse_site_health_event_row(await fetch_one("SELECT * FROM site_health_events WHERE id = ?", (existing["id"],)))

    event_id = f"she_{uuid.uuid4().hex}"
    await execute(
        """
        INSERT INTO site_health_events (
            id,
            client_id,
            page_url,
            page_path,
            event_type,
            severity,
            metric_name,
            metric_value,
            metric_unit,
            browser_name,
            device_type,
            script_url,
            line_number,
            column_number,
            message,
            stack_trace,
            fingerprint,
            anonymized_ip,
            metadata_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            event_id,
            safe_client_id,
            safe_page_url,
            safe_page_path,
            safe_event_type,
            safe_severity,
            safe_metric_name,
            float(metric_value) if metric_value is not None else None,
            sanitize_text(metric_unit, max_length=20),
            safe_browser_name,
            safe_device_type,
            safe_script_url,
            int(line_number or 0) or None,
            int(column_number or 0) or None,
            safe_message,
            safe_stack_trace,
            safe_fingerprint,
            anonymize_ip_address(ip_address),
            safe_metadata,
        ),
    )
    return _parse_site_health_event_row(await fetch_one("SELECT * FROM site_health_events WHERE id = ?", (event_id,)))


async def list_client_site_health_events(
    client_id: str,
    *,
    page: int = 1,
    page_size: int = 20,
    severity: str | None = None,
    search: str | None = None,
    page_path: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    where_clauses = ["client_id = ?"]
    params: list[Any] = [safe_client_id]
    safe_severity = _normalize_site_health_severity(severity) if severity else ""
    if safe_severity:
        where_clauses.append("severity = ?")
        params.append(safe_severity)
    safe_search = scrub_sensitive_data(search or "", max_length=120).strip().lower()
    if safe_search:
        like_value = f"%{safe_search}%"
        where_clauses.append("(lower(message) LIKE ? OR lower(script_url) LIKE ? OR lower(page_path) LIKE ? OR lower(stack_trace) LIKE ?)")
        params.extend([like_value, like_value, like_value, like_value])
    safe_page_path = sanitize_text(page_path, max_length=500) or ""
    if safe_page_path:
        where_clauses.append("page_path = ?")
        params.append(safe_page_path)
    safe_date_from = sanitize_text(date_from, max_length=40) or ""
    if safe_date_from:
        where_clauses.append("datetime(last_seen_at) >= datetime(?)")
        params.append(safe_date_from)
    safe_date_to = sanitize_text(date_to, max_length=40) or ""
    if safe_date_to:
        where_clauses.append("datetime(last_seen_at) <= datetime(?)")
        params.append(safe_date_to)
    offset = max(page - 1, 0) * max(page_size, 1)
    where_sql = " AND ".join(where_clauses)
    total_row = await fetch_one(f"SELECT COUNT(*) AS total FROM site_health_events WHERE {where_sql}", tuple(params))
    rows = await fetch_all(
        f"""
        SELECT *
        FROM site_health_events
        WHERE {where_sql}
        ORDER BY
            CASE severity
                WHEN 'critical' THEN 0
                WHEN 'warning' THEN 1
                ELSE 2
            END,
            datetime(last_seen_at) DESC,
            id DESC
        LIMIT ? OFFSET ?
        """,
        (*params, max(page_size, 1), offset),
    )
    total = int((total_row or {}).get("total") or 0)
    return {
        "items": [_parse_site_health_event_row(row) for row in rows if row],
        "total": total,
        "page": max(page, 1),
        "page_size": max(page_size, 1),
        "total_pages": max(math.ceil(total / max(page_size, 1)), 1),
    }


async def list_client_site_health_pages(client_id: str, *, limit: int = 50) -> list[dict[str, Any]]:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    rows = await fetch_all(
        """
        SELECT
            page_path,
            MAX(page_url) AS page_url,
            SUM(CASE WHEN event_type IN ('js_error', 'promise_rejection', 'asset_error') THEN occurrence_count ELSE 0 END) AS error_count,
            SUM(CASE WHEN event_type = 'web_vital' AND severity != 'info' THEN occurrence_count ELSE 0 END) AS speed_issue_count,
            MAX(last_seen_at) AS last_seen_at
        FROM site_health_events
        WHERE client_id = ?
        GROUP BY page_path
        ORDER BY (error_count + speed_issue_count) DESC, datetime(last_seen_at) DESC
        LIMIT ?
        """,
        (safe_client_id, min(max(limit, 1), 100)),
    )
    return [
        {
            "page_path": sanitize_text(row.get("page_path"), max_length=500) or "/",
            "page_url": sanitize_text(row.get("page_url"), max_length=1000) or "",
            "error_count": int(row.get("error_count") or 0),
            "speed_issue_count": int(row.get("speed_issue_count") or 0),
            "last_seen_at": row.get("last_seen_at"),
        }
        for row in rows
        if row
    ]


async def get_client_site_health_summary(client_id: str) -> dict[str, Any]:
    safe_client_id = sanitize_text(client_id, max_length=100) or ""
    totals = await fetch_one(
        """
        SELECT
            COUNT(*) AS total_issues,
            COUNT(DISTINCT page_path) AS affected_pages,
            SUM(CASE WHEN severity = 'critical' THEN occurrence_count ELSE 0 END) AS critical_count,
            SUM(CASE WHEN event_type = 'web_vital' AND severity != 'info' THEN occurrence_count ELSE 0 END) AS speed_issue_count
        FROM site_health_events
        WHERE client_id = ?
        """,
        (safe_client_id,),
    )
    live_rows = await fetch_all(
        """
        SELECT *
        FROM site_health_events
        WHERE client_id = ? AND datetime(last_seen_at) >= datetime('now', '-30 minutes')
        ORDER BY
            CASE severity
                WHEN 'critical' THEN 0
                WHEN 'warning' THEN 1
                ELSE 2
            END,
            datetime(last_seen_at) DESC
        LIMIT 12
        """,
        (safe_client_id,),
    )
    browser_rows = await fetch_all(
        """
        SELECT browser_name, device_type, SUM(occurrence_count) AS total
        FROM site_health_events
        WHERE client_id = ? AND datetime(last_seen_at) >= datetime('now', '-24 hours')
        GROUP BY browser_name, device_type
        ORDER BY total DESC
        LIMIT 6
        """,
        (safe_client_id,),
    )
    lcp_stats = await fetch_one(
        """
        SELECT
            AVG(CASE WHEN datetime(last_seen_at) >= datetime('now', '-24 hours') THEN metric_value END) AS avg_recent_lcp,
            AVG(CASE WHEN datetime(last_seen_at) < datetime('now', '-24 hours') AND datetime(last_seen_at) >= datetime('now', '-48 hours') THEN metric_value END) AS avg_previous_lcp
        FROM site_health_events
        WHERE client_id = ? AND event_type = 'web_vital' AND metric_name = 'LCP'
        """,
        (safe_client_id,),
    )
    hot_spot = await fetch_one(
        """
        SELECT page_path, SUM(occurrence_count) AS total
        FROM site_health_events
        WHERE client_id = ? AND datetime(last_seen_at) >= datetime('now', '-24 hours')
        GROUP BY page_path
        ORDER BY total DESC, datetime(MAX(last_seen_at)) DESC
        LIMIT 1
        """,
        (safe_client_id,),
    )
    recent_lcp = float((lcp_stats or {}).get("avg_recent_lcp") or 0)
    previous_lcp = float((lcp_stats or {}).get("avg_previous_lcp") or 0)
    alerts: list[dict[str, Any]] = []
    if recent_lcp >= 2500:
        alerts.append(
            {
                "type": "speed",
                "severity": "warning" if recent_lcp < 4000 else "critical",
                "title": "LCP is trending slow",
                "body": f"Recent LCP is averaging {round(recent_lcp)}ms across monitored pages.",
            }
        )
    if previous_lcp > 0 and recent_lcp > previous_lcp * 1.2:
        alerts.append(
            {
                "type": "trend",
                "severity": "warning",
                "title": "Page load time is increasing",
                "body": f"Recent LCP is up {round(((recent_lcp - previous_lcp) / previous_lcp) * 100)}% versus the prior 24 hours.",
            }
        )
    if hot_spot and int(hot_spot.get("total") or 0) >= 10:
        alerts.append(
            {
                "type": "errors",
                "severity": "critical" if int(hot_spot.get("total") or 0) >= 25 else "warning",
                "title": "One page is attracting most failures",
                "body": f"{sanitize_text(hot_spot.get('page_path'), max_length=300) or '/'} recorded {int(hot_spot.get('total') or 0)} health events in the last 24 hours.",
            }
        )
    return {
        "totals": {
            "total_issues": int((totals or {}).get("total_issues") or 0),
            "affected_pages": int((totals or {}).get("affected_pages") or 0),
            "critical_count": int((totals or {}).get("critical_count") or 0),
            "speed_issue_count": int((totals or {}).get("speed_issue_count") or 0),
        },
        "live_issues": [_parse_site_health_event_row(row) for row in live_rows if row],
        "browser_hotspots": [
            {
                "browser_name": sanitize_text(row.get("browser_name"), max_length=120) or "Unknown",
                "device_type": sanitize_text(row.get("device_type"), max_length=40) or "unknown",
                "count": int(row.get("total") or 0),
            }
            for row in browser_rows
            if row
        ],
        "predictive_alerts": alerts,
    }


async def create_knowledge_activity_log(client_id: str, activity_type: str, source_label: str | None, body: str | None) -> dict[str, Any] | None:
    log_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO knowledge_activity_logs (id, client_id, activity_type, source_label, body)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            log_id,
            client_id,
            sanitize_text(activity_type, max_length=50) or "knowledge",
            _normalize_text(source_label, max_length=255),
            _normalize_text(body, max_length=2000),
        ),
    )
    await prune_knowledge_activity_logs(client_id)
    return await fetch_one("SELECT * FROM knowledge_activity_logs WHERE id = ?", (log_id,))


async def bulk_insert_analytics_logs(rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    placeholders: list[str] = []
    params: list[Any] = []
    for row in rows:
        placeholders.append("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        params.extend(
            [
                str(uuid.uuid4()),
                sanitize_text(row.get("client_id"), max_length=100) or "",
                sanitize_text(row.get("session_id"), max_length=120) or "",
                _normalize_text(row.get("ip_address"), max_length=128),
                sanitize_text(row.get("url"), max_length=2000) or "",
                _normalize_text(row.get("path"), max_length=500),
                _normalize_text(row.get("referrer"), max_length=2000),
                _normalize_text(row.get("user_agent"), max_length=1000),
                _normalize_text(row.get("page_title"), max_length=255),
                _normalize_text(row.get("host"), max_length=255),
                _normalize_text(row.get("created_at"), max_length=64) or _utc_now().isoformat(),
            ]
        )
    query = (
        "INSERT INTO analytics_logs "
        "(id, client_id, session_id, ip_address, url, path, referrer, user_agent, page_title, host, created_at) VALUES "
        + ", ".join(placeholders)
    )
    await execute(query, tuple(params))
    return len(rows)


async def list_recent_analytics_logs(client_id: str, limit: int = 40, *, history_days: int | None = None) -> list[dict[str, Any]]:
    safe_limit = min(max(limit, 1), 200)
    normalized_client_id = sanitize_text(client_id, max_length=100) or ""
    params: list[Any] = [normalized_client_id]
    history_clause = ""
    if history_days is not None and history_days > 0:
        safe_history_days = min(max(int(history_days), 1), 3650)
        history_clause = f" AND datetime(created_at) >= datetime('now', '-{safe_history_days} day')"
    return await fetch_all(
        f"""
        SELECT *
        FROM analytics_logs
        WHERE client_id = ?{history_clause}
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ?
        """,
        (*params, safe_limit),
    )


async def prune_knowledge_activity_logs(client_id: str) -> None:
    await execute(
        """
        DELETE FROM knowledge_activity_logs
        WHERE client_id = ? AND datetime(created_at) < datetime('now', '-30 day')
        """,
        (client_id,),
    )
    rows = await fetch_all(
        """
        SELECT id
        FROM knowledge_activity_logs
        WHERE client_id = ?
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT -1 OFFSET 50
        """,
        (client_id,),
    )
    if rows:
        await execute(
            f"DELETE FROM knowledge_activity_logs WHERE id IN ({','.join('?' for _ in rows)})",
            tuple(str(row.get('id') or '') for row in rows),
        )


async def list_knowledge_activity_logs(client_id: str, limit: int = 10) -> list[dict[str, Any]]:
    await prune_knowledge_activity_logs(client_id)
    safe_limit = min(max(limit, 1), 50)
    return await fetch_all(
        """
        SELECT *
        FROM knowledge_activity_logs
        WHERE client_id = ?
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ?
        """,
        (client_id, safe_limit),
    )


async def count_knowledge_sources(client_id: str) -> int:
    row = await fetch_one("SELECT COUNT(*) AS total FROM knowledge_sources WHERE client_id = ?", (client_id,))
    return int(row["total"]) if row and row.get("total") is not None else 0


async def count_knowledge_sources_by_type(client_id: str, source_type: str) -> int:
    normalized_source_type = sanitize_text(source_type, max_length=50) or ""
    if not normalized_source_type:
        return 0
    row = await fetch_one(
        "SELECT COUNT(*) AS total FROM knowledge_sources WHERE client_id = ? AND source_type = ?",
        (client_id, normalized_source_type),
    )
    return int(row["total"]) if row and row.get("total") is not None else 0


async def count_distinct_knowledge_chunk_sources_by_type(client_id: str, source_type: str) -> int:
    normalized_source_type = sanitize_text(source_type, max_length=50) or ""
    if not normalized_source_type:
        return 0
    row = await fetch_one(
        """
        SELECT COUNT(DISTINCT COALESCE(NULLIF(source_url, ''), id)) AS total
        FROM knowledge_chunks
        WHERE client_id = ? AND source_type = ?
        """,
        (client_id, normalized_source_type),
    )
    return int(row["total"]) if row and row.get("total") is not None else 0


async def count_pending_knowledge_crawl_jobs(client_id: str) -> int:
    row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM knowledge_crawl_jobs
        WHERE client_id = ?
          AND status IN ('pending', 'processing')
        """,
        (client_id,),
    )
    return int(row["total"]) if row and row.get("total") is not None else 0


async def count_knowledge_chunks(client_id: str) -> int:
    row = await fetch_one("SELECT COUNT(*) AS total FROM knowledge_chunks WHERE client_id = ?", (client_id,))
    return int(row["total"]) if row and row.get("total") is not None else 0


async def create_knowledge_chunks(
    client_id: str,
    source_url: str | None,
    source_type: str,
    chunk_texts: list[str],
    extra_metadata: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    normalized_source_url = _normalize_text(source_url, max_length=1000)
    normalized_source_type = sanitize_text(source_type, max_length=50) or "manual"
    extra_metadata = extra_metadata or {}
    normalized_sop_title = _normalize_text(extra_metadata.get("sop_title"), max_length=180)
    normalized_sop_category = _normalize_text(extra_metadata.get("sop_category"), max_length=120)
    normalized_sop_priority = sanitize_text(extra_metadata.get("sop_priority"), max_length=20) or "medium"
    if normalized_sop_priority not in {"high", "medium", "low"}:
        normalized_sop_priority = "medium"
    normalized_sop_expires_at = _normalize_text(extra_metadata.get("sop_expires_at"), max_length=80)
    created_chunks: list[dict[str, Any]] = []
    for chunk_text in chunk_texts:
        normalized_chunk_text = sanitize_text(chunk_text, max_length=6000)
        if not normalized_chunk_text:
            continue
        chunk_id = str(uuid.uuid4())
        await execute(
            """
            INSERT INTO knowledge_chunks (
                id,
                client_id,
                source_url,
                source_type,
                chunk_text,
                sop_title,
                sop_category,
                sop_priority,
                sop_expires_at,
                archived_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
            """,
            (
                chunk_id,
                client_id,
                normalized_source_url,
                normalized_source_type,
                normalized_chunk_text,
                normalized_sop_title,
                normalized_sop_category,
                normalized_sop_priority,
                normalized_sop_expires_at,
            ),
        )
        created_chunks.append(
            {
                "id": chunk_id,
                "client_id": client_id,
                "source_url": normalized_source_url,
                "source_type": normalized_source_type,
                "chunk_text": normalized_chunk_text,
                "sop_title": normalized_sop_title,
                "sop_category": normalized_sop_category,
                "sop_priority": normalized_sop_priority,
                "sop_expires_at": normalized_sop_expires_at,
                "archived_at": None,
            }
        )
    return created_chunks


async def list_knowledge_chunks(client_id: str, page: int = 1, per_page: int = 25) -> dict[str, Any]:
    safe_page = max(page, 1)
    safe_per_page = min(max(per_page, 1), 100)
    offset = (safe_page - 1) * safe_per_page
    rows = await fetch_all(
        """
        SELECT *
        FROM knowledge_chunks
        WHERE client_id = ?
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ? OFFSET ?
        """,
        (client_id, safe_per_page, offset),
    )
    total_row = await fetch_one("SELECT COUNT(*) AS total FROM knowledge_chunks WHERE client_id = ?", (client_id,))
    total = int(total_row["total"]) if total_row and total_row.get("total") is not None else 0
    return {
        "items": rows,
        "page": safe_page,
        "per_page": safe_per_page,
        "total": total,
    }


async def list_manual_knowledge_chunks(client_id: str, page: int = 1, per_page: int = 10, search: str | None = None) -> dict[str, Any]:
    safe_page = max(page, 1)
    safe_per_page = min(max(per_page, 1), 50)
    offset = (safe_page - 1) * safe_per_page
    normalized_search = _normalize_text(search, max_length=120)
    search_clause = ""
    params: list[Any] = [client_id]
    count_params: list[Any] = [client_id]
    if normalized_search:
        wildcard = f"%{normalized_search.lower()}%"
        search_clause = " AND (lower(coalesce(chunk_text, '')) LIKE ? OR lower(coalesce(source_url, '')) LIKE ?)"
        params.extend([wildcard, wildcard])
        count_params.extend([wildcard, wildcard])

    rows = await fetch_all(
        f"""
        SELECT *
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type IN ('manual', 'text')
          {search_clause}
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ? OFFSET ?
        """,
        (*params, safe_per_page, offset),
    )
    total_row = await fetch_one(
        f"""
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type IN ('manual', 'text')
          {search_clause}
        """,
        tuple(count_params),
    )
    total = int(total_row["total"]) if total_row and total_row.get("total") is not None else 0
    return {
        "items": rows,
        "page": safe_page,
        "per_page": safe_per_page,
        "total": total,
    }


async def list_file_knowledge_chunks(client_id: str, page: int = 1, per_page: int = 10, search: str | None = None) -> dict[str, Any]:
    safe_page = max(page, 1)
    safe_per_page = min(max(per_page, 1), 50)
    offset = (safe_page - 1) * safe_per_page
    normalized_search = _normalize_text(search, max_length=120)
    search_clause = ""
    params: list[Any] = [client_id]
    count_params: list[Any] = [client_id]
    if normalized_search:
        wildcard = f"%{normalized_search.lower()}%"
        search_clause = " AND (lower(coalesce(chunk_text, '')) LIKE ? OR lower(coalesce(source_url, '')) LIKE ?)"
        params.extend([wildcard, wildcard])
        count_params.extend([wildcard, wildcard])

    rows = await fetch_all(
        f"""
        SELECT *
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type NOT IN ('manual', 'text', 'scrape', 'business_profile', 'internal_sop')
          {search_clause}
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ? OFFSET ?
        """,
        (*params, safe_per_page, offset),
    )
    total_row = await fetch_one(
        f"""
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ?
          AND source_url NOT LIKE 'internal-sop://%'
          AND source_type NOT IN ('manual', 'text', 'scrape', 'business_profile', 'internal_sop')
          {search_clause}
        """,
        tuple(count_params),
    )
    total = int(total_row["total"]) if total_row and total_row.get("total") is not None else 0
    return {
        "items": rows,
        "page": safe_page,
        "per_page": safe_per_page,
        "total": total,
    }


async def list_knowledge_chunks_by_source_type(client_id: str, source_type: str) -> list[dict[str, Any]]:
    normalized_source_type = sanitize_text(source_type, max_length=50)
    if not normalized_source_type:
        return []
    return await fetch_all(
        """
        SELECT *
        FROM knowledge_chunks
        WHERE client_id = ? AND source_type = ?
        ORDER BY datetime(updated_at) DESC, updated_at DESC
        """,
        (client_id, normalized_source_type),
    )


async def get_knowledge_chunk(chunk_id: str) -> dict[str, Any] | None:
    return await fetch_one("SELECT * FROM knowledge_chunks WHERE id = ?", (chunk_id,))


async def get_manual_knowledge_chunk(client_id: str, chunk_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT *
        FROM knowledge_chunks
        WHERE id = ? AND client_id = ? AND source_url NOT LIKE 'internal-sop://%' AND source_type IN ('manual', 'text')
        """,
        (chunk_id, client_id),
    )


async def update_knowledge_chunk(
    chunk_id: str,
    *,
    source_url: str | None,
    chunk_text: str,
) -> dict[str, Any] | None:
    normalized_chunk_text = sanitize_text(chunk_text, max_length=6000)
    if not normalized_chunk_text:
        raise ValueError("Chunk text is required.")
    await execute(
        """
        UPDATE knowledge_chunks
        SET source_url = ?, chunk_text = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (_normalize_text(source_url, max_length=1000), normalized_chunk_text, chunk_id),
    )
    return await get_knowledge_chunk(chunk_id)


async def update_knowledge_chunk_for_client(
    client_id: str,
    chunk_id: str,
    *,
    source_url: str | None,
    chunk_text: str,
) -> dict[str, Any] | None:
    normalized_chunk_text = sanitize_text(chunk_text, max_length=6000)
    if not normalized_chunk_text:
        raise ValueError("Chunk text is required.")
    await execute(
        """
        UPDATE knowledge_chunks
        SET source_url = ?, chunk_text = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ? AND client_id = ?
        """,
        (_normalize_text(source_url, max_length=1000), normalized_chunk_text, chunk_id, client_id),
    )
    return await fetch_one("SELECT * FROM knowledge_chunks WHERE id = ? AND client_id = ?", (chunk_id, client_id))


async def delete_knowledge_chunk(chunk_id: str) -> None:
    await execute("DELETE FROM knowledge_chunks WHERE id = ?", (chunk_id,))


async def delete_knowledge_chunk_for_client(client_id: str, chunk_id: str) -> dict[str, Any] | None:
    existing = await fetch_one("SELECT * FROM knowledge_chunks WHERE id = ? AND client_id = ?", (chunk_id, client_id))
    if existing is None:
        return None
    await execute("DELETE FROM knowledge_chunks WHERE id = ? AND client_id = ?", (chunk_id, client_id))
    return existing


async def list_internal_sop_chunks(client_id: str, page: int = 1, per_page: int = 10, search: str | None = None) -> dict[str, Any]:
    safe_page = max(page, 1)
    safe_per_page = min(max(per_page, 1), 50)
    offset = (safe_page - 1) * safe_per_page
    normalized_search = _normalize_text(search, max_length=120)
    search_clause = ""
    params: list[Any] = [client_id]
    count_params: list[Any] = [client_id]
    if normalized_search:
        search_clause = " AND (lower(coalesce(sop_title, '')) LIKE ? OR lower(coalesce(sop_category, '')) LIKE ?)"
        wildcard = f"%{normalized_search.lower()}%"
        params.extend([wildcard, wildcard])
        count_params.extend([wildcard, wildcard])
    rows = await fetch_all(
        f"""
        SELECT *
        FROM knowledge_chunks
        WHERE client_id = ? AND source_url LIKE 'internal-sop://%' AND archived_at IS NULL
          AND (sop_expires_at IS NULL OR datetime(sop_expires_at) > CURRENT_TIMESTAMP){search_clause}
        ORDER BY datetime(created_at) DESC, created_at DESC
        LIMIT ? OFFSET ?
        """,
        (*params, safe_per_page, offset),
    )
    total_row = await fetch_one(
        f"""
        SELECT COUNT(*) AS total
        FROM knowledge_chunks
        WHERE client_id = ? AND source_url LIKE 'internal-sop://%' AND archived_at IS NULL
          AND (sop_expires_at IS NULL OR datetime(sop_expires_at) > CURRENT_TIMESTAMP){search_clause}
        """,
        tuple(count_params),
    )
    total = int(total_row["total"]) if total_row and total_row.get("total") is not None else 0
    return {
        "items": rows,
        "page": safe_page,
        "per_page": safe_per_page,
        "total": total,
    }


async def get_internal_sop_chunk(client_id: str, chunk_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT *
        FROM knowledge_chunks
        WHERE id = ? AND client_id = ? AND source_url LIKE 'internal-sop://%' AND archived_at IS NULL
        """,
        (chunk_id, client_id),
    )


async def archive_expired_internal_sops() -> list[str]:
    rows = await fetch_all(
        """
        SELECT id
        FROM knowledge_chunks
        WHERE source_url LIKE 'internal-sop://%' AND archived_at IS NULL
          AND sop_expires_at IS NOT NULL AND datetime(sop_expires_at) <= CURRENT_TIMESTAMP
        """
    )
    chunk_ids = [str(row.get("id")) for row in rows if row.get("id")]
    if not chunk_ids:
        return []
    for chunk_id in chunk_ids:
        await execute(
            """
            UPDATE knowledge_chunks
            SET archived_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (chunk_id,),
        )
    return chunk_ids


async def delete_knowledge_chunks_by_source_type(client_id: str, source_type: str) -> None:
    normalized_source_type = sanitize_text(source_type, max_length=50)
    if not normalized_source_type:
        return
    await execute(
        "DELETE FROM knowledge_chunks WHERE client_id = ? AND source_type = ?",
        (client_id, normalized_source_type),
    )


async def create_knowledge_crawl_job(client_id: str, source_url: str) -> dict[str, Any]:
    job_id = str(uuid.uuid4())
    normalized_source_url = _normalize_text(source_url, max_length=1000)
    if not normalized_source_url:
        raise ValueError("Source URL is required.")
    await execute(
        """
        INSERT INTO knowledge_crawl_jobs (id, client_id, source_url, status, summary)
        VALUES (?, ?, ?, 'pending', ?)
        """,
        (job_id, client_id, normalized_source_url, "Crawler queued."),
    )
    row = await fetch_one("SELECT * FROM knowledge_crawl_jobs WHERE id = ?", (job_id,))
    if row is None:
        raise ValueError("Unable to create crawl job.")
    return row


async def update_knowledge_crawl_job(
    job_id: str,
    *,
    status: str,
    summary: str | None,
) -> dict[str, Any] | None:
    normalized_status = sanitize_text(status, max_length=30) or "pending"
    normalized_summary = _normalize_text(summary, max_length=500)
    await execute(
        """
        UPDATE knowledge_crawl_jobs
        SET status = ?, summary = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (normalized_status, normalized_summary, job_id),
    )
    return await fetch_one("SELECT * FROM knowledge_crawl_jobs WHERE id = ?", (job_id,))


async def get_knowledge_crawl_job(client_id: str, job_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT *
        FROM knowledge_crawl_jobs
        WHERE id = ? AND client_id = ?
        """,
        (sanitize_text(job_id, max_length=64) or "", sanitize_text(client_id, max_length=64) or ""),
    )


async def list_knowledge_crawl_jobs(client_id: str, limit: int = 20) -> list[dict[str, Any]]:
    safe_limit = min(max(limit, 1), 100)
    return await fetch_all(
        """
        SELECT *
        FROM knowledge_crawl_jobs
        WHERE client_id = ?
        ORDER BY datetime(updated_at) DESC, updated_at DESC
        LIMIT ?
        """,
        (client_id, safe_limit),
    )


async def create_knowledge_chunks_deduped(
    client_id: str,
    source_type: str,
    records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    normalized_source_type = sanitize_text(source_type, max_length=50) or "scrape"
    created_chunks: list[dict[str, Any]] = []
    for record in records:
        normalized_chunk_text = sanitize_text(record.get("chunk_text"), max_length=6000)
        normalized_source_url = _normalize_text(record.get("source_url"), max_length=1000)
        normalized_chunk_hash = _normalize_text(record.get("chunk_hash"), max_length=64)
        if not normalized_chunk_text or not normalized_chunk_hash:
            continue
        chunk_id = str(uuid.uuid4())
        rows_changed = await execute(
            """
            INSERT OR IGNORE INTO knowledge_chunks (
                id,
                client_id,
                source_url,
                source_type,
                chunk_text,
                chunk_hash,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                chunk_id,
                client_id,
                normalized_source_url,
                normalized_source_type,
                normalized_chunk_text,
                normalized_chunk_hash,
            ),
        )
        if not rows_changed:
            continue
        created_chunks.append(
            {
                "id": chunk_id,
                "client_id": client_id,
                "source_url": normalized_source_url,
                "source_type": normalized_source_type,
                "chunk_text": normalized_chunk_text,
                "chunk_hash": normalized_chunk_hash,
            }
        )
    return created_chunks


async def get_business_profile(client_id: str, owner_user_id: str | None = None) -> dict[str, Any] | None:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_owner_user_id = _normalize_owner_user_id(owner_user_id, fallback_client_id=safe_client_id)
    return await fetch_one(
        """
        SELECT *
        FROM business_profile
        WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '')
        """,
        (safe_client_id, safe_owner_user_id),
    )


async def count_business_profile_assets(client_id: str, owner_user_id: str | None = None) -> int:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_owner_user_id = _normalize_owner_user_id(owner_user_id, fallback_client_id=safe_client_id)
    row = await fetch_one(
        """
        SELECT COUNT(*) AS count
        FROM business_profile_assets
        WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '')
        """,
        (safe_client_id, safe_owner_user_id),
    )
    return int((row or {}).get("count") or 0)


async def list_business_profile_assets(client_id: str, owner_user_id: str | None = None, limit: int | None = 20, offset: int = 0) -> list[dict[str, Any]]:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_owner_user_id = _normalize_owner_user_id(owner_user_id, fallback_client_id=safe_client_id)
    safe_offset = max(0, int(offset or 0))
    if limit is None:
        return await fetch_all(
            """
            SELECT *
            FROM business_profile_assets
            WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '')
            ORDER BY datetime(created_at) DESC, id DESC
            """,
            (safe_client_id, safe_owner_user_id),
        )

    safe_limit = max(1, min(int(limit or 20), 100))
    return await fetch_all(
        """
        SELECT *
        FROM business_profile_assets
        WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '')
        ORDER BY datetime(created_at) DESC, id DESC
        LIMIT ? OFFSET ?
        """,
        (safe_client_id, safe_owner_user_id, safe_limit, safe_offset),
    )


async def create_business_profile_asset(
    client_id: str,
    owner_user_id: str | None = None,
    *,
    asset_url: str,
    asset_type: str,
    content_type: str,
    original_name: str | None,
    description: str | None,
    extracted_text: str | None,
) -> dict[str, Any] | None:
    asset_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO business_profile_assets (
            id,
            client_id,
            owner_user_id,
            asset_url,
            asset_type,
            content_type,
            original_name,
            description,
            extracted_text
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            asset_id,
            _normalize_text(client_id, max_length=100) or "",
            _normalize_owner_user_id(owner_user_id, fallback_client_id=client_id),
            _normalize_text(asset_url, max_length=1000) or "",
            _normalize_text(asset_type, max_length=40) or "file",
            _normalize_text(content_type, max_length=100) or "application/octet-stream",
            _normalize_text(original_name, max_length=255),
            _normalize_text(description, max_length=2000),
            _normalize_text(extracted_text, max_length=120000),
        ),
    )
    return await fetch_one("SELECT * FROM business_profile_assets WHERE id = ?", (asset_id,))


async def get_business_profile_asset(client_id: str, owner_user_id: str | None, asset_id: str) -> dict[str, Any] | None:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_owner_user_id = _normalize_owner_user_id(owner_user_id, fallback_client_id=safe_client_id)
    return await fetch_one(
        """
        SELECT *
        FROM business_profile_assets
        WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '') AND id = ?
        """,
        (safe_client_id, safe_owner_user_id, asset_id),
    )


async def delete_business_profile_asset(client_id: str, owner_user_id: str | None, asset_id: str) -> dict[str, Any] | None:
    existing = await get_business_profile_asset(client_id, owner_user_id, asset_id)
    if existing is None:
        return None
    await execute(
        """
        DELETE FROM business_profile_assets
        WHERE client_id = ? AND (owner_user_id = ? OR owner_user_id IS NULL OR owner_user_id = '') AND id = ?
        """,
        (_normalize_text(client_id, max_length=100) or "", _normalize_owner_user_id(owner_user_id, fallback_client_id=client_id), asset_id),
    )
    return existing


async def create_business_profile_history(
    client_id: str,
    owner_user_id: str | None,
    snapshot: dict[str, Any],
    *,
    changed_by_user_id: str | None = None,
    change_reason: str | None = None,
) -> dict[str, Any] | None:
    if not isinstance(snapshot, dict) or not snapshot:
        return None
    history_id = str(uuid.uuid4())
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_owner_user_id = _normalize_owner_user_id(owner_user_id, fallback_client_id=safe_client_id)
    snapshot_json = json.dumps(snapshot, ensure_ascii=True, default=str)
    await execute(
        """
        INSERT INTO profile_history (
            id,
            client_id,
            owner_user_id,
            changed_by_user_id,
            change_reason,
            snapshot_json
        )
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            history_id,
            safe_client_id,
            safe_owner_user_id,
            _normalize_owner_user_id(changed_by_user_id, fallback_client_id=safe_owner_user_id),
            _normalize_text(change_reason, max_length=200),
            snapshot_json,
        ),
    )
    return await fetch_one("SELECT * FROM profile_history WHERE id = ?", (history_id,))


async def upsert_business_profile(
    client_id: str,
    owner_user_id: str | None = None,
    *,
    admin_name: str | None,
    whatsapp_number: str | None,
    office_address: str | None,
    support_email: str | None,
    bank_account_number: str | None,
    ifsc_code: str | None,
    bank_name: str | None,
    upi_id: str | None,
    qr_image_url: str | None,
    logo_image_url: str | None,
    brand_display_name: str | None,
    favicon_image_url: str | None,
) -> dict[str, Any] | None:
    await execute(
        """
        INSERT INTO business_profile (
            client_id,
            owner_user_id,
            admin_name,
            whatsapp_number,
            office_address,
            support_email,
            bank_account_number,
            ifsc_code,
            bank_name,
            upi_id,
            qr_image_url,
            logo_image_url,
            brand_display_name,
            favicon_image_url,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id) DO UPDATE SET
            owner_user_id = excluded.owner_user_id,
            admin_name = excluded.admin_name,
            whatsapp_number = excluded.whatsapp_number,
            office_address = excluded.office_address,
            support_email = excluded.support_email,
            bank_account_number = excluded.bank_account_number,
            ifsc_code = excluded.ifsc_code,
            bank_name = excluded.bank_name,
            upi_id = excluded.upi_id,
            qr_image_url = COALESCE(excluded.qr_image_url, business_profile.qr_image_url),
            logo_image_url = COALESCE(excluded.logo_image_url, business_profile.logo_image_url),
            brand_display_name = COALESCE(excluded.brand_display_name, business_profile.brand_display_name),
            favicon_image_url = COALESCE(excluded.favicon_image_url, business_profile.favicon_image_url),
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            _normalize_text(client_id, max_length=100) or "",
            _normalize_owner_user_id(owner_user_id, fallback_client_id=client_id),
            _normalize_text(admin_name, max_length=120),
            _normalize_text(whatsapp_number, max_length=40),
            _normalize_text(office_address, max_length=500),
            _normalize_text(support_email, max_length=255),
            _normalize_text(bank_account_number, max_length=80),
            _normalize_text(ifsc_code, max_length=30),
            _normalize_text(bank_name, max_length=120),
            _normalize_text(upi_id, max_length=120),
            _normalize_text(qr_image_url, max_length=1000),
            _normalize_text(logo_image_url, max_length=1000),
            _normalize_text(brand_display_name, max_length=120),
            _normalize_text(favicon_image_url, max_length=1000),
        ),
    )
    return await get_business_profile(client_id, owner_user_id)


async def create_user_record(
    client_id: str,
    role: str,
    name: str,
    email: str | None = None,
    *,
    password_hash: str | None = None,
    invite_id: str | None = None,
    permissions: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    user_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO users (id, client_id, role, name, email, password_hash, invite_id, permissions)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            user_id,
            client_id,
            sanitize_text(role, max_length=30) or "Agent",
            _normalize_name(name),
            _normalize_text(email, max_length=255),
            _normalize_text(password_hash, max_length=255),
            _normalize_text(invite_id, max_length=80),
            json.dumps(_normalize_staff_permissions(permissions), ensure_ascii=True),
        ),
    )
    return await fetch_one("SELECT * FROM users WHERE id = ?", (user_id,))


async def list_users(client_id: str) -> list[dict[str, Any]]:
    return await fetch_all(
        "SELECT * FROM users WHERE client_id = ? AND COALESCE(is_active, 1) = 1 ORDER BY datetime(created_at) DESC, created_at DESC",
        (client_id,),
    )


async def update_user_permissions(user_id: str, permissions: dict[str, Any]) -> dict[str, Any] | None:
    safe_user_id = _normalize_text(user_id, max_length=100) or ""
    await execute(
        """
        UPDATE users
        SET permissions = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (json.dumps(_normalize_staff_permissions(permissions), ensure_ascii=True), safe_user_id),
    )
    return await get_user_by_id(safe_user_id)


async def touch_user_login(user_id: str) -> dict[str, Any] | None:
    safe_user_id = _normalize_text(user_id, max_length=100) or ""
    await execute(
        """
        UPDATE users
        SET last_login_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (safe_user_id,),
    )
    return await get_user_by_id(safe_user_id)


async def get_user_by_id(user_id: str) -> dict[str, Any] | None:
    safe_user_id = _normalize_text(user_id, max_length=100) or ""
    if not safe_user_id:
        return None
    return await fetch_one("SELECT * FROM users WHERE id = ?", (safe_user_id,))


async def get_user_by_email(email: str | None) -> dict[str, Any] | None:
    safe_email = (_normalize_text(email, max_length=255) or "").strip().lower()
    if not safe_email:
        return None
    return await fetch_one("SELECT * FROM users WHERE lower(email) = ?", (safe_email,))


async def record_staff_login_event(
    client_id: str,
    user_id: str,
    *,
    email: str | None = None,
    ip_address: str | None = None,
    user_agent: str | None = None,
) -> dict[str, Any] | None:
    event_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO staff_login_events (id, client_id, user_id, actor_role, email, ip_address, user_agent)
        VALUES (?, ?, ?, 'staff', ?, ?, ?)
        """,
        (
            event_id,
            _normalize_text(client_id, max_length=100) or "",
            _normalize_text(user_id, max_length=100) or "",
            _normalize_text(email, max_length=255),
            _normalize_text(ip_address, max_length=128),
            _normalize_text(user_agent, max_length=1000),
        ),
    )
    return await fetch_one("SELECT * FROM staff_login_events WHERE id = ?", (event_id,))


async def list_staff_login_events(client_id: str, limit: int = 50) -> list[dict[str, Any]]:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_limit = min(max(limit, 1), 200)
    return await fetch_all(
        """
        SELECT sle.*, u.name AS user_name
        FROM staff_login_events sle
        LEFT JOIN users u ON u.id = sle.user_id
        WHERE sle.client_id = ?
        ORDER BY datetime(sle.created_at) DESC, sle.created_at DESC
        LIMIT ?
        """,
        (safe_client_id, safe_limit),
    )


async def upsert_chat_session_assignment(
    client_id: str,
    session_id: str,
    *,
    assigned_staff_id: str | None = None,
    assigned_staff_name: str | None = None,
    assigned_by_actor_id: str | None = None,
) -> dict[str, Any] | None:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_session_id = _normalize_text(session_id, max_length=120) or ""
    if not safe_client_id or not safe_session_id:
        return None
    assignment_id = str(uuid.uuid4())
    safe_staff_id = _normalize_text(assigned_staff_id, max_length=100)
    safe_staff_name = _normalize_text(assigned_staff_name, max_length=160)
    safe_assigned_by = _normalize_text(assigned_by_actor_id, max_length=160)
    assigned_at = _to_iso(_utc_now()) if safe_staff_id else None
    await execute(
        """
        INSERT INTO chat_session_assignments (
            id,
            client_id,
            session_id,
            assigned_staff_id,
            assigned_staff_name,
            assigned_by_actor_id,
            assigned_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(client_id, session_id) DO UPDATE SET
            assigned_staff_id = excluded.assigned_staff_id,
            assigned_staff_name = excluded.assigned_staff_name,
            assigned_by_actor_id = excluded.assigned_by_actor_id,
            assigned_at = excluded.assigned_at,
            updated_at = CURRENT_TIMESTAMP
        """,
        (
            assignment_id,
            safe_client_id,
            safe_session_id,
            safe_staff_id,
            safe_staff_name,
            safe_assigned_by,
            assigned_at,
        ),
    )
    return await fetch_one(
        "SELECT * FROM chat_session_assignments WHERE client_id = ? AND session_id = ?",
        (safe_client_id, safe_session_id),
    )


async def get_chat_session_assignment(client_id: str, session_id: str) -> dict[str, Any] | None:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_session_id = _normalize_text(session_id, max_length=120) or ""
    if not safe_client_id or not safe_session_id:
        return None
    return await fetch_one(
        "SELECT * FROM chat_session_assignments WHERE client_id = ? AND session_id = ?",
        (safe_client_id, safe_session_id),
    )


def _normalize_staff_invite_status(value: str | None) -> str:
    normalized = (sanitize_text(value, max_length=20) or "pending").strip().lower()
    if normalized not in {"pending", "accepted", "revoked", "expired"}:
        return "pending"
    return normalized


async def count_staff_invites(client_id: str, statuses: Sequence[str] | None = None) -> int:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    normalized_statuses = [_normalize_staff_invite_status(item) for item in (statuses or []) if item]
    if normalized_statuses:
        placeholders = ", ".join("?" for _ in normalized_statuses)
        row = await fetch_one(
            f"""
            SELECT COUNT(*) AS count
            FROM staff_invites
            WHERE client_id = ? AND status IN ({placeholders})
            """,
            (safe_client_id, *normalized_statuses),
        )
    else:
        row = await fetch_one(
            """
            SELECT COUNT(*) AS count
            FROM staff_invites
            WHERE client_id = ?
            """,
            (safe_client_id,),
        )
    return int((row or {}).get("count") or 0)


async def expire_staff_invites(client_id: str | None = None) -> int:
    params: list[Any] = []
    where_clause = ""
    if client_id:
        where_clause = " AND client_id = ?"
        params.append(_normalize_text(client_id, max_length=100) or "")
    before_row = await fetch_one(
        f"""
        SELECT COUNT(*) AS total
        FROM staff_invites
        WHERE status = 'pending'
          AND datetime(expires_at) <= datetime('now'){where_clause}
        """,
        tuple(params),
    )
    await execute(
        f"""
        UPDATE staff_invites
        SET status = 'expired'
        WHERE status = 'pending'
          AND datetime(expires_at) <= datetime('now'){where_clause}
        """,
        tuple(params),
    )
    return int((before_row or {}).get("total") or 0)


async def count_team_seats_in_use(client_id: str) -> int:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    await expire_staff_invites(safe_client_id)
    active_staff_row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM users
        WHERE client_id = ?
          AND lower(role) = 'staff'
          AND COALESCE(is_active, 1) = 1
        """,
        (safe_client_id,),
    )
    pending_row = await fetch_one(
        """
        SELECT COUNT(*) AS total
        FROM staff_invites
        WHERE client_id = ?
          AND status = 'pending'
          AND datetime(expires_at) > datetime('now')
        """,
        (safe_client_id,),
    )
    active_staff = int((active_staff_row or {}).get("total") or 0)
    pending_invites = int((pending_row or {}).get("total") or 0)
    return 1 + active_staff + pending_invites


async def create_staff_invite(
    client_id: str,
    *,
    invited_by_user_id: str | None,
    email: str,
    role: str = "staff",
    expires_at: str | None = None,
) -> dict[str, Any] | None:
    invite_id = str(uuid.uuid4())
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_email = (_normalize_text(email, max_length=255) or "").strip().lower()
    safe_role = _normalize_text(role, max_length=30) or "staff"
    invite_token = secrets.token_urlsafe(24)
    resolved_expires_at = expires_at or _to_iso(_utc_now() + timedelta(days=7))
    await execute(
        """
        INSERT INTO staff_invites (
            id,
            client_id,
            invited_by_user_id,
            email,
            role,
            invite_token,
            status,
            expires_at
        )
        VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)
        """,
        (
            invite_id,
            safe_client_id,
            _normalize_owner_user_id(invited_by_user_id, fallback_client_id=safe_client_id),
            safe_email,
            safe_role,
            invite_token,
            resolved_expires_at,
        ),
    )
    return await fetch_one("SELECT * FROM staff_invites WHERE id = ?", (invite_id,))


async def get_staff_invite_by_id(client_id: str, invite_id: str) -> dict[str, Any] | None:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    safe_invite_id = _normalize_text(invite_id, max_length=100) or ""
    if not safe_client_id or not safe_invite_id:
        return None
    return await fetch_one(
        "SELECT * FROM staff_invites WHERE client_id = ? AND id = ?",
        (safe_client_id, safe_invite_id),
    )


async def get_staff_invite_by_token(invite_token: str) -> dict[str, Any] | None:
    safe_token = _normalize_text(invite_token, max_length=255) or ""
    if not safe_token:
        return None
    return await fetch_one("SELECT * FROM staff_invites WHERE invite_token = ?", (safe_token,))


async def revoke_staff_invite(client_id: str, invite_id: str) -> dict[str, Any] | None:
    invite = await get_staff_invite_by_id(client_id, invite_id)
    if not invite:
        return None
    await execute(
        """
        UPDATE staff_invites
        SET status = 'revoked',
            revoked_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
          AND id = ?
          AND status = 'pending'
        """,
        (_normalize_text(client_id, max_length=100) or "", _normalize_text(invite_id, max_length=100) or ""),
    )
    return await get_staff_invite_by_id(client_id, invite_id)


async def accept_staff_invite(
    invite_token: str,
    *,
    name: str,
    password_hash: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    invite = await get_staff_invite_by_token(invite_token)
    if not invite:
        raise ValueError("invalid_invite")
    await expire_staff_invites(_normalize_text(invite.get("client_id"), max_length=100) or "")
    invite = await get_staff_invite_by_token(invite_token)
    if not invite:
        raise ValueError("invalid_invite")
    if _normalize_staff_invite_status(invite.get("status")) != "pending":
        raise ValueError("invite_not_pending")
    expires_at = _normalize_text(invite.get("expires_at"), max_length=80)
    if expires_at and datetime.fromisoformat(expires_at.replace("Z", "+00:00")) <= _utc_now():
        raise ValueError("invite_expired")

    user = await create_user_record(
        _normalize_text(invite.get("client_id"), max_length=100) or "",
        sanitize_text(invite.get("role"), max_length=30) or "staff",
        name,
        _normalize_text(invite.get("email"), max_length=255),
        password_hash=password_hash,
        invite_id=_normalize_text(invite.get("id"), max_length=100),
    )
    if not user:
        raise ValueError("user_create_failed")

    await execute(
        """
        UPDATE staff_invites
        SET status = 'accepted',
            accepted_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (_normalize_text(invite.get("id"), max_length=100) or "",),
    )
    updated_invite = await get_staff_invite_by_token(invite_token) or invite
    return user, updated_invite


async def list_staff_invites(client_id: str, statuses: Sequence[str] | None = None) -> list[dict[str, Any]]:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    await expire_staff_invites(safe_client_id)
    normalized_statuses = [_normalize_staff_invite_status(item) for item in (statuses or []) if item]
    if normalized_statuses:
        placeholders = ", ".join("?" for _ in normalized_statuses)
        return await fetch_all(
            f"""
            SELECT *
            FROM staff_invites
            WHERE client_id = ? AND status IN ({placeholders})
            ORDER BY datetime(created_at) DESC, id DESC
            """,
            (safe_client_id, *normalized_statuses),
        )
    return await fetch_all(
        """
        SELECT *
        FROM staff_invites
        WHERE client_id = ?
        ORDER BY datetime(created_at) DESC, id DESC
        """,
        (safe_client_id,),
    )


async def set_client_branding_ban(client_id: str, is_branding_banned: bool) -> dict[str, Any]:
    safe_client_id = _normalize_text(client_id, max_length=100) or ""
    await ensure_client_billing(safe_client_id)
    await execute(
        """
        UPDATE client_billing
        SET is_branding_banned = ?, updated_at = CURRENT_TIMESTAMP
        WHERE client_id = ?
        """,
        (1 if is_branding_banned else 0, safe_client_id),
    )
    return await get_client_billing_snapshot(safe_client_id)


async def create_activity_log(client_id: str, lead_id: str, action_type: str, note: str | None) -> dict[str, Any] | None:
    log_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO activity_logs (id, client_id, lead_id, action_type, note)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            log_id,
            client_id,
            lead_id,
            sanitize_text(action_type, max_length=50) or "Chat",
            _normalize_text(note, max_length=2000),
        ),
    )
    return await fetch_one("SELECT * FROM activity_logs WHERE id = ?", (log_id,))


async def create_settings_audit_log(client_id: str, action_type: str, actor_label: str | None, note: str | None) -> dict[str, Any] | None:
    log_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO settings_audit_logs (id, client_id, action_type, actor_label, note)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            log_id,
            client_id,
            sanitize_text(action_type, max_length=80) or "settings.updated",
            _normalize_text(actor_label, max_length=120),
            _normalize_text(note, max_length=2000),
        ),
    )
    return await fetch_one("SELECT * FROM settings_audit_logs WHERE id = ?", (log_id,))


async def list_activity_logs(client_id: str, lead_id: str) -> list[dict[str, Any]]:
    return await fetch_all(
        """
        SELECT *
        FROM activity_logs
        WHERE client_id = ? AND lead_id = ?
        ORDER BY datetime(timestamp) DESC, timestamp DESC
        """,
        (client_id, lead_id),
    )


async def create_scheduled_task(client_id: str, lead_id: str, task_type: str, scheduled_time: str) -> dict[str, Any] | None:
    task_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO scheduled_tasks (id, client_id, lead_id, task_type, scheduled_time, is_completed)
        VALUES (?, ?, ?, ?, ?, 0)
        """,
        (
            task_id,
            client_id,
            lead_id,
            sanitize_text(task_type, max_length=50) or "Follow_up_Call",
            sanitize_text(scheduled_time, max_length=100) or scheduled_time,
        ),
    )
    return await fetch_one("SELECT * FROM scheduled_tasks WHERE id = ?", (task_id,))


async def list_scheduled_tasks(client_id: str, lead_id: str | None = None) -> list[dict[str, Any]]:
    if lead_id:
        return await fetch_all(
            """
            SELECT *
            FROM scheduled_tasks
            WHERE client_id = ? AND lead_id = ?
            ORDER BY datetime(scheduled_time) ASC, scheduled_time ASC
            """,
            (client_id, lead_id),
        )
    return await fetch_all(
        """
        SELECT *
        FROM scheduled_tasks
        WHERE client_id = ?
        ORDER BY datetime(scheduled_time) ASC, scheduled_time ASC
        """,
        (client_id,),
    )


async def complete_scheduled_task(task_id: str) -> dict[str, Any] | None:
    await execute(
        "UPDATE scheduled_tasks SET is_completed = 1 WHERE id = ?",
        (task_id,),
    )
    return await fetch_one("SELECT * FROM scheduled_tasks WHERE id = ?", (task_id,))


async def list_due_scheduled_tasks() -> list[dict[str, Any]]:
    return await fetch_all(
        """
        SELECT
            scheduled_tasks.*,
            leads.user_name,
            leads.user_phone,
            leads.intent_summary
        FROM scheduled_tasks
        JOIN leads ON leads.id = scheduled_tasks.lead_id
        WHERE scheduled_tasks.is_completed = 0
          AND datetime(scheduled_tasks.scheduled_time) <= datetime('now')
        ORDER BY datetime(scheduled_tasks.scheduled_time) ASC
        """
    )


async def upsert_knowledge_base_item(client_id: str, url: str, item_type: str, extracted_data: dict[str, Any]) -> dict[str, Any] | None:
    item_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO knowledge_base (id, client_id, url, type, extracted_data, is_active, last_crawled)
        VALUES (?, ?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
        ON CONFLICT(client_id, url) DO UPDATE SET
            type = excluded.type,
            extracted_data = excluded.extracted_data,
            is_active = 1,
            last_crawled = CURRENT_TIMESTAMP
        """,
        (
            item_id,
            client_id,
            _normalize_text(url, max_length=1000),
            sanitize_text(item_type, max_length=50) or "Generic",
            json.dumps(extracted_data, ensure_ascii=True),
        ),
    )
    return await fetch_one(
        "SELECT * FROM knowledge_base WHERE client_id = ? AND url = ?",
        (client_id, _normalize_text(url, max_length=1000)),
    )


async def soft_delete_knowledge_base_item(client_id: str, url: str) -> None:
    if await _table_has_column("knowledge_base", "is_active"):
        await execute(
            "UPDATE knowledge_base SET is_active = 0 WHERE client_id = ? AND url = ?",
            (client_id, _normalize_text(url, max_length=1000)),
        )


async def create_order(
    client_id: str,
    lead_id: str | None,
    product_details: dict[str, Any],
    total_amount: float | None,
    invoice_pdf_url: str | None = None,
) -> dict[str, Any] | None:
    order_id = str(uuid.uuid4())
    await execute(
        """
        INSERT INTO orders (id, client_id, lead_id, product_details, total_amount, payment_status, order_status, invoice_pdf_url, is_active)
        VALUES (?, ?, ?, ?, ?, 'Pending', 'Active', ?, 1)
        """,
        (
            order_id,
            client_id,
            lead_id,
            json.dumps(product_details, ensure_ascii=True),
            total_amount,
            _normalize_text(invoice_pdf_url, max_length=1000),
        ),
    )
    return await fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))


async def get_order_by_id(client_id: str, order_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        "SELECT * FROM orders WHERE client_id = ? AND id = ? AND is_active = 1",
        (client_id, sanitize_text(order_id, max_length=100)),
    )


async def list_orders_by_phone(client_id: str, phone_number: str) -> list[dict[str, Any]]:
    normalized_phone = normalize_phone_number(phone_number)
    if not normalized_phone:
        return []
    return await fetch_all(
        """
        SELECT orders.*, leads.user_phone, leads.user_name
        FROM orders
        LEFT JOIN leads ON leads.id = orders.lead_id
        WHERE orders.client_id = ? AND orders.is_active = 1 AND leads.user_phone = ?
        ORDER BY datetime(orders.created_at) DESC, orders.created_at DESC
        """,
        (client_id, normalized_phone),
    )


async def cancel_order(client_id: str, order_id: str) -> dict[str, Any] | None:
    await execute(
        """
        UPDATE orders
        SET order_status = 'Cancelled'
        WHERE client_id = ? AND id = ? AND payment_status = 'Pending' AND is_active = 1
        """,
        (client_id, sanitize_text(order_id, max_length=100)),
    )
    return await get_order_by_id(client_id, order_id)


async def list_lead_counts_for_last_7_days(client_id: str) -> list[dict[str, Any]]:
    rows = await fetch_all(
        """
        SELECT DATE(created_at) AS day, COUNT(*) AS total
        FROM leads
        WHERE client_id = ? AND DATE(created_at) >= DATE('now', '-6 day')
        GROUP BY DATE(created_at)
        ORDER BY DATE(created_at) ASC
        """,
        (client_id,),
    )
    totals = {row["day"]: int(row["total"]) for row in rows}
    series: list[dict[str, Any]] = []
    date_rows = await fetch_all(
        """
        WITH RECURSIVE dates(day) AS (
            SELECT DATE('now', '-6 day')
            UNION ALL
            SELECT DATE(day, '+1 day') FROM dates WHERE day < DATE('now')
        )
        SELECT day FROM dates
        """
    )
    for row in date_rows:
        day = row["day"]
        series.append({"day": day, "total": totals.get(day, 0)})
    return series


async def get_lead_by_session(client_id: str, session_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        "SELECT * FROM leads WHERE client_id = ? AND session_id = ?",
        (client_id, session_id),
    )


async def get_lead_by_id(client_id: str, lead_id: str) -> dict[str, Any] | None:
    return await fetch_one(
        "SELECT * FROM leads WHERE client_id = ? AND id = ?",
        (client_id, lead_id),
    )


async def _get_existing_lead_merge_target(client_id: str, session_id: str, user_phone: str | None) -> dict[str, Any] | None:
    existing_by_session = await get_lead_by_session(client_id, session_id)
    if existing_by_session:
        return existing_by_session

    normalized_phone = _digits_only(user_phone)
    if not normalized_phone:
        return None

    where_clause = "WHERE client_id = ? AND user_phone IS NOT NULL"
    if await _table_has_column("leads", "is_active"):
        where_clause += " AND is_active = 1"
    rows = await fetch_all(
        f"""
        SELECT *
        FROM leads
        {where_clause}
        ORDER BY datetime(updated_at) DESC, datetime(created_at) DESC
        """,
        (client_id,),
    )
    normalized_last10 = normalized_phone[-10:]
    for row in rows:
        existing_digits = _digits_only(row.get("user_phone"))
        if not existing_digits:
            continue
        if existing_digits == normalized_phone:
            return row
        if normalized_last10 and existing_digits.endswith(normalized_last10):
            return row
    return None


async def save_lead(
    client_id: str,
    session_id: str,
    user_name: str | None,
    user_phone: str | None,
    intent_summary: str | None,
    chat_history_dump: list[dict[str, Any]],
    visitor_journey: list[dict[str, Any]] | None = None,
    session_metadata: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    lead_id = str(uuid.uuid4())
    has_intent_summary = await _table_has_column("leads", "intent_summary")
    has_updated_at = await _table_has_column("leads", "updated_at")
    has_visitor_journey = await _table_has_column("leads", "visitor_journey")
    has_lead_status = await _table_has_column("leads", "lead_status")
    has_admin_notes = await _table_has_column("leads", "admin_notes")
    has_current_page = await _table_has_column("leads", "current_page")
    has_client_ip = await _table_has_column("leads", "client_ip")
    has_browser_name = await _table_has_column("leads", "browser_name")
    has_os_name = await _table_has_column("leads", "os_name")
    has_geo_location = await _table_has_column("leads", "geo_location")
    has_time_on_site_seconds = await _table_has_column("leads", "time_on_site_seconds")

    existing_lead = await _get_existing_lead_merge_target(client_id, session_id, user_phone)
    if existing_lead:
        lead_id = str(existing_lead.get("id") or lead_id)

    merged_chat_history = _merge_record_lists(
        _parse_json_records(existing_lead.get("chat_history_dump")) if existing_lead else [],
        [item for item in chat_history_dump if isinstance(item, dict)],
        max_items=400,
    )
    merged_visitor_journey = _merge_record_lists(
        _parse_json_records(existing_lead.get("visitor_journey")) if existing_lead else [],
        [item for item in (visitor_journey or []) if isinstance(item, dict)],
        max_items=30,
    )
    visitor_journey_payload = json.dumps(merged_visitor_journey, ensure_ascii=True, separators=(",", ":"))
    safe_session_metadata = session_metadata or {}
    safe_user_name = (user_name or "").strip() or (existing_lead.get("user_name") if existing_lead else None)
    safe_user_phone = (user_phone or "").strip() or (existing_lead.get("user_phone") if existing_lead else None)
    safe_intent_summary = (intent_summary or "").strip() or (existing_lead.get("intent_summary") if existing_lead else None)
    safe_current_page = sanitize_text(safe_session_metadata.get("current_page"), max_length=1000) or (
        existing_lead.get("current_page") if existing_lead else None
    )
    safe_client_ip = sanitize_text(safe_session_metadata.get("client_ip"), max_length=80) or (
        existing_lead.get("client_ip") if existing_lead else None
    )
    safe_browser_name = sanitize_text(safe_session_metadata.get("browser_name"), max_length=120) or (
        existing_lead.get("browser_name") if existing_lead else None
    )
    safe_os_name = sanitize_text(safe_session_metadata.get("os_name"), max_length=120) or (
        existing_lead.get("os_name") if existing_lead else None
    )
    safe_geo_location = sanitize_text(safe_session_metadata.get("geo_location"), max_length=160) or (
        existing_lead.get("geo_location") if existing_lead else None
    )
    safe_time_on_site_seconds = safe_session_metadata.get("time_on_site_seconds")
    if safe_time_on_site_seconds is None and existing_lead is not None:
        safe_time_on_site_seconds = existing_lead.get("time_on_site_seconds")
    try:
        safe_time_on_site_seconds = int(safe_time_on_site_seconds) if safe_time_on_site_seconds is not None else None
    except (TypeError, ValueError):
        safe_time_on_site_seconds = None

    if existing_lead:
        assignments = [
            "session_id = ?",
            "user_name = ?",
            "user_phone = ?",
            "chat_history_dump = ?",
        ]
        values: list[Any] = [
            session_id,
            safe_user_name,
            safe_user_phone,
            json.dumps(merged_chat_history, ensure_ascii=True),
        ]
        if has_intent_summary:
            assignments.append("intent_summary = ?")
            values.append(safe_intent_summary)
        if has_visitor_journey:
            assignments.append("visitor_journey = ?")
            values.append(visitor_journey_payload)
        if has_current_page:
            assignments.append("current_page = ?")
            values.append(safe_current_page)
        if has_client_ip:
            assignments.append("client_ip = ?")
            values.append(safe_client_ip)
        if has_browser_name:
            assignments.append("browser_name = ?")
            values.append(safe_browser_name)
        if has_os_name:
            assignments.append("os_name = ?")
            values.append(safe_os_name)
        if has_geo_location:
            assignments.append("geo_location = ?")
            values.append(safe_geo_location)
        if has_time_on_site_seconds:
            assignments.append("time_on_site_seconds = ?")
            values.append(safe_time_on_site_seconds)
        if has_updated_at:
            assignments.append("updated_at = CURRENT_TIMESTAMP")
        values.append(lead_id)
        await execute(
            f"""
            UPDATE leads
            SET {", ".join(assignments)}
            WHERE id = ?
            """,
            tuple(values),
        )
        item = await get_lead_by_id(client_id, lead_id)
        try:
            await recompute_dashboard_summary_row(client_id)
        except Exception:
            logger.exception("Unable to refresh dashboard summary after lead update for %s", client_id)
        return item

    insert_columns = ["id", "client_id", "session_id", "user_name", "user_phone", "chat_history_dump"]
    insert_values: list[Any] = [
        lead_id,
        client_id,
        session_id,
        safe_user_name,
        safe_user_phone,
        json.dumps(merged_chat_history, ensure_ascii=True),
    ]
    if has_intent_summary:
        insert_columns.append("intent_summary")
        insert_values.append(safe_intent_summary)
    if has_visitor_journey:
        insert_columns.append("visitor_journey")
        insert_values.append(visitor_journey_payload)
    if has_lead_status:
        insert_columns.append("lead_status")
        insert_values.append("follow_up")
    if has_admin_notes:
        insert_columns.append("admin_notes")
        insert_values.append(None)
    if has_current_page:
        insert_columns.append("current_page")
        insert_values.append(safe_current_page)
    if has_client_ip:
        insert_columns.append("client_ip")
        insert_values.append(safe_client_ip)
    if has_browser_name:
        insert_columns.append("browser_name")
        insert_values.append(safe_browser_name)
    if has_os_name:
        insert_columns.append("os_name")
        insert_values.append(safe_os_name)
    if has_geo_location:
        insert_columns.append("geo_location")
        insert_values.append(safe_geo_location)
    if has_time_on_site_seconds:
        insert_columns.append("time_on_site_seconds")
        insert_values.append(safe_time_on_site_seconds)
    placeholders = ", ".join("?" for _ in insert_columns)
    await execute(
        f"""
        INSERT INTO leads ({", ".join(insert_columns)})
        VALUES ({placeholders})
        """,
        tuple(insert_values),
    )
    item = await get_lead_by_id(client_id, lead_id)
    try:
        await recompute_dashboard_summary_row(client_id)
    except Exception:
        logger.exception("Unable to refresh dashboard summary after lead insert for %s", client_id)
    return item


async def update_lead_crm_fields(client_id: str, lead_id: str, *, lead_status: str | None, admin_notes: str | None) -> dict[str, Any] | None:
    if not await _table_has_column("leads", "lead_status") and not await _table_has_column("leads", "admin_notes"):
        return await get_lead_by_id(client_id, lead_id)
    assignments: list[str] = []
    values: list[Any] = []
    if await _table_has_column("leads", "lead_status") and lead_status is not None:
        assignments.append("lead_status = ?")
        values.append(_normalize_lead_status(lead_status))
    if await _table_has_column("leads", "admin_notes") and admin_notes is not None:
        assignments.append("admin_notes = ?")
        values.append(sanitize_text(admin_notes, max_length=4000) or None)
    if await _table_has_column("leads", "updated_at"):
        assignments.append("updated_at = CURRENT_TIMESTAMP")
    if not assignments:
        return await get_lead_by_id(client_id, lead_id)
    values.extend([client_id, lead_id])
    await execute(
        f"""
        UPDATE leads
        SET {", ".join(assignments)}
        WHERE client_id = ? AND id = ?
        """,
        tuple(values),
    )
    item = await get_lead_by_id(client_id, lead_id)
    try:
        await recompute_dashboard_summary_row(client_id)
    except Exception:
        logger.exception("Unable to refresh dashboard summary after CRM lead update for %s", client_id)
    return item


async def close_database_resources() -> None:
    global REMOTE_CLIENT, LOCAL_SQLITE_CONNECTION
    if REMOTE_CLIENT is not None:
        try:
            await asyncio.wait_for(REMOTE_CLIENT.close(), timeout=5)
        except Exception:
            logger.exception("Closing remote database resources failed.")
        REMOTE_CLIENT = None
    if LOCAL_SQLITE_CONNECTION is not None:
        try:
            await asyncio.to_thread(LOCAL_SQLITE_CONNECTION.close)
        except Exception:
            logger.exception("Closing local SQLite resources failed.")
        LOCAL_SQLITE_CONNECTION = None
