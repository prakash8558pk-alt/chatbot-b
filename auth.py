import os
import re
import secrets
import uuid
import logging
import ipaddress
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any
from urllib.parse import urlencode, urlparse

import httpx
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel, ConfigDict, model_validator

from chat_memory import redis
from redis_state import increment_counter
from chat_memory import delete_cache_values, get_json_cache, set_json_cache
from database import (
    DatabaseExecutionError,
    accept_staff_invite,
    add_token_to_denylist,
    clear_auth_failed_attempts,
    cleanup_duplicate_client_registrations,
    complete_client_auth_setup,
    create_client,
    create_auth_exchange_code,
    consume_auth_exchange_code,
    ensure_client_billing,
    get_auth_failed_attempt_state,
    get_client_by_email,
    get_client_by_id,
    get_latest_connected_whatsapp_client,
    get_latest_client_with_leads,
    get_client_by_phone_number,
    get_whatsapp_account,
    get_refresh_token_record,
    get_staff_invite_by_token,
    get_staff_permissions,
    get_user_by_email,
    get_user_by_id,
    get_super_admin_by_email,
    get_super_admin_by_id,
    is_token_denied,
    mark_refresh_token_used,
    normalize_phone_number,
    record_staff_login_event,
    record_auth_failed_attempt,
    revoke_client_auth_sessions,
    revoke_refresh_token_family,
    store_refresh_token,
    touch_user_login,
    update_client_auth_credentials,
    verify_super_admin_password,
)
from env_loader import load_backend_env
from security import contains_blocked_query_pattern, contains_blocked_script_markup, sanitize_text

load_backend_env()
logger = logging.getLogger(__name__)

DEFAULT_JWT_SECRET = "change-this-secret-in-production"
JWT_SECRET = (
    os.getenv("JWT_SECRET")
    or os.getenv("AUTH_SECRET")
    or os.getenv("NEXTAUTH_SECRET")
    or DEFAULT_JWT_SECRET
)
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", str(60 * 24)))
REFRESH_TOKEN_EXPIRE_DAYS = int(os.getenv("JWT_REFRESH_EXPIRE_DAYS", "30"))
GOOGLE_AUTH_EXCHANGE_EXPIRE_SECONDS = int(os.getenv("GOOGLE_AUTH_EXCHANGE_EXPIRE_SECONDS", "60"))
WIDGET_SESSION_EXPIRE_MINUTES = int(os.getenv("WIDGET_SESSION_EXPIRE_MINUTES", str(60 * 24 * 3)))
LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES = int(os.getenv("LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES", "5"))
AUTH_CACHE_TTL_SECONDS = 300
MPIN_REGEX = re.compile(r"^\d{6}$")
FAILED_AUTH_MAX_ATTEMPTS = 5
FAILED_AUTH_WINDOW_SECONDS = 15 * 60
FAILED_AUTH_LOCK_SECONDS = 10 * 60
PASSWORD_MIN_LENGTH = 8
GOOGLE_OAUTH_STATE_EXPIRE_MINUTES = 10
PRODUCTION_ENVIRONMENT_NAMES = {"prod", "production"}
GOOGLE_CLIENT_ID = (os.getenv("GOOGLE_CLIENT_ID") or "").strip()
GOOGLE_CLIENT_SECRET = (os.getenv("GOOGLE_CLIENT_SECRET") or "").strip()
GOOGLE_OAUTH_SCOPE = "openid email profile"
DEV_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
DEV_AUTH_BYPASS_HEADER = "x-dev-auth-bypass"
DEV_AUTH_CLIENT_EMAIL = (os.getenv("DEV_LOCAL_CLIENT_EMAIL") or "dev-owner@trainingai.local").strip().lower()
DEV_AUTH_SUPER_ADMIN_EMAIL = (
    os.getenv("DEV_LOCAL_SUPER_ADMIN_EMAIL")
    or os.getenv("SUPER_ADMIN_EMAIL")
    or "dev-admin@trainingai.local"
).strip().lower()

ENVIRONMENT_NAME = (
    os.getenv("ENVIRONMENT")
    or os.getenv("APP_ENV")
    or os.getenv("NODE_ENV")
    or ""
).strip().lower()
IS_PRODUCTION_ENV = ENVIRONMENT_NAME in PRODUCTION_ENVIRONMENT_NAMES or os.getenv("RENDER") == "true"
DEV_AUTH_BYPASS_ENABLED = (
    not IS_PRODUCTION_ENV
    and ENVIRONMENT_NAME == "development"
    and str(os.getenv("DEV_AUTH_BYPASS_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"}
)

if not JWT_SECRET or (IS_PRODUCTION_ENV and JWT_SECRET == DEFAULT_JWT_SECRET):
    raise RuntimeError("JWT_SECRET must be configured with a strong non-default value in production.")

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/login", auto_error=False)
super_admin_oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/super-admin/login", auto_error=False)
password_context = CryptContext(schemes=["pbkdf2_sha256", "bcrypt"], deprecated="auto")


class SanitizedAuthPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    @model_validator(mode="before")
    @classmethod
    def _sanitize_payload(cls, value: Any) -> Any:
        if isinstance(value, dict):
            sanitized: dict[str, Any] = {}
            sensitive_fields = {"password", "m_pin", "current_password", "current_m_pin", "refresh_token"}
            for key, raw_item in value.items():
                safe_key = sanitize_text(str(key), max_length=120) or ""
                if isinstance(raw_item, str):
                    if contains_blocked_query_pattern(raw_item) or contains_blocked_script_markup(raw_item):
                        raise ValueError(f"Unsafe input detected in {safe_key or 'payload'}.")
                    if safe_key in sensitive_fields:
                        sanitized[safe_key] = raw_item.strip()
                    else:
                        sanitized[safe_key] = sanitize_text(raw_item, max_length=4000)
                else:
                    sanitized[safe_key] = raw_item
            return sanitized
        return value


class CheckPhonePayload(SanitizedAuthPayload):
    phone_number: str


class CheckAccountPayload(SanitizedAuthPayload):
    phone_number: str | None = None
    email: str | None = None


class RegisterPayload(SanitizedAuthPayload):
    phone_number: str | None = None
    business_name: str | None = None
    name: str
    email: str
    password: str


class LoginPayload(SanitizedAuthPayload):
    phone_number: str | None = None
    email: str | None = None
    password: str | None = None


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str | None = None
    token_type: str = "bearer"
    client_id: str
    business_name: str
    auth_role: str = "client"


class SuperAdminLoginPayload(SanitizedAuthPayload):
    email: str
    password: str


class SuperAdminTokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    admin_id: str
    name: str


class GoogleSetupPayload(SanitizedAuthPayload):
    name: str
    business_name: str
    phone_number: str | None = None
    password: str | None = None


class RefreshTokenPayload(SanitizedAuthPayload):
    refresh_token: str


class LogoutPayload(SanitizedAuthPayload):
    refresh_token: str | None = None


def _client_cache_key(client_id: str) -> str:
    return f"auth:client:{client_id}"


def _phone_cache_key(phone_number: str) -> str:
    return f"auth:phone:{phone_number}"


def _email_cache_key(email: str) -> str:
    return f"auth:email:{email}"


def _client_failed_login_key(phone_number: str) -> str:
    return f"auth:failed:client:{phone_number}"


def _super_admin_failed_login_key(email: str) -> str:
    return f"auth:failed:super-admin:{email}"


def _client_failed_email_login_key(email: str) -> str:
    return f"auth:failed:client-email:{email}"


def _client_failed_ip_login_key(ip_address: str | None) -> str | None:
    safe_ip = sanitize_text(ip_address, max_length=128) or ""
    return f"auth:failed:client-ip:{safe_ip}" if safe_ip else None


def _auth_failed_lock_key(scope_key: str) -> str:
    normalized_scope_key = sanitize_text(scope_key, max_length=255) or ""
    return f"{normalized_scope_key}:lock" if normalized_scope_key else ""


def _parse_iso_datetime(value: str | None) -> datetime | None:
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


def _normalize_redis_value(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="ignore")
    return str(value or "")


def _is_trusted_local_host(value: str | None) -> bool:
    candidate = (value or "").strip().lower()
    if not candidate:
        return False
    if candidate in DEV_LOCAL_HOSTS:
        return True
    if candidate.startswith("::ffff:"):
        candidate = candidate.split("::ffff:", 1)[1].strip()
        if candidate in DEV_LOCAL_HOSTS:
            return True
    try:
        parsed = ipaddress.ip_address(candidate)
    except ValueError:
        return False
    return parsed.is_loopback or parsed.is_private


def _is_local_dev_bypass_request(request: Request, expected_scope: str) -> bool:
    if not DEV_AUTH_BYPASS_ENABLED:
        return False
    scope_header = (request.headers.get(DEV_AUTH_BYPASS_HEADER) or "").strip().lower()
    if scope_header != expected_scope:
        return False
    client_host = (request.client.host if request.client else "").strip().lower()
    if not _is_trusted_local_host(client_host):
        return False
    for header_name in ("origin", "referer"):
        header_value = (request.headers.get(header_name) or "").strip()
        if not header_value:
            continue
        parsed = urlparse(header_value)
        if not _is_trusted_local_host(parsed.hostname):
            return False
    return True


def _is_whatsapp_dev_request(request: Request | None) -> bool:
    if request is None:
        return False
    path = (request.url.path or "").strip().lower()
    if path.startswith("/api/client/whatsapp"):
        return True
    if path == "/api/auth/me":
        referer = (request.headers.get("referer") or "").strip()
        if referer:
            parsed = urlparse(referer)
            referer_path = (parsed.path or "").strip().lower()
            if referer_path.startswith("/dashboard/whatsapp") or referer_path.startswith("/dashboard/settings/whatsapp"):
                return True
    return False


def _get_dashboard_referer_path(request: Request | None) -> str:
    if request is None:
        return ""
    referer = (request.headers.get("referer") or "").strip()
    if not referer:
        return ""
    parsed = urlparse(referer)
    return (parsed.path or "").strip().lower().rstrip("/")


def _is_dashboard_client_dev_request(request: Request | None) -> bool:
    if request is None:
        return False
    path = (request.url.path or "").strip().lower()
    referer_path = _get_dashboard_referer_path(request)
    if path.startswith("/api/client/"):
        return True
    if path == "/api/auth/me" and referer_path.startswith("/dashboard"):
        return True
    return False


def _is_leads_dev_request(request: Request | None) -> bool:
    if request is None:
        return False
    path = (request.url.path or "").strip().lower()
    if path.startswith("/api/client/leads"):
        return True
    if path == "/api/auth/me":
        referer = (request.headers.get("referer") or "").strip()
        if referer:
            parsed = urlparse(referer)
            referer_path = (parsed.path or "").strip().lower()
            if referer_path.startswith("/dashboard/leads"):
                return True
    return False


def _is_dashboard_home_dev_request(request: Request | None) -> bool:
    if request is None:
        return False
    path = (request.url.path or "").strip().lower()
    if path != "/api/auth/me":
        return False
    referer_path = _get_dashboard_referer_path(request)
    return referer_path == "/dashboard"


async def _resolve_dev_bypass_client(request: Request | None = None) -> dict[str, Any]:
    client = await get_client_by_email(DEV_AUTH_CLIENT_EMAIL)
    if not client:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Development auth bypass client is unavailable.")
    if _is_dashboard_client_dev_request(request):
        whatsapp_account = await get_whatsapp_account(str(client.get("client_id") or ""))
        client_has_connected_session = str((whatsapp_account or {}).get("connection_status") or "").strip().lower() == "connected"
        if not client_has_connected_session:
            connected_client = await get_latest_connected_whatsapp_client()
            if connected_client:
                client = connected_client
        else:
            leads_client = await get_latest_client_with_leads()
            if leads_client:
                client = leads_client
    elif _is_whatsapp_dev_request(request):
        connected_client = await get_latest_connected_whatsapp_client()
        if connected_client:
            client = connected_client
    elif _is_leads_dev_request(request):
        leads_client = await get_latest_client_with_leads()
        if leads_client:
            client = leads_client
    elif _is_dashboard_home_dev_request(request):
        connected_client = await get_latest_connected_whatsapp_client()
        if connected_client:
            client = connected_client
        else:
            leads_client = await get_latest_client_with_leads()
            if leads_client:
                client = leads_client
    await ensure_client_billing(str(client.get("client_id") or ""))
    return {**client, "auth_role": "client"}


async def _resolve_dev_bypass_super_admin() -> dict[str, Any]:
    admin = await get_super_admin_by_email(DEV_AUTH_SUPER_ADMIN_EMAIL)
    if not admin:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Development super admin bypass is unavailable.")
    return admin


async def _ensure_not_locked(key: str, message: str) -> None:
    if redis is None:
        state = await get_auth_failed_attempt_state(key)
        locked_until = _parse_iso_datetime(str((state or {}).get("locked_until") or ""))
        if locked_until is not None and locked_until > datetime.now(timezone.utc):
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=message)
        return
    try:
        lock_key = _auth_failed_lock_key(key)
        if lock_key:
            locked_until_raw = await redis.get(lock_key)
            locked_until = _parse_iso_datetime(_normalize_redis_value(locked_until_raw))
            if locked_until is not None and locked_until > datetime.now(timezone.utc):
                raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=message)
        attempts = await redis.get(key)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Auth lock check Redis fallback for %s: %s", key, exc)
        state = await get_auth_failed_attempt_state(key)
        locked_until = _parse_iso_datetime(str((state or {}).get("locked_until") or ""))
        if locked_until is not None and locked_until > datetime.now(timezone.utc):
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=message)
        return
    if attempts is not None and int(attempts) >= FAILED_AUTH_MAX_ATTEMPTS:
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=message)


async def _record_failed_auth_attempt(key: str) -> None:
    if redis is None:
        await record_auth_failed_attempt(
            key,
            window_seconds=FAILED_AUTH_WINDOW_SECONDS,
            max_attempts=FAILED_AUTH_MAX_ATTEMPTS,
            lock_seconds=FAILED_AUTH_LOCK_SECONDS,
        )
        return
    try:
        attempts = int(await increment_counter(redis, key, ttl_seconds=FAILED_AUTH_WINDOW_SECONDS) or 0)
        if attempts >= FAILED_AUTH_MAX_ATTEMPTS:
            lock_key = _auth_failed_lock_key(key)
            if lock_key:
                locked_until = datetime.now(timezone.utc) + timedelta(seconds=FAILED_AUTH_LOCK_SECONDS)
                await redis.setex(lock_key, FAILED_AUTH_LOCK_SECONDS, locked_until.isoformat())
    except Exception as exc:  # noqa: BLE001
        logger.warning("Auth failure counter Redis fallback for %s: %s", key, exc)
        await record_auth_failed_attempt(
            key,
            window_seconds=FAILED_AUTH_WINDOW_SECONDS,
            max_attempts=FAILED_AUTH_MAX_ATTEMPTS,
            lock_seconds=FAILED_AUTH_LOCK_SECONDS,
        )


async def _clear_failed_auth_attempts(key: str) -> None:
    if redis is None:
        await clear_auth_failed_attempts(key)
        return
    try:
        await redis.delete(key)
        lock_key = _auth_failed_lock_key(key)
        if lock_key:
            await redis.delete(lock_key)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Auth failure clear Redis fallback for %s: %s", key, exc)
        await clear_auth_failed_attempts(key)


def _validate_phone_number(phone_number: str) -> str:
    normalized = normalize_phone_number(phone_number)
    if not normalized:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Phone number is required.")
    return normalized


def _should_relax_local_login_lock(ip_address: str | None) -> bool:
    return DEV_AUTH_BYPASS_ENABLED and _is_trusted_local_host(ip_address)


async def _clear_local_login_lock_state(*keys: str | None) -> None:
    if not DEV_AUTH_BYPASS_ENABLED:
        return
    for key in keys:
        normalized_key = sanitize_text(key, max_length=255)
        if not normalized_key:
            continue
        await _clear_failed_auth_attempts(normalized_key)


def _validate_m_pin(m_pin: str) -> str:
    candidate = (m_pin or "").strip()
    if not MPIN_REGEX.fullmatch(candidate):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="M-PIN must be exactly 6 digits.")
    return candidate


def _validate_email(email: str | None) -> str:
    candidate = (email or "").strip().lower()
    if not candidate or "@" not in candidate or "." not in candidate.split("@")[-1]:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="A valid email is required.")
    return candidate


def _validate_password(password: str | None) -> str:
    candidate = (password or "").strip()
    if len(candidate) < PASSWORD_MIN_LENGTH:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Password must be at least {PASSWORD_MIN_LENGTH} characters.",
        )
    return candidate


def _hash_m_pin(m_pin: str) -> str:
    return password_context.hash(_validate_m_pin(m_pin))


def _hash_password(password: str) -> str:
    return password_context.hash(_validate_password(password))


def _hash_legacy_password(password: str) -> str:
    candidate = (password or "").strip()
    if not candidate:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Password is required.")
    return password_context.hash(candidate)


def _build_shadow_m_pin_hash() -> str:
    return password_context.hash(secrets.token_urlsafe(24))


async def _ensure_client_billing_safely(client_id: str, *, context: str) -> None:
    try:
        await ensure_client_billing(client_id)
    except Exception:
        logger.exception("Client billing bootstrap failed during %s for client %s", context, client_id)


def _verify_m_pin(plain_m_pin: str, m_pin_hash: str | None) -> tuple[bool, str | None]:
    if not m_pin_hash:
        return False, None
    normalized = _validate_m_pin(plain_m_pin)
    candidate_hash = (m_pin_hash or "").strip()
    try:
        if password_context.identify(candidate_hash):
            return password_context.verify(normalized, candidate_hash), None
    except Exception:
        pass
    if candidate_hash == normalized:
        return True, _hash_m_pin(normalized)
    return False, None


def _verify_password(plain_password: str, password_hash: str | None) -> tuple[bool, str | None]:
    if not password_hash:
        return False, None
    raw_password = (plain_password or "").strip()
    if not raw_password:
        return False, None
    candidate_hash = (password_hash or "").strip()
    validated_password = raw_password
    try:
        validated_password = _validate_password(raw_password)
    except HTTPException:
        validated_password = raw_password
    try:
        if password_context.identify(candidate_hash):
            return password_context.verify(validated_password, candidate_hash), None
    except Exception:
        pass
    if candidate_hash == raw_password or candidate_hash == validated_password:
        return True, _hash_legacy_password(raw_password)
    return False, None


def _jwt_expiry(minutes: int = 0, days: int = 0) -> datetime:
    return datetime.now(timezone.utc) + timedelta(minutes=minutes, days=days)


def _encode_client_token(
    *,
    client_id: str,
    token_type: str,
    expires_at: datetime,
    auth_role: str = "client",
    staff_user_id: str | None = None,
    jti: str | None = None,
    family_id: str | None = None,
) -> str:
    safe_auth_role = "staff" if auth_role == "staff" and staff_user_id else "client"
    payload: dict[str, Any] = {
        "sub": staff_user_id if safe_auth_role == "staff" else client_id,
        "role": safe_auth_role,
        "client_id": client_id,
        "token_type": token_type,
        "exp": expires_at,
        "iat": datetime.now(timezone.utc),
        "jti": jti or str(uuid.uuid4()),
    }
    if safe_auth_role == "staff" and staff_user_id:
        payload["staff_user_id"] = staff_user_id
    if family_id:
        payload["family_id"] = family_id
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def create_access_token(
    client_id: str,
    *,
    expires_at: datetime | None = None,
    jti: str | None = None,
    auth_role: str = "client",
    staff_user_id: str | None = None,
) -> str:
    resolved_expires_at = expires_at or _jwt_expiry(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    return _encode_client_token(
        client_id=client_id,
        token_type="access",
        expires_at=resolved_expires_at,
        auth_role=auth_role,
        staff_user_id=staff_user_id,
        jti=jti,
    )


def create_refresh_token(
    client_id: str,
    *,
    family_id: str | None = None,
    expires_at: datetime | None = None,
    jti: str | None = None,
    auth_role: str = "client",
    staff_user_id: str | None = None,
    ) -> str:
    resolved_expires_at = expires_at or _jwt_expiry(days=REFRESH_TOKEN_EXPIRE_DAYS)
    return _encode_client_token(
        client_id=client_id,
        token_type="refresh",
        expires_at=resolved_expires_at,
        auth_role=auth_role,
        staff_user_id=staff_user_id,
        jti=jti,
        family_id=family_id or str(uuid.uuid4()),
    )


def _parse_token_datetime(value: Any) -> datetime | None:
    if value in {None, ""}:
        return None
    try:
        timestamp = float(value)
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(timestamp, tz=timezone.utc)


def _is_auth_timestamp_revoked(token_issued_at: datetime | None, auth_revoked_after: str | None) -> bool:
    revoked_at = _parse_iso_datetime(auth_revoked_after)
    if revoked_at is None:
        return False
    if token_issued_at is None:
        return True
    return token_issued_at <= revoked_at


async def issue_client_tokens(
    client_id: str,
    *,
    refresh_family_id: str | None = None,
    auth_role: str = "client",
    staff_user_id: str | None = None,
) -> dict[str, str]:
    access_expires_at = _jwt_expiry(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    refresh_expires_at = _jwt_expiry(days=REFRESH_TOKEN_EXPIRE_DAYS)
    refresh_jti = str(uuid.uuid4())
    refresh_family = refresh_family_id or str(uuid.uuid4())
    access_token = create_access_token(
        client_id,
        expires_at=access_expires_at,
        auth_role=auth_role,
        staff_user_id=staff_user_id,
    )
    refresh_token = create_refresh_token(
        client_id,
        family_id=refresh_family,
        expires_at=refresh_expires_at,
        jti=refresh_jti,
        auth_role=auth_role,
        staff_user_id=staff_user_id,
    )
    await store_refresh_token(
        jti=refresh_jti,
        client_id=client_id,
        family_id=refresh_family,
        expires_at=refresh_expires_at,
    )
    return {
        "access_token": access_token,
        "refresh_token": refresh_token,
    }


def create_super_admin_access_token(admin_id: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": admin_id, "role": "super_admin", "exp": expires_at}
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def create_widget_session_token(client_id: str, session_id: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=WIDGET_SESSION_EXPIRE_MINUTES)
    payload = {
        "sub": session_id,
        "client_id": client_id,
        "role": "widget_session",
        "exp": expires_at,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def create_live_chat_ws_ticket(client_id: str, actor_id: str, actor_label: str | None = None) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES)
    payload = {
        "sub": client_id,
        "client_id": client_id,
        "actor_id": actor_id,
        "actor_label": actor_label or "",
        "role": "live_chat_ws",
        "exp": expires_at,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def ensure_google_oauth_configured() -> None:
    if not GOOGLE_CLIENT_ID or not GOOGLE_CLIENT_SECRET:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Google sign-in is not configured yet.",
        )


def _validate_frontend_redirect_uri(redirect_uri: str | None) -> str:
    candidate = (redirect_uri or "").strip()
    parsed = urlparse(candidate)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid Google redirect destination.")
    return candidate


def create_google_oauth_state(frontend_redirect_uri: str, mode: str | None = None) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=GOOGLE_OAUTH_STATE_EXPIRE_MINUTES)
    payload = {
        "sub": "google_oauth_state",
        "role": "google_oauth_state",
        "frontend_redirect_uri": _validate_frontend_redirect_uri(frontend_redirect_uri),
        "mode": (mode or "login").strip().lower(),
        "exp": expires_at,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def decode_google_oauth_state(token: str) -> dict[str, str]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired Google sign-in state.",
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        if payload.get("role") != "google_oauth_state":
            raise credentials_error
        frontend_redirect_uri = _validate_frontend_redirect_uri(payload.get("frontend_redirect_uri"))
        mode = (payload.get("mode") or "login").strip().lower()
        return {
            "frontend_redirect_uri": frontend_redirect_uri,
            "mode": mode if mode in {"login", "register"} else "login",
        }
    except JWTError as exc:
        raise credentials_error from exc


def build_google_authorization_url(*, callback_uri: str, frontend_redirect_uri: str, mode: str | None = None) -> str:
    ensure_google_oauth_configured()
    state = create_google_oauth_state(frontend_redirect_uri, mode)
    query = urlencode(
        {
            "client_id": GOOGLE_CLIENT_ID,
            "redirect_uri": callback_uri,
            "response_type": "code",
            "scope": GOOGLE_OAUTH_SCOPE,
            "access_type": "online",
            "prompt": "select_account",
            "state": state,
        }
    )
    return f"https://accounts.google.com/o/oauth2/v2/auth?{query}"


async def decode_access_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        token_role = str(payload.get("role") or "client").strip().lower()
        subject_id = str(payload.get("sub") or "").strip()
        client_id = str(payload.get("client_id") or subject_id).strip()
        staff_user_id = str(payload.get("staff_user_id") or subject_id if token_role == "staff" else "").strip()
        jti = str(payload.get("jti") or "").strip()
        token_type = str(payload.get("token_type") or "access").strip().lower()
        token_issued_at = _parse_token_datetime(payload.get("iat"))
        token_expires_at = _parse_token_datetime(payload.get("exp"))
        if token_role not in {"client", "staff"} or not client_id or token_type != "access" or not jti:
            raise credentials_error
        if token_role == "staff" and not staff_user_id:
            raise credentials_error
    except JWTError as exc:
        raise credentials_error from exc

    if await is_token_denied(jti):
        raise credentials_error

    cache_key = _client_cache_key(str(client_id))
    cached_client = await get_json_cache(cache_key)
    if isinstance(cached_client, dict):
        if _is_auth_timestamp_revoked(token_issued_at, str(cached_client.get("auth_revoked_after") or "")):
            if token_expires_at is not None:
                await add_token_to_denylist(jti, token_type="access", client_id=str(client_id), expires_at=token_expires_at)
            raise credentials_error
        if token_role == "staff":
            staff_user = await get_user_by_id(staff_user_id)
            if not staff_user or not int(staff_user.get("is_active") or 0):
                raise credentials_error
            return {
                **cached_client,
                "auth_role": "staff",
                "staff_user_id": staff_user.get("id"),
                "staff_name": staff_user.get("name"),
                "staff_email": staff_user.get("email"),
                "staff_permissions": get_staff_permissions(staff_user.get("permissions")),
            }
        return {**cached_client, "auth_role": "client"}

    client = await get_client_by_id(str(client_id))
    if not client:
        raise credentials_error
    if _is_auth_timestamp_revoked(token_issued_at, str(client.get("auth_revoked_after") or "")):
        if token_expires_at is not None:
            await add_token_to_denylist(jti, token_type="access", client_id=str(client_id), expires_at=token_expires_at)
        raise credentials_error
    await ensure_client_billing(str(client_id))
    await set_json_cache(cache_key, client, AUTH_CACHE_TTL_SECONDS)
    if token_role == "staff":
        staff_user = await get_user_by_id(staff_user_id)
        if not staff_user or not int(staff_user.get("is_active") or 0):
            raise credentials_error
        return {
            **client,
            "auth_role": "staff",
            "staff_user_id": staff_user.get("id"),
            "staff_name": staff_user.get("name"),
            "staff_email": staff_user.get("email"),
            "staff_permissions": get_staff_permissions(staff_user.get("permissions")),
        }
    return {**client, "auth_role": "client"}


def decode_refresh_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired refresh token.",
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        token_role = str(payload.get("role") or "client").strip().lower()
        subject_id = str(payload.get("sub") or "").strip()
        client_id = str(payload.get("client_id") or subject_id).strip()
        staff_user_id = str(payload.get("staff_user_id") or subject_id if token_role == "staff" else "").strip()
        jti = str(payload.get("jti") or "").strip()
        family_id = str(payload.get("family_id") or "").strip()
        token_type = str(payload.get("token_type") or "").strip().lower()
        if token_role not in {"client", "staff"} or not client_id or token_type != "refresh" or not jti or not family_id:
            raise credentials_error
        if token_role == "staff" and not staff_user_id:
            raise credentials_error
        return {
            "client_id": client_id,
            "jti": jti,
            "family_id": family_id,
            "auth_role": token_role,
            "staff_user_id": staff_user_id or None,
            "exp": payload.get("exp"),
            "iat": payload.get("iat"),
        }
    except JWTError as exc:
        raise credentials_error from exc


def decode_widget_session_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired widget session.",
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        session_id = payload.get("sub")
        client_id = payload.get("client_id")
        if payload.get("role") != "widget_session" or not session_id or not client_id:
            raise credentials_error
        return {
            "session_id": str(session_id),
            "client_id": str(client_id),
        }
    except JWTError as exc:
        raise credentials_error from exc


def decode_live_chat_ws_ticket(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired live chat websocket ticket.",
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        client_id = payload.get("client_id")
        actor_id = payload.get("actor_id")
        if payload.get("role") != "live_chat_ws" or not client_id or not actor_id or payload.get("sub") != client_id:
            raise credentials_error
        return {"client_id": str(client_id), "actor_id": str(actor_id), "actor_label": str(payload.get("actor_label") or "")}
    except JWTError as exc:
        raise credentials_error from exc


async def decode_super_admin_access_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired super admin token.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        admin_id = payload.get("sub")
        if payload.get("role") != "super_admin" or not admin_id:
            raise credentials_error
    except JWTError as exc:
        raise credentials_error from exc

    admin = await get_super_admin_by_id(str(admin_id))
    if not admin or not int(admin.get("is_active") or 0):
        raise credentials_error
    return admin


async def check_phone_exists(payload: CheckPhonePayload) -> dict[str, bool]:
    phone_number = _validate_phone_number(payload.phone_number)
    cached = await get_json_cache(_phone_cache_key(phone_number))
    if isinstance(cached, dict) and "exists" in cached:
        return {"exists": bool(cached["exists"])}

    exists = await get_client_by_phone_number(phone_number) is not None
    result = {"exists": exists}
    await set_json_cache(_phone_cache_key(phone_number), result, AUTH_CACHE_TTL_SECONDS)
    return result


async def check_account_exists(payload: CheckAccountPayload) -> dict[str, Any]:
    if (payload.phone_number or "").strip():
        phone_number = _validate_phone_number(payload.phone_number or "")
        cached = await get_json_cache(_phone_cache_key(phone_number))
        if isinstance(cached, dict) and "exists" in cached:
            return {
                "exists": bool(cached["exists"]),
                "method": "phone",
                "login_method": "password",
            }

        exists = await get_client_by_phone_number(phone_number) is not None
        result = {
            "exists": exists,
            "method": "phone",
            "login_method": "password",
        }
        await set_json_cache(_phone_cache_key(phone_number), {"exists": exists}, AUTH_CACHE_TTL_SECONDS)
        return result

    email = _validate_email(payload.email)
    cached = await get_json_cache(_email_cache_key(email))
    if isinstance(cached, dict) and "exists" in cached:
        return {
            "exists": bool(cached["exists"]),
            "method": "email",
            "login_method": "password",
        }

    exists = await get_client_by_email(email) is not None
    result = {
        "exists": exists,
        "method": "email",
        "login_method": "password",
    }
    await set_json_cache(_email_cache_key(email), {"exists": exists}, AUTH_CACHE_TTL_SECONDS)
    return result


async def register_client(payload: RegisterPayload) -> dict[str, str]:
    name = (payload.name or "").strip()
    if len(name) < 2:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Name is required.")
    email = _validate_email(payload.email)
    phone_number: str | None = None
    if (payload.phone_number or "").strip():
        phone_number = _validate_phone_number(payload.phone_number or "")

    try:
        await cleanup_duplicate_client_registrations(email=email, phone_number=phone_number)
    except Exception as exc:
        logger.warning("Unable to clean duplicate client registrations during signup: %s", str(exc).strip() or exc)

    existing_email_client = await get_client_by_email(email)
    if existing_email_client:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email is already registered.")

    if phone_number:
        existing_client = await get_client_by_phone_number(phone_number)
        if existing_client:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Phone number is already registered.")

    password_hash = _hash_password(payload.password)

    try:
        client = await create_client(
            phone_number=phone_number,
            business_name=(payload.business_name or name).strip(),
            name=name,
            m_pin_hash=_build_shadow_m_pin_hash(),
            email=email,
            password_hash=password_hash,
        )
    except DatabaseExecutionError as exc:
        error_message = str(exc).strip().lower()
        if any(marker in error_message for marker in ("unique", "duplicate", "already exists", "constraint")):
            if await get_client_by_email(email):
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email is already registered.") from None
            if phone_number and await get_client_by_phone_number(phone_number):
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Phone number is already registered.") from None
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Account is already registered.") from None
        raise
    await _ensure_client_billing_safely(client["client_id"], context="client-registration")
    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    if phone_number:
        await set_json_cache(_phone_cache_key(phone_number), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    if email:
        await set_json_cache(_email_cache_key(email), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    tokens = await issue_client_tokens(client["client_id"])
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def client_auth_setup_required(client: dict[str, Any]) -> bool:
    phone_number = str(client.get("phone_number") or "").strip()
    has_real_phone = bool(phone_number) and not phone_number.startswith("email:")
    has_password = bool(client.get("password_hash"))
    return (not has_real_phone) and (not has_password)


async def complete_google_client_setup(current_client: dict[str, Any], payload: GoogleSetupPayload) -> dict[str, str]:
    name = (payload.name or "").strip()
    business_name = (payload.business_name or "").strip()
    if len(name) < 2:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Name is required.")
    if len(business_name) < 2:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Company name is required.")

    normalized_phone: str | None = None
    password_hash: str | None = None

    if (payload.phone_number or "").strip():
        normalized_phone = _validate_phone_number(payload.phone_number or "")
        existing_client = await get_client_by_phone_number(normalized_phone)
        if existing_client and existing_client.get("client_id") != current_client.get("client_id"):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Phone number is already registered.")

    if (payload.password or "").strip():
        password_hash = _hash_password(payload.password or "")

    if not password_hash:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Set a password to finish setup.",
        )

    updated_client = await complete_client_auth_setup(
        current_client["client_id"],
        name=name,
        business_name=business_name,
        phone_number=normalized_phone,
        password_hash=password_hash,
        m_pin_hash=None,
    )
    if not updated_client:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Client not found.")

    await _ensure_client_billing_safely(updated_client["client_id"], context="google-setup")
    await set_json_cache(_client_cache_key(updated_client["client_id"]), updated_client, AUTH_CACHE_TTL_SECONDS)
    if normalized_phone:
        await set_json_cache(_phone_cache_key(normalized_phone), {"exists": True}, AUTH_CACHE_TTL_SECONDS)

    tokens = await issue_client_tokens(updated_client["client_id"])
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": updated_client["client_id"],
        "business_name": updated_client["business_name"],
    }


async def login_or_register_google_user(email: str, name: str | None = None) -> dict[str, str]:
    ensure_google_oauth_configured()
    normalized_email = _validate_email(email)
    client = await get_client_by_email(normalized_email)

    if client is None:
        display_name = (name or normalized_email.split("@", 1)[0] or "Trainingai User").strip()
        client = await create_client(
            phone_number=None,
            business_name=display_name,
            name=display_name,
            m_pin_hash=_build_shadow_m_pin_hash(),
            email=normalized_email,
            password_hash=None,
        )

    await _ensure_client_billing_safely(client["client_id"], context="google-login")
    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    await set_json_cache(_email_cache_key(normalized_email), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    tokens = await issue_client_tokens(client["client_id"])
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


async def create_google_auth_exchange(auth_result: dict[str, str]) -> str:
    return await create_auth_exchange_code(
        client_id=auth_result["client_id"],
        access_token=auth_result["access_token"],
        refresh_token=auth_result["refresh_token"],
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=GOOGLE_AUTH_EXCHANGE_EXPIRE_SECONDS),
    )


async def consume_google_auth_exchange(code: str) -> dict[str, str]:
    record = await consume_auth_exchange_code(code)
    if not record:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Google sign-in code is invalid or expired.")
    return {
        "access_token": str(record.get("access_token") or ""),
        "refresh_token": str(record.get("refresh_token") or ""),
        "client_id": str(record.get("client_id") or ""),
    }


async def refresh_client_session(refresh_token: str) -> dict[str, str]:
    payload = decode_refresh_token(refresh_token)
    current_jti = payload["jti"]
    if await is_token_denied(current_jti):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is no longer valid.")

    record = await get_refresh_token_record(current_jti)
    if not record:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is not recognized.")

    client = await get_client_by_id(payload["client_id"])
    if not client:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Client account no longer exists.")
    if payload.get("auth_role") == "staff":
        staff_user = await get_user_by_id(str(payload.get("staff_user_id") or ""))
        if not staff_user or not int(staff_user.get("is_active") or 0):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Staff account is no longer active.")
    if _is_auth_timestamp_revoked(_parse_token_datetime(payload.get("iat")), str(client.get("auth_revoked_after") or "")):
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="credentials_updated")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is no longer valid.")

    if str(record.get("client_id") or "") != payload["client_id"]:
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="client_mismatch")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is invalid.")

    revoked_at = _parse_iso_datetime(str(record.get("revoked_at") or ""))
    expires_at = _parse_iso_datetime(str(record.get("expires_at") or ""))
    if revoked_at is not None or expires_at is None or expires_at <= datetime.now(timezone.utc):
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="expired_or_reused")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token has expired.")

    tokens = await issue_client_tokens(
        payload["client_id"],
        refresh_family_id=payload["family_id"],
        auth_role=str(payload.get("auth_role") or "client"),
        staff_user_id=str(payload.get("staff_user_id") or "") or None,
    )
    next_refresh_payload = decode_refresh_token(tokens["refresh_token"])
    await mark_refresh_token_used(
        current_jti,
        replaced_by_jti=next_refresh_payload["jti"],
        revoke_reason="rotated",
        revoke=True,
    )
    await add_token_to_denylist(
        current_jti,
        token_type="refresh",
        client_id=payload["client_id"],
        expires_at=expires_at,
    )

    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
        "auth_role": str(payload.get("auth_role") or "client"),
    }


async def logout_client(access_token: str | None = None, refresh_token: str | None = None) -> str | None:
    revoked_client_id: str | None = None
    if access_token:
        try:
            payload = jwt.decode(access_token, JWT_SECRET, algorithms=[JWT_ALGORITHM], options={"verify_exp": False})
            access_jti = str(payload.get("jti") or "").strip()
            access_exp = payload.get("exp")
            client_id = str(payload.get("client_id") or payload.get("sub") or "").strip() or None
            if access_jti and access_exp:
                expires_at = datetime.fromtimestamp(float(access_exp), tz=timezone.utc)
                await add_token_to_denylist(access_jti, token_type="access", client_id=client_id, expires_at=expires_at)
                revoked_client_id = client_id or revoked_client_id
        except Exception:
            pass

    if refresh_token:
        try:
            payload = decode_refresh_token(refresh_token)
            record = await get_refresh_token_record(payload["jti"])
            expires_at = _parse_iso_datetime(str((record or {}).get("expires_at") or "")) or datetime.now(timezone.utc)
            await add_token_to_denylist(
                payload["jti"],
                token_type="refresh",
                client_id=payload["client_id"],
                expires_at=expires_at,
            )
            revoked_client_id = payload["client_id"] or revoked_client_id
            await mark_refresh_token_used(
                payload["jti"],
                revoke_reason="logout",
                revoke=True,
            )
            await revoke_refresh_token_family(payload["family_id"], revoke_reason="logout")
        except HTTPException:
            pass
    return revoked_client_id


async def exchange_google_code(*, code: str, callback_uri: str) -> dict[str, Any]:
    ensure_google_oauth_configured()
    async with httpx.AsyncClient(timeout=15.0) as client:
        token_response = await client.post(
            "https://oauth2.googleapis.com/token",
            data={
                "code": code,
                "client_id": GOOGLE_CLIENT_ID,
                "client_secret": GOOGLE_CLIENT_SECRET,
                "redirect_uri": callback_uri,
                "grant_type": "authorization_code",
            },
            headers={"Accept": "application/json"},
        )
        token_data = token_response.json()
        if token_response.status_code >= 400:
            detail = str(token_data.get("error_description") or token_data.get("error") or "Google token exchange failed.")
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)

        access_token = str(token_data.get("access_token") or "").strip()
        if not access_token:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Google access token missing.")

        user_response = await client.get(
            "https://openidconnect.googleapis.com/v1/userinfo",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
            },
        )
        user_data = user_response.json()
        if user_response.status_code >= 400:
            detail = str(user_data.get("error_description") or user_data.get("error") or "Unable to fetch Google profile.")
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)

    email = str(user_data.get("email") or "").strip().lower()
    if not email or not bool(user_data.get("email_verified")):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Google account email is not verified.")

    return {
        "email": email,
        "name": str(user_data.get("name") or user_data.get("given_name") or "").strip() or None,
    }


async def login_client(payload: LoginPayload, *, ip_address: str | None = None, user_agent: str | None = None) -> dict[str, str]:
    email_candidate = (payload.email or "").strip()
    phone_candidate = (payload.phone_number or "").strip()
    auth_role = "client"
    staff_user_id: str | None = None
    failed_ip_key = _client_failed_ip_login_key(ip_address)
    relax_local_lock = _should_relax_local_login_lock(ip_address)

    if email_candidate:
        email = _validate_email(payload.email)
        failed_key = _client_failed_email_login_key(email)
        if relax_local_lock:
            await _clear_local_login_lock_state(failed_key, failed_ip_key)
        if not relax_local_lock:
            await _ensure_not_locked(failed_key, "Too many failed login attempts. Please wait and try again.")
            if failed_ip_key:
                await _ensure_not_locked(failed_ip_key, "Too many failed login attempts from this IP. Please wait and try again.")
        client = await get_client_by_email(email)
        staff_user = None
        auth_role = "client"
        staff_user_id: str | None = None
        is_valid = False
        upgraded_password_hash: str | None = None
        if client:
            is_valid, upgraded_password_hash = _verify_password(payload.password or "", client.get("password_hash"))
            if not is_valid:
                client = None
            if not client:
                staff_user = await get_user_by_email(email)
            if staff_user and int(staff_user.get("is_active") or 0):
                is_valid, _ = _verify_password(payload.password or "", staff_user.get("password_hash"))
                if is_valid:
                    parent_client = await get_client_by_id(str(staff_user.get("client_id") or ""))
                    if parent_client:
                        client = parent_client
                        auth_role = "staff"
                        staff_user_id = str(staff_user.get("id") or "")
        if not client or not is_valid:
            if not relax_local_lock:
                await _record_failed_auth_attempt(failed_key)
                if failed_ip_key:
                    await _record_failed_auth_attempt(failed_ip_key)
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid email or password.")
        if auth_role == "client" and upgraded_password_hash:
            client = await update_client_auth_credentials(client["client_id"], password_hash=upgraded_password_hash) or client
        phone_number = client.get("phone_number")
    elif phone_candidate:
        phone_number = _validate_phone_number(payload.phone_number or "")
        failed_key = _client_failed_login_key(phone_number)
        if relax_local_lock:
            await _clear_local_login_lock_state(failed_key, failed_ip_key)
        if not relax_local_lock:
            await _ensure_not_locked(failed_key, "Too many failed login attempts. Please wait and try again.")
            if failed_ip_key:
                await _ensure_not_locked(failed_ip_key, "Too many failed login attempts from this IP. Please wait and try again.")
        client = await get_client_by_phone_number(phone_number)
        if not client:
            if not relax_local_lock:
                await _record_failed_auth_attempt(failed_key)
                if failed_ip_key:
                    await _record_failed_auth_attempt(failed_ip_key)
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid phone number or password.")

        password_candidate = (payload.password or "").strip()
        is_valid = False
        upgraded_password_hash: str | None = None

        if password_candidate and client.get("password_hash"):
            try:
                is_valid, upgraded_password_hash = _verify_password(password_candidate, client.get("password_hash"))
            except HTTPException:
                is_valid = False

        if not is_valid:
            if not relax_local_lock:
                await _record_failed_auth_attempt(failed_key)
                if failed_ip_key:
                    await _record_failed_auth_attempt(failed_ip_key)
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid phone number or password.")
        if (
            upgraded_password_hash
            or str(client.get("phone_number") or "").strip() != phone_number
        ):
            client = (
                await update_client_auth_credentials(
                    client["client_id"],
                    phone_number=phone_number,
                    password_hash=upgraded_password_hash,
                )
            ) or client
    else:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email or phone number is required.")

    if not relax_local_lock:
        await _clear_failed_auth_attempts(failed_key)
        if failed_ip_key:
            await _clear_failed_auth_attempts(failed_ip_key)
    await _ensure_client_billing_safely(client["client_id"], context="client-login")
    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    normalized_phone = normalize_phone_number(phone_number)
    if normalized_phone:
        await set_json_cache(_phone_cache_key(normalized_phone), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    if auth_role == "staff" and staff_user_id:
        await touch_user_login(staff_user_id)
        await record_staff_login_event(
            client["client_id"],
            staff_user_id,
            email=email_candidate or None,
            ip_address=ip_address,
            user_agent=user_agent,
        )
    tokens = await issue_client_tokens(client["client_id"], auth_role=auth_role, staff_user_id=staff_user_id)
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
        "auth_role": auth_role,
    }


async def accept_staff_invite_token(*, invite_token: str, name: str, password: str) -> dict[str, str]:
    normalized_name = (name or "").strip()
    if len(normalized_name) < 2:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Name is required.")
    invite = await get_staff_invite_by_token(invite_token)
    if not invite:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Invite is invalid or no longer available.")
    invite_email = _validate_email(str((invite or {}).get("email") or ""))
    if await get_client_by_email(invite_email):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="This email is already used by another account.")
    if await get_user_by_email(invite_email):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="This email is already used by a staff account.")
    password_hash = _hash_password(password)
    try:
        user, _invite = await accept_staff_invite(invite_token, name=normalized_name, password_hash=password_hash)
    except Exception as exc:  # noqa: BLE001
        if "unique" in str(exc).lower():
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="This email is already in use.") from exc
        raise
    except ValueError as exc:
        code = str(exc)
        if code == "invite_expired":
            raise HTTPException(status_code=status.HTTP_410_GONE, detail="Invite link has expired.") from exc
        if code in {"invite_not_pending", "invalid_invite"}:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Invite is invalid or no longer available.") from exc
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Unable to accept invite.") from exc
    client = await get_client_by_id(str(user.get("client_id") or ""))
    if not client:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Workspace not found.")
    await ensure_client_billing(client["client_id"])
    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    tokens = await issue_client_tokens(
        client["client_id"],
        auth_role="staff",
        staff_user_id=str(user.get("id") or ""),
    )
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "client_id": client["client_id"],
        "business_name": client["business_name"],
        "auth_role": "staff",
    }


async def invalidate_client_auth_cache(
    client_id: str,
    phone_number: str | None = None,
    *,
    email: str | None = None,
    previous_phone_number: str | None = None,
    previous_email: str | None = None,
) -> None:
    keys = [_client_cache_key(client_id)]
    normalized_phone = normalize_phone_number(phone_number)
    if normalized_phone:
        keys.append(_phone_cache_key(normalized_phone))
    previous_phone = normalize_phone_number(previous_phone_number)
    if previous_phone:
        keys.append(_phone_cache_key(previous_phone))
    normalized_email = (email or "").strip().lower()
    if normalized_email:
        keys.append(_email_cache_key(normalized_email))
    prior_email = (previous_email or "").strip().lower()
    if prior_email:
        keys.append(_email_cache_key(prior_email))
    await delete_cache_values(keys)


async def revoke_client_auth_access(client_id: str, *, revoke_reason: str = "credentials_updated") -> dict[str, Any] | None:
    return await revoke_client_auth_sessions(client_id, revoke_reason=revoke_reason)


async def get_current_client(
    request: Request,
    token: Annotated[str | None, Depends(oauth2_scheme)],
) -> dict[str, Any]:
    if token:
        return await decode_access_token(token)
    if _is_local_dev_bypass_request(request, "client"):
        return await _resolve_dev_bypass_client(request)
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Not authenticated.",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def get_current_client_by_id(client_id: str) -> dict[str, Any] | None:
    return await get_client_by_id(client_id)


async def login_super_admin(payload: SuperAdminLoginPayload) -> dict[str, str]:
    email = (payload.email or "").strip().lower()
    password = payload.password or ""
    failed_key = _super_admin_failed_login_key(email)
    await _ensure_not_locked(failed_key, "Too many failed super admin login attempts. Please wait and try again.")
    admin = await get_super_admin_by_email(email)
    if not admin or not int(admin.get("is_active") or 0) or not verify_super_admin_password(password, admin.get("password_hash")):
        await _record_failed_auth_attempt(failed_key)
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid super admin email or password.")
    await _clear_failed_auth_attempts(failed_key)
    token = create_super_admin_access_token(admin["id"])
    return {
        "access_token": token,
        "admin_id": admin["id"],
        "name": admin["name"],
    }


async def get_current_super_admin(
    request: Request,
    token: Annotated[str | None, Depends(super_admin_oauth2_scheme)],
) -> dict[str, Any]:
    if token:
        return await decode_super_admin_access_token(token)
    if _is_local_dev_bypass_request(request, "super-admin"):
        return await _resolve_dev_bypass_super_admin()
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Not authenticated.",
        headers={"WWW-Authenticate": "Bearer"},
    )
