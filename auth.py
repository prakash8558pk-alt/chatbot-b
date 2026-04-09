import os
import re
import secrets
import uuid
import logging
import ipaddress
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any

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
    add_token_to_denylist,
    clear_auth_failed_attempts,
    complete_client_auth_setup,
    create_admin,
    ensure_admin_usage_state,
    fetch_one,
    get_auth_failed_attempt_state,
    get_admin_by_email,
    get_admin_by_id,
    get_latest_connected_whatsapp_client,
    get_latest_client_with_leads,
    get_admin_by_phone_number,
    get_whatsapp_account,
    get_refresh_token_record,
    is_token_denied,
    mark_refresh_token_used,
    normalize_phone_number,
    record_auth_failed_attempt,
    revoke_client_auth_sessions,
    revoke_refresh_token_family,
    store_refresh_token,
    update_client_auth_credentials,
)
from env_loader import load_backend_env
from security import contains_blocked_query_pattern, contains_blocked_script_markup, sanitize_text

load_backend_env()
logger = logging.getLogger(__name__)

DEFAULT_JWT_SECRET = ""
JWT_SECRET = (
    os.getenv("JWT_SECRET")
    or os.getenv("AUTH_SECRET")
    or os.getenv("NEXTAUTH_SECRET")
    or DEFAULT_JWT_SECRET
)
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", str(60 * 24)))
REFRESH_TOKEN_EXPIRE_DAYS = int(os.getenv("JWT_REFRESH_EXPIRE_DAYS", "30"))
WIDGET_SESSION_EXPIRE_MINUTES = int(os.getenv("WIDGET_SESSION_EXPIRE_MINUTES", str(60 * 24 * 3)))
LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES = int(os.getenv("LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES", "5"))
AUTH_CACHE_TTL_SECONDS = 300
MPIN_REGEX = re.compile(r"^\d{6}$")
FAILED_AUTH_MAX_ATTEMPTS = 5
FAILED_AUTH_WINDOW_SECONDS = 15 * 60
FAILED_AUTH_LOCK_SECONDS = 10 * 60
PASSWORD_MIN_LENGTH = 8
PRODUCTION_ENVIRONMENT_NAMES = {"prod", "production"}
DEV_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
DEV_AUTH_BYPASS_HEADER = "x-dev-auth-bypass"
DEV_AUTH_ADMIN_EMAIL = (os.getenv("DEV_LOCAL_ADMIN_EMAIL") or os.getenv("DEV_LOCAL_CLIENT_EMAIL") or "").strip().lower()
PRIMARY_ADMIN_EMAIL = (os.getenv("PRIMARY_ADMIN_EMAIL") or "").strip().lower()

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
    and str(os.getenv("DEV_AUTH_BYPASS_ENABLED", "false")).strip().lower() in {"1", "true", "yes", "on"}
)

if not JWT_SECRET:
    raise RuntimeError("JWT_SECRET must be configured with a strong value before the backend starts.")

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/login", auto_error=False)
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


class LoginPayload(SanitizedAuthPayload):
    phone_number: str | None = None
    email: str | None = None
    password: str | None = None


class SetupAdminPayload(SanitizedAuthPayload):
    name: str
    business_name: str
    email: str
    password: str


class SetupStatusResponse(BaseModel):
    setup_required: bool
    has_existing_admin: bool = False
    admin_name: str | None = None
    business_name: str | None = None
    email: str | None = None


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str | None = None
    token_type: str = "bearer"
    admin_id: str
    client_id: str
    business_name: str
    auth_role: str = "admin"


class RefreshTokenPayload(SanitizedAuthPayload):
    refresh_token: str


class LogoutPayload(SanitizedAuthPayload):
    refresh_token: str | None = None


def _admin_cache_key(admin_id: str) -> str:
    return f"auth:admin:{admin_id}"


def _client_cache_key(client_id: str) -> str:
    return _admin_cache_key(client_id)


def _phone_cache_key(phone_number: str) -> str:
    return f"auth:phone:{phone_number}"


def _email_cache_key(email: str) -> str:
    return f"auth:email:{email}"


def _admin_failed_login_key(phone_number: str) -> str:
    return f"auth:failed:admin:{phone_number}"


def _admin_failed_email_login_key(email: str) -> str:
    return f"auth:failed:admin-email:{email}"


def _admin_failed_ip_login_key(ip_address: str | None) -> str | None:
    safe_ip = sanitize_text(ip_address, max_length=128) or ""
    return f"auth:failed:admin-ip:{safe_ip}" if safe_ip else None


def _client_failed_login_key(phone_number: str) -> str:
    return _admin_failed_login_key(phone_number)


def _client_failed_email_login_key(email: str) -> str:
    return _admin_failed_email_login_key(email)


def _client_failed_ip_login_key(ip_address: str | None) -> str | None:
    return _admin_failed_ip_login_key(ip_address)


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
    if path.startswith("/api/admin/whatsapp"):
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
    if path.startswith("/api/admin/"):
        return True
    if path == "/api/auth/me" and referer_path.startswith("/dashboard"):
        return True
    return False


def _is_leads_dev_request(request: Request | None) -> bool:
    if request is None:
        return False
    path = (request.url.path or "").strip().lower()
    if path.startswith("/api/admin/leads"):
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


async def _resolve_dev_bypass_admin(request: Request | None = None) -> dict[str, Any]:
    if not DEV_AUTH_ADMIN_EMAIL:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Development auth bypass admin email is not configured.")
    client = await get_admin_by_email(DEV_AUTH_ADMIN_EMAIL)
    if not client:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Development auth bypass admin is unavailable.")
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
    await ensure_admin_usage_state(str(client.get("admin_id") or client.get("client_id") or ""))
    return {**client, "auth_role": "admin"}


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


def _validate_setup_text(value: str, *, field_name: str, max_length: int) -> str:
    candidate = re.sub(r"\s+", " ", sanitize_text(value, max_length=max_length) or "").strip()
    if not candidate:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"{field_name} is required.")
    return candidate


def _setup_prefill_email(value: str | None) -> str | None:
    candidate = sanitize_text(value, max_length=255) or ""
    candidate = candidate.strip().lower()
    if not candidate or "@" not in candidate:
        return None
    return candidate


def _serialize_setup_status(admin_record: dict[str, Any] | None, *, setup_required: bool) -> dict[str, Any]:
    return {
        "setup_required": bool(setup_required),
        "has_existing_admin": admin_record is not None,
        "admin_name": sanitize_text((admin_record or {}).get("name"), max_length=120) or None,
        "business_name": sanitize_text((admin_record or {}).get("business_name"), max_length=200) or None,
        "email": _setup_prefill_email((admin_record or {}).get("email")),
    }


async def _get_first_admin_record() -> dict[str, Any] | None:
    return await fetch_one(
        """
        SELECT *
        FROM admins
        ORDER BY datetime(created_at) ASC, business_name ASC
        LIMIT 1
        """,
        (),
    )


async def get_auth_setup_status() -> dict[str, Any]:
    configured_admin = await fetch_one(
        """
        SELECT *
        FROM admins
        WHERE COALESCE(TRIM(email), '') <> ''
          AND COALESCE(TRIM(password_hash), '') <> ''
        ORDER BY datetime(created_at) ASC, business_name ASC
        LIMIT 1
        """,
        (),
    )
    if configured_admin is not None:
        return _serialize_setup_status(configured_admin, setup_required=False)

    pending_admin = await _get_first_admin_record()
    return _serialize_setup_status(pending_admin, setup_required=True)


async def setup_first_admin(payload: SetupAdminPayload, *, ip_address: str | None = None) -> dict[str, str]:
    setup_status = await get_auth_setup_status()
    if not bool(setup_status.get("setup_required")):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Admin setup is already complete. Please sign in.")

    name = _validate_setup_text(payload.name, field_name="Admin name", max_length=120)
    business_name = _validate_setup_text(payload.business_name, field_name="Business name", max_length=200)
    email = _validate_email(payload.email)
    password_hash = _hash_password(payload.password or "")
    m_pin_hash = _build_shadow_m_pin_hash()

    existing_admin = await _get_first_admin_record()
    existing_email_admin = await get_admin_by_email(email)

    admin_record: dict[str, Any] | None = None
    if existing_admin is not None:
        admin_id = sanitize_text(existing_admin.get("admin_id") or existing_admin.get("client_id"), max_length=100) or ""
        if not admin_id:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Admin setup is unavailable right now.")
        existing_email_admin_id = sanitize_text((existing_email_admin or {}).get("admin_id") or (existing_email_admin or {}).get("client_id"), max_length=100) or ""
        if existing_email_admin_id and existing_email_admin_id != admin_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="That admin email is already in use.")

        admin_record = await complete_client_auth_setup(
            admin_id,
            name=name,
            business_name=business_name,
            password_hash=password_hash,
            m_pin_hash=m_pin_hash,
        )
        admin_record = await update_client_auth_credentials(
            admin_id,
            email=email,
            password_hash=password_hash,
            m_pin_hash=m_pin_hash,
        ) or admin_record
        admin_record = await get_admin_by_id(admin_id) or admin_record
    else:
        if existing_email_admin is not None:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="That admin email is already in use.")
        admin_record = await create_admin(
            None,
            business_name,
            name,
            m_pin_hash,
            email=email,
            password_hash=password_hash,
        )

    if not admin_record:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Unable to finish admin setup right now.")

    admin_id = sanitize_text(admin_record.get("admin_id") or admin_record.get("client_id"), max_length=100) or ""
    if not admin_id:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Unable to finish admin setup right now.")

    await _ensure_admin_usage_safely(admin_id, context="setup")
    await _clear_failed_auth_attempts(_admin_failed_email_login_key(email))
    if ip_address:
        failed_ip_key = _admin_failed_ip_login_key(ip_address)
        if failed_ip_key:
            await _clear_failed_auth_attempts(failed_ip_key)

    tokens = await issue_admin_tokens(admin_id, auth_role="admin")
    return {
        **tokens,
        "admin_id": admin_id,
        "client_id": admin_id,
        "business_name": sanitize_text(admin_record.get("business_name"), max_length=200) or business_name,
        "auth_role": "admin",
    }


async def _ensure_admin_usage_safely(admin_id: str, *, context: str) -> None:
    try:
        await ensure_admin_usage_state(admin_id)
    except Exception:
        logger.exception("Admin usage bootstrap failed during %s for admin %s", context, admin_id)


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


def _normalize_auth_role(auth_role: str | None) -> str:
    return "admin"


def _encode_admin_token(
    *,
    admin_id: str,
    token_type: str,
    expires_at: datetime,
    auth_role: str = "admin",
    jti: str | None = None,
    family_id: str | None = None,
) -> str:
    normalized_auth_role = _normalize_auth_role(auth_role)
    payload: dict[str, Any] = {
        "sub": admin_id,
        "role": normalized_auth_role,
        "admin_id": admin_id,
        "client_id": admin_id,
        "token_type": token_type,
        "exp": expires_at,
        "iat": datetime.now(timezone.utc),
        "jti": jti or str(uuid.uuid4()),
    }
    if family_id:
        payload["family_id"] = family_id
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def create_access_token(
    admin_id: str,
    *,
    expires_at: datetime | None = None,
    jti: str | None = None,
    auth_role: str = "admin",
) -> str:
    resolved_expires_at = expires_at or _jwt_expiry(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    return _encode_admin_token(
        admin_id=admin_id,
        token_type="access",
        expires_at=resolved_expires_at,
        auth_role=auth_role,
        jti=jti,
    )


def create_refresh_token(
    admin_id: str,
    *,
    family_id: str | None = None,
    expires_at: datetime | None = None,
    jti: str | None = None,
    auth_role: str = "admin",
) -> str:
    resolved_expires_at = expires_at or _jwt_expiry(days=REFRESH_TOKEN_EXPIRE_DAYS)
    return _encode_admin_token(
        admin_id=admin_id,
        token_type="refresh",
        expires_at=resolved_expires_at,
        auth_role=auth_role,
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


async def issue_admin_tokens(
    admin_id: str,
    *,
    refresh_family_id: str | None = None,
    auth_role: str = "admin",
) -> dict[str, str]:
    access_expires_at = _jwt_expiry(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    refresh_expires_at = _jwt_expiry(days=REFRESH_TOKEN_EXPIRE_DAYS)
    refresh_jti = str(uuid.uuid4())
    refresh_family = refresh_family_id or str(uuid.uuid4())
    access_token = create_access_token(admin_id, expires_at=access_expires_at, auth_role=auth_role)
    refresh_token = create_refresh_token(admin_id, family_id=refresh_family, expires_at=refresh_expires_at, jti=refresh_jti, auth_role=auth_role)
    await store_refresh_token(jti=refresh_jti, client_id=admin_id, family_id=refresh_family, expires_at=refresh_expires_at)
    return {"access_token": access_token, "refresh_token": refresh_token}


def create_widget_session_token(admin_id: str, session_id: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=WIDGET_SESSION_EXPIRE_MINUTES)
    payload = {
        "sub": session_id,
        "admin_id": admin_id,
        "client_id": admin_id,
        "role": "widget_session",
        "exp": expires_at,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def create_live_chat_ws_ticket(admin_id: str, actor_id: str, actor_label: str | None = None) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=LIVE_CHAT_WS_TICKET_EXPIRE_MINUTES)
    payload = {
        "sub": admin_id,
        "admin_id": admin_id,
        "client_id": admin_id,
        "actor_id": actor_id,
        "actor_label": actor_label or "",
        "role": "live_chat_ws",
        "exp": expires_at,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


async def decode_access_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        token_role = str(payload.get("role") or "admin").strip().lower()
        subject_id = str(payload.get("sub") or "").strip()
        admin_id = str(payload.get("admin_id") or payload.get("client_id") or subject_id).strip()
        jti = str(payload.get("jti") or "").strip()
        token_type = str(payload.get("token_type") or "access").strip().lower()
        token_issued_at = _parse_token_datetime(payload.get("iat"))
        token_expires_at = _parse_token_datetime(payload.get("exp"))
        if token_role != "admin" or not admin_id or token_type != "access" or not jti:
            raise credentials_error
    except JWTError as exc:
        raise credentials_error from exc

    if await is_token_denied(jti):
        raise credentials_error

    cache_key = _admin_cache_key(str(admin_id))
    cached_client = await get_json_cache(cache_key)
    if isinstance(cached_client, dict):
        if _is_auth_timestamp_revoked(token_issued_at, str(cached_client.get("auth_revoked_after") or "")):
            if token_expires_at is not None:
                await add_token_to_denylist(jti, token_type="access", client_id=str(admin_id), expires_at=token_expires_at)
            raise credentials_error
        return {**cached_client, "auth_role": "admin"}

    admin_record = await get_admin_by_id(str(admin_id))
    if not admin_record:
        raise credentials_error
    if _is_auth_timestamp_revoked(token_issued_at, str(admin_record.get("auth_revoked_after") or "")):
        if token_expires_at is not None:
            await add_token_to_denylist(jti, token_type="access", client_id=str(admin_id), expires_at=token_expires_at)
        raise credentials_error
    await ensure_admin_usage_state(str(admin_id))
    await set_json_cache(cache_key, admin_record, AUTH_CACHE_TTL_SECONDS)
    return {**admin_record, "auth_role": "admin"}


def decode_refresh_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired refresh token.",
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        token_role = str(payload.get("role") or "admin").strip().lower()
        subject_id = str(payload.get("sub") or "").strip()
        admin_id = str(payload.get("admin_id") or payload.get("client_id") or subject_id).strip()
        jti = str(payload.get("jti") or "").strip()
        family_id = str(payload.get("family_id") or "").strip()
        token_type = str(payload.get("token_type") or "").strip().lower()
        if token_role != "admin" or not admin_id or token_type != "refresh" or not jti or not family_id:
            raise credentials_error
        return {
            "admin_id": admin_id,
            "client_id": admin_id,
            "jti": jti,
            "family_id": family_id,
            "auth_role": "admin",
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
        admin_id = payload.get("admin_id") or payload.get("client_id")
        if payload.get("role") != "widget_session" or not session_id or not admin_id:
            raise credentials_error
        return {
            "session_id": str(session_id),
            "admin_id": str(admin_id),
            "client_id": str(admin_id),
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
        admin_id = payload.get("admin_id") or payload.get("client_id")
        actor_id = payload.get("actor_id")
        if payload.get("role") != "live_chat_ws" or not admin_id or not actor_id or payload.get("sub") != admin_id:
            raise credentials_error
        return {"admin_id": str(admin_id), "client_id": str(admin_id), "actor_id": str(actor_id), "actor_label": str(payload.get("actor_label") or "")}
    except JWTError as exc:
        raise credentials_error from exc


async def check_phone_exists(payload: CheckPhonePayload) -> dict[str, bool]:
    phone_number = _validate_phone_number(payload.phone_number)
    cached = await get_json_cache(_phone_cache_key(phone_number))
    if isinstance(cached, dict) and "exists" in cached:
        return {"exists": bool(cached["exists"])}

    exists = await get_admin_by_phone_number(phone_number) is not None
    result = {"exists": exists}
    await set_json_cache(_phone_cache_key(phone_number), result, AUTH_CACHE_TTL_SECONDS)
    return result


async def check_account_exists(payload: CheckAccountPayload) -> dict[str, Any]:
    if (payload.phone_number or "").strip():
        return {
            "exists": False,
            "method": "email",
            "login_method": "password",
        }

    email = _validate_email(payload.email)
    cached = await get_json_cache(_email_cache_key(email))
    if isinstance(cached, dict) and "exists" in cached:
        return {
            "exists": bool(cached["exists"]),
            "method": "email",
            "login_method": "password",
        }

    exists = await get_admin_by_email(email) is not None
    result = {
        "exists": exists,
        "method": "email",
        "login_method": "password",
    }
    await set_json_cache(_email_cache_key(email), {"exists": exists}, AUTH_CACHE_TTL_SECONDS)
    return result


async def refresh_admin_session(refresh_token: str) -> dict[str, str]:
    payload = decode_refresh_token(refresh_token)
    current_jti = payload["jti"]
    if await is_token_denied(current_jti):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is no longer valid.")

    record = await get_refresh_token_record(current_jti)
    if not record:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is not recognized.")

    admin_record = await get_admin_by_id(payload["admin_id"])
    if not admin_record:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Admin account no longer exists.")
    if _is_auth_timestamp_revoked(_parse_token_datetime(payload.get("iat")), str(admin_record.get("auth_revoked_after") or "")):
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="credentials_updated")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is no longer valid.")

    if str(record.get("client_id") or record.get("admin_id") or "") != payload["admin_id"]:
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="admin_mismatch")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token is invalid.")

    revoked_at = _parse_iso_datetime(str(record.get("revoked_at") or ""))
    expires_at = _parse_iso_datetime(str(record.get("expires_at") or ""))
    if revoked_at is not None or expires_at is None or expires_at <= datetime.now(timezone.utc):
        await revoke_refresh_token_family(payload["family_id"], revoke_reason="expired_or_reused")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Refresh token has expired.")

    tokens = await issue_admin_tokens(
        payload["admin_id"],
        refresh_family_id=payload["family_id"],
        auth_role="admin",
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
        client_id=payload["admin_id"],
        expires_at=expires_at,
    )

    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "admin_id": admin_record.get("admin_id") or admin_record.get("client_id"),
        "client_id": admin_record.get("client_id") or admin_record.get("admin_id"),
        "business_name": admin_record["business_name"],
        "auth_role": "admin",
    }


async def logout_admin(access_token: str | None = None, refresh_token: str | None = None) -> str | None:
    revoked_admin_id: str | None = None
    if access_token:
        try:
            payload = jwt.decode(access_token, JWT_SECRET, algorithms=[JWT_ALGORITHM], options={"verify_exp": False})
            access_jti = str(payload.get("jti") or "").strip()
            access_exp = payload.get("exp")
            admin_id = str(payload.get("admin_id") or payload.get("client_id") or payload.get("sub") or "").strip() or None
            if access_jti and access_exp:
                expires_at = datetime.fromtimestamp(float(access_exp), tz=timezone.utc)
                await add_token_to_denylist(access_jti, token_type="access", client_id=admin_id, expires_at=expires_at)
                revoked_admin_id = admin_id or revoked_admin_id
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
                client_id=payload["admin_id"],
                expires_at=expires_at,
            )
            revoked_admin_id = payload["admin_id"] or revoked_admin_id
            await mark_refresh_token_used(
                payload["jti"],
                revoke_reason="logout",
                revoke=True,
            )
            await revoke_refresh_token_family(payload["family_id"], revoke_reason="logout")
        except HTTPException:
            pass
    return revoked_admin_id


async def login_admin(payload: LoginPayload, *, ip_address: str | None = None, user_agent: str | None = None) -> dict[str, str]:
    email_candidate = (payload.email or "").strip()
    phone_candidate = (payload.phone_number or "").strip()
    auth_role = "admin"
    failed_ip_key = _admin_failed_ip_login_key(ip_address)
    relax_local_lock = _should_relax_local_login_lock(ip_address)

    if email_candidate:
        email = _validate_email(payload.email)
        failed_key = _admin_failed_email_login_key(email)
        if relax_local_lock:
            await _clear_local_login_lock_state(failed_key, failed_ip_key)
        if not relax_local_lock:
            await _ensure_not_locked(failed_key, "Too many failed login attempts. Please wait and try again.")
            if failed_ip_key:
                await _ensure_not_locked(failed_ip_key, "Too many failed login attempts from this IP. Please wait and try again.")
        admin_record = await get_admin_by_email(email)
        auth_role = "admin"
        is_valid = False
        upgraded_password_hash: str | None = None
        if admin_record:
            is_valid, upgraded_password_hash = _verify_password(payload.password or "", admin_record.get("password_hash"))
            if not is_valid:
                admin_record = None
        if not admin_record or not is_valid:
            if not relax_local_lock:
                await _record_failed_auth_attempt(failed_key)
                if failed_ip_key:
                    await _record_failed_auth_attempt(failed_ip_key)
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid email or password.")
        if auth_role == "admin" and upgraded_password_hash:
            admin_record = await update_client_auth_credentials(admin_record.get("client_id") or admin_record["admin_id"], password_hash=upgraded_password_hash) or admin_record
        phone_number = admin_record.get("phone_number")
    elif phone_candidate:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Use an admin email and password to sign in.",
        )
    else:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email or phone number is required.")

    if not relax_local_lock:
        await _clear_failed_auth_attempts(failed_key)
        if failed_ip_key:
            await _clear_failed_auth_attempts(failed_ip_key)
    await _ensure_admin_usage_safely(admin_record["admin_id"], context="admin-login")
    await set_json_cache(_admin_cache_key(admin_record["admin_id"]), admin_record, AUTH_CACHE_TTL_SECONDS)
    admin_record = {**admin_record, "client_id": admin_record.get("client_id") or admin_record.get("admin_id")}
    normalized_phone = normalize_phone_number(phone_number)
    if normalized_phone:
        await set_json_cache(_phone_cache_key(normalized_phone), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    tokens = await issue_admin_tokens(admin_record["admin_id"], auth_role=auth_role)
    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "admin_id": admin_record.get("admin_id") or admin_record.get("client_id"),
        "client_id": admin_record.get("client_id") or admin_record.get("admin_id"),
        "business_name": admin_record["business_name"],
        "auth_role": "admin",
    }


async def invalidate_admin_auth_cache(
    admin_id: str,
    phone_number: str | None = None,
    *,
    email: str | None = None,
    previous_phone_number: str | None = None,
    previous_email: str | None = None,
) -> None:
    keys = [_admin_cache_key(admin_id)]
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


async def revoke_admin_auth_access(admin_id: str, *, revoke_reason: str = "credentials_updated") -> dict[str, Any] | None:
    return await revoke_client_auth_sessions(admin_id, revoke_reason=revoke_reason)


async def get_current_admin(
    request: Request,
    token: Annotated[str | None, Depends(oauth2_scheme)],
) -> dict[str, Any]:
    if token:
        return await decode_access_token(token)
    if _is_local_dev_bypass_request(request, "admin"):
        return await _resolve_dev_bypass_admin(request)
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Not authenticated.",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def get_current_admin_by_id(admin_id: str) -> dict[str, Any] | None:
    return await get_admin_by_id(admin_id)



