import html
import re
from pathlib import Path

from fastapi import HTTPException, Request, WebSocket, status

from chat_memory import redis

DEFAULT_RATE_LIMIT = 120
AUTH_RATE_LIMIT = 40
AUTH_ME_RATE_LIMIT = 240
SUPER_ADMIN_LOGIN_RATE_LIMIT = 10
SUPER_ADMIN_ME_RATE_LIMIT = 120
WIDGET_CONFIG_RATE_LIMIT = 120
WIDGET_HISTORY_RATE_LIMIT = 90
WIDGET_UPLOAD_RATE_LIMIT = 12
WEBSOCKET_IP_RATE_LIMIT = 120
WEBSOCKET_SESSION_RATE_LIMIT = 180
WEBSOCKET_CONNECT_RATE_LIMIT = 40
WEBSOCKET_MAX_MESSAGE_CHARS = 8000
WEBSOCKET_WIDGET_CONNECTION_LIMIT = 3
WEBSOCKET_ADMIN_CONNECTION_LIMIT = 10
WEBSOCKET_CONNECTION_TTL_SECONDS = 180
WINDOW_SECONDS = 60
TAG_BLOCKLIST = re.compile(r"(?is)<\s*(script|iframe|object|embed|style|link|meta)[^>]*>.*?<\s*/\s*\1\s*>")
TAG_STRIPPER = re.compile(r"(?is)<[^>]+>")
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
SQLI_BLOCKLIST = re.compile(r"(?is)\b(or\s+1\s*=\s*1|union\s+select)\b|--")
EVENT_HANDLER_BLOCKLIST = re.compile(r"(?is)<\s*img[^>]*onerror\s*=|onload\s*=|onclick\s*=")
SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9._()\-\s]{1,120}$")


async def _check_rate_limit(identifier: str, limit: int) -> None:
    if redis is None:
        return
    key = f"ratelimit:{identifier}"
    count = await redis.incr(key)
    if int(count) == 1:
        await redis.expire(key, WINDOW_SECONDS)
    if int(count) > limit:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Rate limit exceeded. Maximum {limit} requests per minute.",
        )


async def rate_limit_request(request: Request) -> None:
    client_host = request.client.host if request.client else "unknown"
    path = (request.url.path or "").strip().lower()
    method = (request.method or "GET").upper()

    if path == "/api/auth/me":
        await _check_rate_limit(f"api-auth-me:{client_host}", AUTH_ME_RATE_LIMIT)
        return

    if path == "/api/super-admin/me":
        await _check_rate_limit(f"api-super-admin-me:{client_host}", SUPER_ADMIN_ME_RATE_LIMIT)
        return

    if path == "/api/super-admin/login":
        await _check_rate_limit(f"api-super-admin-login:{client_host}", SUPER_ADMIN_LOGIN_RATE_LIMIT)
        return

    if path in {"/api/auth/login", "/api/auth/register", "/api/auth/check-phone"}:
        await _check_rate_limit(f"api-auth:{method}:{path}:{client_host}", AUTH_RATE_LIMIT)
        return

    if path.startswith("/api/public/widget/") and path.endswith("/upload"):
        await _check_rate_limit(f"api-widget-upload:{client_host}", WIDGET_UPLOAD_RATE_LIMIT)
        return
    if path.startswith("/api/public/widget/") and path.endswith("/history"):
        await _check_rate_limit(f"api-widget-history:{client_host}", WIDGET_HISTORY_RATE_LIMIT)
        return
    if path.startswith("/api/public/widget/"):
        await _check_rate_limit(f"api-widget-config:{client_host}", WIDGET_CONFIG_RATE_LIMIT)
        return

    await _check_rate_limit(f"api:{method}:{path}:{client_host}", DEFAULT_RATE_LIMIT)


async def rate_limit_session(session_id: str, source: str | None = None) -> None:
    scope = source or "session"
    await _check_rate_limit(f"chat:{scope}:{session_id}", WEBSOCKET_SESSION_RATE_LIMIT)


async def rate_limit_websocket_message(websocket: WebSocket, session_id: str) -> bool:
    try:
        client_host = websocket.client.host if websocket.client else "unknown"
        await _check_rate_limit(f"ws-ip:{client_host}", WEBSOCKET_IP_RATE_LIMIT)
        await _check_rate_limit(f"ws-session:{session_id}", WEBSOCKET_SESSION_RATE_LIMIT)
        return True
    except HTTPException:
        await websocket.send_json(
            {
                "type": "system",
                "content": f"Rate limit reached. Please wait before sending more messages this minute.",
            }
        )
        return False


async def rate_limit_websocket_connect(websocket: WebSocket, scope: str) -> bool:
    try:
        client_host = websocket.client.host if websocket.client else "unknown"
        await _check_rate_limit(f"ws-connect-ip:{client_host}", WEBSOCKET_CONNECT_RATE_LIMIT)
        await _check_rate_limit(f"ws-connect-scope:{scope}", WEBSOCKET_CONNECT_RATE_LIMIT)
        return True
    except HTTPException:
        try:
            await websocket.close(code=1013)
        except Exception:  # noqa: BLE001
            return False
        return False


async def reserve_websocket_slot(scope: str, identifier: str, limit: int) -> bool:
    if redis is None:
        return True
    key = f"ws-active:{scope}:{identifier}"
    count = await redis.incr(key)
    await redis.expire(key, WEBSOCKET_CONNECTION_TTL_SECONDS)
    if int(count) > limit:
        await redis.decr(key)
        return False
    return True


async def release_websocket_slot(scope: str, identifier: str) -> None:
    if redis is None:
        return
    key = f"ws-active:{scope}:{identifier}"
    try:
        next_count = await redis.decr(key)
    except Exception:  # noqa: BLE001
        return
    if int(next_count) <= 0:
        try:
            await redis.delete(key)
        except Exception:  # noqa: BLE001
            return


def ensure_websocket_message_size(raw_message: str, *, max_chars: int = WEBSOCKET_MAX_MESSAGE_CHARS) -> None:
    if len(raw_message or "") > max_chars:
        raise HTTPException(status_code=413, detail=f"Message too large. Maximum {max_chars} characters allowed.")


def ensure_safe_filename(value: str | None, *, field_name: str = "Filename", allowed_extensions: set[str] | None = None) -> str:
    candidate = (value or "").strip()
    if not candidate:
        raise HTTPException(status_code=400, detail=f"{field_name} is required.")
    if len(candidate) > 120:
        raise HTTPException(status_code=400, detail=f"{field_name} is too long.")
    if not SAFE_FILENAME_RE.match(candidate):
        raise HTTPException(status_code=400, detail=f"{field_name} contains invalid characters.")
    suffix = Path(candidate).suffix.lower()
    if allowed_extensions is not None and suffix not in allowed_extensions:
        raise HTTPException(status_code=400, detail=f"{field_name} extension is not allowed.")
    return candidate


def sanitize_text(value: str | None, *, max_length: int = 4000) -> str:
    if value is None:
        return ""
    sanitized = TAG_BLOCKLIST.sub(" ", value)
    sanitized = TAG_STRIPPER.sub(" ", sanitized)
    sanitized = CONTROL_CHARS.sub(" ", sanitized)
    sanitized = re.sub(r"\s+", " ", sanitized).strip()
    sanitized = html.escape(sanitized, quote=False)
    return sanitized[:max_length]


def contains_blocked_query_pattern(value: str | None) -> bool:
    if value is None:
        return False
    return bool(SQLI_BLOCKLIST.search(value))


def contains_blocked_script_markup(value: str | None) -> bool:
    if value is None:
        return False
    return bool(TAG_BLOCKLIST.search(value) or EVENT_HANDLER_BLOCKLIST.search(value))


def ensure_safe_text_input(value: str | None, *, field_name: str = "Input", max_length: int = 4000) -> str:
    if value is None:
        return ""
    if contains_blocked_query_pattern(value) or contains_blocked_script_markup(value):
        raise HTTPException(status_code=400, detail="Invalid characters or scripts detected.")
    return sanitize_text(value, max_length=max_length)


def cleanse_untrusted_text(value: str | None, *, max_length: int = 24000) -> str:
    cleaned = sanitize_text(value, max_length=max_length)
    cleaned = SQLI_BLOCKLIST.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_length]
