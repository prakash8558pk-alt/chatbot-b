import hashlib
import traceback
from datetime import datetime, timezone
from typing import Any

from fastapi import Request

from database import create_system_error_log
from security import sanitize_text, scrub_sensitive_data


def _stack_summary(exc: BaseException) -> tuple[str | None, int | None, str]:
    extracted = traceback.extract_tb(exc.__traceback__)
    if not extracted:
        return None, None, scrub_sensitive_data("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)), max_length=12000)
    frame = extracted[-1]
    stack_trace = scrub_sensitive_data("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)), max_length=12000)
    return sanitize_text(frame.filename, max_length=500), int(frame.lineno or 0) or None, stack_trace


def _root_cause(exc: BaseException) -> str:
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        next_exc = current.__cause__ or current.__context__
        if next_exc is None:
            break
        current = next_exc
    error_name = type(current).__name__ if current else type(exc).__name__
    message = scrub_sensitive_data(str(current or exc), max_length=800).strip()
    return f"{error_name}: {message}" if message else error_name


def _error_fingerprint(*, error_type: str, root_cause: str, file_path: str | None, line_number: int | None, request_path: str | None) -> str:
    material = "|".join(
        [
            sanitize_text(error_type, max_length=120) or "Exception",
            scrub_sensitive_data(root_cause, max_length=500),
            sanitize_text(file_path, max_length=500) or "",
            str(int(line_number or 0)),
            sanitize_text(request_path, max_length=255) or "",
        ]
    )
    return hashlib.sha256(material.encode("utf-8", errors="ignore")).hexdigest()


async def capture_system_exception(
    exc: BaseException,
    *,
    request: Request | None = None,
    severity: str = "critical",
    metadata: dict[str, Any] | None = None,
    actor_scope: str | None = None,
    actor_id: str | None = None,
) -> dict[str, Any] | None:
    file_path, line_number, stack_trace = _stack_summary(exc)
    root_cause = _root_cause(exc)
    request_path = sanitize_text(request.url.path, max_length=255) if request else None
    request_method = sanitize_text(getattr(request, "method", None), max_length=20) if request else None
    request_id = sanitize_text(getattr(getattr(request, "state", None), "request_id", None), max_length=120) if request else None
    log_record = await create_system_error_log(
        severity=severity,
        error_type=type(exc).__name__,
        root_cause=root_cause,
        file_path=file_path,
        line_number=line_number,
        stack_trace=stack_trace,
        fingerprint=_error_fingerprint(
            error_type=type(exc).__name__,
            root_cause=root_cause,
            file_path=file_path,
            line_number=line_number,
            request_path=request_path,
        ),
        request_path=request_path,
        request_method=request_method,
        request_id=request_id,
        actor_scope=actor_scope,
        actor_id=actor_id,
        metadata={
            "captured_at": datetime.now(timezone.utc).isoformat(),
            **(metadata or {}),
        },
    )
    if request is not None:
        request.state.system_error_logged = True
        request.state.system_error_log_id = (log_record or {}).get("id")
    return log_record


def build_predictive_warnings(*, overview: dict[str, Any], issues: dict[str, Any]) -> list[dict[str, Any]]:
    warnings: list[dict[str, Any]] = []
    runtime_metrics = overview.get("runtime_metrics") or {}
    http_metrics = (runtime_metrics.get("http") or {})
    response_times = http_metrics.get("response_times") or {}
    if int(issues.get("active_count") or 0) > 0:
        warnings.append(
            {
                "level": "critical",
                "code": "active-errors",
                "title": "Active unresolved system issues",
                "detail": f"{int(issues.get('active_count') or 0)} unresolved errors are currently active.",
            }
        )
    if int((overview.get("turso") or {}).get("latency_ms") or 0) >= 800:
        warnings.append(
            {
                "level": "warning",
                "code": "slow-turso",
                "title": "Turso latency is elevated",
                "detail": f"Database latency is {int((overview.get('turso') or {}).get('latency_ms') or 0)}ms.",
            }
        )
    if int(response_times.get("avg_ms") or 0) >= 600 or int(response_times.get("p95_ms") or 0) >= 1200:
        warnings.append(
            {
                "level": "warning",
                "code": "slow-api",
                "title": "API responses are slowing down",
                "detail": f"Average response is {int(response_times.get('avg_ms') or 0)}ms and p95 is {int(response_times.get('p95_ms') or 0)}ms.",
            }
        )
    redis_info = overview.get("redis") or {}
    used = int(redis_info.get("used_memory_bytes") or 0)
    maximum = int(redis_info.get("maxmemory_bytes") or 0)
    if used > 0 and maximum > 0:
        ratio = used / maximum
        if ratio >= 0.8:
            warnings.append(
                {
                    "level": "warning",
                    "code": "redis-capacity",
                    "title": "Redis memory is nearing capacity",
                    "detail": f"Redis is using {round(ratio * 100)}% of configured max memory.",
                }
            )
    cost_alert = overview.get("cost_alert") or {}
    runtime_settings = overview.get("runtime_settings") or {}
    global_cap = int(runtime_settings.get("GLOBAL_DAILY_AI_TOKEN_LIMIT") or 0)
    tokens_used = int(cost_alert.get("tokens_used_today") or 0)
    if global_cap > 0 and tokens_used >= int(global_cap * 0.8):
        warnings.append(
            {
                "level": "warning",
                "code": "ai-cap-nearing",
                "title": "Global AI token limit is nearing",
                "detail": f"{tokens_used} / {global_cap} tokens have been used today.",
            }
        )
    background_failures = (runtime_metrics.get("background") or {}).get("failure_counts") or {}
    if background_failures:
        formatted = ", ".join(f"{key}: {value}" for key, value in background_failures.items())
        warnings.append(
            {
                "level": "warning",
                "code": "background-failures",
                "title": "Background worker failures detected",
                "detail": formatted,
            }
        )
    slow_requests = http_metrics.get("recent_slow_requests") or []
    if len(slow_requests) >= 5:
        warnings.append(
            {
                "level": "warning",
                "code": "slow-requests-window",
                "title": "Slow requests are stacking up",
                "detail": f"{len(slow_requests)} slow requests were captured in the recent window.",
            }
        )
    return warnings
