import time
from collections import Counter, deque
from datetime import datetime, timezone
from typing import Any

PROCESS_STARTED_AT = time.time()
_HTTP_REQUEST_COUNT = 0
_HTTP_STATUS_COUNTS: Counter[str] = Counter()
_HTTP_PATH_COUNTS: Counter[str] = Counter()
_WEBSOCKET_EVENT_COUNTS: Counter[str] = Counter()
_BACKGROUND_FAILURE_COUNTS: Counter[str] = Counter()
_SLOW_REQUESTS: deque[dict[str, Any]] = deque(maxlen=50)
_RECENT_REQUEST_DURATIONS_MS: deque[int] = deque(maxlen=200)


def _utc_iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def record_http_request(*, method: str, path: str, status_code: int, duration_ms: int, request_id: str | None = None) -> None:
    global _HTTP_REQUEST_COUNT
    _HTTP_REQUEST_COUNT += 1
    _RECENT_REQUEST_DURATIONS_MS.append(max(int(duration_ms or 0), 0))
    status_bucket = f"{int(status_code // 100)}xx"
    normalized_path = str(path or "/").strip() or "/"
    _HTTP_STATUS_COUNTS[status_bucket] += 1
    _HTTP_PATH_COUNTS[f"{str(method or 'GET').upper()} {normalized_path}"] += 1
    if duration_ms >= 1000:
        _SLOW_REQUESTS.append(
            {
                "request_id": str(request_id or "").strip(),
                "method": str(method or "GET").upper(),
                "path": normalized_path,
                "status_code": int(status_code or 0),
                "duration_ms": int(duration_ms or 0),
                "at": _utc_iso_now(),
            }
        )


def record_websocket_event(channel: str, event: str) -> None:
    normalized_channel = str(channel or "unknown").strip().lower() or "unknown"
    normalized_event = str(event or "unknown").strip().lower() or "unknown"
    _WEBSOCKET_EVENT_COUNTS[f"{normalized_channel}:{normalized_event}"] += 1


def record_background_failure(worker_name: str) -> None:
    normalized = str(worker_name or "unknown").strip().lower() or "unknown"
    _BACKGROUND_FAILURE_COUNTS[normalized] += 1


def snapshot_runtime_metrics() -> dict[str, Any]:
    recent_durations = list(_RECENT_REQUEST_DURATIONS_MS)
    sorted_durations = sorted(recent_durations)
    p95_index = max(int(len(sorted_durations) * 0.95) - 1, 0) if sorted_durations else 0
    top_paths = [
        {"path": path, "count": count}
        for path, count in _HTTP_PATH_COUNTS.most_common(20)
    ]
    return {
        "started_at": datetime.fromtimestamp(PROCESS_STARTED_AT, timezone.utc).isoformat(),
        "uptime_seconds": max(int(time.time() - PROCESS_STARTED_AT), 0),
        "http": {
            "request_count": _HTTP_REQUEST_COUNT,
            "status_buckets": dict(_HTTP_STATUS_COUNTS),
            "top_paths": top_paths,
            "recent_slow_requests": list(_SLOW_REQUESTS),
            "response_times": {
                "avg_ms": int(sum(recent_durations) / len(recent_durations)) if recent_durations else 0,
                "p95_ms": int(sorted_durations[p95_index]) if sorted_durations else 0,
                "max_ms": int(max(recent_durations)) if recent_durations else 0,
                "sample_size": len(recent_durations),
            },
        },
        "websocket": {
            "events": dict(_WEBSOCKET_EVENT_COUNTS),
        },
        "background": {
            "failure_counts": dict(_BACKGROUND_FAILURE_COUNTS),
        },
        "captured_at": _utc_iso_now(),
    }
