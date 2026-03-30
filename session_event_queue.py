import asyncio
import json
import os
import time
import uuid
from typing import Any, Awaitable, Callable

from upstash_redis.asyncio import Redis

from env_loader import load_backend_env

load_backend_env()

SessionEventProcessor = Callable[[dict[str, Any]], Awaitable[None]]

redis = None
if os.getenv("UPSTASH_REDIS_REST_URL") and os.getenv("UPSTASH_REDIS_REST_TOKEN"):
    redis = Redis(
        url=os.getenv("UPSTASH_REDIS_REST_URL"),
        token=os.getenv("UPSTASH_REDIS_REST_TOKEN"),
    )

SESSION_EVENT_QUEUE_KEY = "rt:session-events:due"
SESSION_EVENT_QUEUE_TTL_SECONDS = int(os.getenv("SESSION_EVENT_QUEUE_TTL_SECONDS", "600"))
SESSION_EVENT_LOCK_TTL_SECONDS = int(os.getenv("SESSION_EVENT_LOCK_TTL_SECONDS", "20"))
SESSION_EVENT_POLL_SECONDS = float(os.getenv("SESSION_EVENT_POLL_SECONDS", "0.35"))
SESSION_EVENT_BATCH_SIZE = int(os.getenv("SESSION_EVENT_BATCH_SIZE", "50"))

_worker_task: asyncio.Task[None] | None = None
_worker_lock = asyncio.Lock()


def _now_ms() -> int:
    return int(time.time() * 1000)


def _event_member(kind: str, client_id: str, session_id: str | None = None) -> str:
    suffix = f":{session_id}" if session_id else ""
    return f"{kind}:{client_id}{suffix}"


def _payload_key(member: str) -> str:
    return f"rt:session-event:{member}"


def _lock_key(member: str) -> str:
    return f"rt:session-event:lock:{member}"


async def _set_payload(member: str, payload: dict[str, Any], *, due_at_ms: int) -> None:
    if redis is None:
        return
    version = str(uuid.uuid4())
    enriched = {
        **payload,
        "due_at_ms": due_at_ms,
        "version": version,
    }
    await redis.set(_payload_key(member), json.dumps(enriched, ensure_ascii=True), ex=SESSION_EVENT_QUEUE_TTL_SECONDS)
    await redis.zadd(SESSION_EVENT_QUEUE_KEY, {member: due_at_ms})
    await redis.expire(SESSION_EVENT_QUEUE_KEY, SESSION_EVENT_QUEUE_TTL_SECONDS)


async def schedule_snapshot(client_id: str, *, delay_seconds: float) -> None:
    member = _event_member("snapshot", client_id)
    due_at_ms = _now_ms() + int(max(delay_seconds, 0) * 1000)
    await _set_payload(member, {"kind": "snapshot", "client_id": client_id}, due_at_ms=due_at_ms)


async def schedule_delta(client_id: str, session_id: str, *, delay_seconds: float, removed: bool = False) -> None:
    member = _event_member("delta", client_id, session_id)
    current_removed = False
    if redis is not None:
        existing = await redis.get(_payload_key(member))
        if isinstance(existing, str) and existing:
            try:
                current_removed = bool(json.loads(existing).get("removed"))
            except Exception:
                current_removed = False
    due_at_ms = _now_ms() + int(max(delay_seconds, 0) * 1000)
    await _set_payload(
        member,
        {
            "kind": "delta",
            "client_id": client_id,
            "session_id": session_id,
            "removed": bool(removed or current_removed),
        },
        due_at_ms=due_at_ms,
    )


async def schedule_disconnect(client_id: str, session_id: str, *, delay_seconds: float) -> None:
    member = _event_member("disconnect", client_id, session_id)
    due_at_ms = _now_ms() + int(max(delay_seconds, 0) * 1000)
    await _set_payload(
        member,
        {"kind": "disconnect", "client_id": client_id, "session_id": session_id},
        due_at_ms=due_at_ms,
    )


async def cancel_disconnect(client_id: str, session_id: str) -> None:
    if redis is None:
        return
    member = _event_member("disconnect", client_id, session_id)
    await redis.delete(_payload_key(member))
    await redis.zrem(SESSION_EVENT_QUEUE_KEY, member)


async def start_session_event_worker(processor: SessionEventProcessor) -> None:
    global _worker_task
    if redis is None:
        return
    async with _worker_lock:
        if _worker_task and not _worker_task.done():
            return

        async def _worker() -> None:
            while True:
                try:
                    now_ms = _now_ms()
                    due_members = await redis.zrangebyscore(
                        SESSION_EVENT_QUEUE_KEY,
                        "-inf",
                        now_ms,
                        offset=0,
                        count=SESSION_EVENT_BATCH_SIZE,
                    )
                    if not due_members:
                        await asyncio.sleep(SESSION_EVENT_POLL_SECONDS)
                        continue
                    for raw_member in due_members or []:
                        member = str(raw_member or "").strip()
                        if not member:
                            continue
                        lock_acquired = await redis.set(
                            _lock_key(member),
                            "1",
                            nx=True,
                            ex=SESSION_EVENT_LOCK_TTL_SECONDS,
                        )
                        if not lock_acquired:
                            continue
                        try:
                            raw_payload = await redis.get(_payload_key(member))
                            if not isinstance(raw_payload, str) or not raw_payload:
                                await redis.zrem(SESSION_EVENT_QUEUE_KEY, member)
                                continue
                            payload = json.loads(raw_payload)
                            due_at_ms = int(payload.get("due_at_ms") or 0)
                            if due_at_ms > _now_ms():
                                continue
                            version = str(payload.get("version") or "")
                            await processor(payload)
                            latest_raw_payload = await redis.get(_payload_key(member))
                            if isinstance(latest_raw_payload, str) and latest_raw_payload:
                                latest_payload = json.loads(latest_raw_payload)
                                if str(latest_payload.get("version") or "") == version:
                                    await redis.delete(_payload_key(member))
                                    await redis.zrem(SESSION_EVENT_QUEUE_KEY, member)
                            else:
                                await redis.zrem(SESSION_EVENT_QUEUE_KEY, member)
                        finally:
                            await redis.delete(_lock_key(member))
                except asyncio.CancelledError:
                    raise
                except Exception:
                    await asyncio.sleep(0.5)

        _worker_task = asyncio.create_task(_worker())


async def close_session_event_worker() -> None:
    global _worker_task
    if _worker_task is None:
        return
    _worker_task.cancel()
    try:
        await _worker_task
    except asyncio.CancelledError:
        pass
    _worker_task = None
