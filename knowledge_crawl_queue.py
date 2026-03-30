import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from typing import Any

from chat_memory import redis
from env_loader import load_backend_env
from redis_state import decrement_counter, increment_counter, push_list_items

load_backend_env()
logger = logging.getLogger(__name__)

KNOWLEDGE_CRAWL_QUEUE_KEY = "queue:knowledge-crawl"
KNOWLEDGE_CRAWL_ACTIVE_KEY = "queue:knowledge-crawl:active"
KNOWLEDGE_CRAWL_WORKER_COUNT = max(1, int(os.getenv("KNOWLEDGE_CRAWL_WORKER_COUNT", "2")))
KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT = max(1, int(os.getenv("KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT", "5")))
KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS = float(os.getenv("KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS", "1.0"))
KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS = int(os.getenv("KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS", "900"))
KNOWLEDGE_CRAWL_QUEUE_TTL_SECONDS = int(os.getenv("KNOWLEDGE_CRAWL_QUEUE_TTL_SECONDS", "3600"))
KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED = os.getenv("KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}

_knowledge_crawl_workers: list[asyncio.Task[None]] = []
_REDIS_DISABLED = False


def _disable_redis(reason: str, exc: Exception | None = None) -> None:
    global _REDIS_DISABLED
    if _REDIS_DISABLED:
        return
    _REDIS_DISABLED = True
    if exc is not None:
        logger.warning("%s Knowledge crawl queue disabled because Redis is unavailable: %s", reason, exc)
    else:
        logger.warning("%s Knowledge crawl queue disabled because Redis is unavailable.", reason)


def _redis_client():
    if _REDIS_DISABLED:
        return None
    return redis


def queue_available() -> bool:
    return _redis_client() is not None


def _normalize_payload(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "job_id": str(payload.get("job_id") or "").strip(),
        "client_id": str(payload.get("client_id") or "").strip(),
        "source_url": str(payload.get("source_url") or "").strip(),
        "phone_number": str(payload.get("phone_number") or "").strip() or None,
    }


async def enqueue_knowledge_crawl_job(payload: dict[str, Any]) -> bool:
    redis_client = _redis_client()
    if redis_client is None:
        return False
    job_payload = _normalize_payload(payload)
    if not job_payload["job_id"] or not job_payload["client_id"] or not job_payload["source_url"]:
        return False
    try:
        await push_list_items(
            redis_client,
            KNOWLEDGE_CRAWL_QUEUE_KEY,
            [json.dumps(job_payload, ensure_ascii=True)],
            ttl_seconds=KNOWLEDGE_CRAWL_QUEUE_TTL_SECONDS,
        )
        return True
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Knowledge crawl enqueue failed.", exc)
        return False


async def _acquire_active_slot() -> bool:
    redis_client = _redis_client()
    if redis_client is None:
        return False
    try:
        count = await increment_counter(
            redis_client,
            KNOWLEDGE_CRAWL_ACTIVE_KEY,
            ttl_seconds=KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS,
        )
        if int(count) > KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT:
            await decrement_counter(
                redis_client,
                KNOWLEDGE_CRAWL_ACTIVE_KEY,
                ttl_seconds=KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS,
            )
            return False
        return True
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Knowledge crawl slot acquisition failed.", exc)
        return False


async def _release_active_slot() -> None:
    redis_client = _redis_client()
    if redis_client is None:
        return
    try:
        next_count = await decrement_counter(
            redis_client,
            KNOWLEDGE_CRAWL_ACTIVE_KEY,
            ttl_seconds=KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS,
        )
    except Exception:  # noqa: BLE001
        return
    if int(next_count) <= 0:
        try:
            await redis_client.delete(KNOWLEDGE_CRAWL_ACTIVE_KEY)
        except Exception:  # noqa: BLE001
            return


async def _pop_job_payload() -> dict[str, Any] | None:
    redis_client = _redis_client()
    if redis_client is None:
        return None
    try:
        raw_value = await redis_client.lpop(KNOWLEDGE_CRAWL_QUEUE_KEY)
    except Exception as exc:  # noqa: BLE001
        _disable_redis("Knowledge crawl queue pop failed.", exc)
        return None
    if not raw_value:
        return None
    try:
        payload = json.loads(raw_value)
    except (TypeError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


async def _worker_loop(
    worker_index: int,
    processor: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    while True:
        acquired_slot = False
        try:
            acquired_slot = await _acquire_active_slot()
            if not acquired_slot:
                await asyncio.sleep(KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS)
                continue
            payload = await _pop_job_payload()
            if payload is None:
                await asyncio.sleep(KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS)
                continue
            await processor(payload)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.exception("Knowledge crawl worker %s failed.", worker_index)
            await asyncio.sleep(KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS)
        finally:
            if acquired_slot:
                await _release_active_slot()


async def start_knowledge_crawl_workers(
    processor: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    if not KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED or _redis_client() is None or _knowledge_crawl_workers:
        return
    for index in range(KNOWLEDGE_CRAWL_WORKER_COUNT):
        _knowledge_crawl_workers.append(asyncio.create_task(_worker_loop(index + 1, processor)))


async def close_knowledge_crawl_workers() -> None:
    if not _knowledge_crawl_workers:
        return
    for task in _knowledge_crawl_workers:
        task.cancel()
    await asyncio.gather(*_knowledge_crawl_workers, return_exceptions=True)
    _knowledge_crawl_workers.clear()


async def run_knowledge_crawl_worker_forever(
    processor: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    if _redis_client() is None:
        raise RuntimeError("Redis is not configured for crawl workers.")
    await _worker_loop(1, processor)
