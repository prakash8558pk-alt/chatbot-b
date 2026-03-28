import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from typing import Any

from chat_memory import redis
from env_loader import load_backend_env

load_backend_env()
logger = logging.getLogger(__name__)

KNOWLEDGE_CRAWL_QUEUE_KEY = "queue:knowledge-crawl"
KNOWLEDGE_CRAWL_ACTIVE_KEY = "queue:knowledge-crawl:active"
KNOWLEDGE_CRAWL_WORKER_COUNT = max(1, int(os.getenv("KNOWLEDGE_CRAWL_WORKER_COUNT", "2")))
KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT = max(1, int(os.getenv("KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT", "5")))
KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS = float(os.getenv("KNOWLEDGE_CRAWL_IDLE_SLEEP_SECONDS", "1.0"))
KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS = int(os.getenv("KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS", "900"))
KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED = os.getenv("KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}

_knowledge_crawl_workers: list[asyncio.Task[None]] = []


def queue_available() -> bool:
    return redis is not None


def _normalize_payload(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "job_id": str(payload.get("job_id") or "").strip(),
        "client_id": str(payload.get("client_id") or "").strip(),
        "source_url": str(payload.get("source_url") or "").strip(),
        "phone_number": str(payload.get("phone_number") or "").strip() or None,
    }


async def enqueue_knowledge_crawl_job(payload: dict[str, Any]) -> bool:
    if redis is None:
        return False
    job_payload = _normalize_payload(payload)
    if not job_payload["job_id"] or not job_payload["client_id"] or not job_payload["source_url"]:
        return False
    await redis.rpush(KNOWLEDGE_CRAWL_QUEUE_KEY, json.dumps(job_payload, ensure_ascii=True))
    return True


async def _acquire_active_slot() -> bool:
    if redis is None:
        return False
    count = await redis.incr(KNOWLEDGE_CRAWL_ACTIVE_KEY)
    await redis.expire(KNOWLEDGE_CRAWL_ACTIVE_KEY, KNOWLEDGE_CRAWL_ACTIVE_TTL_SECONDS)
    if int(count) > KNOWLEDGE_CRAWL_CONCURRENCY_LIMIT:
        await redis.decr(KNOWLEDGE_CRAWL_ACTIVE_KEY)
        return False
    return True


async def _release_active_slot() -> None:
    if redis is None:
        return
    try:
        next_count = await redis.decr(KNOWLEDGE_CRAWL_ACTIVE_KEY)
    except Exception:  # noqa: BLE001
        return
    if int(next_count) <= 0:
        try:
            await redis.delete(KNOWLEDGE_CRAWL_ACTIVE_KEY)
        except Exception:  # noqa: BLE001
            return


async def _pop_job_payload() -> dict[str, Any] | None:
    if redis is None:
        return None
    raw_value = await redis.lpop(KNOWLEDGE_CRAWL_QUEUE_KEY)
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
    if not KNOWLEDGE_CRAWL_INLINE_WORKER_ENABLED or redis is None or _knowledge_crawl_workers:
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
    if redis is None:
        raise RuntimeError("Redis is not configured for crawl workers.")
    await _worker_loop(1, processor)
