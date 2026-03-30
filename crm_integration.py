import asyncio
import logging
import os
from datetime import datetime, timezone

import httpx
from fastapi import HTTPException

from database import plan_has_crm_integrations
from security import ensure_safe_outbound_webhook_url


logger = logging.getLogger(__name__)
CRM_DELIVERY_QUEUE_MAXSIZE = int(os.getenv("CRM_DELIVERY_QUEUE_MAXSIZE", "500"))
CRM_DELIVERY_WORKERS = max(1, int(os.getenv("CRM_DELIVERY_WORKERS", "2")))
CRM_DELIVERY_RETRY_ATTEMPTS = max(1, int(os.getenv("CRM_DELIVERY_RETRY_ATTEMPTS", "2")))
CRM_DELIVERY_RETRY_DELAY_SECONDS = max(0.2, float(os.getenv("CRM_DELIVERY_RETRY_DELAY_SECONDS", "1.5")))
CRM_DELIVERY_TIMEOUT_SECONDS = max(2.0, float(os.getenv("CRM_DELIVERY_TIMEOUT_SECONDS", "6.0")))

_crm_delivery_queue: asyncio.Queue[dict] | None = None
_crm_delivery_workers: list[asyncio.Task[None]] = []


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _build_safe_destinations(client: dict) -> list[str]:
    if not plan_has_crm_integrations(client.get("subscription_status")):
        return []
    destinations: list[tuple[str, str]] = []
    webhook_url = (client.get("crm_webhook_url") or "").strip()
    sheets_url = (client.get("google_sheets_webhook_url") or "").strip()
    if webhook_url:
        destinations.append(("CRM webhook URL", webhook_url))
    if sheets_url and sheets_url != webhook_url:
        destinations.append(("Google Sheets webhook URL", sheets_url))

    safe_destinations: list[str] = []
    for field_name, destination in destinations:
        try:
            safe_destination = ensure_safe_outbound_webhook_url(destination, field_name=field_name)
        except HTTPException:
            logger.warning("Skipping unsafe outbound webhook destination for client %s", client.get("client_id"))
            continue
        if safe_destination:
            safe_destinations.append(safe_destination)
    return safe_destinations


def _build_payload(client: dict, lead: dict, *, event_type: str, is_test: bool) -> dict:
    return {
        "event": event_type,
        "sent_at": _utc_now_iso(),
        "test": is_test,
        "client_id": client.get("client_id"),
        "business_name": client.get("business_name"),
        "client": {
            "client_id": client.get("client_id"),
            "business_name": client.get("business_name"),
            "phone_number": client.get("phone_number"),
        },
        "lead": lead,
    }


async def _post_payload(destinations: list[str], payload: dict) -> bool:
    async with httpx.AsyncClient(timeout=CRM_DELIVERY_TIMEOUT_SECONDS) as http_client:
        for destination in destinations:
            last_error: Exception | None = None
            for attempt in range(CRM_DELIVERY_RETRY_ATTEMPTS):
                try:
                    response = await http_client.post(destination, json=payload)
                    response.raise_for_status()
                    last_error = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last_error = exc
                    if attempt < CRM_DELIVERY_RETRY_ATTEMPTS - 1:
                        await asyncio.sleep(CRM_DELIVERY_RETRY_DELAY_SECONDS * (attempt + 1))
            if last_error is not None:
                raise last_error
    return True


async def _crm_delivery_worker(worker_index: int) -> None:
    queue = _crm_delivery_queue
    if queue is None:
        return
    while True:
        job = await queue.get()
        if job is None:
            queue.task_done()
            break
        try:
            await _post_payload(job["destinations"], job["payload"])
        except Exception:  # noqa: BLE001
            logger.exception(
                "CRM delivery worker %s failed for client %s event %s",
                worker_index,
                job.get("client_id"),
                job.get("event_type"),
            )
        finally:
            queue.task_done()


async def start_crm_delivery_workers() -> None:
    global _crm_delivery_queue
    if _crm_delivery_workers:
        return
    _crm_delivery_queue = asyncio.Queue(maxsize=CRM_DELIVERY_QUEUE_MAXSIZE)
    for index in range(CRM_DELIVERY_WORKERS):
        _crm_delivery_workers.append(asyncio.create_task(_crm_delivery_worker(index + 1)))


async def close_crm_delivery_workers() -> None:
    global _crm_delivery_queue
    queue = _crm_delivery_queue
    if queue is None:
        return
    for _ in _crm_delivery_workers:
        await queue.put(None)
    await asyncio.gather(*_crm_delivery_workers, return_exceptions=True)
    _crm_delivery_workers.clear()
    _crm_delivery_queue = None


def get_crm_delivery_stats() -> dict[str, int | bool]:
    queue = _crm_delivery_queue
    return {
        "queue_enabled": queue is not None,
        "queue_depth": queue.qsize() if queue is not None else 0,
        "worker_count": len(_crm_delivery_workers),
        "queue_capacity": CRM_DELIVERY_QUEUE_MAXSIZE,
    }


def enqueue_crm_lead(client: dict, lead: dict, *, event_type: str = "lead.captured", is_test: bool = False) -> bool:
    queue = _crm_delivery_queue
    safe_destinations = _build_safe_destinations(client)
    if not safe_destinations:
        return False

    if queue is None:
        asyncio.create_task(send_crm_lead(client, lead, event_type=event_type, is_test=is_test))
        return True

    payload = _build_payload(client, lead, event_type=event_type, is_test=is_test)
    try:
        queue.put_nowait(
            {
                "client_id": client.get("client_id"),
                "event_type": event_type,
                "destinations": safe_destinations,
                "payload": payload,
            }
        )
        return True
    except asyncio.QueueFull:
        logger.warning("CRM delivery queue full for client %s; skipping webhook enqueue", client.get("client_id"))
        return False


async def send_crm_lead(client: dict, lead: dict, *, event_type: str = "lead.captured", is_test: bool = False) -> bool:
    safe_destinations = _build_safe_destinations(client)
    if not safe_destinations:
        return False

    return await _post_payload(safe_destinations, _build_payload(client, lead, event_type=event_type, is_test=is_test))
