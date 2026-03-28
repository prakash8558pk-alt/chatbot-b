import logging
from typing import Any

from fastapi import HTTPException

from database import (
    recompute_knowledge_summary,
    record_knowledge_source,
    update_knowledge_crawl_job,
    upsert_knowledge_base_item,
)
from knowledge_crawler import scrape_website_to_knowledge_secure

logger = logging.getLogger(__name__)


async def process_knowledge_crawl_job(payload: dict[str, Any]) -> None:
    job_id = str(payload.get("job_id") or "").strip()
    client_id = str(payload.get("client_id") or "").strip()
    source_url = str(payload.get("source_url") or "").strip()
    if not job_id or not client_id or not source_url:
        return
    try:
        await update_knowledge_crawl_job(job_id, status="processing", summary="Website scan is now processing.")
        result = await scrape_website_to_knowledge_secure(client_id, source_url)
        await upsert_knowledge_base_item(
            client_id,
            str(result.get("source") or source_url),
            str(result.get("detected_category") or "website"),
            result,
        )
        summary = f"Scanned {int(result.get('visited_pages') or 0)} page(s). Indexed {int(result.get('indexed_chunks') or 0)} chunk(s)."
        preview = str(result.get("capture_preview") or "").strip()
        if preview:
            summary = f"{summary} {preview}"
        await update_knowledge_crawl_job(job_id, status="completed", summary=summary)
        if int(result.get("indexed_chunks") or 0) > 0:
            await record_knowledge_source(client_id, "scrape", source_url)
            await recompute_knowledge_summary(client_id)
    except HTTPException as exc:
        await update_knowledge_crawl_job(job_id, status="failed", summary=str(exc.detail))
    except Exception:  # noqa: BLE001
        logger.exception("Knowledge crawl worker failed for job %s.", job_id)
        await update_knowledge_crawl_job(job_id, status="failed", summary="Website scan failed unexpectedly.")
