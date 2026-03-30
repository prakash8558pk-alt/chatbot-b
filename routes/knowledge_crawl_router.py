from fastapi import APIRouter, Depends, HTTPException


def build_knowledge_crawl_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    check_plan_entitlement,
    count_used_website_links,
    knowledge_crawler_enabled: bool,
    knowledge_crawl_queue_available,
    ScrapePayload,
    validate_admin_text,
    create_knowledge_crawl_job,
    enqueue_knowledge_crawl_job,
    update_knowledge_crawl_job,
    load_knowledge_jobs,
    get_knowledge_crawl_job,
):
    router = APIRouter()

    @router.post("/api/client/scrape", dependencies=[Depends(rate_limit_request)])
    async def scrape_knowledge(payload: ScrapePayload, current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        current_website_links = await count_used_website_links(current_client["client_id"])
        await check_plan_entitlement(current_client["client_id"], "knowledge.website_link", billing=billing, current_count=current_website_links)
        if not knowledge_crawler_enabled:
            raise HTTPException(status_code=410, detail="Knowledge crawler has been disabled. Use file upload or manual knowledge instead.")
        safe_url = validate_admin_text(payload.url, field_name="Target website URL", max_length=1000)
        if not knowledge_crawl_queue_available():
            raise HTTPException(status_code=503, detail="Knowledge crawl queue is not configured.")
        try:
            job = await create_knowledge_crawl_job(current_client["client_id"], safe_url or "")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        queued = await enqueue_knowledge_crawl_job(
            {
                "job_id": job["id"],
                "client_id": current_client["client_id"],
                "source_url": safe_url or "",
                "phone_number": current_client.get("phone_number"),
            }
        )
        if not queued:
            await update_knowledge_crawl_job(job["id"], status="failed", summary="Unable to enqueue crawl job.")
            raise HTTPException(status_code=503, detail="Website scan queue is not available right now.")
        return {"job_id": job["id"], "status": "pending", "source": safe_url or "", "detected_category": "queued", "indexed_chunks": 0, "warning": "Added to queue."}

    @router.get("/api/client/knowledge/jobs", dependencies=[Depends(rate_limit_request)])
    async def get_knowledge_jobs(current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        if not knowledge_crawler_enabled:
            return {"items": [], "disabled": True, "message": "Knowledge crawler has been disabled."}
        return await load_knowledge_jobs(current_client["client_id"])

    @router.get("/api/client/scrape/status/{job_id}", dependencies=[Depends(rate_limit_request)])
    @router.get("/api/scan/status/{job_id}", dependencies=[Depends(rate_limit_request)])
    async def get_scrape_status(job_id: str, current_client: dict = Depends(get_current_client)) -> dict:
        await ensure_client_access(current_client)
        item = await get_knowledge_crawl_job(current_client["client_id"], job_id)
        if not item:
            raise HTTPException(status_code=404, detail="Scan job not found.")
        return {"item": item}

    return router
