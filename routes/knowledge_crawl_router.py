from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException


def build_knowledge_crawl_router(
    *,
    get_current_admin,
    rate_limit_request,
    ensure_admin_access,

    knowledge_crawler_enabled: bool,
    knowledge_crawl_queue_available,
    ScrapePayload,
    validate_admin_text,
    create_knowledge_crawl_job,
    enqueue_knowledge_crawl_job,
    run_knowledge_crawl_job,
    update_knowledge_crawl_job,
    load_knowledge_jobs,
    get_knowledge_crawl_job,
):
    router = APIRouter()

    @router.post("/api/admin/scrape", dependencies=[Depends(rate_limit_request)])
    async def scrape_knowledge(payload: ScrapePayload, background_tasks: BackgroundTasks, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        if not knowledge_crawler_enabled:
            raise HTTPException(status_code=410, detail="Knowledge crawler has been disabled. Use file upload or manual knowledge instead.")
        safe_url = validate_admin_text(payload.url, field_name="Target website URL", max_length=1000)
        try:
            job = await create_knowledge_crawl_job(current_admin["client_id"], safe_url or "")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if knowledge_crawl_queue_available():
            queued = await enqueue_knowledge_crawl_job(
                {
                    "job_id": job["id"],
                    "client_id": current_admin["client_id"],
                    "source_url": safe_url or "",
                    "phone_number": current_admin.get("phone_number"),
                }
            )
            if queued:
                return {"job_id": job["id"], "status": "pending", "source": safe_url or "", "detected_category": "queued", "indexed_chunks": 0, "warning": "Added to queue."}

        background_tasks.add_task(
            run_knowledge_crawl_job,
            job["id"],
            current_admin["client_id"],
            safe_url or "",
            current_admin.get("phone_number"),
        )
        await update_knowledge_crawl_job(job["id"], status="processing", summary="Website scan started without queue fallback.")
        return {"job_id": job["id"], "status": "processing", "source": safe_url or "", "detected_category": "queued", "indexed_chunks": 0, "warning": "Queue unavailable, running direct background scan."}

    @router.get("/api/admin/knowledge/jobs", dependencies=[Depends(rate_limit_request)])
    async def get_knowledge_jobs(current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        if not knowledge_crawler_enabled:
            return {"items": [], "disabled": True, "message": "Knowledge crawler has been disabled."}
        return await load_knowledge_jobs(current_admin["client_id"])

    @router.get("/api/admin/scrape/status/{job_id}", dependencies=[Depends(rate_limit_request)])
    @router.get("/api/scan/status/{job_id}", dependencies=[Depends(rate_limit_request)])
    async def get_scrape_status(job_id: str, current_admin: dict = Depends(get_current_admin)) -> dict:
        await ensure_admin_access(current_admin)
        item = await get_knowledge_crawl_job(current_admin["client_id"], job_id)
        if not item:
            raise HTTPException(status_code=404, detail="Scan job not found.")
        return {"item": item}

    return router
