from fastapi import APIRouter, Depends, HTTPException, Query


def build_scheduled_tasks_router(
    *,
    get_current_client,
    rate_limit_request,
    validate_admin_text,
    list_scheduled_tasks,
    list_client_leads,
    find_lead,
    create_scheduled_task,
    broadcast_to_admins,
    complete_scheduled_task,
    ScheduledTaskPayload,
):
    router = APIRouter()

    @router.get("/api/client/scheduled-tasks", dependencies=[Depends(rate_limit_request)])
    async def get_scheduled_tasks(lead_id: str | None = Query(default=None), current_client: dict = Depends(get_current_client)) -> dict:
        safe_lead_id = validate_admin_text(lead_id, field_name="Lead ID", max_length=100)
        return {"items": await list_scheduled_tasks(current_client["client_id"], safe_lead_id)}

    @router.post("/api/client/scheduled-tasks", dependencies=[Depends(rate_limit_request)])
    async def add_scheduled_task(payload: ScheduledTaskPayload, current_client: dict = Depends(get_current_client)) -> dict:
        leads = await list_client_leads(current_client["client_id"])
        lead = find_lead(leads, payload.lead_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found.")
        item = await create_scheduled_task(
            current_client["client_id"],
            payload.lead_id,
            validate_admin_text(payload.task_type, field_name="Task type", max_length=50) or "Follow_up_Call",
            validate_admin_text(payload.scheduled_time, field_name="Scheduled time", max_length=100) or "",
        )
        await broadcast_to_admins(current_client["client_id"], {"type": "task_created", "leadId": payload.lead_id, "task": item})
        return {"item": item}

    @router.post("/api/client/scheduled-tasks/{task_id}/complete", dependencies=[Depends(rate_limit_request)])
    async def mark_task_complete(task_id: str, current_client: dict = Depends(get_current_client)) -> dict:
        task = await complete_scheduled_task(task_id)
        if not task or task.get("client_id") != current_client["client_id"]:
            raise HTTPException(status_code=404, detail="Task not found.")
        return {"item": task}

    return router
