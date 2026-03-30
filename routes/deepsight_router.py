import asyncio

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException

from auth import get_current_client
from security import rate_limit_request


def build_deepsight_router(
    *,
    deepsight_payload_model: type,
    ensure_client_access,
    check_plan_entitlement,
    load_deepsight_overview,
    validate_admin_text,
    audit_seo_url,
    run_deepsight_audit_background,
    audit_actor_label,
) -> APIRouter:
    router = APIRouter()

    @router.get("/api/client/deepsight/overview", dependencies=[Depends(rate_limit_request)])
    async def get_deepsight_overview(current_client: dict = Depends(get_current_client)) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "deepsight.overview", billing=billing)
        return {"item": await load_deepsight_overview(current_client["client_id"])}

    @router.post("/api/client/deepsight/audit", dependencies=[Depends(rate_limit_request)])
    async def run_deepsight_audit(
        payload: deepsight_payload_model,
        background_tasks: BackgroundTasks,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        billing = await ensure_client_access(current_client)
        await check_plan_entitlement(current_client["client_id"], "deepsight.audit", billing=billing)
        target_url = validate_admin_text(payload.url, field_name="Audit URL", max_length=2000) or ""
        if not target_url:
            raise HTTPException(status_code=400, detail="Audit URL is required.")
        try:
            report = await asyncio.wait_for(audit_seo_url(target_url), timeout=10)
        except asyncio.TimeoutError:
            background_tasks.add_task(
                run_deepsight_audit_background,
                current_client["client_id"],
                target_url,
                audit_actor_label(current_client),
            )
            return {
                "queued": True,
                "item": None,
                "job_type": "deepsight_audit",
                "target_url": target_url,
                "detail": "Audit is running in background. Result will arrive on the live admin socket.",
            }
        except httpx.HTTPError as exc:
            raise HTTPException(status_code=502, detail=f"Unable to fetch the audit target: {exc}") from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"item": report}

    return router
