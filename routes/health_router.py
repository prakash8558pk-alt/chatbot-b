from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, Response


def build_health_router(
    *,
    startup_ready,
    get_startup_error,
    chat_memory_redis,
    get_realtime_mode,
    scheduler,
    rate_limit_request,
    get_current_super_admin,
    snapshot_runtime_metrics,
    sanitize_text,
):
    router = APIRouter()

    @router.get("/healthz")
    async def healthz() -> dict[str, Any]:
        startup_flag = startup_ready.is_set()
        return {
            "status": "ok" if startup_flag else "warming",
            "startup_ready": startup_flag,
            "startup_error": get_startup_error(),
            "redis_configured": chat_memory_redis is not None,
            "realtime_backend": get_realtime_mode(),
            "scheduler_running": scheduler.running,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @router.get("/livez")
    async def livez() -> dict[str, Any]:
        return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}

    @router.get("/readyz")
    async def readyz(response: Response) -> dict[str, Any]:
        startup_flag = startup_ready.is_set()
        scheduler_running = scheduler.running
        ready = bool(startup_flag and scheduler_running)
        response.status_code = 200 if ready else 503
        return {
            "status": "ready" if ready else "warming",
            "startup_ready": startup_flag,
            "scheduler_running": scheduler_running,
            "startup_error": get_startup_error(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @router.get("/api/internal/runtime-metrics", dependencies=[Depends(rate_limit_request)])
    async def get_runtime_metrics(current_super_admin: dict = Depends(get_current_super_admin)) -> dict[str, Any]:
        return {
            "item": {
                **snapshot_runtime_metrics(),
                "startup_ready": startup_ready.is_set(),
                "startup_error": get_startup_error(),
                "scheduler_running": scheduler.running,
                "realtime_backend": get_realtime_mode(),
                "viewer": sanitize_text(current_super_admin.get("email"), max_length=255) or "super-admin",
            }
        }

    return router
