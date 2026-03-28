import asyncio
import logging

from deepsight_analytics import (
    DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS,
    flush_analytics_queue,
)
from env_loader import load_backend_env

load_backend_env()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("deepsight-analytics-worker")


async def _run_forever() -> None:
    logger.info("DeepSight analytics worker started. flush_interval=%ss", DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS)
    while True:
        try:
            result = await flush_analytics_queue()
            logger.info(
                "DeepSight analytics worker cycle complete inserted=%s queue_depth=%s",
                result.get("inserted", 0),
                result.get("queue_depth", 0),
            )
        except Exception:  # noqa: BLE001
            logger.exception("DeepSight analytics worker flush failed.")
        await asyncio.sleep(DEEPSIGHT_ANALYTICS_FLUSH_INTERVAL_SECONDS)


if __name__ == "__main__":
    asyncio.run(_run_forever())
