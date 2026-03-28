import asyncio

from knowledge_crawl_queue import run_knowledge_crawl_worker_forever
from knowledge_crawl_service import process_knowledge_crawl_job


async def _main() -> None:
    await run_knowledge_crawl_worker_forever(process_knowledge_crawl_job)


if __name__ == "__main__":
    asyncio.run(_main())
