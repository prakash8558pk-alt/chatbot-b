import argparse
import asyncio
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from env_loader import load_backend_env  # noqa: E402
from logging_utils import setup_backend_logging, get_logger, log_event  # noqa: E402
from runtime_env import build_backend_environment  # noqa: E402


REQUIRED_STORAGE_TABLES = [
    "clients",
    "admin_usage_state",
    "users",
    "settings_audit_logs",
    "whatsapp_chat_settings",
]
REQUIRED_VIEWS = ["admins"]
REQUIRED_COLUMNS = {
    "admin_usage_state": {"monthly_text_limit", "monthly_ocr_limit", "ai_message_count"},
    "widget_preferences": {"allowed_domains", "health_monitor_enabled"},
}


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Synchronize the single-admin TrainingAI backend schema for SQLite or Turso.")
    parser.add_argument("--target", choices=("local", "turso"), default="local")
    parser.add_argument("--sqlite-path", default="", help="Optional SQLite file override for local sync.")
    return parser.parse_args()


async def _run() -> None:
    args = _parse_args()
    load_backend_env()

    if args.target == "turso":
        os.environ["LOCAL_SQLITE_ENABLED"] = "false"
    else:
        os.environ["LOCAL_SQLITE_ENABLED"] = "true"
        if args.sqlite_path.strip():
            os.environ["LOCAL_SQLITE_PATH"] = args.sqlite_path.strip()

    setup_backend_logging()
    env = build_backend_environment()
    logger = get_logger("trainingai.schema_sync")

    from database import close_database_resources, fetch_all, init_db  # noqa: E402

    log_event(
        logger,
        20,
        "schema_sync_started",
        target=args.target,
        local_sqlite_enabled=env.local_sqlite_enabled,
        sqlite_path=os.getenv("LOCAL_SQLITE_PATH") or "",
    )
    try:
        await init_db()
        rows = await fetch_all(
            f"""
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
              AND name IN ({",".join("?" for _ in REQUIRED_STORAGE_TABLES)})
            ORDER BY name
            """,
            tuple(REQUIRED_STORAGE_TABLES),
        )
        found = {str(row.get("name")) for row in rows}
        missing = [table for table in REQUIRED_STORAGE_TABLES if table not in found]
        if missing:
            raise RuntimeError(f"Missing required admin storage tables after schema sync: {', '.join(missing)}")

        view_rows = await fetch_all(
            f"""
            SELECT name
            FROM sqlite_master
            WHERE type = 'view'
              AND name IN ({",".join("?" for _ in REQUIRED_VIEWS)})
            ORDER BY name
            """,
            tuple(REQUIRED_VIEWS),
        )
        found_views = {str(row.get("name")) for row in view_rows}
        missing_views = [view_name for view_name in REQUIRED_VIEWS if view_name not in found_views]
        if missing_views:
            raise RuntimeError(f"Missing required admin views after schema sync: {', '.join(missing_views)}")

        for table_name, required_columns in REQUIRED_COLUMNS.items():
            pragma_rows = await fetch_all(f"PRAGMA table_info({table_name})", ())
            found_columns = {str(row.get('name') or '') for row in pragma_rows}
            missing_columns = sorted(required_columns - found_columns)
            if missing_columns:
                raise RuntimeError(
                    f"Missing required columns for {table_name}: {', '.join(missing_columns)}"
                )

        log_event(
            logger,
            20,
            "schema_sync_completed",
            target=args.target,
            verified_tables=sorted(found),
        )
        print(f"Admin schema sync completed for target={args.target}.")
    finally:
        await close_database_resources()


if __name__ == "__main__":
    asyncio.run(_run())
