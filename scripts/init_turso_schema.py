import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from database import close_database_resources, fetch_all, init_db  # noqa: E402


REQUIRED_TABLES = [
    "clients",
    "client_billing",
    "users",
    "super_admins",
    "settings_audit_logs",
    "whatsapp_chat_settings",
]


async def main() -> None:
    await init_db()
    rows = await fetch_all(
        f"""
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
          AND name IN ({",".join("?" for _ in REQUIRED_TABLES)})
        ORDER BY name
        """,
        tuple(REQUIRED_TABLES),
    )
    found = {str(row.get("name")) for row in rows}
    missing = [table for table in REQUIRED_TABLES if table not in found]
    if missing:
        raise RuntimeError(f"Missing required Turso tables after init: {', '.join(missing)}")
    print("Turso schema ready.")
    print("Verified tables:", ", ".join(sorted(found)))
    await close_database_resources()


if __name__ == "__main__":
    asyncio.run(main())
