import asyncio
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from database import (  # noqa: E402
    close_database_resources,
    ensure_admin_uniqueness_constraints,
    execute,
    fetch_all,
    fetch_one,
    init_db,
    normalize_phone_number,
)

SIMPLE_REASSIGN_TABLES = [
    "knowledge_sources",
    "knowledge_chunks",
    "knowledge_crawl_jobs",
    "business_profile_assets",
    "widget_uploads",
    "users",
    "activity_logs",
    "scheduled_tasks",
    "orders",
    "settings_audit_logs",
]

SINGLETON_TABLES = [
    "business_profile",
    "widget_preferences",
    "whatsapp_accounts",
    "admin_usage_state",
]


def _normalize_email(value: str | None) -> str | None:
    candidate = (value or "").strip().lower()
    return candidate or None


def _normalize_phone(value: str | None) -> str | None:
    candidate = (value or "").strip()
    if not candidate or candidate.startswith("email:"):
        return None
    return normalize_phone_number(candidate) or None


def _cluster_sort_key(row: dict[str, Any]) -> tuple[str, int, str]:
    timestamp = str(row.get("created_at") or row.get("updated_at") or "9999-12-31T23:59:59+00:00")
    rowid = int(row.get("_rowid") or 0)
    client_id = str(row.get("client_id") or "")
    return (timestamp, rowid, client_id)


async def _table_exists(table_name: str) -> bool:
    row = await fetch_one(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table_name,),
    )
    return bool(row)


async def _table_columns(table_name: str) -> set[str]:
    rows = await fetch_all(f"PRAGMA table_info({table_name})")
    return {str(row.get("name")) for row in rows if row.get("name")}


async def _merge_simple_table(table_name: str, survivor_id: str, loser_id: str) -> int:
    if not await _table_exists(table_name):
        return 0
    columns = await _table_columns(table_name)
    if "client_id" not in columns:
        return 0
    return await execute(f"UPDATE {table_name} SET client_id = ? WHERE client_id = ?", (survivor_id, loser_id))


async def _merge_singleton_table(table_name: str, survivor_id: str, loser_id: str) -> int:
    if not await _table_exists(table_name):
        return 0
    columns = await _table_columns(table_name)
    if "client_id" not in columns:
        return 0
    survivor_row = await fetch_one(f"SELECT client_id FROM {table_name} WHERE client_id = ?", (survivor_id,))
    if survivor_row:
        return await execute(f"DELETE FROM {table_name} WHERE client_id = ?", (loser_id,))
    return await execute(f"UPDATE {table_name} SET client_id = ? WHERE client_id = ?", (survivor_id, loser_id))


async def _repoint_lead_children(old_lead_id: str, new_lead_id: str) -> None:
    for table_name in ("activity_logs", "scheduled_tasks", "orders"):
        if not await _table_exists(table_name):
            continue
        columns = await _table_columns(table_name)
        if "lead_id" not in columns:
            continue
        await execute(f"UPDATE {table_name} SET lead_id = ? WHERE lead_id = ?", (new_lead_id, old_lead_id))


async def _merge_leads(survivor_id: str, loser_id: str) -> int:
    if not await _table_exists("leads"):
        return 0
    lead_rows = await fetch_all(
        """
        SELECT id, session_id, created_at
        FROM leads
        WHERE client_id = ?
        ORDER BY created_at ASC, id ASC
        """,
        (loser_id,),
    )
    merged = 0
    for lead in lead_rows:
        existing = await fetch_one(
            """
            SELECT id, created_at
            FROM leads
            WHERE client_id = ? AND session_id = ?
            """,
            (survivor_id, lead["session_id"]),
        )
        if existing:
            keep_existing = str(existing.get("created_at") or "") <= str(lead.get("created_at") or "")
            if keep_existing:
                await _repoint_lead_children(str(lead["id"]), str(existing["id"]))
                await execute("DELETE FROM leads WHERE id = ?", (lead["id"],))
            else:
                await _repoint_lead_children(str(existing["id"]), str(lead["id"]))
                await execute("DELETE FROM leads WHERE id = ?", (existing["id"],))
                await execute("UPDATE leads SET client_id = ? WHERE id = ?", (survivor_id, lead["id"]))
            merged += 1
            continue
        await execute("UPDATE leads SET client_id = ? WHERE id = ?", (survivor_id, lead["id"]))
        merged += 1
    return merged


async def _merge_unique_by_key_table(table_name: str, key_column: str, survivor_id: str, loser_id: str) -> int:
    if not await _table_exists(table_name):
        return 0
    rows = await fetch_all(f"SELECT id, {key_column} FROM {table_name} WHERE client_id = ?", (loser_id,))
    merged = 0
    for row in rows:
        existing = await fetch_one(
            f"SELECT id FROM {table_name} WHERE client_id = ? AND {key_column} = ?",
            (survivor_id, row[key_column]),
        )
        if existing:
            await execute(f"DELETE FROM {table_name} WHERE id = ?", (row["id"],))
        else:
            await execute(f"UPDATE {table_name} SET client_id = ? WHERE id = ?", (survivor_id, row["id"]))
        merged += 1
    return merged


async def _merge_whatsapp_chat_settings(survivor_id: str, loser_id: str) -> int:
    if not await _table_exists("whatsapp_chat_settings"):
        return 0
    rows = await fetch_all(
        """
        SELECT phone_number, is_ai_active, updated_at
        FROM whatsapp_chat_settings
        WHERE client_id = ?
        """,
        (loser_id,),
    )
    merged = 0
    for row in rows:
        existing = await fetch_one(
            """
            SELECT client_id
            FROM whatsapp_chat_settings
            WHERE client_id = ? AND phone_number = ?
            """,
            (survivor_id, row["phone_number"]),
        )
        if not existing:
            await execute(
                """
                INSERT INTO whatsapp_chat_settings (client_id, phone_number, is_ai_active, updated_at)
                VALUES (?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP))
                """,
                (
                    survivor_id,
                    row["phone_number"],
                    int(row.get("is_ai_active") or 0),
                    row.get("updated_at"),
                ),
            )
        await execute(
            "DELETE FROM whatsapp_chat_settings WHERE client_id = ? AND phone_number = ?",
            (loser_id, row["phone_number"]),
        )
        merged += 1
    return merged


async def _delete_admin_account(client_id: str) -> None:
    await execute("DELETE FROM clients WHERE client_id = ?", (client_id,))


async def _load_admin_accounts() -> list[dict[str, Any]]:
    columns = await _table_columns("clients")
    select_columns = [
        "rowid AS _rowid",
        "client_id",
        "email",
        "phone_number",
        "created_at",
        "updated_at",
        "name",
        "business_name",
    ]
    if "phone" in columns:
        select_columns.append("phone")
    return await fetch_all(f"SELECT {', '.join(select_columns)} FROM clients")


def _build_duplicate_admin_clusters(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    key_to_ids: dict[str, set[str]] = defaultdict(set)
    rows_by_id = {str(row["client_id"]): row for row in rows}
    for row in rows:
        client_id = str(row["client_id"])
        normalized_email = _normalize_email(row.get("email"))
        normalized_phone = _normalize_phone(row.get("phone_number")) or _normalize_phone(row.get("phone"))
        if normalized_email:
            key_to_ids[f"email:{normalized_email}"].add(client_id)
        if normalized_phone:
            key_to_ids[f"phone:{normalized_phone}"].add(client_id)

    adjacency: dict[str, set[str]] = defaultdict(set)
    for ids in key_to_ids.values():
        ids_list = list(ids)
        if len(ids_list) < 2:
            continue
        for client_id in ids_list:
            adjacency[client_id].update(other for other in ids_list if other != client_id)

    visited: set[str] = set()
    clusters: list[list[dict[str, Any]]] = []
    for client_id in adjacency:
        if client_id in visited:
            continue
        stack = [client_id]
        component: list[dict[str, Any]] = []
        while stack:
            current = stack.pop()
            if current in visited:
                continue
            visited.add(current)
            row = rows_by_id.get(current)
            if row:
                component.append(row)
            stack.extend(adjacency.get(current, set()) - visited)
        if len(component) > 1:
            component.sort(key=_cluster_sort_key)
            clusters.append(component)
    return clusters


async def _merge_duplicate_admin_cluster(cluster: list[dict[str, Any]]) -> dict[str, Any]:
    survivor = cluster[0]
    losers = cluster[1:]
    survivor_id = str(survivor["client_id"])
    merged_rows = 0

    for loser in losers:
        loser_id = str(loser["client_id"])
        for table_name in SIMPLE_REASSIGN_TABLES:
            merged_rows += await _merge_simple_table(table_name, survivor_id, loser_id)
        for table_name in SINGLETON_TABLES:
            merged_rows += await _merge_singleton_table(table_name, survivor_id, loser_id)
        merged_rows += await _merge_leads(survivor_id, loser_id)
        merged_rows += await _merge_unique_by_key_table("knowledge_base", "url", survivor_id, loser_id)
        merged_rows += await _merge_whatsapp_chat_settings(survivor_id, loser_id)
        await _delete_admin_account(loser_id)

    return {
        "survivor_admin_id": survivor_id,
        "removed_admin_ids": [str(row["client_id"]) for row in losers],
        "merged_rows": merged_rows,
    }


async def main() -> None:
    await init_db()
    admin_rows = await _load_admin_accounts()
    clusters = _build_duplicate_admin_clusters(admin_rows)
    results = []
    for cluster in clusters:
        results.append(await _merge_duplicate_admin_cluster(cluster))
    await ensure_admin_uniqueness_constraints()
    print(f"Admin duplicate cleanup complete. Clusters merged: {len(results)}")
    for item in results:
        print(
            "Merged",
            item["removed_admin_ids"],
            "into",
            item["survivor_admin_id"],
            f"(rows moved: {item['merged_rows']})",
        )
    await close_database_resources()


if __name__ == "__main__":
    asyncio.run(main())
