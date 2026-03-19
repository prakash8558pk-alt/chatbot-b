import json
import os
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Sequence

from dotenv import load_dotenv

from security import sanitize_text

try:
    import libsql as libsql_native
except ImportError:
    libsql_native = None

try:
    import libsql_client
except ImportError:
    libsql_client = None

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

DB_LOCK = threading.Lock()
LOCAL_DB_PATH = Path(__file__).resolve().parent / "app.db"
TURSO_DATABASE_URL = os.getenv("TURSO_DATABASE_URL", "")
TURSO_AUTH_TOKEN = os.getenv("TURSO_AUTH_TOKEN", "")

CLIENT_COLUMN_MIGRATIONS = {
    ("clients", "name"): "ALTER TABLE clients ADD COLUMN name TEXT",
    ("clients", "email"): "ALTER TABLE clients ADD COLUMN email TEXT",
    ("clients", "phone_number"): "ALTER TABLE clients ADD COLUMN phone_number TEXT",
    ("clients", "m_pin_hash"): "ALTER TABLE clients ADD COLUMN m_pin_hash TEXT",
    ("clients", "subscription_status"): "ALTER TABLE clients ADD COLUMN subscription_status TEXT NOT NULL DEFAULT 'trial'",
    ("clients", "crm_webhook_url"): "ALTER TABLE clients ADD COLUMN crm_webhook_url TEXT",
    ("clients", "widget_color"): "ALTER TABLE clients ADD COLUMN widget_color TEXT NOT NULL DEFAULT '#007bff'",
    ("clients", "widget_welcome_msg"): "ALTER TABLE clients ADD COLUMN widget_welcome_msg TEXT",
    ("clients", "tone"): "ALTER TABLE clients ADD COLUMN tone TEXT NOT NULL DEFAULT 'professional'",
    ("clients", "guardrails"): "ALTER TABLE clients ADD COLUMN guardrails TEXT",
}


class RemoteCursorAdapter:
    def __init__(self, result: Any):
        self._result = result
        self.description = [(column, None, None, None, None, None, None) for column in result.columns]
        self.lastrowid = None

    def fetchone(self):
        rows = self.fetchall()
        return rows[0] if rows else None

    def fetchall(self):
        return [tuple(row) for row in self._result.rows]


class RemoteConnectionAdapter:
    def __init__(self, url: str, auth_token: str | None):
        self._client = libsql_client.create_client_sync(url, auth_token=auth_token or None)

    def execute(self, query: str, params: Sequence[Any] = ()):
        result = self._client.execute(query, list(params))
        return RemoteCursorAdapter(result)

    def commit(self):
        return None

    def sync(self):
        return None

    def close(self):
        self._client.close()


def get_connection():
    if libsql_native is not None:
        if TURSO_DATABASE_URL:
            return libsql_native.connect(
                str(LOCAL_DB_PATH),
                sync_url=TURSO_DATABASE_URL,
                auth_token=TURSO_AUTH_TOKEN or None,
            )
        return libsql_native.connect(str(LOCAL_DB_PATH))

    if TURSO_DATABASE_URL and libsql_client is not None:
        return RemoteConnectionAdapter(TURSO_DATABASE_URL, TURSO_AUTH_TOKEN or None)

    connection = sqlite3.connect(str(LOCAL_DB_PATH))
    connection.row_factory = None
    return connection


def _sync_if_needed(connection: Any) -> None:
    if TURSO_DATABASE_URL:
        connection.sync()


def _row_to_dict(cursor: Any, row: Sequence[Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {column[0]: row[index] for index, column in enumerate(cursor.description)}


def fetch_one(query: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    with DB_LOCK:
        connection = get_connection()
        _sync_if_needed(connection)
        cursor = connection.execute(query, params)
        row = cursor.fetchone()
        result = _row_to_dict(cursor, row)
        connection.close()
        return result


def fetch_all(query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    with DB_LOCK:
        connection = get_connection()
        _sync_if_needed(connection)
        cursor = connection.execute(query, params)
        rows = cursor.fetchall()
        result = [_row_to_dict(cursor, row) for row in rows]
        connection.close()
        return [row for row in result if row is not None]


def execute(query: str, params: Sequence[Any] = ()) -> int:
    with DB_LOCK:
        connection = get_connection()
        cursor = connection.execute(query, params)
        connection.commit()
        _sync_if_needed(connection)
        last_row_id = cursor.lastrowid
        connection.close()
        return last_row_id


def _safe_table_name(table_name: str) -> str:
    if table_name not in {"clients", "leads", "clients_new"}:
        raise ValueError("Unsupported table name.")
    return table_name


def _get_table_columns(connection: Any, table_name: str) -> set[str]:
    safe_table_name = _safe_table_name(table_name)
    cursor = connection.execute(f"PRAGMA table_info({safe_table_name})")
    rows = cursor.fetchall()
    return {str(row[1]) for row in rows}


def _ensure_column(table_name: str, column_name: str) -> None:
    statement = CLIENT_COLUMN_MIGRATIONS.get((table_name, column_name))
    if statement is None:
        raise ValueError(f"Unsupported migration target: {table_name}.{column_name}")
    with DB_LOCK:
        connection = get_connection()
        _sync_if_needed(connection)
        existing_columns = _get_table_columns(connection, table_name)
        if column_name in existing_columns:
            connection.close()
            return
        connection.execute(statement)
        connection.commit()
        _sync_if_needed(connection)
        connection.close()


def normalize_phone_number(value: str | None) -> str | None:
    digits = "".join(character for character in (value or "") if character.isdigit())
    if not digits:
        return None
    if len(digits) == 10:
        return f"+91{digits}"
    if len(digits) == 12 and digits.startswith("91"):
        return f"+{digits}"
    if len(digits) >= 11:
        return f"+{digits}"
    return None


def _normalize_business_name(value: str) -> str:
    return sanitize_text(value, max_length=200) or "Business"


def _normalize_name(value: str | None) -> str:
    return sanitize_text(value, max_length=120) or "User"


def _normalize_text(value: str | None, *, max_length: int) -> str | None:
    normalized = sanitize_text(value, max_length=max_length)
    return normalized or None


def _normalize_tone(value: str | None) -> str:
    tone = (value or "professional").strip().lower()
    if tone not in {"professional", "friendly", "humorous"}:
        return "professional"
    return tone


def _normalize_widget_color(value: str | None) -> str:
    candidate = (value or "").strip()
    if len(candidate) == 7 and candidate.startswith("#") and all(character in "0123456789abcdefABCDEF" for character in candidate[1:]):
        return candidate
    return "#007bff"


def _migrate_clients_schema() -> None:
    with DB_LOCK:
        connection = get_connection()
        _sync_if_needed(connection)
        columns = _get_table_columns(connection, "clients")
        if not columns:
            connection.close()
            return

        if {"phone_number", "client_id", "business_name", "name", "m_pin_hash"}.issubset(columns) and "phone" not in columns:
            connection.close()
            return

        phone_source = "phone_number" if "phone_number" in columns else "phone" if "phone" in columns else "NULL"
        client_id_source = "client_id" if "client_id" in columns else "''"
        business_name_source = "business_name" if "business_name" in columns else "'Business'"
        name_source = "name" if "name" in columns else "'User'"
        m_pin_source = "m_pin_hash" if "m_pin_hash" in columns else "''"
        email_source = "email" if "email" in columns else "NULL"
        telegram_source = "telegram_chat_id" if "telegram_chat_id" in columns else "NULL"
        prompt_source = "system_prompt" if "system_prompt" in columns else "'You are a helpful AI assistant.'"
        subscription_source = "subscription_status" if "subscription_status" in columns else "'trial'"
        crm_source = "crm_webhook_url" if "crm_webhook_url" in columns else "NULL"
        widget_color_source = "widget_color" if "widget_color" in columns else "'#007bff'"
        welcome_source = "widget_welcome_msg" if "widget_welcome_msg" in columns else "NULL"
        tone_source = "tone" if "tone" in columns else "'professional'"
        guardrails_source = "guardrails" if "guardrails" in columns else "NULL"

        connection.execute("PRAGMA foreign_keys=OFF")
        connection.execute("DROP TABLE IF EXISTS clients_new")
        connection.execute(
            """
            CREATE TABLE clients_new (
                phone_number TEXT PRIMARY KEY,
                client_id TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                business_name TEXT NOT NULL,
                m_pin_hash TEXT NOT NULL,
                email TEXT,
                telegram_chat_id TEXT,
                system_prompt TEXT NOT NULL,
                subscription_status TEXT NOT NULL DEFAULT 'trial',
                crm_webhook_url TEXT,
                widget_color TEXT NOT NULL DEFAULT '#007bff',
                widget_welcome_msg TEXT,
                tone TEXT NOT NULL DEFAULT 'professional',
                guardrails TEXT
            )
            """
        )
        connection.execute(
            f"""
            INSERT INTO clients_new (
                phone_number,
                client_id,
                name,
                business_name,
                m_pin_hash,
                email,
                telegram_chat_id,
                system_prompt,
                subscription_status,
                crm_webhook_url,
                widget_color,
                widget_welcome_msg,
                tone,
                guardrails
            )
            SELECT
                COALESCE(NULLIF({phone_source}, ''), 'migrated_' || client_id),
                {client_id_source},
                COALESCE(NULLIF({name_source}, ''), 'User'),
                {business_name_source},
                COALESCE({m_pin_source}, ''),
                {email_source},
                {telegram_source},
                {prompt_source},
                {subscription_source},
                {crm_source},
                {widget_color_source},
                {welcome_source},
                {tone_source},
                {guardrails_source}
            FROM clients
            """
        )
        connection.execute("DROP TABLE clients")
        connection.execute("ALTER TABLE clients_new RENAME TO clients")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.commit()
        _sync_if_needed(connection)
        connection.close()


def init_db() -> None:
    execute(
        """
        CREATE TABLE IF NOT EXISTS clients (
            phone_number TEXT PRIMARY KEY,
            client_id TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            business_name TEXT NOT NULL,
            m_pin_hash TEXT NOT NULL,
            email TEXT,
            telegram_chat_id TEXT,
            system_prompt TEXT NOT NULL,
            subscription_status TEXT NOT NULL DEFAULT 'trial',
            crm_webhook_url TEXT,
            widget_color TEXT NOT NULL DEFAULT '#007bff',
            widget_welcome_msg TEXT,
            tone TEXT NOT NULL DEFAULT 'professional',
            guardrails TEXT
        )
        """
    )
    _migrate_clients_schema()
    _ensure_column("clients", "name")
    _ensure_column("clients", "email")
    _ensure_column("clients", "phone_number")
    _ensure_column("clients", "m_pin_hash")
    _ensure_column("clients", "subscription_status")
    _ensure_column("clients", "crm_webhook_url")
    _ensure_column("clients", "widget_color")
    _ensure_column("clients", "widget_welcome_msg")
    _ensure_column("clients", "tone")
    _ensure_column("clients", "guardrails")
    execute(
        """
        CREATE TABLE IF NOT EXISTS leads (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            user_name TEXT,
            user_phone TEXT,
            chat_history_dump TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(client_id, session_id),
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )
    execute(
        """
        CREATE TABLE IF NOT EXISTS knowledge_sources (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL,
            source_type TEXT NOT NULL,
            source_label TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (client_id)
        )
        """
    )


def create_client(
    phone_number: str,
    business_name: str,
    name: str,
    m_pin_hash: str,
    email: str | None = None,
    telegram_chat_id: str | None = None,
) -> dict[str, Any]:
    normalized_phone_number = normalize_phone_number(phone_number)
    if not normalized_phone_number:
        raise ValueError("Phone number is required.")
    client_id = str(uuid.uuid4())
    normalized_business_name = _normalize_business_name(business_name)
    normalized_name = _normalize_name(name)
    default_prompt = (
        f"You are the AI sales assistant for {normalized_business_name}. "
        "Answer clearly, stay helpful, and try to collect the visitor's name and phone number "
        "when it is natural and relevant."
    )
    execute(
        """
        INSERT INTO clients (
            phone_number,
            client_id,
            name,
            business_name,
            m_pin_hash,
            email,
            telegram_chat_id,
            system_prompt,
            subscription_status,
            widget_color,
            widget_welcome_msg,
            tone,
            guardrails
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'trial', '#007bff', ?, 'professional', ?)
        """,
        (
            normalized_phone_number,
            client_id,
            normalized_name,
            normalized_business_name,
            m_pin_hash,
            _normalize_text(email, max_length=255),
            _normalize_text(telegram_chat_id, max_length=100),
            default_prompt,
            f"Hi, welcome to {normalized_business_name}. How can I help you today?",
            "Do not fabricate pricing, policies, or competitor claims.",
        ),
    )
    return get_client_by_phone_number(normalized_phone_number)


def get_client_by_phone_number(phone_number: str) -> dict[str, Any] | None:
    normalized = normalize_phone_number(phone_number)
    if not normalized:
        return None
    return fetch_one("SELECT * FROM clients WHERE phone_number = ?", (normalized,))


def get_client_by_id(client_id: str) -> dict[str, Any] | None:
    return fetch_one("SELECT * FROM clients WHERE client_id = ?", (client_id,))


def get_client_by_email(email: str | None) -> dict[str, Any] | None:
    candidate = _normalize_text(email, max_length=255)
    if not candidate:
        return None
    return fetch_one("SELECT * FROM clients WHERE email = ?", (candidate,))


def find_client_by_phone(phone: str | None) -> dict[str, Any] | None:
    if not phone:
        return None
    return get_client_by_phone_number(phone)


def get_system_prompt(client_id: str) -> str:
    client = get_client_by_id(client_id)
    if not client:
        return "You are a helpful AI assistant."
    return client["system_prompt"]


def update_client_profile(
    client_id: str,
    business_name: str,
    phone: str | None,
    telegram_chat_id: str | None,
) -> dict[str, Any] | None:
    current_client = get_client_by_id(client_id)
    if not current_client:
        return None
    normalized_phone = normalize_phone_number(phone) or current_client["phone_number"]
    execute(
        """
        UPDATE clients
        SET business_name = ?, phone_number = ?, telegram_chat_id = ?
        WHERE client_id = ?
        """,
        (
            _normalize_business_name(business_name),
            normalized_phone,
            _normalize_text(telegram_chat_id, max_length=100),
            client_id,
        ),
    )
    return get_client_by_id(client_id)


def update_persona_settings(
    client_id: str,
    system_prompt: str,
    tone: str | None,
    guardrails: str | None,
) -> dict[str, Any] | None:
    execute(
        """
        UPDATE clients
        SET system_prompt = ?, tone = ?, guardrails = ?
        WHERE client_id = ?
        """,
        (
            sanitize_text(system_prompt, max_length=4000) or "You are a helpful AI assistant.",
            _normalize_tone(tone),
            _normalize_text(guardrails, max_length=1000),
            client_id,
        ),
    )
    return get_client_by_id(client_id)


def update_widget_settings(
    client_id: str,
    widget_color: str,
    widget_welcome_msg: str | None,
) -> dict[str, Any] | None:
    execute(
        """
        UPDATE clients
        SET widget_color = ?, widget_welcome_msg = ?
        WHERE client_id = ?
        """,
        (
            _normalize_widget_color(widget_color),
            _normalize_text(widget_welcome_msg, max_length=300),
            client_id,
        ),
    )
    return get_client_by_id(client_id)


def update_crm_webhook(client_id: str, crm_webhook_url: str | None) -> dict[str, Any] | None:
    execute(
        "UPDATE clients SET crm_webhook_url = ? WHERE client_id = ?",
        ((crm_webhook_url or "").strip() or None, client_id),
    )
    return get_client_by_id(client_id)


def update_subscription_status(client_id: str, subscription_status: str) -> dict[str, Any] | None:
    execute(
        "UPDATE clients SET subscription_status = ? WHERE client_id = ?",
        (sanitize_text(subscription_status, max_length=50) or "trial", client_id),
    )
    return get_client_by_id(client_id)


def list_client_leads(client_id: str) -> list[dict[str, Any]]:
    return fetch_all(
        "SELECT * FROM leads WHERE client_id = ? ORDER BY datetime(created_at) DESC",
        (client_id,),
    )


def count_client_leads(client_id: str) -> int:
    row = fetch_one("SELECT COUNT(*) AS total FROM leads WHERE client_id = ?", (client_id,))
    return int(row["total"]) if row and row.get("total") is not None else 0


def record_knowledge_source(client_id: str, source_type: str, source_label: str) -> dict[str, Any] | None:
    normalized_type = sanitize_text(source_type, max_length=50) or "manual"
    normalized_label = sanitize_text(source_label, max_length=500) or "manual-entry"
    source_id = str(uuid.uuid4())
    execute(
        """
        INSERT INTO knowledge_sources (id, client_id, source_type, source_label)
        VALUES (?, ?, ?, ?)
        """,
        (source_id, client_id, normalized_type, normalized_label),
    )
    return fetch_one("SELECT * FROM knowledge_sources WHERE id = ?", (source_id,))


def count_knowledge_sources(client_id: str) -> int:
    row = fetch_one("SELECT COUNT(*) AS total FROM knowledge_sources WHERE client_id = ?", (client_id,))
    return int(row["total"]) if row and row.get("total") is not None else 0


def list_lead_counts_for_last_7_days(client_id: str) -> list[dict[str, Any]]:
    rows = fetch_all(
        """
        SELECT DATE(created_at) AS day, COUNT(*) AS total
        FROM leads
        WHERE client_id = ? AND DATE(created_at) >= DATE('now', '-6 day')
        GROUP BY DATE(created_at)
        ORDER BY DATE(created_at) ASC
        """,
        (client_id,),
    )
    totals = {row["day"]: int(row["total"]) for row in rows}
    series: list[dict[str, Any]] = []
    date_rows = fetch_all(
        """
        WITH RECURSIVE dates(day) AS (
            SELECT DATE('now', '-6 day')
            UNION ALL
            SELECT DATE(day, '+1 day') FROM dates WHERE day < DATE('now')
        )
        SELECT day FROM dates
        """
    )
    for row in date_rows:
        day = row["day"]
        series.append({"day": day, "total": totals.get(day, 0)})
    return series


def get_lead_by_session(client_id: str, session_id: str) -> dict[str, Any] | None:
    return fetch_one(
        "SELECT * FROM leads WHERE client_id = ? AND session_id = ?",
        (client_id, session_id),
    )


def save_lead(
    client_id: str,
    session_id: str,
    user_name: str | None,
    user_phone: str | None,
    chat_history_dump: list[dict[str, Any]],
) -> dict[str, Any] | None:
    lead_id = str(uuid.uuid4())
    execute(
        """
        INSERT INTO leads (id, client_id, session_id, user_name, user_phone, chat_history_dump)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(client_id, session_id) DO UPDATE SET
            user_name = excluded.user_name,
            user_phone = excluded.user_phone,
            chat_history_dump = excluded.chat_history_dump
        """,
        (
            lead_id,
            client_id,
            session_id,
            (user_name or "").strip() or None,
            (user_phone or "").strip() or None,
            json.dumps(chat_history_dump, ensure_ascii=True),
        ),
    )
    return get_lead_by_session(client_id, session_id)


async def close_database_resources() -> None:
    return None
