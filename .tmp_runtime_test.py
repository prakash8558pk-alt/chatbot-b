import asyncio
import json
import uuid
from collections import defaultdict

import database
import chat_memory
import security

# Force local DB fallback for runtime tests.
database.TURSO_DATABASE_URL = ""
database.TURSO_AUTH_TOKEN = ""
database.REMOTE_CLIENT = None

class FakeRedis:
    def __init__(self):
        self.values = {}
        self.hashes = defaultdict(dict)
        self.lists = defaultdict(list)
        self.sets = defaultdict(set)
        self.counters = defaultdict(int)

    async def lrange(self, key, start, end):
        items = self.lists.get(key, [])
        if end == -1:
            end = len(items) - 1
        return items[start : end + 1] if items else []

    async def rpush(self, key, value):
        self.lists[key].append(value)

    async def ltrim(self, key, start, end):
        items = self.lists.get(key, [])
        if end < 0:
            end = len(items) + end
        self.lists[key] = items[start : end + 1] if items else []

    async def hset(self, key, mapping):
        self.hashes[key].update(mapping)

    async def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def sadd(self, key, value):
        self.sets[key].add(value)

    async def srem(self, key, value):
        self.sets[key].discard(value)

    async def smembers(self, key):
        return list(self.sets.get(key, set()))

    async def set(self, key, value):
        self.values[key] = value

    async def get(self, key):
        return self.values.get(key)

    async def setex(self, key, ttl_seconds, value):
        self.values[key] = value

    async def delete(self, *keys):
        for key in keys:
            self.values.pop(key, None)
            self.hashes.pop(key, None)
            self.lists.pop(key, None)
            self.sets.pop(key, None)
            self.counters.pop(key, None)

    async def incr(self, key):
        self.counters[key] += 1
        return self.counters[key]

    async def expire(self, key, seconds):
        return True

    async def aclose(self):
        return None

fake_redis = FakeRedis()
chat_memory.redis = fake_redis
security.redis = fake_redis

from fastapi.testclient import TestClient
import main as main_module
import ai_engine
from chat_memory import get_human_mode, redis
from database import get_client_by_phone_number

results = []

def ok(name, detail=""):
    results.append((True, name, detail))

def fail(name, detail=""):
    results.append((False, name, detail))


def receive_until(ws, predicate, max_messages=16):
    seen = []
    for _ in range(max_messages):
        payload = ws.receive_json()
        seen.append(payload)
        if predicate(payload):
            return payload, seen
    raise AssertionError(f"Expected websocket payload not seen. Collected={seen}")


async def db_check(phone):
    return await get_client_by_phone_number(phone)

with TestClient(main_module.app) as client:
    phone = "+91" + str(uuid.uuid4().int)[:10]
    register_payload = {
        "phone_number": phone,
        "business_name": "Runtime Debug Co",
        "name": "Prakash User",
        "m_pin": "123456",
    }

    register_response = client.post("/api/auth/register", json=register_payload)
    assert register_response.status_code == 200, register_response.text
    register_data = register_response.json()
    token = register_data["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    ok("register", f"client_id={register_data['client_id']}")

    db_client = asyncio.run(db_check(phone))
    assert db_client is not None
    assert db_client["phone_number"] == phone
    assert db_client["business_name"] == "Runtime Debug Co"
    assert db_client["name"] == "Prakash User"
    assert db_client.get("m_pin_hash")
    ok("database client row", "phone, business_name, name, and m_pin_hash saved")

    me_response = client.get("/api/auth/me", headers=headers)
    assert me_response.status_code == 200, me_response.text
    me_data = me_response.json()
    client_id = me_data["client_id"]
    ok("login/auth me", f"client_id={client_id}")

    widget_settings_response = client.put(
        "/api/client/widget-settings",
        headers=headers,
        json={
            "widget_color": "#0ea5e9",
            "widget_welcome_msg": "Hello from runtime test",
        },
    )
    assert widget_settings_response.status_code == 200, widget_settings_response.text
    public_widget_response = client.get(f"/api/public/widget/{client_id}")
    assert public_widget_response.status_code == 200, public_widget_response.text
    public_widget = public_widget_response.json()
    assert public_widget["primary_color"] == "#0ea5e9"
    assert public_widget["widget_welcome_msg"] == "Hello from runtime test"
    ok("widget public config", f"color={public_widget['primary_color']}, welcome ok")

    original_generate = main_module.generate_ai_reply

    async def fake_generate_ai_reply(client_id: str, session_id: str, user_message: str, page_url: str | None = None):
        return {"reply": f"AI reply: {user_message}", "lead_captured": False}

    main_module.generate_ai_reply = fake_generate_ai_reply
    try:
        session_id = "runtime-session-" + str(uuid.uuid4())
        with client.websocket_connect(f"/ws/admin/{client_id}?token={token}") as admin_ws:
            receive_until(admin_ws, lambda p: p.get("type") == "system")
            with client.websocket_connect(f"/ws/chat/{client_id}/{session_id}") as widget_ws:
                widget_connected = receive_until(widget_ws, lambda p: p.get("type") == "system")[0]
                assert widget_connected["content"] == "Connected to AI agent."
                receive_until(admin_ws, lambda p: p.get("type") == "system" and p.get("sessionId") == session_id)

                widget_ws.send_text(json.dumps({"type": "page_view", "pageUrl": "https://trainingai.in/pricing"}))
                widget_ws.send_text(json.dumps({"type": "message", "message": "hello pricing", "pageUrl": "https://trainingai.in/pricing"}))

                assistant_payload = receive_until(widget_ws, lambda p: p.get("type") == "assistant")[0]
                assert assistant_payload["content"] == "AI reply: hello pricing"
                ok("widget receives assistant reply", assistant_payload["content"])

                visitor_payload, _ = receive_until(admin_ws, lambda p: p.get("type") == "visitor_message" and p.get("sessionId") == session_id)
                assistant_mirror, _ = receive_until(admin_ws, lambda p: p.get("type") == "assistant_message" and p.get("sessionId") == session_id)
                assert visitor_payload["content"] == "hello pricing"
                assert assistant_mirror["content"] == "AI reply: hello pricing"
                ok("admin mirror realtime sync", "visitor and assistant messages received")

                session_list_payload = receive_until(admin_ws, lambda p: p.get("type") == "session_list" and any(item.get("session_id") == session_id for item in p.get("sessions", [])), max_messages=10)[0]
                target = next((item for item in session_list_payload.get("sessions", []) if item.get("session_id") == session_id), None)
                if target is not None and target.get("client_ip"):
                    detail = f"page={target.get('current_page')} ip={target.get('client_ip')} redis={'on' if redis is not None else 'off'}"
                    ok("session metadata in admin stream", detail)
                else:
                    fail("session metadata in admin stream", f"bad target={target}")
    finally:
        main_module.generate_ai_reply = original_generate

    session_human = "runtime-human-" + str(uuid.uuid4())
    takeover_response = client.post(
        "/api/client/live-chat/takeover",
        headers=headers,
        json={"session_id": session_human},
    )
    assert takeover_response.status_code == 200, takeover_response.text
    assert asyncio.run(get_human_mode(session_human)) is True

    main_module.generate_ai_reply = fake_generate_ai_reply
    try:
        with client.websocket_connect(f"/ws/chat/{client_id}/{session_human}") as widget_ws:
            receive_until(widget_ws, lambda p: p.get("type") == "system")
            widget_ws.send_text(json.dumps({"type": "message", "message": "resume ai now", "pageUrl": "https://trainingai.in"}))
            assistant_payload = receive_until(widget_ws, lambda p: p.get("type") == "assistant")[0]
            assert assistant_payload["content"] == "AI reply: resume ai now"
        assert asyncio.run(get_human_mode(session_human)) is False
        ok("stale human_mode recovery", "AI resumed after takeover state with no admin connected")
    finally:
        main_module.generate_ai_reply = original_generate

    original_creator = ai_engine._create_chat_completion
    async def timeout_creator(**kwargs):
        raise asyncio.TimeoutError()

    ai_engine._create_chat_completion = timeout_creator
    try:
        fallback_result = asyncio.run(
            ai_engine.generate_ai_reply(
                client_id=client_id,
                session_id="runtime-fallback-" + str(uuid.uuid4()),
                user_message="test fallback",
                page_url="https://trainingai.in/contact",
            )
        )
        assert "too long" in fallback_result["reply"].lower() or "trouble responding" in fallback_result["reply"].lower()
        ok("AI timeout fallback", fallback_result["reply"])
    finally:
        ai_engine._create_chat_completion = original_creator

print("RUNTIME_TEST_RESULTS")
for passed, name, detail in results:
    status = "PASS" if passed else "FAIL"
    print(f"[{status}] {name}: {detail}")

failed = [item for item in results if not item[0]]
if failed:
    raise SystemExit(1)
