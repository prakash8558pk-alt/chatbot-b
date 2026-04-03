import asyncio
import time
from typing import Any


class InMemoryRedis:
    def __init__(self) -> None:
        self._store: dict[str, tuple[str, Any, float | None]] = {}
        self._lock = asyncio.Lock()

    def _purge_if_expired(self, key: str) -> None:
        item = self._store.get(key)
        if item is None:
            return
        _, _, expires_at = item
        if expires_at is not None and expires_at <= time.time():
            self._store.pop(key, None)

    def _expiry(self, seconds: int | None) -> float | None:
        if not seconds or int(seconds) <= 0:
            return None
        return time.time() + int(seconds)

    async def get(self, key: str) -> Any:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "string":
                return None
            return item[1]

    async def set(
        self,
        key: str,
        value: Any,
        ex: int | None = None,
        nx: bool = False,
        px: int | None = None,
    ) -> bool:
        async with self._lock:
            self._purge_if_expired(key)
            if nx and key in self._store:
                return False
            ttl_seconds = ex
            if px and int(px) > 0:
                ttl_seconds = max(int(px) / 1000, 0)
            self._store[key] = ("string", "" if value is None else str(value), self._expiry(ttl_seconds))
            return True

    async def setex(self, key: str, ttl_seconds: int, value: Any) -> bool:
        return await self.set(key, value, ex=ttl_seconds)

    async def expire(self, key: str, ttl_seconds: int) -> bool:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None:
                return False
            item_type, value, _ = item
            self._store[key] = (item_type, value, self._expiry(ttl_seconds))
            return True

    async def delete(self, *keys: str) -> int:
        async with self._lock:
            deleted = 0
            for key in keys:
                self._purge_if_expired(key)
                if key in self._store:
                    self._store.pop(key, None)
                    deleted += 1
            return deleted

    async def hset(
        self,
        key: str,
        *,
        values: dict[str, Any] | None = None,
        field: str | None = None,
        value: Any = None,
    ) -> int:
        payload = dict(values or {})
        if field is not None:
            payload[field] = value
        if not payload:
            return 0
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "hash":
                current: dict[str, str] = {}
                expires_at = None
            else:
                current = dict(item[1])
                expires_at = item[2]
            for current_field, current_value in payload.items():
                current[str(current_field)] = "" if current_value is None else str(current_value)
            self._store[key] = ("hash", current, expires_at)
            return len(payload)

    async def hget(self, key: str, field: str) -> Any:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "hash":
                return None
            return item[1].get(str(field))

    async def hgetall(self, key: str) -> dict[str, Any]:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "hash":
                return {}
            return dict(item[1])

    async def sadd(self, key: str, *members: Any) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "set":
                current: set[str] = set()
                expires_at = None
            else:
                current = set(item[1])
                expires_at = item[2]
            before = len(current)
            current.update("" if member is None else str(member) for member in members)
            self._store[key] = ("set", current, expires_at)
            return len(current) - before

    async def smembers(self, key: str) -> list[str]:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "set":
                return []
            return list(item[1])

    async def srem(self, key: str, *members: Any) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "set":
                return 0
            current = set(item[1])
            before = len(current)
            for member in members:
                current.discard("" if member is None else str(member))
            self._store[key] = ("set", current, item[2])
            return before - len(current)

    async def scard(self, key: str) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "set":
                return 0
            return len(item[1])

    async def rpush(self, key: str, *items: Any) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "list":
                current: list[str] = []
                expires_at = None
            else:
                current = list(item[1])
                expires_at = item[2]
            current.extend("" if value is None else str(value) for value in items)
            self._store[key] = ("list", current, expires_at)
            return len(current)

    async def ltrim(self, key: str, start: int, stop: int) -> bool:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "list":
                return False
            current = list(item[1])
            length = len(current)
            resolved_start = start if start >= 0 else max(length + start, 0)
            resolved_stop = stop if stop >= 0 else length + stop
            resolved_stop = min(resolved_stop, length - 1)
            if resolved_start > resolved_stop or length == 0:
                trimmed: list[str] = []
            else:
                trimmed = current[resolved_start : resolved_stop + 1]
            self._store[key] = ("list", trimmed, item[2])
            return True

    async def lrange(self, key: str, start: int, stop: int) -> list[str]:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "list":
                return []
            current = list(item[1])
            length = len(current)
            resolved_start = start if start >= 0 else max(length + start, 0)
            if stop == -1:
                resolved_stop = length - 1
            else:
                resolved_stop = stop if stop >= 0 else length + stop
            resolved_stop = min(resolved_stop, length - 1)
            if resolved_start > resolved_stop or length == 0:
                return []
            return current[resolved_start : resolved_stop + 1]

    async def lpop(self, key: str) -> str | None:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "list":
                return None
            current = list(item[1])
            if not current:
                return None
            first_item = current.pop(0)
            self._store[key] = ("list", current, item[2])
            return first_item

    async def llen(self, key: str) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "list":
                return 0
            return len(item[1])

    async def zadd(self, key: str, mapping: dict[str, int | float]) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            if item is None or item[0] != "zset":
                current: dict[str, float] = {}
                expires_at = None
            else:
                current = dict(item[1])
                expires_at = item[2]
            before = len(current)
            for member, score in mapping.items():
                current[str(member)] = float(score)
            self._store[key] = ("zset", current, expires_at)
            return max(len(current) - before, 0)

    async def incr(self, key: str) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            current = 0
            expires_at = None
            if item is not None and item[0] == "string":
                current = int(str(item[1] or "0"))
                expires_at = item[2]
            current += 1
            self._store[key] = ("string", str(current), expires_at)
            return current

    async def decr(self, key: str) -> int:
        async with self._lock:
            self._purge_if_expired(key)
            item = self._store.get(key)
            current = 0
            expires_at = None
            if item is not None and item[0] == "string":
                current = int(str(item[1] or "0"))
                expires_at = item[2]
            current -= 1
            self._store[key] = ("string", str(current), expires_at)
            return current

    async def aclose(self) -> None:
        return None

    async def close(self) -> None:
        return None
