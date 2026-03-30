from typing import Any


async def expire_keys(redis_client, *entries: tuple[str, int | None]) -> None:
    if redis_client is None:
        return
    for key, ttl_seconds in entries:
        if not key or not ttl_seconds or int(ttl_seconds) <= 0:
            continue
        await redis_client.expire(key, int(ttl_seconds))


async def set_string(redis_client, key: str, value: Any, *, ttl_seconds: int, nx: bool = False):
    if redis_client is None or not key:
        return None
    payload = "" if value is None else str(value)
    return await redis_client.set(key, payload, ex=int(ttl_seconds), nx=nx)


async def hset_many(redis_client, key: str, values: dict[str, Any], *, ttl_seconds: int | None = None) -> None:
    if redis_client is None or not key:
        return
    for field, value in values.items():
        await redis_client.hset(key, values={field: "" if value is None else str(value)})
    if ttl_seconds and int(ttl_seconds) > 0:
        await redis_client.expire(key, int(ttl_seconds))


async def add_set_members(redis_client, key: str, members: list[Any], *, ttl_seconds: int) -> None:
    if redis_client is None or not key or not members:
        return
    await redis_client.sadd(key, *members)
    await redis_client.expire(key, int(ttl_seconds))


async def push_list_items(
    redis_client,
    key: str,
    items: list[Any],
    *,
    ttl_seconds: int,
    max_length: int | None = None,
) -> None:
    if redis_client is None or not key or not items:
        return
    await redis_client.rpush(key, *items)
    if max_length and int(max_length) > 0:
        await redis_client.ltrim(key, -int(max_length), -1)
    await redis_client.expire(key, int(ttl_seconds))


async def add_sorted_members(redis_client, key: str, mapping: dict[str, int | float], *, ttl_seconds: int) -> None:
    if redis_client is None or not key or not mapping:
        return
    await redis_client.zadd(key, mapping)
    await redis_client.expire(key, int(ttl_seconds))


async def increment_counter(redis_client, key: str, *, ttl_seconds: int) -> int:
    if redis_client is None or not key:
        return 0
    created = await redis_client.set(key, "1", nx=True, ex=int(ttl_seconds))
    if created:
        return 1
    count = await redis_client.incr(key)
    await redis_client.expire(key, int(ttl_seconds))
    return int(count or 0)


async def decrement_counter(redis_client, key: str, *, ttl_seconds: int | None = None) -> int:
    if redis_client is None or not key:
        return 0
    next_count = await redis_client.decr(key)
    if ttl_seconds and int(next_count or 0) > 0:
        await redis_client.expire(key, int(ttl_seconds))
    return int(next_count or 0)
