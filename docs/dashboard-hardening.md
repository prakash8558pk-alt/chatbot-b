# Dashboard Hardening Notes

## Redis cache policy

- Every dashboard-related Redis key must have a strict TTL.
- Dashboard summary cache keys must expire in `60` seconds.
- Store only the lightweight aggregated dashboard summary JSON object in Redis.
- Never store raw lead arrays, full chat payloads, or long historical lists in Redis cache values.

## Distributed lock policy

- Use a short-lived distributed lock for dashboard cache rebuilds:
  - `SET <lock-key> <token> NX PX 5000`
- Lock TTL must stay short to avoid deadlocks and memory leaks.
- If the lock cannot be acquired, poll the cache briefly and fall back safely.

## Redis eviction

- Configure the Redis instance with the `allkeys-lru` eviction policy.
- This ensures hot dashboard keys survive better under memory pressure while stale keys are evicted first.

## Cloudflare

- Enable managed WAF rules.
- Apply rate limiting to:
  - `/api/auth/*`
  - `/api/client/dashboard-overview`
- Enable bot protection for dashboard APIs.
- Set dashboard APIs to bypass CDN cache.
- Keep static assets aggressively cached at the edge.

## Render

- Keep dashboard request paths light: Redis read first, Turso summary-row fallback second.
- Run web and worker processes separately.
- Monitor for:
  - `401` spikes
  - `429` spikes
  - slow queries
  - dashboard cache misses

## Turso

- Dashboard reads should come from `dashboard_summary`, not live aggregate scans.
- Keep only a small recent-leads snapshot in the summary row.
- Ensure Turso region placement stays close to the Render region.
