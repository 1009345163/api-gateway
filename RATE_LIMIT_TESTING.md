# Gateway rate-limit demo

Start Eureka, Redis, `Local-Test02` (port 8082), and `Local-Gateway` (port 8088). Call the gateway URLs below; each route forwards to the matching `/ratelimit/{strategy}` test endpoint in `Local-Test02`.

| Strategy | Gateway endpoint | Demo policy |
|---|---|---|
| Fixed window | `/api/ratelimit/fixed-window` | 5 requests per aligned 10-second window |
| Sliding window | `/api/ratelimit/sliding-window` | 5 requests in the preceding 10 seconds |
| Leaky bucket | `/api/ratelimit/leaky-bucket` | Capacity 5; drains 1 request every 2 seconds |
| Concurrency | `/api/ratelimit/concurrency` | At most 2 in-flight requests per client IP |
| Local token bucket | `/api/ratelimit/local-token-bucket` | Capacity 5; refills 1 token every 2 seconds |
| Tiered | `/api/ratelimit/tiered` | 3 requests per user and 20 total per 10-second window |

Allowed responses return `200` and include `X-RateLimit-Strategy`. Rejected responses return `429` with the same header. For quick burst tests in PowerShell, run six requests to a five-request endpoint:

```powershell
1..6 | ForEach-Object {
  curl.exe -s -o NUL -w "%{http_code}`n" http://localhost:8088/api/ratelimit/fixed-window
}
```

Repeat with `sliding-window`, `leaky-bucket`, and `local-token-bucket`. The first five requests should succeed and the sixth should be rejected. Wait for the relevant window/refill interval before repeating.

For tiered limits, send four requests with the same `X-User-Id` (the fourth should return `429`), then change the header and send another:

```powershell
curl.exe -i -H "X-User-Id: user-a" http://localhost:8088/api/ratelimit/tiered
```

For concurrency, issue three requests in parallel with a five-second backend delay. Two should return `200` and the other `429`:

```powershell
$jobs = 1..3 | ForEach-Object {
  Start-Job -ScriptBlock {
    try {
      (Invoke-WebRequest -UseBasicParsing "http://localhost:8088/api/ratelimit/concurrency?delayMs=5000").StatusCode
    } catch {
      [int]$_.Exception.Response.StatusCode
    }
  }
}
$jobs | Wait-Job | Receive-Job
```

The six demo strategies keep their counters in the gateway process and are keyed by client IP (tiered limits additionally use `X-User-Id`). They are for behavior demonstrations, not coordinated multi-instance production quotas. The existing `/hello` and Local-Test02 API route retains the Redis-backed Spring Cloud Gateway token bucket.
