"""
In-memory sliding-window rate limiter.

Tracks request timestamps per user in a deque.
On each request, evicts entries older than the window, then checks count.

In production: replace deque with Redis sorted sets (ZADD/ZREMRANGEBYSCORE/ZCARD)
so the limiter works across multiple API server instances.

Interview talking point:
  "This in-memory limiter works for a single instance.
   For horizontal scaling I'd use Redis ZADD with timestamps as scores,
   ZREMRANGEBYSCORE to evict old entries, and ZCARD to count — all atomic."
"""

import time
from collections import defaultdict, deque
from fastapi import HTTPException, status
from auth import RATE_LIMITS


# { username: deque of timestamps }
_request_log: dict[str, deque] = defaultdict(deque)


def check_rate_limit(username: str, tier: str):
    limit      = RATE_LIMITS.get(tier, RATE_LIMITS["free"])
    max_rps    = limit["jobs_per_minute"]
    window_sec = 60.0
    now        = time.monotonic()

    dq = _request_log[username]

    # Evict timestamps outside the sliding window
    while dq and now - dq[0] > window_sec:
        dq.popleft()

    if len(dq) >= max_rps:
        retry_after = int(window_sec - (now - dq[0])) + 1
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Rate limit exceeded. Tier '{tier}' allows {max_rps} jobs/min. "
                   f"Retry after {retry_after}s.",
            headers={"Retry-After": str(retry_after)},
        )

    dq.append(now)
