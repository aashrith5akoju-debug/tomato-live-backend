import re
import time
import uuid

import redis.asyncio as aioredis
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from app.auth import decode_access_token
from app.config import settings
from app.errors import AppError, error_response

WINDOW_SECONDS = 60

_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local current = redis.call('ZCARD', key)
if current >= limit then
    return {0, 0}
end

redis.call('ZADD', key, now, member)
redis.call('EXPIRE', key, window + 5)
local remaining = limit - current - 1
return {1, remaining}
"""

_LOCATION_PATH_RE = re.compile(r"^/api/riders/[^/]+/location/?$")
_EXEMPT_PREFIXES = ("/api/eval/", "/health", "/docs", "/redoc", "/openapi.json", "/dashboard", "/static")


def _route_group(path: str) -> str:
    parts = [p for p in path.split("/") if p]
    if len(parts) >= 2 and parts[0] == "api":
        return f"/api/{parts[1]}"
    return f"/{parts[0]}" if parts else "/"


def _should_skip_rate_limit(path: str) -> bool:
    if path.startswith(_EXEMPT_PREFIXES):
        return True
    if _LOCATION_PATH_RE.match(path):
        return True
    return False


async def check_sliding_window_rate_limit(
    redis_client: aioredis.Redis,
    *,
    subject: str,
    route_group: str,
    limit: int,
    window_seconds: int = WINDOW_SECONDS,
) -> tuple[bool, int]:
    key = f"ratelimit:{route_group}:{subject}"
    now = time.time()
    member = f"{now:.6f}:{uuid.uuid4().hex[:8]}"
    res = await redis_client.eval(
        _SLIDING_WINDOW_LUA,
        1,
        key,
        f"{now:.6f}",
        str(window_seconds),
        str(limit),
        member,
    )
    allowed = int(res[0]) == 1
    remaining = int(res[1])
    return allowed, remaining


class SlidingWindowRateLimitMiddleware(BaseHTTPMiddleware):
    async def dispatch(
        self,
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        if settings.enable_eval_hook or _should_skip_rate_limit(request.url.path):
            return await call_next(request)

        redis_client: aioredis.Redis | None = getattr(request.app.state, "redis", None)
        if redis_client is None:
            return await call_next(request)

        subject = request.client.host if request.client else "unknown"
        auth_header = request.headers.get("authorization")
        if auth_header and auth_header.lower().startswith("bearer "):
            token = auth_header.split(" ", 1)[1].strip()
            try:
                actor = decode_access_token(token)
                subject = actor.id
            except AppError:
                pass

        limit = settings.rate_limit_per_min
        group = _route_group(request.url.path)
        allowed, remaining = await check_sliding_window_rate_limit(
            redis_client,
            subject=subject,
            route_group=group,
            limit=limit,
        )

        if not allowed:
            resp = error_response(
                status_code=429,
                code="RATE_LIMIT_EXCEEDED",
                message="Rate limit exceeded. Please retry later.",
                details={"limit": limit, "window_seconds": WINDOW_SECONDS},
            )
            resp.headers["X-RateLimit-Limit"] = str(limit)
            resp.headers["X-RateLimit-Remaining"] = "0"
            return resp

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
