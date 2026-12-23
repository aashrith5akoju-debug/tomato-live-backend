from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings
from app.errors import AppError

VALID_ROLES = frozenset({"customer", "restaurant", "rider", "admin"})

_bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class AuthenticatedActor:
    id: str
    role: str


def create_access_token(
    actor_id: str,
    role: str,
    expires_delta: timedelta | None = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = datetime.now(timezone.utc)
    expire = now + (expires_delta or timedelta(hours=settings.jwt_expiry_hours))
    payload = {
        "sub": actor_id,
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int(expire.timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> AuthenticatedActor:
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(
            status_code=401,
            code="TOKEN_EXPIRED",
            message="Authentication token has expired",
        ) from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(
            status_code=401,
            code="INVALID_TOKEN",
            message="Invalid authentication token",
        ) from exc

    sub = payload.get("sub")
    role = payload.get("role")
    if not sub or not isinstance(sub, str) or role not in VALID_ROLES:
        raise AppError(
            status_code=401,
            code="INVALID_TOKEN",
            message="Token is missing required actor claims",
        )
    return AuthenticatedActor(id=sub, role=role)


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
) -> AuthenticatedActor:
    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise AppError(
            status_code=401,
            code="UNAUTHORIZED",
            message="Missing or invalid Authorization Bearer header",
        )
    return decode_access_token(credentials.credentials)


def require_role(*allowed_roles: str) -> Callable[..., AuthenticatedActor]:
    allowed = frozenset(allowed_roles)

    async def _dependency(
        actor: AuthenticatedActor = Depends(get_current_actor),
    ) -> AuthenticatedActor:
        if allowed and actor.role not in allowed:
            raise AppError(
                status_code=403,
                code="FORBIDDEN",
                message=f"Role '{actor.role}' is not permitted to perform this action",
                details={"role": actor.role, "allowed_roles": sorted(allowed)},
            )
        return actor

    return _dependency
