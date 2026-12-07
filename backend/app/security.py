from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import secrets
from typing import Optional
import uuid

import bcrypt
from fastapi import Depends, Header, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from sqlalchemy import select, update

from app.config import get_settings
from app.database import open_rls_session
from app.models import ApiKey, Tenant, User

bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class AuthenticatedUser:
    id: uuid.UUID
    email: str
    full_name: str
    role: str
    tenant_id: Optional[uuid.UUID]
    tenant_name: Optional[str]
    tenant_slug: Optional[str]
    tenant_plan: Optional[str]
    tenant_status: Optional[str]
    monthly_quota_events: Optional[int]


@dataclass(frozen=True)
class AuthenticatedApiKey:
    api_key_id: uuid.UUID
    tenant_id: uuid.UUID
    tenant_slug: str
    key_prefix: str


def hash_password(password: str) -> str:
    salt = bcrypt.gensalt(rounds=12)
    return bcrypt.hashpw(password.encode("utf-8"), salt).decode("utf-8")


def verify_password(password: str, password_hash: str) -> bool:
    try:
        return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))
    except Exception:
        return False


def generate_api_key_secret() -> tuple[str, str, str]:
    """Generate a new API key tuple: (raw_secret, key_prefix, sha256_hash)."""
    token = secrets.token_urlsafe(32)
    raw_secret = f"mf_live_{token}"
    key_prefix = raw_secret[:16]
    key_hash = hash_api_key(raw_secret)
    return raw_secret, key_prefix, key_hash


def hash_api_key(raw_secret: str) -> str:
    return hashlib.sha256(raw_secret.encode("utf-8")).hexdigest()


def create_access_token(user: User) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    exp = now + timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {
        "sub": str(user.id),
        "email": user.email,
        "role": user.role,
        "tenant_id": str(user.tenant_id) if user.tenant_id else None,
        "type": "dashboard_session",
        "iat": int(now.timestamp()),
        "exp": int(exp.timestamp()),
    }
    return jwt.encode(payload, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)


def decode_access_token(token: str) -> dict:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session token has expired",
        )
    except jwt.InvalidTokenError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token",
        )

    if payload.get("type") != "dashboard_session":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token type for dashboard session",
        )
    return payload


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> AuthenticatedUser:
    if not credentials or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required",
        )

    payload = decode_access_token(credentials.credentials)
    try:
        user_id = uuid.UUID(payload["sub"])
    except (KeyError, ValueError):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Malformed authentication token",
        )

    async with open_rls_session(role="auth_lookup") as session:
        user_result = await session.execute(select(User).where(User.id == user_id))
        user = user_result.scalar_one_or_none()
        if not user or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User account is inactive or does not exist",
            )

        tenant: Optional[Tenant] = None
        if user.role == "tenant_user":
            if user.tenant_id is None:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Tenant user has no assigned tenant",
                )
            t_res = await session.execute(select(Tenant).where(Tenant.id == user.tenant_id))
            tenant = t_res.scalar_one_or_none()
            if not tenant or tenant.status == "archived":
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Associated tenant account is unavailable",
                )
        elif user.role == "platform_admin":
            if user.tenant_id is not None:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Platform admin account configuration is invalid",
                )
        else:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Unsupported role",
            )

        return AuthenticatedUser(
            id=user.id,
            email=user.email,
            full_name=user.full_name,
            role=user.role,
            tenant_id=user.tenant_id,
            tenant_name=tenant.name if tenant else None,
            tenant_slug=tenant.slug if tenant else None,
            tenant_plan=tenant.plan if tenant else None,
            tenant_status=tenant.status if tenant else None,
            monthly_quota_events=tenant.monthly_quota_events if tenant else None,
        )


async def require_platform_admin(
    user: AuthenticatedUser = Depends(get_current_user),
) -> AuthenticatedUser:
    if user.role != "platform_admin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Platform administrator authorization required",
        )
    return user


async def require_tenant_user(
    request: Request,
    user: AuthenticatedUser = Depends(get_current_user),
) -> AuthenticatedUser:
    if user.role != "tenant_user" or user.tenant_id is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Tenant user authorization required",
        )

    # Reject any attempt to override tenant context via query params, path params, or headers.
    supplied_tenant_id = (
        request.query_params.get("tenant_id")
        or request.headers.get("x-tenant-id")
        or request.path_params.get("tenant_id")
    )
    if supplied_tenant_id is not None and supplied_tenant_id != str(user.tenant_id):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cross-tenant access denied: tenant context cannot be overridden",
        )

    return user


def assert_no_cross_tenant_body_override(
    body_tenant_id: Optional[str | uuid.UUID],
    user: AuthenticatedUser,
) -> None:
    """Explicitly reject payloads attempting to target another tenant."""
    if body_tenant_id is not None and str(body_tenant_id) != str(user.tenant_id):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cross-tenant access denied: request body tenant_id mismatch",
        )


async def authenticate_api_key(
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
) -> AuthenticatedApiKey:
    """Authenticate machine-to-machine ingestion requests using X-API-Key only."""
    if not x_api_key or not x_api_key.startswith("mf_live_"):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Valid X-API-Key header required for event ingestion",
        )

    key_hash = hash_api_key(x_api_key.strip())
    async with open_rls_session(role="ingest_auth") as session:
        result = await session.execute(
            select(ApiKey, Tenant)
            .join(Tenant, Tenant.id == ApiKey.tenant_id)
            .where(ApiKey.key_hash == key_hash)
        )
        row = result.first()
        if not row:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid API key",
            )
        api_key, tenant = row
        if api_key.is_revoked:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="API key has been revoked",
            )
        if tenant.status != "active":
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Tenant account is {tenant.status}",
            )

        now = datetime.now(timezone.utc)
        needs_last_used_update = (
            api_key.last_used_at is None
            or (now - api_key.last_used_at).total_seconds() >= 30
        )
        auth_key = AuthenticatedApiKey(
            api_key_id=api_key.id,
            tenant_id=tenant.id,
            tenant_slug=tenant.slug,
            key_prefix=api_key.key_prefix,
        )

    # Debounced last_used_at update avoids write-lock contention under concurrent ingestion
    if needs_last_used_update:
        async with open_rls_session(role="ingest_worker", tenant_id=auth_key.tenant_id) as session:
            await session.execute(
                update(ApiKey)
                .where(ApiKey.id == auth_key.api_key_id)
                .values(last_used_at=datetime.now(timezone.utc))
            )

    return auth_key
