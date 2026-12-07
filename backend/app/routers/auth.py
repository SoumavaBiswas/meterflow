from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select

from app.database import open_rls_session
from app.models import Tenant, User
from app.schemas import LoginRequest, LoginResponse, UserProfile
from app.security import (
    AuthenticatedUser,
    create_access_token,
    get_current_user,
    verify_password,
)

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


@router.post("/login", response_model=LoginResponse)
async def login(payload: LoginRequest) -> LoginResponse:
    email_norm = payload.email.strip().lower()
    async with open_rls_session(role="auth_lookup") as session:
        result = await session.execute(select(User).where(User.email == email_norm))
        user = result.scalar_one_or_none()
        if not user or not verify_password(payload.password, user.password_hash):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid email or password",
            )
        if not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="User account is disabled",
            )

        tenant = None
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
                    detail="Tenant account is archived or unavailable",
                )

        token = create_access_token(user)
        return LoginResponse(
            access_token=token,
            user=UserProfile(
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
            ),
        )


@router.get("/me", response_model=UserProfile)
async def get_me(user: AuthenticatedUser = Depends(get_current_user)) -> UserProfile:
    return UserProfile(
        id=user.id,
        email=user.email,
        full_name=user.full_name,
        role=user.role,
        tenant_id=user.tenant_id,
        tenant_name=user.tenant_name,
        tenant_slug=user.tenant_slug,
        tenant_plan=user.tenant_plan,
        tenant_status=user.tenant_status,
        monthly_quota_events=user.monthly_quota_events,
    )


@router.post("/logout")
async def logout(user: AuthenticatedUser = Depends(get_current_user)) -> dict[str, str]:
    return {"status": "logged_out", "email": user.email}
