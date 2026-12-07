from typing import Any, Optional
import uuid

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import AdminAuditLog
from app.security import AuthenticatedUser


async def record_admin_audit(
    session: AsyncSession,
    admin: AuthenticatedUser,
    action: str,
    resource_type: str,
    resource_id: Optional[str] = None,
    target_tenant_id: Optional[uuid.UUID] = None,
    details: Optional[dict[str, Any]] = None,
    request: Optional[Request] = None,
) -> None:
    """Persist an immutable audit entry for every platform admin read/write inspection."""
    ip_address = None
    if request and request.client:
        ip_address = request.client.host

    entry = AdminAuditLog(
        admin_user_id=admin.id,
        admin_email=admin.email,
        action=action,
        resource_type=resource_type,
        resource_id=resource_id,
        target_tenant_id=target_tenant_id,
        details=details or {},
        ip_address=ip_address,
    )
    session.add(entry)
