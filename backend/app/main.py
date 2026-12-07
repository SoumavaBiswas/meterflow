from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import func, select, text

from app.config import get_settings
from app.database import AdminMigrationSessionLocal, init_schema_and_rls
from app.kafka_service import kafka_service
from app.models import User
from app.routers import admin, auth, ingest, tenant
from app.seed import seed_database

logging.basicConfig(level=logging.INFO)


async def _auto_seed_dev_if_empty() -> None:
    """Ensure `docker compose up` works in one command on an empty local dev database."""
    if get_settings().APP_ENV != "development":
        return
    async with AdminMigrationSessionLocal() as session:
        await session.execute(text("SELECT pg_advisory_lock(987654322)"))
        try:
            user_count = int(
                (await session.execute(select(func.count(User.id)))).scalar_one()
            )
            await session.commit()
            if user_count == 0:
                await seed_database()
        finally:
            await session.execute(text("SELECT pg_advisory_unlock(987654322)"))
            await session.commit()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_schema_and_rls()
    await _auto_seed_dev_if_empty()
    await kafka_service.start()
    try:
        yield
    finally:
        await kafka_service.stop()


settings = get_settings()
app = FastAPI(
    title=settings.PROJECT_NAME,
    version="1.0.0",
    description="Multi-tenant usage metering & event ingestion platform with RBAC and PostgreSQL RLS",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth.router)
app.include_router(ingest.router)
app.include_router(tenant.router)
app.include_router(admin.router)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok", "service": "meterflow-api"}
