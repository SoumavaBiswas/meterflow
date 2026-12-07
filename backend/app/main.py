from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.database import init_schema_and_rls
from app.kafka_service import kafka_service
from app.routers import admin, auth, ingest, tenant

logging.basicConfig(level=logging.INFO)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_schema_and_rls()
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
