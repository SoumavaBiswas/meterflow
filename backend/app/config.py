from functools import lru_cache
from typing import List
import os
import secrets
from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    APP_ENV: str = "development"
    PROJECT_NAME: str = "MeterFlow"

    DATABASE_URL: str = (
        "postgresql+asyncpg://meterflow_app:dev_app_password_change_me@localhost:5435/meterflow"
    )
    ADMIN_MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://meterflow_owner:dev_owner_password_change_me@localhost:5435/meterflow"
    )

    JWT_SECRET_KEY: str = os.environ.get(
        "JWT_SECRET_KEY",
        "dev-only-jwt-secret-key-replace-in-production-32chars",
    )
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 480

    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9094"
    KAFKA_EVENTS_TOPIC: str = "meterflow.usage.events"
    KAFKA_DLQ_TOPIC: str = "meterflow.usage.dlq"
    KAFKA_CONSUMER_GROUP: str = "meterflow-persister-group"
    KAFKA_ENABLED: bool = True

    CORS_ORIGINS: str = "http://localhost:5173,http://localhost:3100"

    @field_validator("JWT_SECRET_KEY")
    @classmethod
    def validate_jwt_secret(cls, v: str, info) -> str:
        app_env = info.data.get("APP_ENV", "development")
        if app_env == "production" and (not v or "dev-only" in v or len(v) < 32):
            raise ValueError(
                "Production requires a strong JWT_SECRET_KEY (>= 32 chars) via environment."
            )
        if not v:
            return secrets.token_urlsafe(48)
        return v

    @property
    def cors_origins_list(self) -> List[str]:
        return [o.strip() for o in self.CORS_ORIGINS.split(",") if o.strip()]


PLAN_DEFAULT_QUOTAS = {
    "free": 10_000,
    "starter": 100_000,
    "pro": 1_000_000,
    "enterprise": 10_000_000,
}


@lru_cache
def get_settings() -> Settings:
    return Settings()
