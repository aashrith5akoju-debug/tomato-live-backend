from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://tomato:tomato@postgres:5432/tomato"
    redis_url: str = "redis://redis:6379/0"
    jwt_secret: str = "dev_secret_key_change_me"
    jwt_algorithm: str = "HS256"
    jwt_expiry_hours: int = 24
    enable_eval_hook: bool = True
    webhook_secret: str = "whsec_aiopen_r2_test"
    gemini_api_key: str | None = None
    gemini_model: str = "gemini-2.5-flash"
    rate_limit_per_min: int = 600
    run_embedded_worker: bool = False

    @field_validator("database_url", mode="before")
    @classmethod
    def _normalize_database_url(cls, value: object) -> object:
        if isinstance(value, str):
            if value.startswith("postgres://"):
                return "postgresql+asyncpg://" + value[len("postgres://"):]
            if value.startswith("postgresql://"):
                return "postgresql+asyncpg://" + value[len("postgresql://"):]
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
