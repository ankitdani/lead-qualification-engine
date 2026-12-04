from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Runtime connection: non-superuser role, subject to Row-Level Security.
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_secret@postgres:5432/imperion_leads"
    )
    # Schema owner: used only by Alembic (and test fixtures that seed tenants).
    MIGRATIONS_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    # Credentials for the application role created by the RLS migration.
    # Must match the user/password in DATABASE_URL.
    APP_DB_USER: str = "imperion_app"
    APP_DB_PASSWORD: str = "imperion_app_secret"

    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: str | None = None
    OPENAI_BASE_URL: str = "https://api.openai.com/v1"
    LLM_MODEL: str = "gpt-4o-mini"
    LLM_TIMEOUT_SECONDS: float = 10.0
    # Celery tasks run each job in a fresh event loop (asyncio.run), so pooled
    # asyncpg connections from an earlier loop can't be reused. Worker sets this.
    DB_USE_NULLPOOL: bool = False
    CRM_TIMEOUT_SECONDS: float = 10.0
    # Reconciliation sweep (Celery Beat)
    RECONCILE_INTERVAL_SECONDS: int = 60
    LEAD_STUCK_SLA_SECONDS: int = 300  # longer than the LLM retry window (~60s)
    DISPATCH_STUCK_SLA_SECONDS: int = 120  # longer than one CRM backoff step
    LOG_LEVEL: str = "INFO"


settings = Settings()
