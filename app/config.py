from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_PG_ASYNC = "postgresql+asyncpg://benchmark:benchmark@localhost:5432/benchmark_db"
DEFAULT_PG_SYNC = "postgresql+psycopg2://benchmark:benchmark@localhost:5432/benchmark_db"


class Settings(BaseSettings):
    """Centralized configuration for API, Redis Broker/PubSub, PostgreSQL, and Workers."""

    APP_NAME: str = "ARQ vs Celery Real-Time Benchmark"
    APP_VERSION: str = "1.0.0"

    REDIS_URL: str = "redis://localhost:6379/0"
    DATABASE_URL: str = DEFAULT_PG_ASYNC
    DATABASE_URL_SYNC: str = DEFAULT_PG_SYNC

    # Optional standalone fallback mode (used only when explicitly enabled for zero-infra testing/demos)
    EMBEDDED_MODE: bool = False
    ARQ_MAX_JOBS: int = 100
    CELERY_CONCURRENCY: int = 4

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def effective_database_url(self) -> str:
        if self.EMBEDDED_MODE and self.DATABASE_URL == DEFAULT_PG_ASYNC:
            db_path = (BASE_DIR / "benchmark_embedded.db").as_posix()
            return f"sqlite+aiosqlite:///{db_path}"
        return self.DATABASE_URL

    @property
    def effective_database_url_sync(self) -> str:
        if self.EMBEDDED_MODE and self.DATABASE_URL_SYNC == DEFAULT_PG_SYNC:
            db_path = (BASE_DIR / "benchmark_embedded.db").as_posix()
            return f"sqlite:///{db_path}"
        return self.DATABASE_URL_SYNC


settings = Settings()
