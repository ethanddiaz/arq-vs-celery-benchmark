from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import DateTime, Integer, JSON, String, Text, Uuid, create_engine, event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from app.config import settings


def utcnow() -> datetime:
    """Return current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """Declarative base for SQLAlchemy 2.0 ORM models."""


class Task(Base):
    """Unified benchmark execution record tracked across FastAPI, ARQ, and Celery."""

    __tablename__ = "tasks"

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    engine: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    workload_type: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    steps: Mapped[int] = mapped_column(Integer, nullable=False, default=10)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="PENDING", index=True)
    progress: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utcnow,
    )
    enqueued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


def _configure_sqlite_wal(dbapi_conn: Any, _connection_record: Any) -> None:
    cursor = dbapi_conn.cursor()
    cursor.execute("PRAGMA journal_mode=WAL;")
    cursor.execute("PRAGMA synchronous=NORMAL;")
    cursor.execute("PRAGMA busy_timeout=30000;")
    cursor.close()


def build_async_engine(database_url: str | None = None) -> AsyncEngine:
    url = database_url or settings.effective_database_url
    if url.startswith("sqlite"):
        eng = create_async_engine(
            url,
            connect_args={"check_same_thread": False, "timeout": 30},
            future=True,
        )
        event.listen(eng.sync_engine, "connect", _configure_sqlite_wal)
        return eng
    return create_async_engine(
        url,
        pool_pre_ping=True,
        pool_size=25,
        max_overflow=35,
        future=True,
    )


def build_sync_engine(database_url_sync: str | None = None):
    url = database_url_sync or settings.effective_database_url_sync
    if url.startswith("sqlite"):
        eng = create_engine(
            url,
            connect_args={"check_same_thread": False, "timeout": 30},
            future=True,
        )
        event.listen(eng, "connect", _configure_sqlite_wal)
        return eng
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=15,
        max_overflow=25,
        future=True,
    )


async_engine: AsyncEngine = build_async_engine()
AsyncSessionLocal = async_sessionmaker(
    bind=async_engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)

sync_engine = build_sync_engine()
SyncSessionLocal = sessionmaker(
    bind=sync_engine,
    class_=Session,
    expire_on_commit=False,
    autoflush=False,
)


async def init_db(target_engine: AsyncEngine | None = None) -> None:
    """Create database schema safely across concurrent container startups."""
    eng = target_engine or async_engine
    async with eng.begin() as conn:
        if eng.dialect.name == "postgresql":
            await conn.execute(text("SELECT pg_advisory_xact_lock(7283910)"))
        await conn.run_sync(Base.metadata.create_all)


def init_db_sync(target_engine=None) -> None:
    """Synchronous schema initialization helper for standalone workers/tests."""
    eng = target_engine or sync_engine
    with eng.begin() as conn:
        if eng.dialect.name == "postgresql":
            conn.execute(text("SELECT pg_advisory_xact_lock(7283910)"))
        Base.metadata.create_all(bind=conn)


async def get_async_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency yielding an async SQLAlchemy session."""
    async with AsyncSessionLocal() as session:
        yield session
