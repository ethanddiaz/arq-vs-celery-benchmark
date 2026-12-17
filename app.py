"""Root FastAPI entrypoint alias supporting `uvicorn app:app` standalone execution."""

from app.main import app

__all__ = ["app"]
