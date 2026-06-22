"""Vercel/uvicorn entry point — re-exports the FastAPI app."""
from dashboard.app import app

__all__ = ["app"]
