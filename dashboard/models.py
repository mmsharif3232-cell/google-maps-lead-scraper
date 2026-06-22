"""Pydantic models shared across the dashboard."""
from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


class JobCreate(BaseModel):
    client_id: str = "default"
    list_name: str = "leads"
    query: str
    states: List[str] = Field(default_factory=list)
    total_limit: Optional[int] = None
    limit_per_state: int = 100
    country: str = "us"
    zoom: int = 12
    min_reviews: int = 0
    max_reviews: Optional[int] = None
    domains_only: bool = False
