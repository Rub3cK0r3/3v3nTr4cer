from typing import Any

from pydantic import BaseModel


class PipelineEventIn(BaseModel):
    id: str | None = None
    app_name: str | None = None
    type: str
    payload: dict[str, Any]
    severity: str | None = None
    timestamp: int | None = None
    resource: str | None = None
    referrer: str | None = None


class HealthResponse(BaseModel):
    status: str