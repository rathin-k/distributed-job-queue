from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_DELAY_SECONDS = 30 * 24 * 3600  # 30 days


class JobCreate(BaseModel):
    type: str
    payload: dict = Field(default_factory=dict)
    priority: Literal["high", "normal", "low"] = "normal"
    # Run later: either wait N seconds, or run at a specific time (not both).
    delay_seconds: float | None = Field(default=None, ge=0, le=MAX_DELAY_SECONDS)
    run_at: datetime | None = None

    @model_validator(mode="after")
    def _only_one_schedule(self):
        if self.delay_seconds is not None and self.run_at is not None:
            raise ValueError("use either delay_seconds or run_at, not both")
        return self


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    type: str
    status: str
    priority: str
    attempts: int
    payload: dict
    run_at: datetime | None = None
    idempotency_key: str | None = None
    result: dict | None = None
    error: str | None = None
    created_at: datetime
    updated_at: datetime
