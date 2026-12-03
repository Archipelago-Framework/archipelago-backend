from datetime import datetime
from typing import Annotated, Any, Literal

from archipelago import AttractorConfig, Config
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

Status = Literal["queued", "running", "clustering", "done", "failed", "cancelling", "cancelled"]
Phase = Literal["runner", "clustering", "internal"]

PROGRESS_STATUSES: list[Status] = ["queued", "running", "clustering"]
FINISHED_STATUSES: list[Status] = ["done", "failed", "cancelled"]

RunName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100, pattern=r"^[^\x00]+$")]


class RunAttractorConfig(AttractorConfig):
    enabled: Literal[True] = True

    @field_validator("enabled", mode="before")
    @classmethod
    def _enable_legacy_config(cls, value: Any) -> Any:
        # Older clients and queued jobs may still send a false flag.
        return True if value is False else value


class RunClusteringConfig(Config):
    attractors: RunAttractorConfig = Field(default_factory=RunAttractorConfig)


class CreateRun(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_name: RunName
    preset: str
    run_settings: dict[str, Any]
    stream: bool = False
    clustering: RunClusteringConfig


class RenameRun(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_name: RunName


class RunError(BaseModel):
    phase: Phase
    message: str


class RunStatus(BaseModel):
    run_id: str
    run_name: str
    status: Status
    stream: bool
    preset: str
    run_settings: dict[str, Any]
    clustering: Config
    error: RunError | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class RunPage(BaseModel):
    runs: list[RunStatus]
    next_cursor: str | None
