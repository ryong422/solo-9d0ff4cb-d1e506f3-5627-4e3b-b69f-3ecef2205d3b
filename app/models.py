"""HTTP request/response models (Pydantic v2)."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

STATUS_LITERAL = Literal["queued", "running", "completed", "expired"]

# Job and node identifiers are opaque strings; restricting the alphabet keeps
# URLs and logs readable without forbidding useful separators.
IDENTIFIER_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"

JobIdentifier = Annotated[str, Field(pattern=IDENTIFIER_PATTERN)]

MAX_DURATION_SECONDS = 365 * 24 * 60 * 60


class NodeConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    node_id: str = Field(pattern=IDENTIFIER_PATTERN)
    capacity: int = Field(ge=1, le=1_000_000)


class NodeView(BaseModel):
    node_id: str
    capacity: int
    used_slots: int
    free_slots: int
    running_jobs: int


class JobSubmitRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "job_id": "comp-001",
                    "required_slots": 2,
                    "max_duration_seconds": 30,
                    "depends_on": ["plate-001"],
                }
            ]
        },
    )

    job_id: str = Field(pattern=IDENTIFIER_PATTERN)
    required_slots: int = Field(ge=1, le=1_000_000)
    max_duration_seconds: float = Field(gt=0, le=MAX_DURATION_SECONDS)
    depends_on: list[JobIdentifier] = Field(
        default_factory=list,
        description=(
            "Job ids that must reach status 'completed' before this job may "
            "be dispatched. They may reference jobs in the same batch or "
            "jobs that already exist."
        ),
    )


class JobBatchRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "jobs": [
                        {
                            "job_id": "sim-001",
                            "required_slots": 2,
                            "max_duration_seconds": 20,
                        },
                        {
                            "job_id": "render-001",
                            "required_slots": 2,
                            "max_duration_seconds": 10,
                            "depends_on": ["sim-001"],
                        },
                        {
                            "job_id": "comp-001",
                            "required_slots": 2,
                            "max_duration_seconds": 10,
                            "depends_on": ["render-001"],
                        },
                    ]
                }
            ]
        },
    )

    jobs: list[JobSubmitRequest] = Field(
        min_length=1,
        max_length=1000,
        description=(
            "Submitted atomically: an unknown prerequisite, duplicate id, or "
            "dependency cycle rejects the entire batch."
        ),
    )


class JobView(BaseModel):
    job_id: str
    required_slots: int
    max_duration_seconds: float
    status: STATUS_LITERAL
    queue_position: int | None
    submitted_at: str
    assigned_node: str | None
    started_at: str | None
    lease_expires_at: str | None
    ended_at: str | None
    remaining_seconds: float | None
    depends_on: list[str] = Field(default_factory=list)
    dependency_blocked_reason: Literal[
        "waiting_for_prerequisites", "prerequisite_expired"
    ] | None = None
    waiting_on: list[str] = Field(default_factory=list)


class JobBatchResponse(BaseModel):
    jobs: list[JobView]


class HeadEstimate(BaseModel):
    head: JobView | None
    earliest_start_at: str | None
    earliest_start_in_seconds: float | None
    blocked_reason: Literal[
        "waiting_for_free_slots",
        "insufficient_capacity",
        "no_nodes_configured",
        "waiting_for_prerequisites",
        "prerequisite_expired",
    ] | None


class QueueView(HeadEstimate):
    jobs: list[JobView]


class SchedulerEvent(BaseModel):
    type: Literal["dispatched", "expired"]
    job_id: str
    node_id: str | None
    slots: int
    at: str | None
    lease_expires_at: str | None


class TickResponse(BaseModel):
    events: list[SchedulerEvent]


class ErrorResponse(BaseModel):
    detail: str
