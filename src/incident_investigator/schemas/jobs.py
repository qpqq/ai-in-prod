"""Снимки заявки и решения инженера, доступные после закрытия сессии."""

from dataclasses import dataclass

from .alert import Alert
from .enums import AttemptStatus, EventOutcome, EventType, JobStatus, ModelMode, StepName, StepStatus
from .investigation import Draft
from .notice import Notice


@dataclass(frozen=True)
class EventReceipt:
    """Результат приёма события с состоянием на момент первой доставки."""

    event_id: str
    job_id: int
    type: EventType
    payload: dict[str, str]
    received_at: float
    outcome: EventOutcome
    status: JobStatus


@dataclass(frozen=True)
class AttemptDetails:
    """История конкретного вызова без копирования его входных данных."""

    number: int
    status: AttemptStatus
    started_at: float
    lease_until: float | None
    finished_at: float | None
    retry_at: float | None
    error: str | None
    mode: ModelMode | None
    model: str | None
    event_id: str | None
    publication_key: str | None


@dataclass(frozen=True)
class StepDetails:
    """Сохранённый результат имеет собственный JSON-формат для каждого вида шага."""

    step_id: int
    name: StepName
    status: StepStatus
    attempts: int
    history: list[AttemptDetails]
    queued_at: float
    finished_at: float | None
    result: dict[str, object] | None


@dataclass(frozen=True)
class JobDetails:
    """Текущее состояние расследования и история в одном снимке."""

    job_id: int
    tenant_id: str
    alert: Alert
    status: JobStatus
    created_at: float
    deadline: float
    priority: int
    max_attempts: int
    steps: list[StepDetails]
    events: list[EventReceipt]

    # Согласование и публикация появляются на разных этапах.
    draft: Draft | None
    notice: Notice | None
    approval_id: str | None
    final_report: dict[str, object] | None
    incident_id: int | None
