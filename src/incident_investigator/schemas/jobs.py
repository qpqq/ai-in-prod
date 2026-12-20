"""Состояние заявки вместе с историей выполнения и решениями инженера."""

from dataclasses import dataclass

from .alert import Alert
from .events import EventReceipt
from .execution import JobStatus, StepDetails
from .investigation import Draft
from .notice import Notice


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
