"""Внешние события и подтверждение их приёма."""

from dataclasses import dataclass
from enum import StrEnum

from .execution import JobStatus


class EventType(StrEnum):
    """Решения по черновику и отмена всей заявки."""

    APPROVE = 'approve'
    REJECT = 'reject'
    CANCEL = 'cancel'


class EventOutcome(StrEnum):
    """Результат приёма события сохраняется независимо от дальнейшей судьбы задачи."""

    ACCEPTED = 'accepted'
    WRONG_STATE = 'wrong_state'
    WRONG_APPROVAL = 'wrong_approval'
    EXPIRED = 'expired'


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
