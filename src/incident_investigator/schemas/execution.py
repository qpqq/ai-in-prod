"""Состояния выполнения заявки и история запусков её шагов."""

from dataclasses import dataclass
from enum import StrEnum

from .investigation import ModelMode


class JobStatus(StrEnum):
    """Состояние всего расследования, включая ожидание решения инженера."""

    QUEUED = 'QUEUED'
    RUNNING = 'RUNNING'
    WAITING_EVENT = 'WAITING_EVENT'
    SUCCEEDED = 'SUCCEEDED'
    REJECTED = 'REJECTED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    TIMED_OUT = 'TIMED_OUT'

    @property
    def terminal(self) -> bool:
        """После завершения заявки новые события могут только пополнить журнал."""
        return self in (self.SUCCEEDED, self.REJECTED, self.FAILED, self.CANCELLED, self.TIMED_OUT)


class StepName(StrEnum):
    """Вид работы, по которому воркер выбирает обработчик."""

    PREPARE = 'prepare'
    INVESTIGATE = 'investigate'
    READ = 'read'
    PUBLISH = 'publish'


class StepStatus(StrEnum):
    """Результат отдельного шага не определяет итог всей задачи."""

    QUEUED = 'QUEUED'
    RUNNING = 'RUNNING'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    TIMED_OUT = 'TIMED_OUT'


class AttemptStatus(StrEnum):
    """Исход одного запуска. EXPIRED оставляет исход внешнего вызова неизвестным."""

    RUNNING = 'RUNNING'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    EXPIRED = 'EXPIRED'
    CANCELLED = 'CANCELLED'
    TIMED_OUT = 'TIMED_OUT'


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
