"""Запросы к журналу попыток в транзакции воркера."""

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.attempt import Attempt
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepStatus


class AttemptManager:
    """История выполнения и поиск потерянных вызовов."""

    def __init__(self, session: Session) -> None:
        """Использовать сессию той же операции, что меняет шаг."""
        self.session = session

    def add(self, attempt: Attempt) -> None:
        """Записать начало попытки вместе с захватом шага."""
        self.session.add(attempt)

    def get(self, step_id: int, number: int) -> Attempt | None:
        """Найти конкретный запуск, даже если его уже сменил другой."""
        return self.session.get(Attempt, (step_id, number))

    def for_job(self, job_id: int) -> Sequence[Attempt]:
        """Загрузить историю всех шагов заявки одним запросом."""
        query = select(Attempt).join(Step).where(Step.job_id == job_id).order_by(Attempt.step_id, Attempt.number)
        return self.session.scalars(query).all()

    def expired(self, now: float) -> tuple[Job, Step, Attempt] | None:
        """Отобрать только действующую попытку шага с истёкшим сроком."""
        query = (
            select(Job, Step, Attempt)
            .select_from(Attempt)
            .join(Step, Step.id == Attempt.step_id)
            .join(Job, Job.id == Step.job_id)
            .where(
                Attempt.status == AttemptStatus.RUNNING,
                Attempt.lease_until <= now,
                Attempt.number == Step.attempts,
                Step.status == StepStatus.RUNNING,
                Job.status == JobStatus.RUNNING,
            )
            .order_by(Attempt.lease_until, Step.id)
            .limit(1)
        )
        row = self.session.execute(query).first()
        return (row[0], row[1], row[2]) if row else None

    def has_pending(self) -> bool:
        """Есть ли незаконченный вызов или отложенный повтор для режима drain."""
        query = (
            select(Attempt.step_id)
            .join(Step)
            .where(
                Step.attempts == Attempt.number,
                (Step.status == StepStatus.RUNNING)
                | ((Step.status == StepStatus.QUEUED) & Attempt.retry_at.is_not(None)),
            )
            .limit(1)
        )
        return self.session.scalar(query) is not None
