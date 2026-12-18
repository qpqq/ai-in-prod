"""Запись и выборка шагов из очереди."""

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.enums import JobStatus, StepName, StepStatus


class StepManager:
    """Доступ к очереди и результатам шагов в рамках общей сессии."""

    def __init__(self, session: Session) -> None:
        """Сохранить сессию вызывающего сервиса."""
        self.session = session

    def add(self, step: Step) -> None:
        """Включить шаг в текущую транзакцию."""
        self.session.add(step)

    def for_job(self, job_id: int) -> Sequence[Step]:
        """Вернуть историю шагов в порядке постановки в очередь."""
        return self.session.scalars(select(Step).filter_by(job_id=job_id).order_by(Step.id)).all()

    def first_queued(self, name: StepName) -> tuple[Job, Step] | None:
        """Найти первый доступный шаг указанного вида вместе с заявкой."""
        statement = (
            select(Job, Step)
            .join(Step)
            .where(Job.status == JobStatus.QUEUED, Step.status == StepStatus.QUEUED, Step.name == name)
            .order_by(Step.id)
            .limit(1)
        )
        row = self.session.execute(statement).first()
        return (row[0], row[1]) if row is not None else None
