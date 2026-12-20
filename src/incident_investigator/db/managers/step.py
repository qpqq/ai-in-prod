"""Запись и выборка шагов из очереди."""

from collections.abc import Sequence

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.attempt import Attempt
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.execution import JobStatus, StepName, StepStatus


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

    def get(self, step_id: int) -> Step | None:
        """Найти шаг для проверки актуальности попытки."""
        return self.session.get(Step, step_id)

    def first_queued(self, now: float, *names: StepName) -> tuple[Job, Step] | None:
        """Найти первый доступный шаг одного из указанных видов вместе с заявкой."""
        statement = (
            select(Job, Step)
            .join(Step)
            .outerjoin(Attempt, and_(Attempt.step_id == Step.id, Attempt.number == Step.attempts))
            .where(
                Job.status == JobStatus.QUEUED,
                Step.status == StepStatus.QUEUED,
                Step.name.in_(names),
                # Отложенный повтор не блокирует соседей. Дедлайн проверяем даже во время паузы.
                or_(Attempt.retry_at.is_(None), Attempt.retry_at <= now, Job.deadline <= now),
            )
            .order_by(Step.id)
            .limit(1)
        )
        row = self.session.execute(statement).first()
        return (row[0], row[1]) if row is not None else None

    def latest(self, job_id: int) -> Step | None:
        """Получить последний поставленный шаг без загрузки всей истории наблюдений."""
        return self.session.scalar(select(Step).filter_by(job_id=job_id).order_by(Step.id.desc()).limit(1))
