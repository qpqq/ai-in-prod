"""Запись и выборка шагов из очереди."""

from collections.abc import Sequence

from sqlalchemy import and_, func, or_, select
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

    def first_queued(
        self,
        now: float,
        *names: StepName,
        after_tenant: str | None = None,
        excluded: Sequence[str] = (),
        only_expired: bool = False,
    ) -> tuple[Job, Step] | None:
        """Найти готовый шаг в общей очереди или у следующей команды после указанной."""
        # После паузы повтор занимает место по времени готовности. Исходный queued_at
        # остаётся в истории для измерения полного времени жизни шага.
        ready_at = func.coalesce(Attempt.retry_at, Step.queued_at)
        expired = Job.deadline <= now
        statement = (
            select(Job, Step)
            .join(Step)
            .outerjoin(Attempt, and_(Attempt.step_id == Step.id, Attempt.number == Step.attempts))
            .where(Job.status == JobStatus.QUEUED, Step.status == StepStatus.QUEUED, or_(expired, ready_at <= now))
            .order_by(expired.desc())
        )
        # Дедлайн обрабатывается даже при полном занятии всех слотов.
        if only_expired:
            statement = statement.where(expired)
        elif excluded:
            statement = statement.where(or_(expired, Job.tenant_id.not_in(excluded)))

        if names:
            statement = statement.where(Step.name.in_(names))

        if after_tenant is not None:
            # Сначала берём команды правее курсора. При переходе через конец
            # диапазона снова начинаем с наименьшего tenant_id.
            statement = statement.order_by(Job.tenant_id <= after_tenant, Job.tenant_id)

        row = self.session.execute(statement.order_by(ready_at, Step.id).limit(1)).first()
        return (row[0], row[1]) if row is not None else None

    def latest(self, job_id: int) -> Step | None:
        """Получить последний поставленный шаг без загрузки всей истории наблюдений."""
        return self.session.scalar(select(Step).filter_by(job_id=job_id).order_by(Step.id.desc()).limit(1))
