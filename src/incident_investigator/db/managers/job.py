"""Поиск и сохранение заявок в сессии сервиса."""

from sqlalchemy import select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.job import Job
from incident_investigator.schemas.execution import JobStatus


class JobManager:
    """Доступ к заявкам по внутреннему номеру и ключу клиента."""

    def __init__(self, session: Session) -> None:
        """Использовать транзакцию вызывающего сервиса."""
        self.session = session

    def get(self, job_id: int) -> Job | None:
        """Найти заявку по номеру."""
        return self.session.get(Job, job_id)

    def by_key(self, tenant_id: str, request_key: str) -> Job | None:
        """Найти предыдущую подачу этой команды независимо от статуса."""
        return self.session.scalar(select(Job).filter_by(tenant_id=tenant_id, request_key=request_key))

    def add(self, job: Job) -> int:
        """Получить номер новой заявки для записи первого шага до коммита."""
        self.session.add(job)
        self.session.flush()
        return job.id

    def expired_waiter(self, now: float) -> Job | None:
        """Выбрать одно просроченное согласование, у которого нет шага в очереди."""
        query = (
            select(Job)
            .where(Job.status == JobStatus.WAITING_EVENT, Job.deadline <= now)
            .order_by(Job.deadline, Job.id)
            .limit(1)
        )
        return self.session.scalar(query)
