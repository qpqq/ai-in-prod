"""Заявка на расследование с неизменяемым снимком входных данных."""

from sqlalchemy import JSON, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from incident_investigator.schemas.execution import JobStatus

from . import Base, enum_type


class Job(Base):
    """Ключ повторной подачи имеет смысл только в пределах одной команды."""

    __tablename__ = 'jobs'
    __table_args__ = (UniqueConstraint('tenant_id', 'request_key'),)

    id: Mapped[int] = mapped_column(primary_key=True)
    tenant_id: Mapped[str]
    request_key: Mapped[str]
    alert: Mapped[dict[str, str]] = mapped_column(JSON)
    status: Mapped[JobStatus] = mapped_column(enum_type(JobStatus))

    # Время в секундах Unix. Храним и исходный лимит, чтобы при повторе
    # сравнить параметры заявки без пересчёта абсолютного дедлайна.
    created_at: Mapped[float]
    deadline: Mapped[float]
    timeout_seconds: Mapped[int]
    priority: Mapped[int]
    max_attempts: Mapped[int]
