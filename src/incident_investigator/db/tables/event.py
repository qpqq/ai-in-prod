"""Журнал внешних решений и их неизменяемых результатов."""

from sqlalchemy import JSON, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column

from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus

from . import Base, enum_type


class Event(Base):
    """Одна запись на event_id, в том числе для неподходящего по состоянию события."""

    __tablename__ = 'events'

    id: Mapped[str] = mapped_column(primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey('jobs.id'), index=True)
    type: Mapped[EventType] = mapped_column(enum_type(EventType))
    payload: Mapped[dict[str, str]] = mapped_column(JSON)
    received_at: Mapped[float]

    # Дубль получает первоначальный ответ, даже если отчёт уже опубликован.
    outcome: Mapped[EventOutcome] = mapped_column(enum_type(EventOutcome))
    status: Mapped[JobStatus] = mapped_column(enum_type(JobStatus))

    # Только принятое одобрение содержит внутренний отчёт и публичное сообщение.
    report: Mapped[dict[str, object] | None] = mapped_column(JSON)
