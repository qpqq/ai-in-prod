"""Очередь и сохранённые результаты шагов расследования."""

from sqlalchemy import JSON, ForeignKey, Index
from sqlalchemy.orm import Mapped, mapped_column

from incident_investigator.schemas.execution import StepName, StepStatus

from . import Base, enum_type


class Step(Base):
    """Строка остаётся в истории задачи после завершения шага."""

    __tablename__ = 'steps'
    __table_args__ = (Index('ix_steps_ready', 'status', 'name', 'id'),)

    id: Mapped[int] = mapped_column(primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey('jobs.id'), index=True)
    name: Mapped[StepName] = mapped_column(enum_type(StepName))
    status: Mapped[StepStatus] = mapped_column(enum_type(StepStatus))
    queued_at: Mapped[float]
    finished_at: Mapped[float | None]
    attempts: Mapped[int] = mapped_column(default=0)
    result: Mapped[dict[str, object] | None] = mapped_column(JSON)
