"""Общая позиция воркеров в циклическом обходе команд."""

from sqlalchemy.orm import Mapped, mapped_column

from incident_investigator.schemas.scheduling import SchedulingPolicy

from . import Base, enum_type


class SchedulerCursor(Base):
    """Последняя команда, получившая шаг по данной политике."""

    __tablename__ = 'scheduler_cursors'

    policy: Mapped[SchedulingPolicy] = mapped_column(enum_type(SchedulingPolicy), primary_key=True)
    tenant_id: Mapped[str]
