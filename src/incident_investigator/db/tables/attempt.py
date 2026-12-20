"""История запусков шага. Старые попытки сохраняются после повторной выдачи."""

from sqlalchemy import ForeignKey, Index
from sqlalchemy.orm import Mapped, mapped_column

from incident_investigator.schemas.execution import AttemptStatus
from incident_investigator.schemas.investigation import ModelMode

from . import Base, enum_type


class Attempt(Base):
    """Номер уникален внутри шага и служит для проверки запоздалого результата."""

    __tablename__ = 'attempts'
    __table_args__ = (Index('ix_attempts_expiry', 'status', 'lease_until'),)

    step_id: Mapped[int] = mapped_column(ForeignKey('steps.id'), primary_key=True)
    number: Mapped[int] = mapped_column(primary_key=True)
    status: Mapped[AttemptStatus] = mapped_column(enum_type(AttemptStatus))
    started_at: Mapped[float]
    lease_until: Mapped[float | None]
    finished_at: Mapped[float | None]
    retry_at: Mapped[float | None]
    error: Mapped[str | None]

    # Если процесс упал на первом решении, сохранённого ответа модели ещё нет.
    mode: Mapped[ModelMode | None] = mapped_column(enum_type(ModelMode))
    model: Mapped[str | None]
    event_id: Mapped[str | None]
    publication_key: Mapped[str | None]
