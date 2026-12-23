"""Конфигурация общей очереди заявок."""

from sqlalchemy.orm import Mapped, mapped_column

from . import Base


class QueueLimits(Base):
    """Единственная запись задаёт одинаковые лимиты всем работающим процессам."""

    __tablename__ = 'queue_limits'

    id: Mapped[int] = mapped_column(primary_key=True)
    max_jobs: Mapped[int]
    max_running: Mapped[int]
    per_tenant: Mapped[int]
