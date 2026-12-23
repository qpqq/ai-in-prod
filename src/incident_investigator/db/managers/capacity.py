"""Чтение и сохранение ограничений очереди."""

from sqlalchemy.orm import Session

from incident_investigator.db.tables.capacity import QueueLimits
from incident_investigator.schemas.capacity import Limits

QUEUE_ID = 1


class CapacityManager:
    """Хранить общую конфигурацию независимо от времени запуска воркера."""

    def __init__(self, session: Session) -> None:
        """Использовать транзакцию выдачи, приёма или настройки."""
        self.session = session

    def limits(self) -> Limits:
        """Поддержать базы, в которых лимиты ещё не настраивали."""
        row = self.session.get(QueueLimits, QUEUE_ID)
        if row is None:
            return Limits()
        return Limits(row.max_jobs, row.max_running, row.per_tenant)

    def save(self, limits: Limits) -> None:
        """Заменить все три значения одновременно."""
        self.session.merge(
            QueueLimits(
                id=QUEUE_ID, max_jobs=limits.max_jobs, max_running=limits.max_running, per_tenant=limits.per_tenant
            )
        )
