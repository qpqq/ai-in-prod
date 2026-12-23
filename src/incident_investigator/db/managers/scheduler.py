"""Чтение и запись позиции планировщика в транзакции выдачи шага."""

from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.orm import Session

from incident_investigator.db.tables.scheduler import SchedulerCursor
from incident_investigator.schemas.scheduling import SchedulingPolicy


class SchedulerManager:
    """Сохранить общий порядок выдачи между процессами."""

    def __init__(self, session: Session) -> None:
        """Использовать сессию текущей операции планирования."""
        self.session = session

    def last_tenant(self, policy: SchedulingPolicy) -> str | None:
        """До первой выдачи в базе нет позиции для этой политики."""
        cursor = self.session.get(SchedulerCursor, policy)
        return cursor.tenant_id if cursor else None

    def advance(self, policy: SchedulingPolicy, tenant_id: str) -> None:
        """Создать или обновить позицию вместе с началом попытки."""
        # Позиция уже прочитана под блокировкой. Повторный SELECT перед записью не нужен.
        statement = insert(SchedulerCursor).values(policy=policy, tenant_id=tenant_id)
        self.session.execute(statement.on_conflict_do_update(index_elements=['policy'], set_={'tenant_id': tenant_id}))
