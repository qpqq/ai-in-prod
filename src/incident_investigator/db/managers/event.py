"""Чтение и запись журнала согласований в сессии сервиса."""

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.event import Event
from incident_investigator.schemas.events import EventOutcome, EventType


class EventManager:
    """Доступ к входящим событиям и сохранённому отчёту."""

    def __init__(self, session: Session) -> None:
        """Присоединиться к транзакции обработки решения."""
        self.session = session

    def get(self, event_id: str) -> Event | None:
        """Найти первичную доставку по глобальному идентификатору."""
        return self.session.get(Event, event_id)

    def add(self, event: Event) -> None:
        """Записать решение вместе с изменениями заявки в общей транзакции."""
        self.session.add(event)

    def for_job(self, job_id: int) -> Sequence[Event]:
        """Вернуть решения для отображения в истории расследования."""
        query = select(Event).filter_by(job_id=job_id).order_by(Event.received_at, Event.id)
        return self.session.scalars(query).all()

    def approval(self, job_id: int) -> Event | None:
        """Получить единственное принятое одобрение с финальным текстом."""
        query = select(Event).filter_by(job_id=job_id, type=EventType.APPROVE, outcome=EventOutcome.ACCEPTED)
        return self.session.scalars(query).one_or_none()
