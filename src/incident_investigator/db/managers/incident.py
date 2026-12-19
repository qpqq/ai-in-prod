"""Запись инцидентов в отдельной базе сервиса статуса."""

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.orm import Session

from incident_investigator.db.tables.incident import Incident


class IncidentManager:
    """Реестр полученных инцидентов для проверки повторной доставки."""

    def __init__(self, session: Session) -> None:
        """Использовать транзакцию сервиса статуса."""
        self.session = session

    def by_key(self, key: str) -> Incident | None:
        """Найти запись предыдущей доставки, включая доставку без подтверждения."""
        return self.session.scalar(select(Incident).filter_by(key=key))

    def add(self, incident: Incident) -> int:
        """Получить присвоенный SQLite номер до отправки ответа."""
        self.session.add(incident)
        self.session.flush()
        return incident.id

    def all(self) -> Sequence[Incident]:
        """Вернуть записи стенда в порядке регистрации."""
        return self.session.scalars(select(Incident).order_by(Incident.id)).all()
