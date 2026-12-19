"""Регистрация первого публичного сообщения об инциденте."""

import time
from dataclasses import asdict

from sqlalchemy.orm import Session, sessionmaker

from incident_investigator.db.managers.incident import IncidentManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.incident import Incident
from incident_investigator.schemas.notice import Notice


class PublicationConflict(Exception):
    """Ключ доставки уже закреплён за другим сообщением."""


class StatusPageService:
    """Получатель не имеет доступа к заявкам, решениям и очереди воркера."""

    def __init__(self, sessions: sessionmaker[Session]) -> None:
        """Получить фабрику сессий собственной базы сервиса статуса."""
        self.sessions = sessions

    def register(self, key: str, payload: object) -> tuple[int, bool]:
        """Вернуть номер инцидента и признак первой успешной записи."""
        if not key.strip():
            raise ValueError('Missing idempotency key')
        notice = Notice.parse(payload)

        # BEGIN IMMEDIATE сериализует две доставки с одним ключом даже в разных потоках.
        with transaction(self.sessions, write=True) as session:
            incidents = IncidentManager(session)
            existing = incidents.by_key(key)

            if existing is not None:
                if self._notice(existing) != notice:
                    raise PublicationConflict('Key belongs to another incident')
                return existing.id, False

            incident = Incident(key=key, created_at=time.time(), **asdict(notice))
            return incidents.add(incident), True

    def incidents(self) -> dict[str, object]:
        """Вернуть сообщения с присвоенными номерами и временем регистрации."""
        with transaction(self.sessions) as session:
            items = [
                {'incident_id': row.id, 'created_at': row.created_at, **asdict(self._notice(row))}
                for row in IncidentManager(session).all()
            ]

        return {'count': len(items), 'incidents': items}

    @staticmethod
    def _notice(row: Incident) -> Notice:
        """Выделить только поля публичного сообщения, исключая ключ доставки."""
        return Notice(row.component, row.status, row.title, row.message)
