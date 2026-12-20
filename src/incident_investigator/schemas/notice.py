"""Общий контракт первого сообщения для пользователей платформы."""

import re
from dataclasses import dataclass
from enum import StrEnum

MAX_TITLE_CHARS = 100
MAX_MESSAGE_CHARS = 400

# Отсекаем явные технические детали и заявления о восстановлении. Смысл проверяет инженер.
UNSUITABLE = re.compile(
    r'[<>_/]|https?:|\b(?:[a-f0-9]{7,40}|S\d+|HTTP|SQLAlchemy|QueuePool|PostgreSQL|Redis|'
    r'database|deployment|rollback|resolved|identified|fixed|restored|recovered|monitoring)\b|-service\b',
    re.IGNORECASE,
)


class Component(StrEnum):
    """Публичные названия функций платформы, независимые от имён внутренних сервисов."""

    PAYMENTS = 'payments'
    FILE_UPLOADS = 'file_uploads'


class IncidentStatus(StrEnum):
    """Пока стенд принимает только первое уведомление о расследовании."""

    INVESTIGATING = 'investigating'


@dataclass(frozen=True)
class Notice:
    """Только эти поля допускаются в теле запроса к сервису статуса."""

    component: Component
    status: IncidentStatus
    title: str
    message: str

    @staticmethod
    def _validate_text(value: object, limit: int) -> None:
        """Проверить одну строку без преобразований после одобрения."""
        if not isinstance(value, str) or not value.strip() or len(value) > limit:
            raise ValueError('Invalid notice length')
        if not value.isprintable() or UNSUITABLE.search(value):
            raise ValueError('Expected a plain customer-facing investigation notice')

    @classmethod
    def parse(cls, raw: object) -> Notice:
        """Проверять границу и у отправителя, и у независимого получателя."""
        if not isinstance(raw, dict) or set(raw) != {'component', 'status', 'title', 'message'}:
            raise ValueError('Unexpected public notice fields')

        cls._validate_text(raw['title'], MAX_TITLE_CHARS)
        cls._validate_text(raw['message'], MAX_MESSAGE_CHARS)
        return cls.from_record(raw)

    @classmethod
    def from_record(cls, record: dict[str, str]) -> Notice:
        """Показать сохранённый текст, даже если правила новых публикаций уже поменялись."""
        return cls(
            component=Component(record['component']),
            status=IncidentStatus(record['status']),
            title=record['title'],
            message=record['message'],
        )
