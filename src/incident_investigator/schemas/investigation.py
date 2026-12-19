"""Проверенные решения и результаты инструментов внутри расследования."""

from dataclasses import dataclass
from typing import Any

from .enums import Action
from .notice import Notice


@dataclass(frozen=True)
class ToolQuery:
    """Запрос одного инструмента с нормализованными параметрами."""

    action: Action
    arguments: dict[str, Any]


@dataclass(frozen=True)
class Observation:
    """Результат чтения. Форма данных зависит от выбранного инструмента."""

    action: Action
    arguments: dict[str, Any]
    id: str | None
    data: dict[str, Any]

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> Observation:
        """При чтении JSON восстановить перечисление, которое SQLite хранит строкой."""
        return cls(Action(record['action']), record['arguments'], record['id'], record['data'])


@dataclass(frozen=True)
class Draft:
    """Внутренний разбор с проверенными ссылками на источники."""

    hypothesis: str
    sources: list[str]
    limitations: str
    next_check: str


@dataclass(frozen=True)
class DraftDecision:
    """Два текста, которые инженер рассмотрит на одном согласовании."""

    draft: Draft
    notice: Notice
