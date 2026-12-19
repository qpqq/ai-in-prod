"""Проверка входного алерта и сохранённое окно чтения телеметрии."""

from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import UTC, datetime, timedelta

MAX_ALERT_BYTES = 4096
LOOKBACK_MINUTES = 15
LOOKBACK = timedelta(minutes=LOOKBACK_MINUTES)


@dataclass(frozen=True)
class Alert:
    """Снимок входного сигнала с нормализованным временем UTC для сравнения повторов."""

    alert_id: str
    service: str
    severity: str
    started_at: str
    symptom: str
    dataset: str

    @classmethod
    def parse(cls, data: object) -> Alert:
        """Сохранить только известные поля и привести время наблюдения к UTC."""
        names = [field.name for field in fields(cls)]
        if not isinstance(data, dict) or set(data) != set(names):
            raise ValueError(f'Expected a JSON object with fields: {", ".join(names)}')

        alert: dict[str, str] = {}
        for field in names:
            value = data[field]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f'Expected a non-empty string for {field}')
            alert[field] = value.strip()

        if sum(len(value.encode()) for value in alert.values()) > MAX_ALERT_BYTES:
            raise ValueError('Alert exceeds the input limit')

        try:
            started = datetime.fromisoformat(alert['started_at'])
            if started.tzinfo is None:
                raise ValueError
            started = started.astimezone(UTC)

            # Окно перед сигналом должно целиком помещаться в диапазон datetime.
            if started < datetime.min.replace(tzinfo=UTC) + LOOKBACK:
                raise ValueError
            alert['started_at'] = started.isoformat()
        except (ValueError, OverflowError) as exc:
            raise ValueError('Expected started_at in ISO 8601 format with a UTC offset') from exc

        return cls(**alert)


@dataclass(frozen=True)
class SearchWindow:
    """Границы чтения фиксируются на шаге подготовки и переживают смену процесса."""

    service: str
    dataset: str
    start: datetime
    end: datetime

    @classmethod
    def before(cls, alert: Alert) -> SearchWindow:
        """Отсчитать интервал от алерта независимо от фактического запуска воркера."""
        end = datetime.fromisoformat(alert.started_at)
        return cls(alert.service, alert.dataset, end - LOOKBACK, end)

    def to_record(self) -> dict[str, str]:
        """Оставить одинаковые имена границ в журнале шагов и запросе к модели."""
        return {
            'service': self.service,
            'dataset': self.dataset,
            'from': self.start.isoformat(),
            'to': self.end.isoformat(),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, object]) -> SearchWindow:
        """Восстановить записанные границы, даже если изменился интервал по умолчанию."""
        service, dataset = record['service'], record['dataset']
        start, end = record['from'], record['to']
        if not isinstance(service, str) or not isinstance(dataset, str):
            raise ValueError('Invalid source in search window')
        if not isinstance(start, str) or not isinstance(end, str):
            raise ValueError('Invalid dates in search window')

        return cls(service, dataset, datetime.fromisoformat(start), datetime.fromisoformat(end))
