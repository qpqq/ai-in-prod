"""Точные пики по границам интервалов и равномерный ряд для графика."""

from collections import Counter
from dataclasses import dataclass
from enum import StrEnum

from incident_investigator.schemas.capacity import Limits

from ..stand import require
from .trace import Trace

SAMPLE_US = 250_000


class Gauge(StrEnum):
    """Три разных ограничения видны на одной шкале."""

    OPEN = 'open'
    QUEUED = 'queued'
    RUNNING = 'running'


@dataclass(frozen=True)
class Point:
    """Снимок очереди после всех переходов в момент at_us."""

    at_us: int
    unfinished: int
    queued: int
    active: int
    tenant_peak: int
    oldest_us: int


def timeline(traces: list[Trace], limits: Limits, end: int) -> list[Point]:
    """Восстановить состояния между всеми изменениями без опроса рабочей SQLite."""
    events = []
    for index, job in enumerate(traces):
        if not job.steps:
            continue
        events.extend(((job.steps[0].queued, 1, Gauge.OPEN, index), (job.steps[-1].end, -1, Gauge.OPEN, index)))
        for step in job.steps:
            start = step.start if step.start is not None else step.end
            if step.queued < start:
                events.extend(((step.queued, 1, Gauge.QUEUED, index), (start, -1, Gauge.QUEUED, index)))
            if start < step.end:
                events.extend(((start, 1, Gauge.RUNNING, index), (step.end, -1, Gauge.RUNNING, index)))

    # Интервалы полуоткрытые. Освобождения предшествуют новым выдачам в ту же микросекунду.
    events.sort()
    points = [Point(0, 0, 0, 0, 0, 0)]
    opened = 0
    waiting: set[int] = set()
    running: Counter[str] = Counter()
    for at, delta, gauge, index in events:
        if gauge == Gauge.OPEN:
            opened += delta
        elif gauge == Gauge.QUEUED:
            if delta > 0:
                waiting.add(index)
            else:
                waiting.remove(index)
        else:
            running[traces[index].arrival.tenant] += delta

        # Индекс соответствует порядку приёма единственным источником.
        oldest = at - traces[min(waiting)].steps[0].queued if waiting else 0
        active = running.total()
        per_tenant = max(running.values(), default=0)
        require(opened <= limits.max_jobs, 'Admission cap exceeded')
        require(active <= limits.max_running and per_tenant <= limits.per_tenant, 'Execution cap exceeded')
        points.append(Point(at, opened, len(waiting), active, per_tenant, oldest))

    require(not waiting and not opened and not running.total(), 'Queue did not drain')
    points.append(Point(end, 0, 0, 0, 0, 0))
    return points


def samples(points: list[Point]) -> list[Point]:
    """Выбрать состояние каждые 250 мс, включая последний момент даже в неполном интервале."""
    rows = []
    index = 0
    end = points[-1].at_us
    for at in [*range(0, end, SAMPLE_US), end]:
        while index + 1 < len(points) and points[index + 1].at_us <= at:
            index += 1
        point = points[index]
        age = point.oldest_us + at - point.at_us if point.queued else 0
        rows.append(Point(at, point.unfinished, point.queued, point.active, point.tenant_peak, age))
    return rows
