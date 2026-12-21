"""Пересчёт задержек и проверка переходов по сохранённому журналу стенда."""

import csv
import json
from collections import Counter
from dataclasses import asdict, dataclass, fields
from enum import StrEnum
from pathlib import Path
from statistics import median, quantiles

from incident_investigator.schemas.events import EventOutcome, EventReceipt, EventType
from incident_investigator.schemas.execution import JobStatus

from ..stand import require
from .scenarios import Scenario
from .trace import Request, Transition

# Независимое описание допустимых переходов. У конечных состояний нет исходящих рёбер.
INTERRUPTIONS = {JobStatus.CANCELLED, JobStatus.TIMED_OUT}
ALLOWED = {
    JobStatus.QUEUED: {JobStatus.RUNNING, *INTERRUPTIONS},
    JobStatus.RUNNING: {
        JobStatus.QUEUED,
        JobStatus.WAITING_EVENT,
        JobStatus.SUCCEEDED,
        JobStatus.FAILED,
        *INTERRUPTIONS,
    },
    JobStatus.WAITING_EVENT: {JobStatus.QUEUED, JobStatus.REJECTED, *INTERRUPTIONS},
}


class Category(StrEnum):
    """Взаимоисключающие причины результата одной доставки."""

    ACCEPTED = 'accepted'
    DUPLICATE = 'duplicate'
    AFTER_TERMINAL = 'after_terminal'
    DEADLINE = 'deadline'
    EARLY = 'early'
    WRONG_APPROVAL = 'wrong_approval'


@dataclass(frozen=True)
class Measurement:
    """Строка CSV. Пустая задержка означает, что перехода или отмены не было."""

    trial: int
    scenario: Scenario
    job_id: int
    event_id: str
    kind: EventType
    outcome: EventOutcome
    status: JobStatus
    category: Category
    transition_ms: float | None
    stop_ms: float | None
    after_confirmation_ms: float | None

    @classmethod
    def from_request(cls, run: dict, request: Request, category: Category) -> Measurement:
        """Использовать монотонные метки снаружи транзакции, включая ожидание записи."""
        start, end = request.start_ns, request.end_ns
        require(start <= end, 'Negative event latency')
        event = request.receipt
        scenario = Scenario(run['scenario'])
        changed = category in (Category.ACCEPTED, Category.DEADLINE)

        stop = after = None
        if category == Category.ACCEPTED and event.type == EventType.CANCEL:
            # Больше шагов не будет после подтверждения отмены. У занятого воркера
            # учитываем ещё и время до возврата из выданной ранее операции.
            returned = end
            if scenario == Scenario.CANCEL_RUNNING:
                returned = run['stopped_ns']
            elif scenario == Scenario.RACE:
                returned = run['completion']['end_ns']
            stop = (max(end, returned) - start) / 1e6
            after = max(0, returned - end) / 1e6

        return cls(
            trial=run['trial'],
            scenario=scenario,
            job_id=event.job_id,
            event_id=event.event_id,
            kind=event.type,
            outcome=event.outcome,
            status=event.status,
            category=category,
            transition_ms=(end - start) / 1e6 if changed else None,
            stop_ms=stop,
            after_confirmation_ms=after,
        )


def distribution(values: list[float]) -> dict[str, int | float]:
    """Интерполировать между соседними наблюдениями, сохранив границы выборки."""
    if not values:
        return {'n': 0}

    p95 = values[0] if len(values) == 1 else quantiles(values, n=100, method='inclusive')[94]
    return {'n': len(values), 'p50': round(median(values), 6), 'p95': round(p95, 6)}


class Measurements:
    """Сопоставить вызовы обработчика с первыми квитанциями и журналом переходов."""

    def __init__(self) -> None:
        """Счётчики относятся ко всей серии, идентификаторы событий локальны для одной базы."""
        self.rows: list[Measurement] = []
        self.jobs = 0
        self.transitions = 0
        self.invalid = 0
        self.terminal_changes = 0

    def add(self, run: dict) -> None:
        """Проверить и те опыты, в которых событий не было, например истечение срока в очереди."""
        jobs = {job['job_id']: job for job in run['jobs']}
        states = dict.fromkeys(jobs, JobStatus.QUEUED)
        changes = [
            Transition(t['position'], t['job_id'], JobStatus(t['previous']), JobStatus(t['current']), t['at'])
            for t in sorted(run['transitions'], key=lambda t: t['position'])
        ]
        self.jobs += len(jobs)
        self.transitions += len(changes)

        for change in changes:
            previous = states[change.job_id]
            if change.previous != previous or change.current not in ALLOWED.get(previous, set()):
                self.invalid += 1
            if previous.terminal and change.current != previous:
                self.terminal_changes += 1
            states[change.job_id] = change.current

        require(all(states[key] == job['status'] for key, job in jobs.items()), 'Final state differs from trace')

        events = {e['event_id']: e for e in run['events']}
        seen = set()
        for raw in sorted(run['requests'], key=lambda r: r['start_ns']):
            receipt = raw['receipt']
            key = receipt['event_id']
            position = events[key]['position']
            require(events[key] == {**receipt, 'position': position}, 'Receipt differs from recorded event')

            event = EventReceipt(
                key,
                receipt['job_id'],
                EventType(receipt['type']),
                receipt['payload'],
                receipt['received_at'],
                EventOutcome(receipt['outcome']),
                JobStatus(receipt['status']),
            )
            request = Request(raw['start_ns'], raw['end_ns'], event)

            # Повтор даже после завершения возвращает старый accepted. Второго перехода нет.
            category = Category.DUPLICATE
            if key not in seen:
                category = self._classify(event, position, changes, jobs[event.job_id]['deadline'])
            seen.add(key)
            self.rows.append(Measurement.from_request(run, request, category))
        require(seen == events.keys(), 'Missing delivery in trace')

    @staticmethod
    def _classify(event: EventReceipt, position: int, changes: list[Transition], deadline: float) -> Category:
        """Отличить уже закрытое ожидание от таймаута, который зафиксировал сам обработчик."""
        if event.outcome == EventOutcome.WRONG_APPROVAL:
            return Category.WRONG_APPROVAL
        if event.outcome == EventOutcome.WRONG_STATE:
            return Category.AFTER_TERMINAL if event.status.terminal else Category.EARLY

        # В опыте с опозданием воркер закрыл заявку до записи события. На границе
        # дедлайна стенд сохраняет событие и переход в TIMED_OUT одной транзакцией.
        related = [t for t in changes if t.job_id == event.job_id and t.current == event.status]
        if event.outcome == EventOutcome.EXPIRED:
            require(event.received_at >= deadline, 'Premature timeout')
            if event.received_at > deadline and any(t.position < position for t in related):
                return Category.AFTER_TERMINAL

        # Для принятой команды INSERT квитанции может идти с любой стороны UPDATE статуса.
        require(any(abs(t.position - position) == 1 for t in related), 'Missing event transition')
        return Category.DEADLINE if event.outcome == EventOutcome.EXPIRED else Category.ACCEPTED

    def summary(self) -> dict[str, object]:
        """Отдельно показать таймауты на границе срока и задержку занятого воркера."""
        counts = Counter(row.category for row in self.rows)
        accepted = [row for row in self.rows if row.category == Category.ACCEPTED]
        cancelled = [row for row in accepted if row.kind == EventType.CANCEL]
        running = [row for row in cancelled if row.scenario == Scenario.CANCEL_RUNNING]

        def latency(rows: list[Measurement]) -> dict[str, int | float]:
            """События без перехода не дают нулевых измерений."""
            return distribution([row.transition_ms for row in rows if row.transition_ms is not None])

        return {
            'jobs': self.jobs,
            'transitions': self.transitions,
            'invalid_transitions': self.invalid,
            'terminal_changes': self.terminal_changes,
            'requests': len(self.rows),
            'categories': {key: counts[key] for key in Category},
            'late': counts[Category.DEADLINE] + counts[Category.AFTER_TERMINAL],
            'transition_ms': {
                'all': latency(self.rows),
                'accepted': latency(accepted),
                'approve': latency([r for r in accepted if r.kind == EventType.APPROVE]),
                'cancel': latency(cancelled),
                'deadline': latency([r for r in self.rows if r.category == Category.DEADLINE]),
            },
            'stop_ms': {
                'all': distribution([r.stop_ms for r in cancelled if r.stop_ms is not None]),
                'running': distribution([r.stop_ms for r in running if r.stop_ms is not None]),
                'running_after_confirmation': distribution(
                    [r.after_confirmation_ms for r in running if r.after_confirmation_ms is not None]
                ),
            },
        }


def calculate(directory: Path) -> None:
    """Проверить полноту журнала и пересоздать только производные файлы."""
    config = json.loads((directory / 'config.json').read_text())
    expected = {(i, scenario) for i in range(1, config['runs'] + 1) for scenario in config['scenarios']}
    measurements = Measurements()
    with (directory / 'runs.jsonl').open() as stream:
        for line in stream:
            run = json.loads(line)
            key = run['trial'], run['scenario']
            require(key in expected, f'Unexpected or repeated trial {key}')
            expected.remove(key)
            measurements.add(run)
    require(not expected, 'Incomplete trial series')

    with (directory / 'measurements.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=[f.name for f in fields(Measurement)], lineterminator='\n')
        writer.writeheader()
        writer.writerows(asdict(row) for row in measurements.rows)

    summary = json.dumps(measurements.summary(), indent=2)
    (directory / 'summary.json').write_text(summary + '\n')
    print(summary)
