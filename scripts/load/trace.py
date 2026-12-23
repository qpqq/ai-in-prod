"""Проверка сырых данных и восстановление интервалов по общей шкале времени."""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

from incident_investigator.schemas.execution import JobStatus, StepName

from ..stand import require
from .workload import Arrival, Scenario


class Span(NamedTuple):
    """Метки шага в микросекундах от начала прогона. У просроченного шага может не быть старта."""

    name: str
    queued: int
    start: int | None
    end: int


@dataclass(frozen=True)
class Trace:
    """Одна строка входа и соответствующий ответ. Все времена в микросекундах."""

    arrival: Arrival
    sent: int
    reply: int
    status: str
    steps: list[Span]

    @property
    def succeeded(self) -> bool:
        """В выборку завершённых входят только подтверждённые публикации."""
        return self.status == JobStatus.SUCCEEDED

    @property
    def first_wait(self) -> int:
        """Время от приёма до выдачи подготовки для стартовавшей заявки."""
        step = self.steps[0]
        if step.start is None:
            raise ValueError('Job never started')
        return step.start - step.queued

    @property
    def queued(self) -> int:
        """Сумма ожиданий готовых шагов, без согласования и исполнения."""
        return sum((s.start if s.start is not None else s.end) - s.queued for s in self.steps)

    @property
    def duration(self) -> int:
        """Полное время от приёма до последнего шага, включая согласование."""
        return self.steps[-1].end - self.steps[0].queued

    @property
    def work(self) -> int:
        """Занятое время по меткам начала и завершения попыток."""
        return sum(s.end - s.start for s in self.steps if s.start is not None)

    def validate(self) -> None:
        """Остановить расчёт при потере результата, перестановке времён или смене маршрута."""
        require(self.arrival.at_us <= self.sent <= self.reply, 'Invalid submission time')
        if self.status == 'queue_full':
            require(not self.steps, 'Rejected job has steps')
            return

        require(self.succeeded or self.status == JobStatus.TIMED_OUT, 'Unknown outcome')
        require(bool(self.steps) and self.steps[0].queued <= self.reply, 'Missing admission')
        # В обоих классах решение чередуется с чтением. У платежей шесть чтений, у загрузки два.
        reads = 2 if self.arrival.scenario == Scenario.SHORT else 6
        route = [StepName.PREPARE, StepName.INVESTIGATE] + [StepName.READ, StepName.INVESTIGATE] * reads
        route.append(StepName.PUBLISH)
        require([s.name for s in self.steps] == route[: len(self.steps)], 'Unexpected scenario route')
        if self.succeeded:
            require(len(self.steps) == len(route), 'Incomplete publication')

        previous = self.sent
        for index, step in enumerate(self.steps):
            require(previous <= step.queued <= step.end, 'Overlapping steps')
            if step.start is None:
                require(not self.succeeded and index == len(self.steps) - 1, 'Missing attempt')
            else:
                require(step.queued <= step.start <= step.end, 'Invalid execution time')
            previous = step.end


def read_traces(path: Path, arrivals: list[Arrival]) -> list[Trace]:
    """Связать строки по позиции, сверить сплошную нумерацию принятых заявок в чистой базе."""
    traces = []
    accepted = 0
    for arrival, line in zip(arrivals, path.read_text().splitlines(), strict=True):
        row = json.loads(line)
        trace = Trace(arrival, row['sent_us'], row['reply_us'], row['status'], [Span(*s) for s in row['steps']])
        trace.validate()
        if trace.steps:
            accepted += 1
        require(row['job_id'] == (accepted if trace.steps else None), 'Incorrect job ID')
        traces.append(trace)
    return traces
