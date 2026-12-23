"""Два взгляда на один прогон. Когда поступила заявка и когда она занимала очередь или слот."""

from dataclasses import dataclass
from itertools import pairwise
from statistics import mean

from .trace import Trace
from .workload import MIX, Arrival, Phase

SECOND = 1_000_000
# Три интервала на восьмисекундный всплеск. В обычном режиме получается 16 подач за интервал.
BURST_WINDOWS = 3


@dataclass(frozen=True)
class TimeAxis:
    """Общие границы расписания в микросекундах для обеих политик."""

    burst: int
    recovery: int
    end: int

    @classmethod
    def from_arrivals(cls, arrivals: list[Arrival], final_rate: int) -> TimeAxis:
        """Включить паузу после последней подачи до конца расписания."""
        burst = next(a.at_us for a in arrivals if a.phase == Phase.BURST)
        recovery = next(a.at_us for a in arrivals if a.phase == Phase.RECOVERY)
        return cls(burst, recovery, arrivals[-1].at_us + round(SECOND / final_rate))

    def boundaries(self) -> list[int]:
        """Совместить границы групп со сменой нагрузки и исключить накопление погрешности."""
        width = (self.recovery - self.burst) / BURST_WINDOWS
        edges = [0]
        for start, end in pairwise((0, self.burst, self.recovery, self.end)):
            count = max(1, round((end - start) / width))
            # Как в schedule, округляем смещение от начала фазы, а не абсолютную метку.
            edges.extend(start + round(i * width) for i in range(1, count))
            edges.append(end)
        return edges


@dataclass(frozen=True)
class Cohort:
    """Задержки завершённых заявок с общим интервалом плановой подачи."""

    start_us: int
    end_us: int
    tenant: str
    offered: int
    n: int
    total_s: float | None


def cohorts(traces: list[Trace], axis: TimeAxis) -> list[Cohort]:
    """Отнести результат ко времени подачи, даже если опубликовали в следующей фазе."""
    rows = []
    for left, right in pairwise(axis.boundaries()):
        arrivals = [t for t in traces if left <= t.arrival.at_us < right]
        for tenant in MIX:
            team = [t for t in arrivals if t.arrival.tenant == tenant]
            done = [t for t in team if t.succeeded]

            # Пустая выборка оставляет разрыв на графике. Отказы не должны снижать среднее.
            total = mean(t.duration for t in done) / SECOND if done else None
            rows.append(Cohort(left, right, tenant, len(team), len(done), total))
    return rows


@dataclass(frozen=True)
class Occupancy:
    """Среднее число готовых и активных шагов в течение интервала."""

    start_us: int
    end_us: int
    tenant: str
    queued: float
    active: float


def occupancy(traces: list[Trace], axis: TimeAxis, repeats: int) -> list[Occupancy]:
    """Разнести фактические интервалы ожидания и исполнения по секундам расписания."""
    starts = range(0, axis.end, SECOND)
    queued = {team: [0] * len(starts) for team in MIX}
    active = {team: [0] * len(starts) for team in MIX}

    for trace in traces:
        team = trace.arrival.tenant
        for step in trace.steps:
            # При дедлайне до старта весь интервал относится к ожиданию.
            start = step.start if step.start is not None else step.end
            stop = min(step.end, axis.end)
            for i in range(step.queued // SECOND, (stop + SECOND - 1) // SECOND):
                left = max(i * SECOND, step.queued)
                right = min((i + 1) * SECOND, stop)
                queued[team][i] += max(0, min(start, right) - left)
                active[team][i] += max(0, right - max(start, left))

    rows = []
    for i, left in enumerate(starts):
        right = min(left + SECOND, axis.end)
        duration = (right - left) * repeats
        for team in MIX:
            rows.append(Occupancy(left, right, team, queued[team][i] / duration, active[team][i] / duration))
    return rows
