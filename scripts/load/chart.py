"""Две иллюстрации с одинаковыми цветами команд и отдельным рядом для каждой политики."""

from collections.abc import Callable
from math import ceil
from pathlib import Path

from incident_investigator.schemas.capacity import Limits
from incident_investigator.schemas.scheduling import SchedulingPolicy

from .series import SECOND, Cohort, Occupancy, TimeAxis
from .workload import MIX

COLORS = {'A': '#365c99', 'B': '#ca5720', 'C': '#008478'}
LABELS = {SchedulingPolicy.FIFO: 'FIFO', SchedulingPolicy.ROUND_ROBIN: 'Round-robin'}
HEIGHT = 164
ROW = HEIGHT + 100


class Figure:
    """Сохранить одинаковые шкалы и положение всплеска при сравнении двух политик."""

    def __init__(self, title: str, axis: TimeAxis) -> None:
        """Подготовить единую легенду и светлый фон для просмотра в любой теме."""
        self.axis = axis
        height = 80 + ROW * len(SchedulingPolicy)
        self.svg = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 {height}" width="1000" height="{height}">',
            f'<title>{title}</title>',
            f'<rect width="1000" height="{height}" fill="white"/>',
            '<g font-family="system-ui, sans-serif" font-size="15" fill="#24364a">',
            f'<text x="64" y="35" font-size="19" font-weight="650">{title}</text>',
        ]
        for i, team in enumerate(MIX):
            x = 648 + 112 * i
            self.svg.append(f'<rect x="{x}" y="20" width="16" height="16" fill="{COLORS[team]}"/>')
            self.svg.append(f'<text x="{x + 22}" y="34">Команда {team}</text>')

    def panel(
        self,
        row: int,
        column: int | None,
        title: str,
        limit: int,
        ticks: int,
    ) -> Callable[[int, float], tuple[float, float]]:
        """Нарисовать оси и вернуть перевод времени и значения в координаты этой панели."""
        width = 896 if column is None else 404
        left = 64 + (column or 0) * 492
        top = 118 + row * ROW

        def position(at: int, value: float) -> tuple[float, float]:
            """Рассчитать обе координаты относительно начала расписания и нулевой отметки."""
            return left + width * at / self.axis.end, top + HEIGHT * (1 - value / limit)

        self.svg.append(f'<text x="{left}" y="{top - 39}" font-size="17" font-weight="650">{title}</text>')
        for i in range(ticks + 1):
            label = limit * i / ticks
            _, y = position(0, label)
            self.svg.append(f'<path d="M{left} {y:g}h{width}" stroke="#d4dde5"/>')
            self.svg.append(f'<text x="{left - 10}" y="{y + 5:g}" text-anchor="end">{label:g}</text>')

        for i in range(7):
            at = round(self.axis.end * i / 6)
            x, y = position(at, 0)
            self.svg.append(f'<text x="{x:.1f}" y="{y + 24}" text-anchor="middle">{at / SECOND:g} с</text>')
        return position

    def _mark_burst(self, position: Callable[[int, float], tuple[float, float]]) -> None:
        """Провести границы поверх столбцов, оставив цвета только для команд."""
        start, bottom = position(self.axis.burst, 0)
        end, _ = position(self.axis.recovery, 0)
        top = bottom - HEIGHT
        self.svg.append(
            f'<text x="{(start + end) / 2:.2f}" y="{top - 10}" text-anchor="middle" '
            'font-size="13" fill="#627184">Всплеск</text>'
        )
        for x in (start, end):
            line = f'M{x:.2f} {top - 18}V{bottom}'
            # Белая кромка различима и поверх тёмной части столбца.
            self.svg.append(f'<path d="{line}" stroke="white" stroke-width="2.5" stroke-dasharray="4 4"/>')
            self.svg.append(f'<path d="{line}" stroke="#728194" stroke-width="1" stroke-dasharray="4 4"/>')

    def bar(self, team: str, left: float, top: float, width: float, height: float) -> None:
        """Залить только измеренную высоту, в том числе для долей секунды."""
        if height > 0:
            self.svg.append(
                f'<rect x="{left:.3f}" y="{top:.3f}" width="{width:.3f}" height="{height:.3f}" fill="{COLORS[team]}"/>'
            )

    def durations(self, row: int, policy: SchedulingPolicy, points: list[Cohort], limit: int) -> None:
        """Поставить длительности рядом, чтобы одна команда не закрывала близкие значения другой."""
        position = self.panel(row, None, LABELS[policy], limit, 5)
        y = 79 + row * ROW
        self.svg.append(f'<text x="478" y="{y}" fill="#536579">Среднее на пике</text>')

        for index, team in enumerate(MIX):
            groups = [c for c in points if c.tenant == team]
            burst = [c for c in groups if self.axis.burst <= c.start_us < self.axis.recovery]
            # В разных интервалах принято разное количество заявок.
            n = sum(c.n for c in burst)
            if n:
                average = sum(c.n * c.total_s for c in burst if c.total_s is not None) / n
                label = f'{team} · {average:.2f} с'.replace('.', ',')
                self.svg.append(
                    f'<text x="{648 + index * 112}" y="{y}" font-weight="650" fill="{COLORS[team]}">{label}</text>'
                )

            for point in groups:
                if point.total_s is None:
                    continue
                left, top = position(point.start_us, point.total_s)
                right, bottom = position(point.end_us, 0)
                cell = (right - left) / (len(MIX) + 1)
                self.bar(team, left + cell * (index + 0.55), top, 0.9 * cell, bottom - top)

        self._mark_burst(position)

    def stacked(
        self,
        row: int,
        column: int,
        title: str,
        points: list[Occupancy],
        value: Callable[[Occupancy], float],
        limit: int,
    ) -> None:
        """Сложить занятость всех команд за секунду, оставив B и C у основания для сравнения."""
        position = self.panel(row, column, title, limit, 4)
        offsets: dict[int, float] = {}
        for team in reversed(MIX):
            for point in points:
                if point.tenant != team:
                    continue
                base = offsets.get(point.start_us, 0.0)
                offsets[point.start_us] = base + value(point)
                left, bottom = position(point.start_us, base)
                right, top = position(point.end_us, base + value(point))
                self.bar(team, left + 0.4, top, right - left - 0.8, bottom - top)

        self._mark_burst(position)

    def save(self, path: Path) -> None:
        """Сохранить самодостаточный рисунок рядом с данными для его проверки."""
        path.write_text('\n'.join([*self.svg, '</g></svg>']) + '\n')


def plot_durations(path: Path, series: dict[SchedulingPolicy, list[Cohort]], axis: TimeAxis) -> None:
    """Сравнить время до публикации на единой шкале для обеих политик."""
    chart = Figure('Среднее время от приёма до публикации, с', axis)
    totals = [c.total_s for rows in series.values() for c in rows if c.total_s is not None]
    seconds = 5 * max(1, ceil(max(totals, default=0) / 5))

    for row, policy in enumerate(SchedulingPolicy):
        chart.durations(row, policy, series[policy], seconds)
    chart.save(path)


def plot_load(
    path: Path,
    series: dict[SchedulingPolicy, list[Occupancy]],
    axis: TimeAxis,
    limits: Limits,
) -> None:
    """Показать общий размер очереди и вклад каждой команды в каждом режиме."""
    chart = Figure('Очередь и исполнение · среднее за секунду', axis)
    for row, policy in enumerate(SchedulingPolicy):
        prefix = LABELS[policy]
        chart.stacked(row, 0, f'{prefix} · шаги в очереди', series[policy], lambda p: p.queued, limits.max_jobs)
        chart.stacked(row, 1, f'{prefix} · занятые слоты', series[policy], lambda p: p.active, limits.max_running)
    chart.save(path)
