"""Две иллюстрации для отчёта из наблюдений модели и журнала конкурентных операций."""

import argparse
import json
from datetime import UTC, datetime
from html import escape
from math import ceil
from pathlib import Path
from typing import Any

from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus, StepName

from .stand import require

INK = '#20364e'
MUTED = '#506880'
GRID = '#dce4ec'
BLUE = '#365c99'
GREEN = '#008478'
ORANGE = '#bf501b'


class Figure:
    """Собрать автономный SVG, который можно открыть без шрифтов и скриптов проекта."""

    def __init__(self, title: str, height: int) -> None:
        """Задать единый размер текста и фон для светлой и тёмной темы."""
        self.lines = [
            f'<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="{height}" viewBox="0 0 1000 {height}">',
            f'<title>{escape(title)}</title>',
            f'<rect width="1000" height="{height}" fill="white"/>',
            '<g font-family="system-ui, sans-serif">',
        ]
        self.text(32, 38, title, size=22, bold=True)

    def text(
        self,
        x: float,
        y: float,
        label: str,
        *,
        size: int = 16,
        color: str = INK,
        bold: bool = False,
        anchor: str = 'start',
    ) -> None:
        """Подписать ось или ряд в координатах рисунка."""
        self.lines.append(
            f'<text x="{x:.2f}" y="{y}" text-anchor="{anchor}" font-size="{size}" '
            f'font-weight="{650 if bold else 400}" fill="{color}">{escape(label)}</text>'
        )

    def save(self, path: Path) -> None:
        """Сохранить рядом с исходным журналом."""
        path.write_text('\n'.join([*self.lines, '</g></svg>']) + '\n')


def observations(job: dict[str, Any]) -> dict[str, list[list[Any]]]:
    """Взять только ряды, которые агент действительно прочёл в этом расследовании."""
    series = {}
    for step in job['steps']:
        if step['name'] == StepName.READ:
            for name, row in step['result']['data'].get('series', {}).items():
                series[name] = row['values']
    return series


def plot_storage(directory: Path) -> None:
    """Показать обе причины одной ошибки на общей шкале времени."""
    jobs: dict[str, dict[str, Any]] = {}
    for line in (directory / 'runs.jsonl').read_text().splitlines():
        run = json.loads(line)
        if run['case'] == 'baseline':
            job = run['job']
            jobs.setdefault(job['alert']['dataset'], job)

    # В каждой панели обе версии аварии. Вертикальные шкалы разные из-за единиц измерения.
    samples = [observations(jobs[key]) for key in ('uploads-v2', 'uploads-v2b')]
    chart = Figure('Свободные ресурсы тома /scratch перед алертом', 350)
    chart.text(32, 70, 'Загрузка файлов   ·   UTC', color=MUTED)
    for x, color, label in ((500, BLUE, 'Закончились байты'), (749, GREEN, 'Закончились inode')):
        chart.lines.append(f'<path d="M{x} 64h30" stroke="{color}" stroke-width="4"/>')
        chart.text(x + 40, 70, label, color=color, bold=True)

    panels = [
        ('filesystem_avail_bytes', 'Свободное место, ГиБ', 1024**3, 5),
        ('filesystem_files_free', 'Свободные inode, тыс.', 1000, 70),
    ]
    for column, (key, label, divisor, limit) in enumerate(panels):
        left = 74 + column * 490
        width, bottom, height = 390, 297, 162
        chart.text(left, 112, label, bold=True, size=18)
        times = [ts for ts, _ in samples[0][key]]
        for tick in range(0, limit + 1, 1 if column == 0 else 10):
            y = bottom - tick * height / limit
            chart.lines.append(f'<path d="M{left} {y:.2f}h{width}" stroke="{GRID}"/>')
            chart.text(left - 12, y + 5, str(tick), anchor='end', color=MUTED, size=14)

        for i in range(4):
            ts = times[0] + i * (times[-1] - times[0]) / 3
            stamp = datetime.fromtimestamp(ts, UTC).strftime('%H:%M')
            chart.text(left + i * width / 3, bottom + 28, stamp, anchor='middle', color=MUTED, size=15)

        for series, color in zip(samples, (BLUE, GREEN), strict=True):
            require([ts for ts, _ in series[key]] == times, 'Mismatched timestamps')
            points = []
            for ts, value in series[key]:
                x = left + width * (ts - times[0]) / (times[-1] - times[0])
                amount = float(value) / divisor
                require(0 <= amount <= limit, 'Sample outside chart range')
                y = bottom - height * amount / limit
                points.append(f'{x:.2f},{y:.2f}')
                chart.lines.append(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="3.5" fill="{color}"/>')

            chart.lines.append(
                f'<polyline points="{" ".join(points)}" fill="none" stroke="{color}" stroke-width="2.8"/>'
            )

    chart.save(directory / 'storage.svg')


def plot_races(directory: Path) -> None:
    """Сравнить первые три прогона гонки, по одному на каждую расстановку пауз."""
    trials = [json.loads(line) for line in (directory / 'runs.jsonl').read_text().splitlines()]
    races = [trial for trial in trials if trial['scenario'] == 'race'][:3]
    require(len(races) == 3, 'Expected three race variants')
    chart = Figure('Сохранение черновика, одобрение и отмена', 506)
    chart.text(32, 69, 'Время от первого вызова в каждом опыте, мс', color=MUTED)

    # Показываем полный интервал до возврата из обработчика, включая ожидание SQLite.
    spans = []
    for trial in races:
        draft = trial['completion']
        requests = {r['receipt']['type']: r for r in trial['requests']}
        review, cancel = requests[EventType.APPROVE], requests[EventType.CANCEL]
        receipt = review['receipt']
        outcome = 'Публикация в очереди'
        if receipt['outcome'] != EventOutcome.ACCEPTED:
            outcome = 'После отмены' if receipt['status'] == JobStatus.CANCELLED else 'До черновика'

        start = min(item['start_ns'] for item in (draft, review, cancel))
        group = [
            ('Черновик', draft, BLUE, 'Отброшен' if draft['discarded'] else 'Сохранён'),
            ('Одобрение', review, GREEN, outcome),
            ('Отмена', cancel, ORANGE, 'Заявка отменена'),
        ]
        for name, request, color, result in group:
            begin = (request['start_ns'] - start) / 1e6
            end = (request['end_ns'] - start) / 1e6
            spans.append((name, begin, end, color, result))

    limit = max(6, 6 * ceil(max(span[2] for span in spans) / 6))
    scale = 543 / limit
    for i in range(7):
        x = 213 + i * 543 / 6
        chart.text(x, 105, str(i * limit // 6), color=MUTED, anchor='middle')
        chart.lines.append(f'<path d="M{x} 116V480" stroke="{GRID}"/>')
    chart.text(782, 105, 'Результат', color=MUTED)

    for index, (name, begin, end, color, result) in enumerate(spans):
        row, lane = divmod(index, 3)
        y = 139 + row * 128 + lane * 34
        if lane == 1:
            chart.text(32, y + 5, f'№ {races[row]["trial"]}', bold=True)
        if row and not lane:
            chart.lines.append(f'<path d="M32 {y - 30}H970" stroke="{GRID}"/>')
        chart.text(85, y + 5, name, color=color, bold=True)
        chart.lines.append(
            f'<rect x="{213 + begin * scale:.2f}" y="{y - 8}" width="{(end - begin) * scale:.2f}" '
            f'height="16" rx="3" fill="{color}"/>'
        )
        chart.text(782, y + 5, result)
    chart.save(directory / 'races.svg')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results', type=Path, default=Path('results'))
    root = parser.parse_args().results
    plot_storage(root / 'live')
    plot_races(root / 'lifecycle')
