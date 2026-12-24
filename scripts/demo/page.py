"""Собрать переносимую страницу с теми же данными, что и у локального сервера."""

import csv
import json
from pathlib import Path
from typing import Any

ASSETS = Path('demo')
RESULTS = Path('results')
FRAME_US = 100_000
DURATION_US = 48_000_000
TEAMS = 'ABC'


def first_run(series: str, scenario: str) -> dict[str, Any]:
    """Выбрать первую запись конкретного опыта без подбора по результату."""
    with (RESULTS / series / 'runs.jsonl').open() as stream:
        for line in stream:
            row = json.loads(line)
            if row.get('scenario', row.get('case')) == scenario:
                return row
    raise ValueError(f'Missing run: {series}/{scenario}')


def frames(policy: str) -> list[list[int]]:
    """Восстановить очередь и занятые слоты в паре 201 по границам интервалов."""
    root = RESULTS / 'load'
    team_ids = [TEAMS.index(json.loads(line)['tenant']) for line in (root / '201-input.jsonl').read_text().splitlines()]
    # Для каждой команды считаем отдельно ожидающие и занятые места. Последний счётчик — отказы.
    changes = [[0] * 7 for _ in range(DURATION_US // FRAME_US + 2)]

    def mark(at: int, column: int, amount: int) -> None:
        """Применить изменение с первого кадра, для которого оно уже произошло."""
        index = (at + FRAME_US - 1) // FRAME_US
        if index < len(changes):
            changes[index][column] += amount

    with (root / f'201-{policy}.jsonl').open() as stream:
        for line, team in zip(stream, team_ids, strict=True):
            record = json.loads(line)
            if not record['steps']:
                mark(record['reply_us'], 6, 1)
            for _, queued, started, ended in record['steps']:
                mark(queued, team, 1)
                mark(started, team, -1)
                mark(started, team + 3, 1)
                mark(ended, team + 3, -1)

    for i in range(1, len(changes)):
        for j, value in enumerate(changes[i - 1]):
            changes[i][j] += value
    return changes[:-1]


def recordings() -> dict[str, object]:
    """Включить только локальные результаты штатных экспериментов, без настроек окружения."""
    payment = first_run('live', 'baseline')
    crash = first_run('recovery', 'between_steps')
    lost = first_run('recovery', 'lost_ack')
    with (RESULTS / 'load/cohorts.csv').open() as stream:
        cohorts = list(csv.DictReader(stream))

    # Кривая показывает среднюю длительность по четырём парам, кадры — одну очередь.
    load = {}
    for policy in ('fifo', 'round-robin'):
        series = {
            team: [float(row['total_s']) for row in cohorts if row['policy'] == policy and row['tenant'] == team]
            for team in TEAMS
        }
        load[policy] = {'frames': frames(policy), 'series': series}

    return {
        'payment': payment['job'],
        'paymentIncident': payment['incidents'][0],
        'crash': crash['trace'],
        'delivery': {'posts': lost['deliveries'], 'incidents': lost['incidents']},
        'load': load,
        'notes': (ASSETS / 'talk.md').read_text(),
    }


def render(*, online: bool = False, deepseek: bool = False) -> str:
    """Сохранить CSS, логи и код в одной странице для работы даже без сети."""
    html = (ASSETS / 'index.html').read_text()
    scripts = '\n'.join(
        (ASSETS / file).read_text() for file in ('slides.js', 'payment.js', 'experiments.js', 'player.js')
    )
    data = json.dumps({**recordings(), 'online': online, 'deepseek': deepseek}).replace('<', r'\u003c')
    return (
        html.replace('/* STYLE */', (ASSETS / 'style.css').read_text())
        .replace('/* SCRIPT */', scripts)
        .replace('/* DATA */', data)
    )
