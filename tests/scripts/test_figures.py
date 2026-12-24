"""Проверка графиков по коротким журналам без запуска модели и воркеров."""

import json
from pathlib import Path
from xml.etree import ElementTree

from scripts.figures import plot_races, plot_storage


def test_storage_uses_first_baseline(tmp_path: Path) -> None:
    """Повторное исследование того же алерта не должно менять выбранный пример."""
    records = []
    for dataset in ('uploads-v2', 'uploads-v2b'):
        series = {
            'filesystem_avail_bytes': {'values': [[0, '1073741824'], [60, '0']]},
            'filesystem_files_free': {'values': [[0, '42000'], [60, '1000']]},
        }
        read = {'name': 'read', 'result': {'data': {'series': series}}}
        job = {'alert': {'dataset': dataset}, 'steps': [read]}
        records.append({'case': 'baseline', 'job': job})
        records.append({'case': 'baseline', 'job': dict(job, steps=[])})

    (tmp_path / 'runs.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in records))
    plot_storage(tmp_path)
    chart = ElementTree.parse(tmp_path / 'storage.svg')
    assert len(chart.findall('.//{*}polyline')) == 4
    assert len(chart.findall('.//{*}circle')) == 8


def test_races_use_request_intervals(tmp_path: Path) -> None:
    """Два одинаковых по длительности вызова могут иметь разный порядок и результат."""
    events = [('RUNNING', 'wrong_state'), ('QUEUED', 'accepted'), ('CANCELLED', 'wrong_state')]
    with (tmp_path / 'runs.jsonl').open('w') as stream:
        for index, (status, outcome) in enumerate(events, 1):
            review = {'type': 'approve', 'outcome': outcome, 'status': status}
            row = {
                'trial': index,
                'scenario': 'race',
                'completion': {'start_ns': 0, 'end_ns': 3_000_000, 'discarded': index != 2},
                'requests': [
                    {'start_ns': 1_000_000, 'end_ns': 4_000_000, 'receipt': {'type': 'cancel'}},
                    {'start_ns': 2_000_000, 'end_ns': 5_000_000, 'receipt': review},
                ],
            }
            print(json.dumps(row), file=stream)

    plot_races(tmp_path)
    chart = ElementTree.parse(tmp_path / 'races.svg')
    bars = chart.findall('.//{*}rect')[1:]
    assert len(bars) == 9
    assert len({bar.get('width') for bar in bars}) == 1
    assert {'До черновика', 'Публикация в очереди', 'После отмены'} <= set(chart.getroot().itertext())
