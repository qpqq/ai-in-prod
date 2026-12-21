"""Независимая сверка журналов стенда с внешними событиями."""

import csv
import json
import subprocess
import sys
from pathlib import Path
from statistics import median

import pytest


def test_lifecycle_experiment(tmp_path: Path) -> None:
    """Воспроизвести серию с нуля и проверить переходы, дубли и границы измерений."""
    subprocess.run(
        [sys.executable, '-m', 'scripts.lifecycle', '--output', str(tmp_path)],
        check=True,
        timeout=60,
    )
    config = json.loads((tmp_path / 'config.json').read_text())
    rows = [json.loads(line) for line in (tmp_path / 'runs.jsonl').read_text().splitlines()]
    runs = {run['scenario']: run for run in rows}
    assert len(rows) == len(runs) == 12
    assert list(runs) == config['scenarios']

    # Перечитываем траекторию каждой заявки отдельно, включая опыт с одним воркером.
    for run in rows:
        for job in run['jobs']:
            state = 'QUEUED'
            for change in run['transitions']:
                if change['job_id'] == job['job_id']:
                    assert state in ('QUEUED', 'RUNNING', 'WAITING_EVENT')
                    assert change['previous'] == state
                    state = change['current']
            assert state == job['status']
        assert all(r['start_ns'] <= r['end_ns'] for r in run['requests'])

    assert runs['on_time']['jobs'][0]['status'] == 'SUCCEEDED'
    assert runs['timeout']['jobs'][0]['status'] == 'TIMED_OUT'
    assert not runs['timeout']['requests']
    assert runs['after_cancel']['requests'][-1]['receipt']['outcome'] == 'wrong_state'
    assert runs['after_timeout']['requests'][-1]['receipt']['outcome'] == 'expired'

    duplicate = runs['duplicate']
    assert len(duplicate['requests']) == 3
    assert len(duplicate['events']) == len(duplicate['deliveries']) == len(duplicate['incidents']) == 1
    assert sum(t['previous'] == 'WAITING_EVENT' for t in duplicate['transitions']) == 1

    # Порядок участников гонки заранее неизвестен. Сверяем решение с записанной очередью.
    race = runs['race']
    assert {r['receipt']['type'] for r in race['requests']} == {'approve', 'cancel'}
    assert race['jobs'][0]['status'] == 'CANCELLED' and not race['incidents']
    waited = any(t['current'] == 'WAITING_EVENT' for t in race['transitions'])
    assert race['completion']['discarded'] != waited

    before, after = runs['restart']['workers']
    assert before['pid'] != after['pid']
    assert before['deadline'] == after['deadline']
    assert before['approval_id'] == after['approval_id'] == runs['restart']['jobs'][0]['approval_id']
    assert [r['receipt']['outcome'] for r in runs['restart']['requests']] == ['wrong_approval', 'accepted']

    for scenario in ('cancel_queued', 'queue_timeout'):
        assert runs[scenario]['jobs'][0]['steps'][0]['attempts'] == 0
    boundary = runs['deadline_boundary']
    assert boundary['events'][0]['received_at'] == boundary['jobs'][0]['deadline']
    active = runs['cancel_running']
    assert active['stopped_ns'] - active['requests'][0]['end_ns'] >= config['remaining_call_s'] * 1e9

    # Вторая заявка успела опубликоваться, пока первая ещё ждала инженера.
    slot = runs['single_slot']['transitions']
    assert [(t['job_id'], t['current']) for t in slot[-2:]] == [(2, 'SUCCEEDED'), (1, 'CANCELLED')]

    # Пересчёт не должен зависеть от наличия живой очереди или от порядка строк в CSV.
    _check_measurements(tmp_path, runs)


def _check_measurements(directory: Path, runs: dict[str, dict]) -> None:
    """Сверить выборку переходов и время остановки по исходным меткам одного прогона."""
    summary = json.loads((directory / 'summary.json').read_text())
    with (directory / 'measurements.csv').open() as stream:
        samples = list(csv.DictReader(stream))

    assert len(samples) == summary['requests'] == sum(len(r['requests']) for r in runs.values())
    assert summary['invalid_transitions'] == summary['terminal_changes'] == 0
    assert summary['categories']['duplicate'] == 2
    assert summary['categories']['deadline'] == 1
    assert summary['categories']['wrong_approval'] == 1
    assert summary['late'] == 3 + sum(
        e['status'] == 'CANCELLED' and e['type'] == 'approve' for e in runs['race']['events']
    )

    # Для каждого принятого event_id берём только первую доставку. В deadline_boundary
    # обработчик сам завершает ожидание, хотя согласование уже опоздало.
    delays = []
    for name, run in runs.items():
        seen = set()
        for request in run['requests']:
            event = request['receipt']
            if event['event_id'] in seen:
                continue
            seen.add(event['event_id'])
            if event['outcome'] == 'accepted' or name == 'deadline_boundary':
                delays.append((request['end_ns'] - request['start_ns']) / 1e6)

    assert sorted(float(s['transition_ms']) for s in samples if s['transition_ms']) == sorted(delays)
    stats = summary['transition_ms']['all']
    assert stats['n'] == len(delays)
    assert stats['p50'] == pytest.approx(median(delays), abs=1e-6)

    # Проверяем линейную интерполяцию независимо от statistics.quantiles.
    rank = (len(delays) - 1) * 0.95
    low, high = sorted(delays)[int(rank) : int(rank) + 2]
    assert stats['p95'] == pytest.approx(low + (high - low) * (rank % 1), abs=1e-6)

    for name, returned in (
        ('cancel_running', runs['cancel_running']['stopped_ns']),
        ('race', runs['race']['completion']['end_ns']),
    ):
        sample = next(s for s in samples if s['scenario'] == name and s['kind'] == 'cancel')
        cancel = next(r for r in runs[name]['requests'] if r['receipt']['type'] == 'cancel')
        assert float(sample['stop_ms']) == (max(returned, cancel['end_ns']) - cancel['start_ns']) / 1e6
        assert float(sample['after_confirmation_ms']) == max(0, returned - cancel['end_ns']) / 1e6


def test_recalculate_detects_invalid_transitions(tmp_path: Path) -> None:
    """Обнаружить запрещённый переход и выход из конечного состояния даже без событий."""
    config = {'runs': 1, 'scenarios': ['queue_timeout']}
    run = {
        'scenario': 'queue_timeout',
        'trial': 1,
        'jobs': [{'job_id': 1, 'status': 'TIMED_OUT'}],
        'events': [],
        'requests': [],
        # Первая запись по position перескакивает из очереди прямо в ожидание.
        # После обычного таймаута заявка незаконно возвращается в очередь.
        'transitions': [
            {'position': 2, 'job_id': 1, 'previous': 'WAITING_EVENT', 'current': 'TIMED_OUT', 'at': 1},
            {'position': 1, 'job_id': 1, 'previous': 'QUEUED', 'current': 'WAITING_EVENT', 'at': 1},
            {'position': 3, 'job_id': 1, 'previous': 'TIMED_OUT', 'current': 'QUEUED', 'at': 1},
            {'position': 4, 'job_id': 1, 'previous': 'QUEUED', 'current': 'TIMED_OUT', 'at': 1},
        ],
    }
    (tmp_path / 'config.json').write_text(json.dumps(config))
    (tmp_path / 'runs.jsonl').write_text(json.dumps(run))

    subprocess.run(
        [sys.executable, '-m', 'scripts.lifecycle', '--recalculate', '--output', str(tmp_path)],
        check=True,
        timeout=10,
    )
    summary = json.loads((tmp_path / 'summary.json').read_text())
    assert summary['invalid_transitions'] == 2
    assert summary['terminal_changes'] == 1
    assert summary['transition_ms']['all'] == {'n': 0}
    assert (tmp_path / 'runs.jsonl').read_text() == json.dumps(run)
