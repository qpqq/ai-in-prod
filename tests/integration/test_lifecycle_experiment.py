"""Независимая сверка журналов стенда с внешними событиями."""

import json
import subprocess
import sys
from pathlib import Path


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
