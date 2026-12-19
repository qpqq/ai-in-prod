"""Сквозная проверка CLI и воркера в независимых процессах."""

import json
import os
import subprocess
import sys
from pathlib import Path
from shutil import copyfile


def test_worker_uses_persisted_alert(tmp_path: Path, snapshots: Path) -> None:
    """После выхода CLI и удаления источника воркер использует снимок, сохранённый в БД."""
    command = Path(sys.executable).with_name('investigator')
    env = os.environ | {'INCIDENT_DATA_DIR': str(tmp_path / 'state'), 'INCIDENT_SNAPSHOTS': str(snapshots)}

    def run(*args: str) -> dict:
        """Запустить установленную команду и дождаться полного завершения процесса."""
        result = subprocess.run([command, *args], env=env, capture_output=True, text=True, timeout=15, check=True)
        return json.loads(result.stdout)

    alert = tmp_path / 'alert.json'
    copyfile('scenarios/payment.json', alert)
    submit = ('submit', str(alert), '--tenant', 'backend', '--key', 'request-1')
    created = run(*submit)
    assert run(*submit) == created
    job_id = str(created['job_id'])
    alert.unlink()

    before = run('status', job_id)
    assert [step['name'] for step in before['steps']] == ['prepare']
    result = run('worker', '--once')
    assert result['job_id'] == created['job_id']
    assert result['step_status'] == 'SUCCEEDED'
    assert result['result']['from'] == '2026-12-01T02:59:00+00:00'

    after = run('status', job_id)
    assert after['status'] == 'QUEUED'
    assert [(step['name'], step['status']) for step in after['steps']] == [
        ('prepare', 'SUCCEEDED'),
        ('investigate', 'QUEUED'),
    ]
    assert after['steps'][0]['result'] == result['result']

    # Процесс, принявший решение, завершается перед вызовом инструмента.
    # Новый воркер обязан прочитать запрошенный документ без второго решения.
    decision = run('worker', '--once')
    assert decision['result']['action'] == 'search_logs'
    assert decision['result']['mode'] == 'simulated'

    first_read = run('worker', '--once')
    assert first_read['result']['id'] == 'S1'
    assert first_read['result']['arguments'] == decision['result']['arguments']
    assert first_read['result']['data']['matches'] > 3

    subprocess.run([command, 'worker', '--drain'], env=env, capture_output=True, timeout=15, check=True)

    ready = run('status', job_id)
    assert ready['status'] == 'WAITING_EVENT'
    assert ready['draft']['sources'] == ['S1', 'S2', 'S3', 'S4', 'S5', 'S6']
    assert '100 to 5' in ready['draft']['hypothesis']

    reads = [step['result'] for step in ready['steps'] if step['name'] == 'read']
    assert [item['action'] for item in reads] == [
        'search_logs',
        'search_logs',
        'query_metrics',
        'query_metrics',
        'list_deployments',
        'diff_config',
    ]
    assert reads[0]['arguments'] != reads[1]['arguments']
    assert reads[-1]['arguments']['after'] == reads[-2]['data']['releases'][0]['revision']
    assert len(ready['steps']) == 14

    assert run('worker', '--once') == {'status': 'IDLE'}
    assert run('status', job_id)['approval_id'] == ready['approval_id']
