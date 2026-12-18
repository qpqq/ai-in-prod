"""Сквозная проверка CLI и воркера в независимых процессах."""

import json
import os
import subprocess
import sys
from pathlib import Path
from shutil import copyfile


def test_worker_uses_persisted_alert(tmp_path: Path) -> None:
    """После выхода CLI и удаления источника воркер использует снимок, сохранённый в БД."""
    command = Path(sys.executable).with_name('investigator')
    env = os.environ | {'INCIDENT_DATA_DIR': str(tmp_path / 'state')}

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
    assert run('worker', '--once') == {'status': 'IDLE'}

    after = run('status', job_id)
    assert after['status'] == 'QUEUED'
    assert [(step['name'], step['status']) for step in after['steps']] == [
        ('prepare', 'SUCCEEDED'),
        ('investigate', 'QUEUED'),
    ]
    assert after['steps'][0]['result'] == result['result']
