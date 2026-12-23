"""Лимиты общей базы и явный отказ от новой заявки."""

import json
from pathlib import Path

import pytest

from incident_investigator.cli import main


def test_capacity_commands(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Применить настройки ко всем командам и отличить перегрузку от отказа инженера."""
    monkeypatch.setenv('INCIDENT_DATA_DIR', str(tmp_path))
    assert main(['limits']) == 0
    assert json.loads(capsys.readouterr().out) == {'max_jobs': 100, 'max_running': 4, 'per_tenant': 3}

    assert main(['limits', '--max-jobs', '1', '--max-running', '1', '--per-tenant', '1']) == 0
    saved = json.loads(capsys.readouterr().out)
    assert main(['limits']) == 0
    assert json.loads(capsys.readouterr().out) == saved == {'max_jobs': 1, 'max_running': 1, 'per_tenant': 1}

    submit = ['submit', 'scenarios/upload.json', '--tenant', 'media', '--key']
    for _ in range(2):
        assert main([*submit, 'first']) == 0
        assert json.loads(capsys.readouterr().out) == {'job_id': 1}
    assert main([*submit, 'second']) != 0
    assert json.loads(capsys.readouterr().out) == {'error': 'queue_full', 'max_jobs': 1}


@pytest.mark.parametrize('values', [(0, 4, 3), (10, 0, 1), (10, 4, -1), (10, 1, 2)])
def test_invalid_limits(tmp_path: Path, values: tuple[int, int, int]) -> None:
    """Отклонить некорректные лимиты до записи в базу."""
    total, running, team = map(str, values)
    with pytest.raises(SystemExit) as exc:
        main(
            ['limits', '--data-dir', str(tmp_path), '--max-jobs', total, '--max-running', running, '--per-tenant', team]
        )
    assert exc.value.code == 2
