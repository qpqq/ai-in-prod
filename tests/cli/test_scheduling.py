"""Выбор политики при независимых запусках worker --once."""

import json
from pathlib import Path

import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.cli import main


@pytest.mark.parametrize(
    ('options', 'expected'),
    [
        ([], [1, 3, 4, 2]),
        (['--scheduling', 'round-robin'], [1, 3, 4, 2]),
        (['--scheduling', 'fifo'], [1, 2, 3, 4]),
    ],
)
def test_worker_order(
    options: list[str],
    expected: list[int],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """При том же потоке заявок выбор политики меняет порядок выдачи между командами."""
    monkeypatch.setenv('INCIDENT_SNAPSHOTS', str(tmp_path))
    monkeypatch.delenv('INCIDENT_STATUS_URL', raising=False)
    alert = json.loads(Path('scenarios/upload.json').read_text())
    with open_jobs(tmp_path) as jobs:
        for index, tenant in enumerate(('a', 'a', 'b', 'c')):
            jobs.submit(tenant, str(index), alert)

    # Каждый вызов открывает базу заново. Курсор не должен теряться между запусками.
    for job_id in expected:
        assert main(['worker', '--data-dir', str(tmp_path), '--once', *options]) == 0
        event = json.loads(capsys.readouterr().out)
        assert event['job_id'] == job_id
        assert event['step'] == 'prepare'
