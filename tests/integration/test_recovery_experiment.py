"""Проверка воспроизводимости измерений без пользовательских баз и токенов."""

import csv
import json
import subprocess
import sys
from pathlib import Path


def test_recovery_experiment(tmp_path: Path) -> None:
    """Сверить сводку с независимым пересчётом по меткам дочерних процессов."""
    subprocess.run(
        [sys.executable, '-m', 'scripts.recovery', '--runs', '1', '--output', str(tmp_path)],
        check=True,
        timeout=60,
    )

    raw = [json.loads(line) for line in (tmp_path / 'runs.jsonl').read_text().splitlines()]
    with (tmp_path / 'measurements.csv').open() as stream:
        rows = list(csv.DictReader(stream))

    assert len(rows) == len(raw) == 6
    for row, run in zip(rows, raw, strict=True):
        assert row['scenario'] == run['scenario']
        assert row['status'] == run['status']
        assert int(row['posts']) == len(run['deliveries'])
        assert int(row['incidents']) == len(run['incidents'])

        trace = run['trace']
        assert float(row['elapsed_ms']) == (trace[-1]['at_ns'] - run['start_ns']) / 1e6
        if run['scenario'] in ('between_steps', 'during_model'):
            # Время загрузки второго процесса в задержку после готовности не входит.
            resumed = next(i for i, mark in enumerate(trace) if mark['kind'] == 'kill') + 1
            ready, call = trace[resumed : resumed + 2]
            assert ready['kind'] == 'ready' and call['kind'] == 'model'
            assert float(row['resume_ms']) == (call['at_ns'] - ready['at_ns']) / 1e6
        else:
            assert not row['resume_ms'] and not row['restart_ms']
