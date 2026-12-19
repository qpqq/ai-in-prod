"""Проверка воспроизводимости и взаимной согласованности сырых источников."""

import json
from datetime import datetime
from pathlib import Path

import pytest

from incident_investigator.telemetry.generator import generate


def test_reproducible_snapshots(tmp_path: Path) -> None:
    """Один seed воспроизводит все файлы. Смена seed меняет фоновый трафик."""
    first, second, third = (tmp_path / name for name in ('one', 'two', 'three'))
    generate(first, 77)
    generate(second, 77)
    generate(third, 78)

    files = {path.relative_to(first): path.read_bytes() for path in first.rglob('*') if path.is_file()}
    assert files == {path.relative_to(second): path.read_bytes() for path in second.rglob('*') if path.is_file()}

    log = Path('payments-v1/logs/payment-service-01.log')
    assert files[log] != (third / log).read_bytes()

    # Повторный запуск в занятом каталоге должен оставить первый эксперимент нетронутым.
    with pytest.raises(FileExistsError):
        generate(first, 78)
    assert (first / log).read_bytes() == files[log]


def _metrics(root: Path) -> dict[str, dict[int, float]]:
    """Разобрать матрицу для сверки с UTC-событиями из других файлов."""
    data = json.loads((root / 'metrics.json').read_text())['data']
    assert data['resultType'] == 'matrix'
    return {row['metric']['__name__']: {t: float(v) for t, v in row['values']} for row in data['result']}


def test_payment_timeline(tmp_path: Path) -> None:
    """Уменьшение пула совпадает с релизом, таймауты начинаются позже на всех репликах."""
    generate(tmp_path / 'data')
    root = tmp_path / 'data/payments-v1'

    releases = [json.loads(line) for line in (root / 'deployments.jsonl').read_text().splitlines()]
    assert len({item['service'] for item in releases}) > 1

    (release,) = (item for item in releases if item['service'] == 'payment-service')
    at = datetime.fromisoformat(release['finished_at'])
    time = int(at.timestamp())
    metrics = _metrics(root)

    # Сравниваем настройки в репозитории с измерениями до и после выкладки.
    for key, timestamp, expected in [('previous_revision', time - 60, 100), ('revision', time, 5)]:
        config = (root / 'configs' / f'{release[key]}.yaml').read_text()
        assert f'DB_POOL_SIZE: "{expected}"' in config
        assert metrics['db_pool_size'][timestamp] == expected

    assert metrics['db_pool_waiting'][time - 60] == 0 < metrics['db_pool_waiting'][time + 60]
    assert metrics['http_5xx_per_second'][time + 60] > 0

    logs = list((root / 'logs').glob('*.log'))
    assert len(logs) == release['replicas']

    for path in logs:
        lines = path.read_text().splitlines()
        assert len(lines) > 1000
        assert any('QueuePool' in line for line in lines)
        assert any('redis.client' in line for line in lines)

        first_error = next(line for line in lines if ' ERROR ' in line)
        assert datetime.fromisoformat(first_error.split()[0]) > at


def test_upload_timeline(tmp_path: Path) -> None:
    """Временный раздел заполнился при свободных inode и неизменном пуле."""
    generate(tmp_path / 'data')
    root = tmp_path / 'data/uploads-v1'
    metrics = _metrics(root)

    free = list(metrics['filesystem_avail_bytes'].values())
    assert free[0] > free[-1] == 0
    assert min(metrics['filesystem_files_free'].values()) > 0
    assert len(set(metrics['db_pool_size'].values())) == 1
    assert 'Errno 28' in (root / 'logs/upload-service-01.log').read_text()
