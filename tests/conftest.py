"""Общий снимок для чтения в тестах без зависимости от локальных файлов стенда."""

from pathlib import Path

import pytest

from incident_investigator.telemetry.generator import generate


@pytest.fixture(scope='session')
def snapshots(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Создать выгрузки один раз, отдельно от каталогов состояния воркеров."""
    root = tmp_path_factory.mktemp('telemetry') / 'snapshots'
    generate(root)
    return root
