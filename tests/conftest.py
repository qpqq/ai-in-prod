"""Общий снимок для чтения в тестах без зависимости от локальных файлов стенда."""

import json
from pathlib import Path

import pytest

from incident_investigator.schemas.alert import Alert, SearchWindow
from incident_investigator.schemas.enums import Action
from incident_investigator.schemas.investigation import Observation
from incident_investigator.services.investigation.context import Context
from incident_investigator.telemetry.generator import generate


@pytest.fixture(scope='session')
def snapshots(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Создать выгрузки один раз, отдельно от каталогов состояния воркеров."""
    root = tmp_path_factory.mktemp('telemetry') / 'snapshots'
    generate(root)
    return root


@pytest.fixture
def context() -> Context:
    """Начать проверку модели с тем же сигналом и окном, что получает воркер."""
    alert = Alert.parse(json.loads(Path('scenarios/payment.json').read_text()))
    return Context(alert, SearchWindow.before(alert), [])


@pytest.fixture
def log_read() -> Observation:
    """Одно чтение с нормализованными фильтрами и ссылкой для черновика."""
    return Observation(
        action=Action.LOGS,
        arguments={'level': 'ERROR', 'contains': '', 'limit': 3, 'minutes': 15},
        id='S1',
        data={'matches': 12},
    )
