"""Доступ к локальному снимку ограничен окном, сервисом и параметрами запроса."""

from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest

from incident_investigator.schemas.alert import SearchWindow
from incident_investigator.schemas.investigation import Action
from incident_investigator.services.investigation.context import InvestigationError
from incident_investigator.services.investigation.sources import read_source

WINDOW = SearchWindow.from_record(
    {
        'dataset': 'payments-v2',
        'service': 'payment-service',
        'from': '2026-12-01T02:59Z',
        'to': '2026-12-01T03:14Z',
    }
)


def test_search_logs(snapshots: Path) -> None:
    """Подстрока из traceback находит всю запись, включая путь к файлу и заголовок."""
    args = {'level': 'ERROR', 'limit': 1, 'contains': 'queuepool'}
    data = read_source(snapshots, WINDOW, Action.LOGS, args)

    assert data['matches'] > 1
    (sample,) = data['samples']
    assert sample['file'].startswith('payment-service-')
    assert 'ERROR app.api' in sample['entry'] and 'QueuePool' in sample['entry']
    assert 'uvicorn.access' not in sample['entry']

    assert not read_source(snapshots, replace(WINDOW, service='other'), Action.LOGS, args)
    assert not read_source(
        snapshots, replace(WINDOW, end=datetime.fromisoformat('2026-12-01T03:12Z')), Action.LOGS, args
    )

    # Переподключение к Redis произошло раньше. Узкий поиск не должен его вернуть.
    assert not read_source(snapshots, WINDOW, Action.LOGS, {'minutes': 1, 'limit': 1, 'contains': 'redis'})
    assert read_source(snapshots, WINDOW, Action.LOGS, {'limit': 1, 'contains': 'redis'})


def test_select_metrics(snapshots: Path) -> None:
    """Список имён и выборка одного ряда не раскрывают остальные показатели."""
    catalog = read_source(snapshots, WINDOW, Action.LIST_METRICS, {})
    assert set(catalog) == {'names'} and 'db_pool_size' in catalog['names']

    data = read_source(snapshots, WINDOW, Action.METRICS, {'names': ['db_pool_size']})
    assert set(data['series']) == {'db_pool_size'}
    assert len(data['series']['db_pool_size']['values']) == 16
    assert not read_source(snapshots, WINDOW, Action.METRICS, {'names': ['absent']})


def test_metrics_respect_each_search_window(snapshots: Path) -> None:
    """Соседние расследования одного снимка могут иметь разные сервисы и интервалы."""
    args = {'names': ['db_pool_size']}
    narrow = replace(WINDOW, start=WINDOW.end)

    # На границе интервала остаётся одна точка. Соседний сервис её не видит.
    data = read_source(snapshots, narrow, Action.METRICS, args)
    values = data['series']['db_pool_size']['values']
    assert [ts for ts, _ in values] == [WINDOW.end.timestamp()]
    assert not read_source(snapshots, replace(narrow, service='other'), Action.METRICS, args)

    # Следующий запрос с исходным окном снова захватывает все точки.
    full = read_source(snapshots, WINDOW, Action.METRICS, args)
    assert len(full['series']['db_pool_size']['values']) == 16


def test_deployment_scope(snapshots: Path) -> None:
    """Из смешанного журнала выдаётся только релиз сервиса в интервале расследования."""
    data = read_source(snapshots, WINDOW, Action.DEPLOYMENTS, {})
    assert [row['service'] for row in data['releases']] == ['payment-service']
    assert not read_source(
        snapshots, replace(WINDOW, end=datetime.fromisoformat('2026-12-01T03:11Z')), Action.DEPLOYMENTS, {}
    )


def test_paths_cannot_escape_dataset(tmp_path: Path) -> None:
    """Ни идентификатор набора, ни ссылка внутри него не должны вести за его границы."""
    with pytest.raises(InvestigationError):
        read_source(tmp_path, replace(WINDOW, dataset='../other'), Action.LIST_METRICS, {})

    root = tmp_path / WINDOW.dataset
    root.mkdir()
    (root / 'metrics.json').symlink_to(tmp_path / 'other')

    with pytest.raises(InvestigationError, match='source path'):
        read_source(tmp_path, WINDOW, Action.LIST_METRICS, {})


def test_configuration_is_scoped_to_release(snapshots: Path) -> None:
    """Ревизии действительно существуют, но без релиза внутри окна сравнивать их нельзя."""
    release = read_source(snapshots, WINDOW, Action.DEPLOYMENTS, {})['releases'][0]
    pair = {'before': release['previous_revision'], 'after': release['revision']}

    assert 'DB_POOL_SIZE' in read_source(snapshots, WINDOW, Action.CONFIG, pair)['diff']
    assert not read_source(
        snapshots, replace(WINDOW, end=datetime.fromisoformat('2026-12-01T03:11Z')), Action.CONFIG, pair
    )
    assert not read_source(snapshots, replace(WINDOW, service='upload-service'), Action.CONFIG, pair)


def test_log_summary_includes_all_replicas(snapshots: Path) -> None:
    """Ограничение числа примеров не влияет на временные границы и разбивку ошибок."""
    args = {'level': 'ERROR', 'limit': 1, 'contains': 'queuepool'}
    data = read_source(snapshots, WINDOW, Action.LOGS, args)
    assert len(data['samples']) == 1 and len(data['by_file']) == 3
    assert sum(data['by_file'].values()) == data['matches']
    start, end = (datetime.fromisoformat(data[key]) for key in ('first_seen', 'last_seen'))
    assert WINDOW.start <= start < end <= WINDOW.end
    assert datetime.fromisoformat(data['samples'][0]['entry'].split()[0]) == end


def test_storage_scope(snapshots: Path) -> None:
    """Разбивка даёт только замеры запрошенного сервиса и интервала, включая одинокую точку."""
    window = SearchWindow.from_record(
        {
            'dataset': 'uploads-v2',
            'service': 'upload-service',
            'from': '2026-12-01T04:06Z',
            'to': '2026-12-01T04:20Z',
        }
    )
    first, last = read_source(snapshots, window, Action.STORAGE, {})['snapshots']
    assert first['at'] == '2026-12-01T04:10:00+00:00'
    assert last['at'] == window.end.isoformat()
    assert first['directories']['/scratch/parts']['bytes'] < last['directories']['/scratch/parts']['bytes']
    single = replace(window, start=window.end)
    assert read_source(snapshots, single, Action.STORAGE, {})['snapshots'] == [last]
    assert not read_source(snapshots, replace(window, service='other'), Action.STORAGE, {})


def test_missing_dataset_is_not_an_empty_search(tmp_path: Path) -> None:
    """Ошибку версии локальной выгрузки нужно отличать от отсутствия совпадений."""
    with pytest.raises(InvestigationError, match='Missing snapshot dataset'):
        read_source(tmp_path, WINDOW, Action.LIST_METRICS, {})
