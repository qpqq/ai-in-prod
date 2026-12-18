"""Проверка аргументов, вывода и кодов завершения команды check."""

from pathlib import Path
from unittest.mock import Mock

import pytest

from incident_investigator.cli import main
from incident_investigator.services.storage import StorageCheckError, check_storage


def test_check_uses_configured_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Без явного пути команда передаёт сервису каталог из окружения и выводит его результат."""
    data_dir = tmp_path / 'state'
    monkeypatch.setenv('INCIDENT_DATA_DIR', str(data_dir))
    check = Mock(spec=check_storage, return_value='3.46.1')

    assert main(['check'], storage_check=check) == 0
    check.assert_called_once_with(data_dir)
    assert capsys.readouterr().out.endswith('SQLite 3.46.1 | WAL OK\n')


def test_check_prefers_explicit_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Явный аргумент --data-dir имеет приоритет над переменной окружения."""
    selected = tmp_path / 'selected'
    monkeypatch.setenv('INCIDENT_DATA_DIR', str(tmp_path / 'default'))
    check = Mock(spec=check_storage, return_value='3.46.1')

    assert main(['check', '--data-dir', str(selected)], storage_check=check) == 0
    check.assert_called_once_with(selected)


def test_check_reports_service_failure(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Ошибку сервиса CLI выводит в stderr с путём и причиной, без трассировки."""
    check = Mock(spec=check_storage, side_effect=StorageCheckError('disk is full'))

    with pytest.raises(SystemExit) as result:
        main(['check', '--data-dir', str(tmp_path)], storage_check=check)

    assert result.value.code == 1
    output = capsys.readouterr()
    assert output.out == ''
    assert output.err == f'Storage check failed for {tmp_path}: disk is full\n'
