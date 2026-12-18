"""Гарантии проверки хранилища, общие для всех способов запуска."""

import sqlite3
from pathlib import Path
from typing import Never

import pytest

from incident_investigator.services.storage import StorageCheckError, check_storage


def test_check_preserves_existing_files(tmp_path: Path) -> None:
    """Проверка удаляет только свои файлы, даже если в каталоге уже есть одноимённая база."""
    existing = tmp_path / 'probe.sqlite3'
    existing.write_bytes(b'original')

    assert check_storage(tmp_path) == sqlite3.sqlite_version

    assert existing.read_bytes() == b'original'
    assert list(tmp_path.iterdir()) == [existing]


def test_check_wraps_filesystem_errors(tmp_path: Path) -> None:
    """Сервис переводит ошибку файловой системы в свою и сохраняет причину для диагностики."""
    invalid = tmp_path / 'file'
    invalid.touch()

    with pytest.raises(StorageCheckError) as error:
        check_storage(invalid)

    assert isinstance(error.value.__cause__, OSError)


def test_check_cleans_up_after_database_failure(tmp_path: Path) -> None:
    """Если открытие базы прервалось, сервис удаляет и временный каталог, и файл."""

    def fail_to_open(path: Path) -> Never:
        """Воспроизвести сбой между созданием файла и включением WAL."""
        path.touch()
        raise sqlite3.OperationalError('database is locked')

    with pytest.raises(StorageCheckError, match='database is locked') as error:
        check_storage(tmp_path, database_factory=fail_to_open)

    assert isinstance(error.value.__cause__, sqlite3.OperationalError)
    assert list(tmp_path.iterdir()) == []
