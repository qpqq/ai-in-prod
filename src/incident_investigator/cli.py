"""Разбор аргументов и вывод результата в терминал."""

import argparse
import os
import platform
from collections.abc import Callable, Sequence
from importlib.metadata import version
from pathlib import Path

from incident_investigator.services.storage import StorageCheckError, check_storage


def main(
    argv: Sequence[str] | None = None,
    *,
    storage_check: Callable[[Path], str] = check_storage,
) -> int:
    """Передать выбранный каталог сервису и оформить результат для терминала."""
    parser = argparse.ArgumentParser(prog='investigator', description='Incident investigation service')
    parser.add_argument('--version', action='version', version=f'%(prog)s {version("incident-investigator")}')
    commands = parser.add_subparsers(dest='command', required=True)
    check = commands.add_parser('check', help='Verify SQLite storage and runtime versions')
    check.add_argument('--data-dir', type=Path, default=os.getenv('INCIDENT_DATA_DIR', 'var'))

    args = parser.parse_args(argv)
    try:
        sqlite_version = storage_check(args.data_dir)
    except StorageCheckError as exc:
        parser.exit(1, f'Storage check failed for {args.data_dir}: {exc}\n')

    print(f'Python {platform.python_version()} | SQLite {sqlite_version} | WAL OK')
    return 0
