"""Инструменты чтения локального снимка. Границы доступа определяет сохранённый алерт."""

import json
import re
from datetime import datetime, timedelta
from difflib import unified_diff
from pathlib import Path
from typing import Any

from incident_investigator.schemas.alert import SearchWindow
from incident_investigator.schemas.enums import Action, DeploymentStatus

from .context import REVISION, InvestigationError

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_RESULT_BYTES = 2300
MAX_LOG_FILES = 12
MAX_RELEASES = 5
IDENTIFIER = re.compile(r'[a-z0-9][a-z0-9_-]{0,63}')
# Переносы внутри traceback остаются частью одной записи.
LOG_START = re.compile(r'^(\d{4}-\d\d-\d\dT\S+) ([A-Z]+) ', re.MULTILINE)


def _text(root: Path, path: Path) -> str:
    """Читать только файлы текущего набора, учитывая символьные ссылки и размер."""
    if not path.resolve().is_relative_to(root):
        raise InvestigationError('Invalid source path')

    with path.open('rb') as stream:
        data = stream.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES:
        raise InvestigationError('Source exceeds the file size limit')

    return data.decode('utf-8')


def _logs(root: Path, service: str, start: datetime, end: datetime, args: dict[str, Any]) -> dict[str, Any]:
    """Посчитать все совпадения и вернуть последние записи со ссылками на файлы."""
    if 'minutes' in args:
        start = max(start, end - timedelta(minutes=args['minutes']))

    paths = sorted((root / 'logs').glob(f'{service}-[0-9][0-9].log'))
    if len(paths) > MAX_LOG_FILES:
        raise InvestigationError('Too many log files')

    matches = []
    for path in paths:
        body = _text(root, path)
        records = list(LOG_START.finditer(body))

        # Ищем подстроку во всём исключении. Название ошибки обычно находится в последней строке.
        for index, record in enumerate(records):
            if 'level' in args and record[2] != args['level']:
                continue

            at = datetime.fromisoformat(record[1])
            if not start <= at <= end:
                continue

            stop = records[index + 1].start() if index + 1 < len(records) else len(body)
            entry = body[record.start() : stop].rstrip()
            if args['contains'] in entry.casefold():
                matches.append((at, path.name, entry))

    # Сначала объединяем реплики. Иначе первые три записи могли бы прийти с одного инстанса.
    if not matches:
        return {}

    samples = [{'file': name, 'entry': entry} for _, name, entry in sorted(matches)[-args['limit'] :]]
    return {'matches': len(matches), 'samples': samples}


def _metrics(root: Path, service: str, start: datetime, end: datetime, names: list[str] | None) -> dict[str, Any]:
    """Выбрать только наблюдаемые в окне ряды. Каталог не раскрывает их значений."""
    matrix = json.loads(_text(root, root / 'metrics.json'))['data']['result']
    lower, upper = start.timestamp(), end.timestamp()
    series = {}

    for row in matrix:
        labels = row['metric']
        name = labels['__name__']
        if labels['service'] != service or (names is not None and name not in names):
            continue

        # В каталог попадут только ряды с хотя бы одной точкой в окне алерта.
        values = [[ts, value] for ts, value in row['values'] if lower <= ts <= upper]
        if not values:
            continue

        # На стенде один ряд на имя. Нельзя молча затереть данные другой реплики.
        if name in series:
            raise InvestigationError('Ambiguous metric series')

        series[name] = {'labels': labels, 'values': values}

    if not series:
        return {}

    return {'names': sorted(series)} if names is None else {'series': series}


def _deployments(root: Path, service: str, start: datetime, end: datetime) -> list[dict[str, Any]]:
    """Ограничить общий журнал CI завершившимися выпусками нужного сервиса."""
    releases = []

    for line in _text(root, root / 'deployments.jsonl').splitlines():
        item = json.loads(line)

        # Журнал CI общий для нескольких сервисов. Фильтруем его до ограничения выдачи.
        if item['service'] != service or not start <= datetime.fromisoformat(item['finished_at']) <= end:
            continue

        if (
            item['status'] not in list(DeploymentStatus)
            or not REVISION.fullmatch(item['revision'])
            or not REVISION.fullmatch(item['previous_revision'])
        ):
            raise InvestigationError('Invalid deployment record')

        releases.append(item)

    return sorted(releases, key=lambda item: item['finished_at'], reverse=True)[:MAX_RELEASES]


def _config(
    root: Path,
    releases: list[dict[str, Any]],
    before: str,
    after: str,
) -> dict[str, str]:
    """Построить diff двух ревизий из доступной истории релизов."""
    # Между выбором действия и чтением мог смениться процесс или снимок.
    # Повторно проверяем принадлежность обеих ревизий сервису и окну алерта.
    if not any(
        release['status'] == DeploymentStatus.SUCCESS
        and (release['previous_revision'], release['revision']) == (before, after)
        for release in releases
    ):
        return {}

    old = _text(root, root / 'configs' / f'{before}.yaml')
    new = _text(root, root / 'configs' / f'{after}.yaml')

    diff = unified_diff(old.splitlines(keepends=True), new.splitlines(keepends=True), fromfile=before, tofile=after)
    return {'diff': ''.join(diff)}


def read_source(root: Path, window: SearchWindow, action: Action, args: dict[str, Any]) -> dict[str, Any]:
    """Выполнить один проверенный запрос. Если источник недоступен, вернуть пустой ответ."""
    dataset, service = window.dataset, window.service
    if not IDENTIFIER.fullmatch(dataset) or not IDENTIFIER.fullmatch(service):
        raise InvestigationError('Invalid dataset or service')

    try:
        directory = (root / dataset).resolve()
        if not directory.is_relative_to(root.resolve()) or (root / dataset).is_symlink():
            raise InvestigationError('Invalid dataset path')

        start, end = window.start, window.end

        if action == Action.LOGS:
            data = _logs(directory, service, start, end, args)

        elif action in (Action.LIST_METRICS, Action.METRICS):
            data = _metrics(directory, service, start, end, args.get('names'))

        elif action == Action.DEPLOYMENTS:
            releases = _deployments(directory, service, start, end)
            data = {'releases': releases} if releases else {}

        elif action == Action.CONFIG:
            releases = _deployments(directory, service, start, end)
            data = _config(directory, releases, args['before'], args['after'])

        else:
            raise InvestigationError('Unknown tool')

        # Этот же ответ попадёт в SQLite и во все последующие запросы к модели.
        if len(json.dumps(data).encode()) > MAX_RESULT_BYTES:
            raise InvestigationError('Tool result exceeds the size limit')

        return data

    except FileNotFoundError:
        return {}
    except (OSError, ValueError, TypeError, KeyError, OverflowError) as exc:
        raise InvestigationError(f'Cannot read {action} evidence') from exc
