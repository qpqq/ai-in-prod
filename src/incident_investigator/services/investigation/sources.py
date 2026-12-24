"""Инструменты чтения локального снимка. Границы доступа определяет сохранённый алерт."""

import csv
import json
import re
from collections import Counter
from datetime import datetime, timedelta
from difflib import unified_diff
from pathlib import Path
from typing import Any

from incident_investigator.schemas.alert import SearchWindow
from incident_investigator.schemas.investigation import Action
from incident_investigator.schemas.telemetry import DeploymentStatus

from .context import REVISION, InvestigationError

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_RESULT_BYTES = 2300
MAX_LOG_FILES = 12
MAX_RELEASES = 5
IDENTIFIER = re.compile(r'[a-z0-9][a-z0-9_-]{0,63}')
# Переносы внутри traceback остаются частью одной записи.
LOG_START = re.compile(r'^(\d{4}-\d\d-\d\dT\S+) ([A-Z]+) ', re.MULTILINE)


class _Snapshot:
    """Чтение одного набора телеметрии в границах сохранённого окна расследования."""

    def __init__(self, root: Path, window: SearchWindow) -> None:
        """Проверить идентификаторы до подстановки в пути и шаблоны имён файлов."""
        if not IDENTIFIER.fullmatch(window.dataset) or not IDENTIFIER.fullmatch(window.service):
            raise InvestigationError('Invalid dataset or service')

        path = root / window.dataset
        directory = path.resolve()
        if not directory.is_relative_to(root.resolve()) or path.is_symlink():
            raise InvestigationError('Invalid dataset path')

        # Отсутствие всего набора обычно означает устаревшие локальные выгрузки.
        # Пустая выборка из существующего снимка остаётся допустимым результатом.
        if not directory.is_dir():
            raise InvestigationError(f'Missing snapshot dataset: {window.dataset}')

        self.directory = directory
        self.window = window

    def query(self, action: Action, args: dict[str, Any]) -> dict[str, Any]:
        """Выбрать инструмент, сохраняя исходные границы чтения для каждого запроса."""
        if action == Action.LOGS:
            return self._logs(args)

        if action in (Action.LIST_METRICS, Action.METRICS):
            return self._metrics(args.get('names'))

        if action == Action.STORAGE:
            return self._storage()

        if action == Action.DEPLOYMENTS:
            releases = self._deployments()
            return {'releases': releases} if releases else {}

        if action == Action.CONFIG:
            return self._config(args['before'], args['after'])

        raise InvestigationError('Unknown tool')

    def _text(self, path: Path) -> str:
        """Читать только файлы текущего набора, учитывая символьные ссылки и размер."""
        if not path.resolve().is_relative_to(self.directory):
            raise InvestigationError('Invalid source path')

        with path.open('rb') as stream:
            data = stream.read(MAX_FILE_BYTES + 1)
        if len(data) > MAX_FILE_BYTES:
            raise InvestigationError('Source exceeds the file size limit')

        return data.decode('utf-8')

    def _logs(self, args: dict[str, Any]) -> dict[str, Any]:
        """Посчитать все совпадения и вернуть последние записи со ссылками на файлы."""
        start, end = self.window.start, self.window.end
        if 'minutes' in args:
            start = max(start, end - timedelta(minutes=args['minutes']))

        paths = sorted((self.directory / 'logs').glob(f'{self.window.service}-[0-9][0-9].log'))
        if len(paths) > MAX_LOG_FILES:
            raise InvestigationError('Too many log files')

        matches = []
        for path in paths:
            body = self._text(path)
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

        matches.sort()
        samples = [{'file': name, 'entry': entry} for _, name, entry in matches[-args['limit'] :]]

        # Хронология и охват относятся ко всей выборке, даже когда последние ошибки одинаковы.
        return {
            'matches': len(matches),
            'first_seen': matches[0][0].isoformat(),
            'last_seen': matches[-1][0].isoformat(),
            'by_file': dict(Counter(name for _, name, _ in matches)),
            'samples': samples,
        }

    def _storage(self) -> dict[str, Any]:
        """Вернуть крайние замеры каталогов внутри окна, без доступа к путям хоста."""
        rows = csv.DictReader(self._text(self.directory / 'storage.tsv').splitlines(), delimiter='\t')
        samples: dict[datetime, dict[str, dict[str, int]]] = {}

        for item in rows:
            if item['service'] != self.window.service:
                continue
            at = datetime.fromisoformat(item['timestamp'])
            if self.window.start <= at <= self.window.end:
                directories = samples.setdefault(at, {})
                if item['path'] in directories:
                    raise InvestigationError('Duplicate storage sample')
                directories[item['path']] = {'bytes': int(item['bytes']), 'files': int(item['files'])}

        if not samples:
            return {}

        # Если в окно попал только один обход, изменение за период оценить нельзя.
        times = sorted({min(samples), max(samples)})
        return {'snapshots': [{'at': at.isoformat(), 'directories': samples[at]} for at in times]}

    def _metrics(self, names: list[str] | None) -> dict[str, Any]:
        """Выбрать только наблюдаемые в окне ряды. Каталог не раскрывает их значений."""
        matrix = json.loads(self._text(self.directory / 'metrics.json'))['data']['result']
        lower, upper = self.window.start.timestamp(), self.window.end.timestamp()
        series = {}

        for row in matrix:
            labels = row['metric']
            name = labels['__name__']
            if labels['service'] != self.window.service or (names is not None and name not in names):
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

    def _deployments(self) -> list[dict[str, Any]]:
        """Ограничить общий журнал CI завершившимися выпусками нужного сервиса."""
        releases = []

        for line in self._text(self.directory / 'deployments.jsonl').splitlines():
            item = json.loads(line)

            # Журнал CI общий для нескольких сервисов. Фильтруем его до ограничения выдачи.
            if item['service'] != self.window.service:
                continue
            if not self.window.start <= datetime.fromisoformat(item['finished_at']) <= self.window.end:
                continue

            if (
                item['status'] not in list(DeploymentStatus)
                or not REVISION.fullmatch(item['revision'])
                or not REVISION.fullmatch(item['previous_revision'])
            ):
                raise InvestigationError('Invalid deployment record')

            releases.append(item)

        return sorted(releases, key=lambda item: item['finished_at'], reverse=True)[:MAX_RELEASES]

    def _config(self, before: str, after: str) -> dict[str, str]:
        """Построить diff двух ревизий из доступной истории релизов."""
        # Между выбором действия и чтением мог смениться процесс или снимок.
        # Повторно проверяем принадлежность обеих ревизий сервису и окну алерта.
        if not any(
            release['status'] == DeploymentStatus.SUCCESS
            and (release['previous_revision'], release['revision']) == (before, after)
            for release in self._deployments()
        ):
            return {}

        old = self._text(self.directory / 'configs' / f'{before}.yaml')
        new = self._text(self.directory / 'configs' / f'{after}.yaml')

        diff = unified_diff(old.splitlines(keepends=True), new.splitlines(keepends=True), fromfile=before, tofile=after)
        return {'diff': ''.join(diff)}


def read_source(root: Path, window: SearchWindow, action: Action, args: dict[str, Any]) -> dict[str, Any]:
    """Выполнить один проверенный запрос. Отсутствующий файл даёт пустой ответ."""
    try:
        # Каждый шаг восстанавливает границы из своей заявки, даже при смене воркера.
        data = _Snapshot(root, window).query(action, args)

        # Этот же ответ попадёт в SQLite и во все последующие запросы к модели.
        if len(json.dumps(data).encode()) > MAX_RESULT_BYTES:
            raise InvestigationError('Tool result exceeds the size limit')

        return data

    except FileNotFoundError:
        return {}
    except (OSError, ValueError, TypeError, KeyError, OverflowError) as exc:
        raise InvestigationError(f'Cannot read {action} evidence') from exc
