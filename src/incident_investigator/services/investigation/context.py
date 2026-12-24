"""Вход одного решения и проверка ответа перед изменением состояния задачи."""

import re
from dataclasses import dataclass
from typing import Any, Protocol

from incident_investigator.schemas.alert import LOOKBACK_MINUTES, Alert, SearchWindow
from incident_investigator.schemas.investigation import Action, Draft, DraftDecision, ModelMode, Observation, ToolQuery
from incident_investigator.schemas.telemetry import DeploymentStatus, LogLevel
from incident_investigator.services.notices import prepare_notice
from incident_investigator.services.retry import CallError

MAX_READS = 8
MAX_DECISIONS = MAX_READS + 1
MAX_FIELD_CHARS = 1000
MAX_LOG_SAMPLES = 3
MAX_SEARCH_CHARS = 100
MAX_SERIES = 3
REVISION = re.compile(r'[a-f0-9]{7,40}')
METRIC_NAME = re.compile(r'[a-zA-Z_:][a-zA-Z0-9_:]{0,99}')


class InvestigationError(CallError):
    """Невозможно продолжить расследование с полученными данными."""


@dataclass(frozen=True)
class Context:
    """История всех запросов, включая повторные обращения с другими фильтрами."""

    alert: Alert
    window: SearchWindow
    reads: list[Observation]

    @property
    def releases(self) -> list[dict[str, str]]:
        """Разрешить сравнение только для уже найденных успешных релизов."""
        return [
            release
            for item in self.reads
            if item.action == Action.DEPLOYMENTS
            for release in item.data.get('releases', [])
            if release['status'] == DeploymentStatus.SUCCESS
        ]

    @property
    def pending_diffs(self) -> list[dict[str, str]]:
        """Вернуть пары ревизий, для которых ещё не запрашивали разницу."""
        compared = [item.arguments for item in self.reads if item.action == Action.CONFIG]

        # Обе ревизии должны относиться к одному успешному выпуску.
        pairs = [{'before': release['previous_revision'], 'after': release['revision']} for release in self.releases]
        return [pair for pair in pairs if pair not in compared]

    @property
    def allowed(self) -> list[Action]:
        """Оставить бюджет на черновик и исключить уже выполненные запросы без параметров."""
        if len(self.reads) >= MAX_READS:
            return [Action.DRAFT]

        # Для логов и метрик можно менять фильтры. Каталоги на всём окне неизменны.
        actions = [Action.LOGS, Action.METRICS]
        used = {item.action for item in self.reads}
        for action in (Action.LIST_METRICS, Action.DEPLOYMENTS):
            if action not in used:
                actions.append(action)

        # Разбивка по каталогам имеет смысл только для тома, найденного в мониторинге.
        if Action.STORAGE not in used and any(
            row.get('labels', {}).get('mountpoint')
            for item in self.reads
            for row in item.data.get('series', {}).values()
        ):
            actions.append(Action.STORAGE)

        if self.pending_diffs:
            actions.append(Action.CONFIG)

        # Даже пустой ответ позволяет закончить поиск с отметкой о нехватке данных.
        if self.reads:
            actions.append(Action.DRAFT)

        return actions

    @property
    def sources(self) -> list[str]:
        """Ссылаться можно только на фактически полученные результаты."""
        return [item.id for item in self.reads if item.id is not None]

    @staticmethod
    def _log_filters(args: dict[str, Any]) -> dict[str, Any]:
        """Привести поиск к единой форме, чтобы значения по умолчанию не скрывали повторы."""
        if set(args) - {'level', 'contains', 'limit', 'minutes'}:
            raise InvestigationError('Invalid log filters: unexpected field')

        if 'level' in args and args['level'] not in list(LogLevel):
            raise InvestigationError('Invalid log filters: unknown level')

        query = args.get('contains', '')
        if not isinstance(query, str) or len(query) > MAX_SEARCH_CHARS:
            raise InvestigationError('Invalid log filters: expected a short substring')

        # JSON true в Python сравнивается с единицей. Для числовых лимитов такой ввод недопустим.
        limit = args.get('limit', MAX_LOG_SAMPLES)
        if type(limit) is not int or not 1 <= limit <= MAX_LOG_SAMPLES:
            raise InvestigationError('Invalid log filters: sample limit out of range')

        minutes = args.get('minutes', LOOKBACK_MINUTES)
        if type(minutes) is not int or not 1 <= minutes <= LOOKBACK_MINUTES:
            raise InvestigationError('Invalid log filters: window out of range')

        return {**args, 'contains': query.casefold(), 'limit': limit, 'minutes': minutes}

    @staticmethod
    def _metric_filters(args: dict[str, Any]) -> dict[str, list[str]]:
        """Проверить размер выборки и имена рядов до обращения к матрице."""
        names = args.get('names')
        if set(args) != {'names'} or not isinstance(names, list) or not 1 <= len(names) <= MAX_SERIES:
            raise InvestigationError('Invalid metric selection')

        if not all(isinstance(name, str) and METRIC_NAME.fullmatch(name) for name in names):
            raise InvestigationError('Invalid metric names')

        # Инструмент выбирает множество рядов. Перестановка имён не меняет результат.
        if len(set(names)) != len(names):
            raise InvestigationError('Duplicate metric names')

        return {'names': sorted(names)}

    def _arguments(self, action: Action, args: object) -> dict[str, Any]:
        """Разрешить только параметры выбранного инструмента."""
        if not isinstance(args, dict):
            raise InvestigationError('Expected an arguments object')

        if action == Action.LOGS:
            return self._log_filters(args)

        if action == Action.METRICS:
            selection = self._metric_filters(args)
            # У симулятора есть заранее заданные имена. После чтения каталога сверяем выбор с ним.
            for item in self.reads:
                if item.action != Action.LIST_METRICS:
                    continue
                if not set(selection['names']) <= set(item.data.get('names', [])):
                    raise InvestigationError('Unknown metric in selection')
            return selection

        if action == Action.CONFIG:
            if args not in self.pending_diffs:
                raise InvestigationError('Expected revisions from one observed release')
        elif args:
            raise InvestigationError('Unexpected tool arguments')

        return args

    def _validate_draft(self, raw: dict[str, Any]) -> DraftDecision:
        """Проверить текст отчёта и ссылки на непустые ответы инструментов."""
        fields = ('hypothesis', 'limitations', 'next_check')
        if set(raw) - {'notice'} != {'action', 'sources', *fields}:
            raise InvestigationError('Invalid draft fields')

        for key in fields:
            value = raw[key]
            if not isinstance(value, str) or not value.strip() or len(value) > MAX_FIELD_CHARS:
                raise InvestigationError(f'Invalid draft field: {key}')

        # Номера S1, S2 и далее имеют смысл только внутри текущего расследования.
        sources = raw['sources']
        if not isinstance(sources, list) or not all(isinstance(item, str) and item in self.sources for item in sources):
            raise InvestigationError('Draft cites an unread source')
        if len(set(sources)) != len(sources) or (self.sources and not sources):
            raise InvestigationError('Expected distinct citations for the draft')

        # При пустой выдаче гипотезу модели нельзя выдавать за результат диагностики.
        draft = Draft(
            hypothesis=raw['hypothesis'] if sources else 'Insufficient evidence',
            sources=sources,
            limitations=raw['limitations'],
            next_check=raw['next_check'],
        )
        notice = prepare_notice(self.alert.service, raw.get('notice'))
        return DraftDecision(draft, notice)

    def validate_decision(self, raw: object) -> ToolQuery | DraftDecision:
        """Проверить ответ модели перед записью следующего шага."""
        if not isinstance(raw, dict) or raw.get('action') not in self.allowed:
            raise InvestigationError('Action is unknown or unavailable')

        action = Action(raw['action'])
        if action == Action.DRAFT:
            return self._validate_draft(raw)

        if set(raw) - {'action', 'arguments'}:
            raise InvestigationError('Unexpected tool fields')

        # Сравниваем запросы после нормализации, включая неявные значения параметров.
        args = self._arguments(action, raw.get('arguments', {}))
        if any(item.action == action and item.arguments == args for item in self.reads):
            raise InvestigationError('Repeated query')

        return ToolQuery(action, args)


@dataclass(frozen=True)
class ModelReply:
    """Решение проверяется отдельно от счётчиков, которые присылает сервер."""

    decision: object
    usage: dict[str, int] | None = None


class Model(Protocol):
    """Симулятор и HTTP-клиент получают одинаковый набор данных."""

    mode: ModelMode
    name: str

    def decide(self, context: Context) -> ModelReply:
        """Предложить одно действие или вернуть черновик с источниками."""
        ...
