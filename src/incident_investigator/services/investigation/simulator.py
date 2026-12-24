"""Детерминированные решения для повторяемых экспериментов с очередью и сбоями."""

from datetime import datetime

from incident_investigator.schemas.investigation import Action, ModelMode
from incident_investigator.schemas.telemetry import LogLevel

from .context import Context, InvestigationError, ModelReply

type Series = dict[str, dict[int, float]]

# Группы соответствуют отдельным запросам к мониторингу.
DISK = ['filesystem_avail_bytes', 'filesystem_files_free']
TRAFFIC = ['http_requests_per_second', 'http_5xx_per_second', 'db_query_p95_seconds']
POOL = ['db_pool_busy', 'db_pool_size', 'db_pool_waiting']


class Simulator:
    """Выбирать инструменты по исключениям и численным данным без доступа к генератору."""

    mode = ModelMode.SIMULATED
    name = 'rules-v3'

    def decide(self, context: Context) -> ModelReply:
        """Вернуть решение без счётчиков токенов, которых у симулятора нет."""
        return ModelReply(self._choose(context))

    def _choose(self, context: Context) -> dict[str, object]:
        """Проверить сигнал в логах, затем проверить гипотезу по независимым источникам."""
        if not context.reads:
            return {'action': Action.LOGS, 'arguments': {'level': LogLevel.ERROR}}

        # Маршрут определяется содержимым первой выборки. Пустой ответ тоже считается попыткой.
        logs = '\n'.join(sample['entry'] for sample in context.reads[0].data.get('samples', []))
        queried = [item.arguments['names'] for item in context.reads if item.action == Action.METRICS]

        if 'Errno 28' in logs:
            if not queried:
                return {'action': Action.METRICS, 'arguments': {'names': DISK}}

            if decision := self._disk(context, self._series(context)):
                return decision

        elif 'QueuePool' in logs:
            # Уточняем число таймаутов за последние две минуты вместо полного окна.
            if len(context.reads) == 1:
                return {
                    'action': Action.LOGS,
                    'arguments': {'level': LogLevel.ERROR, 'contains': 'QueuePool', 'minutes': 2, 'limit': 1},
                }

            for names in (TRAFFIC, POOL):
                if sorted(names) not in queried:
                    return {'action': Action.METRICS, 'arguments': {'names': names}}

            if decision := self._pool(context, self._series(context)):
                return decision

        return self._draft(
            context,
            'Insufficient evidence',
            'A required signal is missing or does not confirm the failure.',
            'Compare logs and resource metrics around the alert.',
        )

    @staticmethod
    def _draft(context: Context, hypothesis: str, limitations: str, next_check: str) -> dict[str, object]:
        """Сослаться на непустые результаты выполненных проверок."""
        return {
            'action': Action.DRAFT,
            'hypothesis': hypothesis,
            'sources': context.sources,
            'limitations': limitations,
            'next_check': next_check,
        }

    @staticmethod
    def _series(context: Context) -> Series:
        """Собрать полученные из нескольких запросов ряды по именам и временным меткам."""
        result = {}

        # В матрице Prometheus числа приходят строками. Сравнения ниже должны быть числовыми.
        try:
            for item in context.reads:
                for name, row in item.data.get('series', {}).items():
                    result[name] = {ts: float(value) for ts, value in row['values']}
        except (TypeError, ValueError, KeyError) as exc:
            raise InvestigationError('Invalid metric samples') from exc

        return result

    @staticmethod
    def _pool_change(size: dict[int, float], at: int, diff: str) -> str | None:
        """Сверить старое и новое значения в diff с фактическим лимитом на момент выпуска."""
        before = [t for t in size if t < at]
        if not before or at not in size:
            return None

        # Само совпадение по времени с релизом не подтверждает, что лимит изменил именно он.
        old, new = size[max(before)], size[at]
        lines = diff.splitlines()

        if (
            old > new == size[max(size)]
            and f'-  DB_POOL_SIZE: "{old:g}"' in lines
            and f'+  DB_POOL_SIZE: "{new:g}"' in lines
        ):
            return f'The pool limit fell from {old:g} to {new:g} at deployment, likely causing timeouts.'

        return None

    @staticmethod
    def _baseline(series: Series, at: int, end: int) -> str:
        """Сравнить нагрузку и задержку SQL в момент алерта с диапазоном до выпуска."""
        facts = []

        for name, label in [('http_requests_per_second', 'Request rate'), ('db_query_p95_seconds', 'SQL p95')]:
            values = series.get(name, {})
            baseline = [value for ts, value in values.items() if ts < at]
            if not baseline or end not in values:
                continue

            if min(baseline) <= values[end] <= max(baseline):
                facts.append(f'{label} is within the earlier range.')
            else:
                facts.append(f'{label} is outside the earlier range.')

        return ' '.join(facts)

    def _pool(self, context: Context, series: Series) -> dict[str, object] | None:
        """Проверить насыщение пула и при наличии релиза сравнить его конфигурации."""
        if not all(series.get(name) for name in POOL):
            return None

        # Полностью занятый пул может справляться с нагрузкой. Важен ещё и хвост ожидающих запросов.
        busy, size, waiting = (series[name] for name in POOL)
        end = max(size)
        if busy.get(end) != size[end] or waiting.get(end, 0) <= 0:
            return None

        if Action.DEPLOYMENTS in context.allowed:
            return {'action': Action.DEPLOYMENTS}

        # История отсортирована от нового к старому. Проверяем последний успешный выпуск.
        if context.releases and context.reads[-1].action != Action.CONFIG:
            return {'action': Action.CONFIG, 'arguments': context.pending_diffs[0]}

        hypothesis = 'Requests are waiting for available database connections.'
        limitations = 'The cause of pool saturation is unknown.'

        # При отсутствующем или противоречивом diff оставляем вывод на уровне симптома.
        if context.releases:
            at = int(datetime.fromisoformat(context.releases[0]['finished_at']).timestamp())
            diff = context.reads[-1].data.get('diff', '')

            if change := self._pool_change(size, at, diff):
                hypothesis = f'{change} {self._baseline(series, at, end)}'.strip()
                limitations = 'The effect of the change has not been isolated from other release changes.'

        for item in context.reads:
            if item.action == Action.LOGS and item.arguments.get('contains') == 'queuepool':
                matches = item.data.get('matches', 0)
                minutes = item.arguments['minutes']
                hypothesis += f' Sampled logs contain {matches} QueuePool errors in {minutes} min.'

        return self._draft(
            context, hypothesis, limitations, 'Compare connection wait times across application versions.'
        )

    def _disk(self, context: Context, series: Series) -> dict[str, object] | None:
        """Различить нехватку байтов и исчерпание inode на одном срезе метрик."""
        free, inodes = (series.get(name, {}) for name in DISK)
        if not free:
            return None

        end = max(free)
        if free[end] > 0 and inodes.get(end) == 0:
            return self._draft(
                context,
                'The temporary filesystem ran out of inodes while bytes remained available.',
                'The process creating files is unknown.',
                'Check file counts by directory on the temporary filesystem.',
            )

        if free[end] != 0 or inodes.get(end, 0) <= 0:
            return None

        return self._draft(
            context,
            'The temporary filesystem ran out of free space while inodes remained available.',
            'The process responsible for disk growth is unknown.',
            'Check which directories on the temporary filesystem grew before the alert.',
        )
