"""Один шаг расследования между двумя короткими транзакциями."""

from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any, cast
from uuid import uuid4

from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.investigation.context import (
    MAX_DECISIONS,
    Context,
    InvestigationError,
    Model,
    Observation,
    validate_decision,
)
from incident_investigator.schemas.enums import Action, StepName, StepStatus
from incident_investigator.services.notices import prepare_notice

from .execution import Attempt, finish, start
from .jobs import JobError, JobService

type Reader = Callable[[dict[str, str], Action, dict[str, Any]], dict[str, Any]]


@dataclass(frozen=True)
class Work:
    """Только данные, нужные для вызова. Сессия и ORM-объекты остаются в транзакции."""

    attempt: Attempt
    context: Context
    query: dict[str, object] | None
    decisions: int


class InvestigationService:
    """Выполняет одно решение или чтение и атомарно планирует продолжение."""

    def __init__(self, jobs: JobService, model: Model, read: Reader) -> None:
        """Получить общий источник времени, модель и инструмент чтения."""
        self.jobs = jobs
        self.model = model
        self.read = read

    def _restore(self, job: Job, history: Sequence[Step]) -> tuple[Context, dict[str, object] | None, int]:
        """Собрать контекст и найти решение, которое ещё не исполнил инструмент."""
        window: dict[str, str] = {}
        reads: list[Observation] = []
        decisions = 0
        query = None

        # В историю входят также текущий шаг и неудачные попытки. Их данные ещё нельзя цитировать.
        for previous in history:
            if previous.status != StepStatus.SUCCEEDED or previous.result is None:
                continue

            result = previous.result
            if previous.name == StepName.PREPARE:
                window = cast(dict[str, str], result)

            elif previous.name == StepName.INVESTIGATE:
                # После перезапуска нельзя незаметно продолжить реальный прогон симулятором.
                if result['mode'] != self.model.mode or result['model'] != self.model.name:
                    raise JobError(f'Job {job.id} requires the original model and mode')

                decisions += 1
                query = {'action': result['action'], 'arguments': result['arguments']}

            elif previous.name == StepName.READ:
                # Прочитанный результат закрывает предыдущий запрос. Повторять его не нужно.
                reads.append(cast(Observation, result))
                query = None

        return Context(job.alert, window, reads), query, decisions

    def _claim(self) -> Work | None:
        """Восстановить контекст из завершённых шагов и закрепить текущую попытку."""
        with transaction(self.jobs.sessions, write=True) as session:
            steps = StepManager(session)
            pair = steps.first_queued(StepName.INVESTIGATE, StepName.READ)
            if pair is None:
                return None

            job, step = pair
            context, query, decisions = self._restore(job, steps.for_job(job.id))

            attempt = start(job, step, self.jobs.clock())
            return Work(attempt, context, query, decisions)

    def _execute(self, work: Work) -> dict[str, object]:
        """Выполнить один внешний вызов без открытой сессии SQLite."""
        if work.attempt.name == StepName.READ:
            query = validate_decision(work.query, work.context)
            action, args = query['action'], query['arguments']
            data = self.read(work.context.window, action, args)

            # Номер запроса уникален в пределах расследования даже при повторном поиске в одном файле.
            source = f'S{len(work.context.reads) + 1}' if data else None
            return {'action': action, 'arguments': args, 'id': source, 'data': data}

        if work.decisions >= MAX_DECISIONS:
            raise InvestigationError('Decision limit exceeded')

        reply = self.model.decide(work.context)
        decision = validate_decision(reply.decision, work.context)
        result: dict[str, object] = {'mode': self.model.mode, 'model': self.model.name, 'action': decision['action']}

        # Расход сохраняем на шаге решения. Он не входит в черновик или следующий запрос.
        if reply.usage is not None:
            result['usage'] = reply.usage

        # Номер согласования создаём вместе с финальным текстом, до перехода в ожидание.
        if decision['action'] == Action.DRAFT:
            # Внутренний разбор и публичный текст показываем вместе до решения инженера.
            notice = prepare_notice(work.context.alert['service'], decision.get('notice'))
            result['notice'] = asdict(notice)
            result['draft'] = {key: decision[key] for key in ('hypothesis', 'sources', 'limitations', 'next_check')}
            result['approval_id'] = uuid4().hex
        else:
            result['arguments'] = decision['arguments']

        return result

    def run_next(self) -> dict[str, object] | None:
        """Забрать один шаг и вернуть его подтверждённый результат для журнала воркера."""
        work = self._claim()
        if work is None:
            return None

        event = work.attempt.log()
        if work.attempt.expired:
            return event

        # Сессия _claim уже закрыта. Даже долгий сетевой запрос не удерживает SQLite.
        try:
            result = self._execute(work)
        except InvestigationError as exc:
            result = {'error': str(exc), 'mode': self.model.mode, 'model': self.model.name}

        return {**event, **finish(self.jobs, work.attempt, result)}
