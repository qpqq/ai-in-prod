"""Один шаг расследования между двумя короткими транзакциями."""

from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any
from uuid import uuid4

from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.alert import Alert, SearchWindow
from incident_investigator.schemas.enums import Action, StepName, StepStatus
from incident_investigator.schemas.investigation import DraftDecision, Observation, ToolQuery

from ..execution import Lease, finish, start
from ..jobs import JobError, JobService
from .context import (
    MAX_DECISIONS,
    Context,
    InvestigationError,
    Model,
)

type Reader = Callable[[SearchWindow, Action, dict[str, Any]], dict[str, Any]]


@dataclass(frozen=True)
class Work:
    """Только данные, нужные для вызова. Сессия и ORM-объекты остаются в транзакции."""

    attempt: Lease
    context: Context
    pending: dict[str, object] | None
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
        window = None
        reads: list[Observation] = []
        decisions = 0
        query = None

        # В историю входят также текущий шаг и неудачные попытки. Их данные ещё нельзя цитировать.
        for previous in history:
            if previous.status != StepStatus.SUCCEEDED or previous.result is None:
                continue

            result = previous.result
            if previous.name == StepName.PREPARE:
                window = SearchWindow.from_record(result)

            elif previous.name == StepName.INVESTIGATE:
                # После перезапуска нельзя незаметно продолжить реальный прогон симулятором.
                if result['mode'] != self.model.mode or result['model'] != self.model.name:
                    raise JobError(f'Job {job.id} requires the original model and mode')

                decisions += 1
                query = {'action': result['action'], 'arguments': result['arguments']}

            elif previous.name == StepName.READ:
                # Прочитанный результат закрывает предыдущий запрос. Повторять его не нужно.
                reads.append(Observation.from_record(result))
                query = None

        if window is None:
            raise JobError(f'Job {job.id} has no prepared search window')

        return Context(Alert(**job.alert), window, reads), query, decisions

    def _claim(self) -> Work | None:
        """Восстановить контекст из завершённых шагов и закрепить текущую попытку."""
        with transaction(self.jobs.sessions, write=True) as session:
            steps = StepManager(session)
            now = self.jobs.clock()
            pair = steps.first_queued(now, StepName.INVESTIGATE, StepName.READ)
            if pair is None:
                return None

            job, step = pair
            context, query, decisions = self._restore(job, steps.for_job(job.id))

            attempt = start(session, job, step, now, self.jobs.policy, mode=self.model.mode, model=self.model.name)
            return Work(attempt, context, query, decisions)

    def _execute(self, work: Work) -> dict[str, object]:
        """Выполнить один внешний вызов без открытой сессии SQLite."""
        if work.attempt.name == StepName.READ:
            # Команда восстановлена из JSON. Перед исполнением повторно проверяем её ограничения.
            query = work.context.validate_decision(work.pending)
            if not isinstance(query, ToolQuery):
                raise InvestigationError('Expected a pending tool query')

            data = self.read(work.context.window, query.action, query.arguments)

            # Номер запроса уникален в пределах расследования даже при повторном поиске в одном файле.
            source = f'S{len(work.context.reads) + 1}' if data else None
            return asdict(Observation(query.action, query.arguments, source, data))

        if work.decisions >= MAX_DECISIONS:
            raise InvestigationError('Decision limit exceeded')

        reply = self.model.decide(work.context)
        decision = work.context.validate_decision(reply.decision)
        result: dict[str, object] = {'mode': self.model.mode, 'model': self.model.name}

        # Расход сохраняем на шаге решения. Он не входит в черновик или следующий запрос.
        if reply.usage is not None:
            result['usage'] = reply.usage

        # Сохраняем прежний формат журнала, чтобы продолжать расследования после обновления.
        if isinstance(decision, DraftDecision):
            result.update(action=Action.DRAFT, approval_id=uuid4().hex, **asdict(decision))
        else:
            result.update(asdict(decision))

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
        retryable = False
        try:
            result = self._execute(work)
        except InvestigationError as exc:
            retryable = exc.retryable
            result = {'error': str(exc), 'mode': self.model.mode, 'model': self.model.name}

        return {**event, **finish(self.jobs, work.attempt, result, retryable=retryable)}
