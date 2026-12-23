"""Один шаг расследования между двумя короткими транзакциями."""

from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from functools import partial
from typing import Any
from uuid import uuid4

from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.alert import Alert, SearchWindow
from incident_investigator.schemas.execution import StepName, StepStatus
from incident_investigator.schemas.investigation import Action, DraftDecision, Observation, ToolQuery

from ..execution import ExecutionService, Lease
from ..jobs import JobError
from ..scheduling import StepContext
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

    def __init__(self, execution: ExecutionService, model: Model, read: Reader) -> None:
        """Получить сервис выполнения, модель и инструмент чтения."""
        self.execution = execution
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

    def claim(self, ready: StepContext) -> Callable[[], dict[str, object]]:
        """Закрепить попытку и вынести за границы транзакции только входные данные вызова."""
        history = StepManager(ready.session).for_job(ready.job.id)
        context, query, decisions = self._restore(ready.job, history)

        attempt = self.execution.start(ready, mode=self.model.mode, model=self.model.name)
        return partial(self._run, Work(attempt, context, query, decisions))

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
        with self.execution.scheduler.next_step(StepName.INVESTIGATE, StepName.READ) as ready:
            if ready is None:
                return None
            run = self.claim(ready)

        return run()

    def _run(self, work: Work) -> dict[str, object]:
        """Выполнить уже выданное решение или чтение после коммита."""
        if work.attempt.timed_out:
            return work.attempt.log()

        # Повтор допустим только при временной ошибке внешнего вызова.
        retryable = False
        try:
            result = self._execute(work)
        except InvestigationError as exc:
            retryable = exc.retryable
            result = {'error': str(exc), 'mode': self.model.mode, 'model': self.model.name}

        return self.execution.finish(work.attempt, result, retryable=retryable)
