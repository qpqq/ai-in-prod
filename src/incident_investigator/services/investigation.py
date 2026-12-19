"""Один шаг расследования между двумя короткими транзакциями."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, cast
from uuid import uuid4

from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.enums import Action, JobStatus, StepName, StepStatus
from incident_investigator.investigation.context import (
    MAX_DECISIONS,
    Context,
    InvestigationError,
    Model,
    Observation,
    validate_decision,
)

from .jobs import JobError, JobService

type Reader = Callable[[dict[str, str], Action, dict[str, Any]], dict[str, Any]]


@dataclass(frozen=True)
class Work:
    """Только данные, нужные для вызова. Сессия и ORM-объекты остаются в транзакции."""

    job_id: int
    step_id: int
    attempt: int
    name: StepName
    context: Context
    query: dict[str, object] | None
    decisions: int
    expired: bool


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

            # До выхода из транзакции другие воркеры не смогут забрать тот же шаг.
            now = self.jobs.clock()
            expired = now >= job.deadline
            if expired:
                job.status = JobStatus.TIMED_OUT
                step.status = StepStatus.TIMED_OUT
                step.finished_at = now
            else:
                job.status = JobStatus.RUNNING
                step.status = StepStatus.RUNNING
                step.attempts += 1

            return Work(
                job_id=job.id,
                step_id=step.id,
                attempt=step.attempts,
                name=step.name,
                context=context,
                query=query,
                decisions=decisions,
                expired=expired,
            )

    def _execute(self, work: Work) -> dict[str, object]:
        """Выполнить один внешний вызов без открытой сессии SQLite."""
        if work.name == StepName.READ:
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
            result['draft'] = {key: value for key, value in decision.items() if key != 'action'}
            result['approval_id'] = uuid4().hex
        else:
            result['arguments'] = decision['arguments']

        return result

    def _finish(self, work: Work, result: dict[str, object]) -> dict[str, object]:
        """Сверить попытку и сохранить результат вместе с продолжением или ожиданием."""
        with transaction(self.jobs.sessions, write=True) as session:
            job = JobManager(session).get(work.job_id)
            steps = StepManager(session)
            step = steps.get(work.step_id)

            # Пока шёл внешний вызов, состояние могло измениться. Поздний ответ не заменяет новый.
            if (
                job is None
                or step is None
                or step.attempts != work.attempt
                or job.status != JobStatus.RUNNING
                or step.status != StepStatus.RUNNING
            ):
                raise JobError(f'Stale result for step {work.step_id}')

            now = self.jobs.clock()
            if now >= job.deadline:
                job.status = JobStatus.TIMED_OUT
                step.status = StepStatus.TIMED_OUT
                result = {'error': 'Deadline exceeded during execution'}

            elif 'error' in result:
                job.status = JobStatus.FAILED
                step.status = StepStatus.FAILED

            elif 'draft' in result:
                job.status = JobStatus.WAITING_EVENT
                step.status = StepStatus.SUCCEEDED

            else:
                # Продолжение появляется в очереди атомарно с результатом текущего шага.
                successor = StepName.READ if step.name == StepName.INVESTIGATE else StepName.INVESTIGATE
                steps.add(Step(job_id=job.id, name=successor, status=StepStatus.QUEUED, queued_at=now))
                job.status = JobStatus.QUEUED
                step.status = StepStatus.SUCCEEDED

            step.result = result
            step.finished_at = now
            return {'status': job.status, 'step_status': step.status, 'result': result}

    def run_next(self) -> dict[str, object] | None:
        """Забрать один шаг и вернуть его подтверждённый результат для журнала воркера."""
        work = self._claim()
        if work is None:
            return None

        event: dict[str, object] = {
            'job_id': work.job_id,
            'step_id': work.step_id,
            'step': work.name,
            'attempts': work.attempt,
        }
        if work.expired:
            return {**event, 'status': JobStatus.TIMED_OUT, 'step_status': StepStatus.TIMED_OUT}

        # Сессия _claim уже закрыта. Даже долгий сетевой запрос не удерживает SQLite.
        try:
            result = self._execute(work)
        except InvestigationError as exc:
            result = {'error': str(exc), 'mode': self.model.mode, 'model': self.model.name}

        return {**event, **self._finish(work, result)}
