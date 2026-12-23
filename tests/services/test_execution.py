"""Повторная выдача шага, лимиты и возврат старого исполнителя."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from threading import Event

import httpx
import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepName, StepStatus
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobError
from incident_investigator.services.retry import RetryPolicy

ALERT = json.loads(Path('scenarios/upload.json').read_text())


def test_claim_rollback_preserves_attempt_budget(tmp_path: Path) -> None:
    """Сбой до коммита выдачи оставляет исходный шаг готовым и сохраняет лимит попыток."""
    with open_jobs(tmp_path) as jobs:
        execution = ExecutionService(jobs.sessions)
        job_id = jobs.submit('media', 'rollback', ALERT, max_attempts=1)
        jobs.prepare_next()
        before = jobs.status(job_id)

        with (
            pytest.raises(RuntimeError, match='Interrupted claim'),
            ExitStack() as locks,
            execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready,
        ):
            assert ready is not None
            execution.start(ready)
            raise RuntimeError('Interrupted claim')

        assert jobs.status(job_id) == before
        with ExitStack() as locks, execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready:
            assert ready is not None
            lease = execution.start(ready)
            assert lease.number == 1
            assert lease.step_id == before.steps[-1].step_id


def test_late_worker_cannot_overwrite_replacement(tmp_path: Path, snapshots: Path) -> None:
    """Задержать первое решение до момента, когда его уже заменил другой процесс."""
    started, release = Event(), Event()

    class SlowModel(Simulator):
        """Старый исполнитель возвращает другое допустимое решение."""

        def decide(self, context: Context) -> ModelReply:
            """Открыть окно гонки только после захвата шага."""
            started.set()
            assert release.wait(timeout=10)
            return ModelReply({'action': 'list_metrics'})

    reader = partial(read_source, snapshots)
    with open_jobs(tmp_path) as jobs, ThreadPoolExecutor(max_workers=1) as pool:
        now = 100.0
        jobs.clock = lambda: now
        policy = RetryPolicy(lease_seconds=10, delay_seconds=2)
        execution = ExecutionService(jobs.sessions, policy=policy, clock=jobs.clock)
        job_id = jobs.submit('media', 'upload', ALERT)
        jobs.prepare_next()
        old = pool.submit(InvestigationService(execution, SlowModel(), reader).run_next)

        try:
            assert started.wait(timeout=5)
            replacement = InvestigationService(execution, Simulator(), reader)
            now = 109.9
            assert execution.recover_next() is None
            assert replacement.run_next() is None

            # На границе срока попытку может завершить только один из двух проверяющих.
            now = 110.0
            recovery = execution.recover_next()
            assert recovery and recovery['retry_at'] == 112.0
            assert execution.recover_next() is None
            assert replacement.run_next() is None

            now = 112.0
            assert replacement.run_next()
            before = jobs.status(job_id)
        finally:
            release.set()

        late = old.result(timeout=5)
        assert late and late['discarded'] is True
        assert jobs.status(job_id) == before
        assert len(before.steps) == 3
        decision = before.steps[1]
        assert decision.result and decision.result['action'] == 'search_logs'
        assert [row.status for row in decision.history] == [AttemptStatus.EXPIRED, AttemptStatus.SUCCEEDED]


@pytest.mark.parametrize('code', [408, 429, 500, 502, 503, 504])
def test_bounded_retries_survive_restart(tmp_path: Path, snapshots: Path, code: int) -> None:
    """Временные ошибки оставляют в БД время повтора и конечную причину отказа."""
    calls = []

    def fail(_request: httpx.Request) -> httpx.Response:
        """Считать фактические вызовы без обращения к внешнему провайдеру."""
        calls.append(now)
        return httpx.Response(code)

    reader = partial(read_source, snapshots)
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        now = 100.0
        with open_jobs(tmp_path) as jobs:
            jobs.clock = lambda: now
            job_id = jobs.submit('media', 'upload', ALERT)
            jobs.prepare_next()
            execution = ExecutionService(jobs.sessions, clock=jobs.clock)
            service = InvestigationService(execution, model, reader)
            first = service.run_next()
            assert first and first['retry_at'] == 101.0

        with open_jobs(tmp_path) as jobs:
            jobs.clock = lambda: now
            execution = ExecutionService(jobs.sessions, clock=jobs.clock)
            service = InvestigationService(execution, model, reader)
            assert service.run_next() is None

            # Даже первый неудавшийся вызов закрепляет режим и имя модели.
            now = 101.0
            with pytest.raises(JobError, match='original model'):
                InvestigationService(execution, Simulator(), reader).run_next()
            second = service.run_next()
            assert second and second['retry_at'] == 103.0

            now = 102.9
            assert service.run_next() is None
            now = 103.0
            assert service.run_next()
            assert service.run_next() is None
            final = jobs.status(job_id)

    assert calls == [100, 101, 103]
    assert final.status == JobStatus.FAILED
    step = final.steps[-1]
    assert step.status == StepStatus.FAILED
    assert step.result and step.result['error'] == f'Attempt limit reached (3): Model HTTP status {code}'
    assert [row.retry_at for row in step.history] == [101, 103, None]
    assert [row.number for row in step.history] == [1, 2, 3]


@pytest.mark.parametrize('code, limit', [(400, 3), (401, 3), (503, 1)])
def test_no_retry_after_permanent_failure_or_limit(tmp_path: Path, snapshots: Path, code: int, limit: int) -> None:
    """Постоянный отказ или исчерпание бюджета завершают задачу на первой ошибке."""
    transport = httpx.MockTransport(lambda _: httpx.Response(code))
    with open_jobs(tmp_path) as jobs, httpx.Client(transport=transport) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        execution = ExecutionService(jobs.sessions)
        service = InvestigationService(execution, model, partial(read_source, snapshots))
        job_id = jobs.submit('media', 'upload', ALERT, max_attempts=limit)
        jobs.prepare_next()
        service.run_next()

        status = jobs.status(job_id)
        assert status.status == JobStatus.FAILED
        assert status.steps[-1].attempts == 1
        assert not execution.has_pending_work()


def test_deadline_during_backoff(tmp_path: Path, snapshots: Path) -> None:
    """Очередь обслуживает соседей во время паузы и не запускает повтор за дедлайном."""
    transport = httpx.MockTransport(lambda _: httpx.Response(503))
    with open_jobs(tmp_path) as jobs, httpx.Client(transport=transport) as client:
        now = 100.0
        jobs.clock = lambda: now
        policy = RetryPolicy(delay_seconds=30)
        execution = ExecutionService(jobs.sessions, policy=policy, clock=jobs.clock)
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        service = InvestigationService(execution, model, partial(read_source, snapshots))
        job_id = jobs.submit('media', 'first', ALERT, timeout=5)
        jobs.prepare_next()
        service.run_next()

        other = jobs.submit('media', 'second', ALERT)
        jobs.prepare_next()
        ready = service.run_next()
        assert ready and ready['job_id'] == other

        now = 105.0
        assert service.run_next()
        status = jobs.status(job_id)
        assert status.status == JobStatus.TIMED_OUT
        assert len(status.steps[-1].history) == 1


def test_lease_expires_before_worker_saves_answer(tmp_path: Path, snapshots: Path) -> None:
    """Даже без второго воркера нельзя принять ответ на границе срока попытки."""
    now = 100.0

    class LateModel(Simulator):
        """Переводит часы прямо перед возвратом корректного решения."""

        def decide(self, context: Context) -> ModelReply:
            """Довести вызов до границы срока без ожидания по настенным часам."""
            nonlocal now
            now = 110.0
            return super().decide(context)

    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: now
        policy = RetryPolicy(lease_seconds=10)
        execution = ExecutionService(jobs.sessions, policy=policy, clock=jobs.clock)
        job_id = jobs.submit('media', 'late', ALERT, max_attempts=1)
        jobs.prepare_next()
        service = InvestigationService(execution, LateModel(), partial(read_source, snapshots))
        service.run_next()

        # Ответ пришёл, но пользоваться им и ставить чтение в очередь уже нельзя.
        status = jobs.status(job_id)
        assert status.status == JobStatus.FAILED
        assert len(status.steps) == 2
        step = status.steps[-1]
        assert step.history[0].status == AttemptStatus.EXPIRED
        assert step.result and 'action' not in step.result
        assert execution.recover_next() is None
