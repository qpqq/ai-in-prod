"""Приём заявок и занятость общего пула между независимыми воркерами."""

import json
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import Barrier, Event

import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.schemas.capacity import Limits
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.events import EventService
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobError, QueueFull
from incident_investigator.services.retry import RetryPolicy

ALERT = json.loads(Path('scenarios/upload.json').read_text())


def test_concurrent_admission(tmp_path: Path) -> None:
    """Из восьми одновременных запросов принять ровно столько, сколько разрешено."""
    with open_jobs(tmp_path) as jobs:
        jobs.limits(Limits(max_jobs=3))

    barrier = Barrier(8, timeout=10)

    def submit(index: int) -> int | None:
        """Получить номер либо явный отказ на отдельном соединении."""
        with open_jobs(tmp_path) as jobs:
            barrier.wait()
            try:
                return jobs.submit('media', str(index), ALERT)
            except QueueFull as exc:
                assert exc.limit == 3
                return None

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(submit, range(8)))
    assert results.count(None) == 5
    assert {job for job in results if job} == {1, 2, 3}

    # После отказа ключ можно использовать при повторной подаче.
    with open_jobs(tmp_path) as jobs:
        with pytest.raises(JobError, match='Too many unfinished'):
            jobs.limits(Limits(max_jobs=2))
        EventService(jobs).submit(1, 'stop', EventType.CANCEL)
        assert jobs.submit('media', str(results.index(None)), ALERT) == 4


def test_waiting_counts_for_admission_only(tmp_path: Path, snapshots: Path) -> None:
    """Ожидающие решения занимают места в очереди и не отнимают исполнительный слот."""
    with open_jobs(tmp_path) as jobs:
        jobs.limits(Limits(max_jobs=2, max_running=1, per_tenant=1))
        service = InvestigationService(ExecutionService(jobs.sessions), Simulator(), partial(read_source, snapshots))
        for key in ('first', 'second'):
            job = jobs.submit('media', key, ALERT)
            assert jobs.prepare_next()
            while service.run_next():
                pass
            assert jobs.status(job).status == JobStatus.WAITING_EVENT

        assert jobs.submit('media', 'first', ALERT) == 1
        with pytest.raises(JobError, match='different parameters'):
            jobs.submit('media', 'first', ALERT, timeout=1)
        with pytest.raises(QueueFull):
            jobs.submit('other', 'third', ALERT)

        # Управление существующими заявками работает даже при полной очереди.
        draft = jobs.status(1)
        EventService(jobs).submit(1, 'review', EventType.REJECT, draft.approval_id, reason='Wrong cause')
        assert jobs.submit('other', 'third', ALERT) == 3


@pytest.mark.parametrize('policy', list(SchedulingPolicy))
@pytest.mark.parametrize('cancel', [True, False])
def test_slot_held_until_return(tmp_path: Path, snapshots: Path, policy: SchedulingPolicy, cancel: bool) -> None:
    """Проверить занятость команды после отмены и истечения срока попытки."""
    entered, release = Event(), Event()

    class SlowModel(Simulator):
        """Дождаться завершения всех проверок конкурирующего воркера."""

        def decide(self, context: Context) -> ModelReply:
            """Оставить вызов активным после потери права сохранить ответ."""
            entered.set()
            assert release.wait(15)
            return super().decide(context)

    with open_jobs(tmp_path) as jobs, ThreadPoolExecutor(max_workers=1) as pool:
        now = 100.0
        jobs.clock = lambda: now
        jobs.limits(Limits(max_jobs=5, max_running=2, per_tenant=1))
        first = jobs.submit('a', 'first', ALERT)
        jobs.prepare_next()
        execution = ExecutionService(jobs.sessions, policy=RetryPolicy(lease_seconds=5), clock=jobs.clock)
        reader = partial(read_source, snapshots)
        pending = pool.submit(InvestigationService(execution, SlowModel(), reader).run_next)

        try:
            assert entered.wait(5)
            if cancel:
                EventService(jobs).submit(first, 'stop', EventType.CANCEL)
            else:
                now += 5
                assert execution.recover_next()
                now += 1  # Повтор уже готов, однако старый вызов всё ещё занимает слот.

            with pytest.raises(JobError, match='steps are running'):
                jobs.limits(Limits(max_running=1, per_tenant=1))
            other = ExecutionService(jobs.sessions, clock=jobs.clock, scheduling=policy)
            # У команды a есть готовая работа. Сначала убеждаемся, что её нельзя выдать.
            waiting = jobs.submit('a', 'next', ALERT)
            assert other.scheduler.run_next(jobs.prepare) is None
            assert other.has_pending_work()

            available = jobs.submit('b', 'next', ALERT)
            step = other.scheduler.run_next(jobs.prepare)
            assert step and step['job_id'] == available
            assert jobs.status(waiting).steps[0].attempts == 0
        finally:
            release.set()

        result = pending.result(timeout=5)
        assert result and result['discarded']
        jobs.limits(Limits(max_running=1, per_tenant=1))
        assert jobs.prepare_next()


def test_expired_job_closes_even_when_full(tmp_path: Path, snapshots: Path) -> None:
    """Закрытие дедлайна не требует свободного места для исполнения."""
    with open_jobs(tmp_path) as jobs:
        now = 100.0
        jobs.clock = lambda: now
        jobs.limits(Limits(max_running=1, per_tenant=1))
        jobs.submit('a', 'first', ALERT)
        jobs.prepare_next()

        class Probe(Simulator):
            """Проверить вторую заявку при занятом единственном слоте."""

            def decide(self, context: Context) -> ModelReply:
                """Вызвать проверку срока из другого соединения до окончания первого шага."""
                nonlocal now
                expired = jobs.submit('b', 'expire', ALERT, timeout=1)
                now += 1
                assert jobs.prepare_next()
                assert jobs.status(expired).status == JobStatus.TIMED_OUT
                assert jobs.status(expired).steps[0].attempts == 0
                return super().decide(context)

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        assert InvestigationService(execution, Probe(), partial(read_source, snapshots)).run_next()
