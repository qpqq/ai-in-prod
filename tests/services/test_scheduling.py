"""Общий порядок выдачи шагов при конкуренции, отказах и повторных попытках."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from incident_investigator.bootstrap import open_jobs, open_worker
from incident_investigator.db.managers.scheduler import SchedulerManager
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.events import EventService
from incident_investigator.services.investigation.context import Context, InvestigationError, ModelReply
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.retry import RetryPolicy
from incident_investigator.worker import Worker

ALERT = json.loads(Path('scenarios/upload.json').read_text())


@pytest.fixture(autouse=True)
def local_inputs(monkeypatch: pytest.MonkeyPatch, snapshots: Path) -> None:
    """Изолировать воркер от локального окружения и настроек провайдера."""
    monkeypatch.setenv('INCIDENT_SNAPSHOTS', str(snapshots))
    monkeypatch.delenv('INCIDENT_STATUS_URL', raising=False)


def take(worker: Worker) -> tuple[int, StepName]:
    """Получить идентификатор заявки и вид очередного выполненного шага."""
    result = worker.run_once()
    assert result is not None
    job, step = result['job_id'], result['step']
    assert isinstance(job, int) and isinstance(step, StepName)
    return job, step


@pytest.mark.parametrize('policy', list(SchedulingPolicy))
def test_ready_order_across_step_types(tmp_path: Path, policy: SchedulingPolicy) -> None:
    """Более поздние публикация и подготовка не обгоняют чтение и решение одной команды."""
    with open_jobs(tmp_path) as jobs:
        # При равенстве времени готовности решает порядок постановки шагов.
        jobs.clock = lambda: 100.0
        with open_worker(jobs, ModelMode.SIMULATED, RetryPolicy(), scheduling=policy) as worker:
            worker.publication.publish = lambda _key, _notice: 1
            review = jobs.submit('a', 'review', ALERT)
            worker.run(once=False, drain=True, emit=lambda _: None)
            approval = jobs.status(review).approval_id
            assert approval is not None

            # К началу выбора в базе есть все четыре вида готовых шагов.
            read = jobs.submit('a', 'read', ALERT)
            assert take(worker) == (read, StepName.PREPARE)
            decide = jobs.submit('a', 'decide', ALERT)
            assert take(worker) == (read, StepName.INVESTIGATE)
            assert take(worker) == (decide, StepName.PREPARE)
            prepare = jobs.submit('a', 'prepare', ALERT)
            EventService(jobs).submit(review, 'publish', EventType.APPROVE, approval)

            assert [take(worker) for _ in range(4)] == [
                (read, StepName.READ),
                (decide, StepName.INVESTIGATE),
                (prepare, StepName.PREPARE),
                (review, StepName.PUBLISH),
            ]


@pytest.mark.parametrize('policy', list(SchedulingPolicy))
def test_retry_enters_queue_when_ready(tmp_path: Path, policy: SchedulingPolicy) -> None:
    """Повтор встаёт после уже готовой работы и перед более поздней заявкой."""

    class FailingModel(Simulator):
        """Первая попытка решения требует паузы."""

        def decide(self, context: Context) -> ModelReply:
            """Оставить исходный шаг в очереди до retry_at."""
            raise InvestigationError('Temporary failure', retryable=True)

    with open_jobs(tmp_path) as jobs:
        now = 100.0
        jobs.clock = lambda: now
        retry = RetryPolicy(delay_seconds=10)
        with open_worker(jobs, ModelMode.SIMULATED, retry, scheduling=policy) as worker:
            first = jobs.submit('a', 'retry', ALERT)
            take(worker)
            worker.investigation.model = FailingModel()
            take(worker)
            worker.investigation.model = Simulator()
            assert worker.run_once() is None

            now = 105.0
            earlier = jobs.submit('a', 'earlier', ALERT)
            now = 111.0
            later = jobs.submit('a', 'later', ALERT)
            assert take(worker) == (earlier, StepName.PREPARE)
            assert take(worker) == (first, StepName.INVESTIGATE)
            assert take(worker) == (later, StepName.PREPARE)
            assert jobs.status(first).steps[1].attempts == 2


def test_independent_workers_share_rotation(tmp_path: Path) -> None:
    """Три одновременных выдачи на независимых соединениях обслуживают три разные команды."""
    with open_jobs(tmp_path) as jobs:
        for tenant in ('a', 'b', 'c'):
            for key in ('first', 'second'):
                jobs.submit(tenant, key, ALERT)

    barrier = Barrier(3, timeout=10)

    def compete() -> tuple[int, StepName]:
        """Синхронизировать старт до попытки получить блокировку записи."""
        with open_jobs(tmp_path) as jobs, open_worker(jobs, ModelMode.SIMULATED, RetryPolicy()) as worker:
            barrier.wait()
            return take(worker)

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(compete) for _ in range(3)]
        assert {f.result() for f in futures} == {(i, StepName.PREPARE) for i in (1, 3, 5)}

    # При следующем открытии базы продолжаем с начала круга, внутри команды сохраняем FIFO.
    with open_jobs(tmp_path) as jobs, open_worker(jobs, ModelMode.SIMULATED, RetryPolicy()) as worker:
        assert [take(worker)[0] for _ in range(3)] == [2, 4, 6]


def test_timeout_does_not_consume_turn(tmp_path: Path) -> None:
    """После закрытия просроченной заявки та же команда всё ещё первая в очереди."""
    with open_jobs(tmp_path) as jobs:
        now = 100.0
        jobs.clock = lambda: now
        with open_worker(jobs, ModelMode.SIMULATED, RetryPolicy()) as worker:
            first = jobs.submit('a', 'first', ALERT)
            expired = jobs.submit('b', 'expired', ALERT, timeout=1)
            live = jobs.submit('b', 'live', ALERT)
            next_team = jobs.submit('c', 'next', ALERT)
            assert take(worker)[0] == first

            now += 1
            assert take(worker)[0] == expired
            assert jobs.status(expired).status == JobStatus.TIMED_OUT
            assert take(worker)[0] == live
            assert take(worker)[0] == next_team


def test_rollback_restores_position(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Падение при сдвиге курсора откатывает и выданный шаг, и сам сдвиг."""
    advance = SchedulerManager.advance

    def interrupt(manager: SchedulerManager, policy: SchedulingPolicy, tenant: str) -> None:
        """Прервать транзакцию после записи обоих изменений в SQLite."""
        advance(manager, policy, tenant)
        manager.session.flush()
        raise RuntimeError('Interrupted scheduling')

    with open_jobs(tmp_path) as jobs, open_worker(jobs, ModelMode.SIMULATED, RetryPolicy()) as worker:
        first = jobs.submit('a', 'first', ALERT)
        second = jobs.submit('b', 'second', ALERT)
        with monkeypatch.context() as patch:
            patch.setattr(SchedulerManager, 'advance', interrupt)
            with pytest.raises(RuntimeError, match='Interrupted scheduling'):
                worker.run_once()

        assert jobs.status(first).steps[0].attempts == 0
        assert take(worker)[0] == first
        assert take(worker)[0] == second
