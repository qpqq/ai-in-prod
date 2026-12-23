"""Отмена в очереди, во время вызова и на согласовании, включая конкурирующие операции."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from threading import Barrier
from uuid import UUID

import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.tables.event import Event
from incident_investigator.schemas.events import EventOutcome, EventReceipt, EventType
from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepName, StepStatus
from incident_investigator.schemas.notice import Notice
from incident_investigator.services.events import EventService
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobError
from incident_investigator.services.publication import PublicationService, StatusPageError

ALERT = json.loads(Path('scenarios/upload.json').read_text())


@pytest.fixture
def approval(tmp_path: Path, snapshots: Path) -> str:
    """Сохранить реальный черновик симулятора до запуска обработчика события."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('media', 'upload', ALERT)
        jobs.prepare_next()
        service = InvestigationService(ExecutionService(jobs.sessions), Simulator(), partial(read_source, snapshots))
        while service.run_next():
            pass

        approval_id = jobs.status(job_id).approval_id
        assert approval_id is not None
        return approval_id


def test_cancel_before_first_step(tmp_path: Path) -> None:
    """При повторной подаче и повторной отмене сохраняется одно исходное решение."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('media', 'upload', ALERT)
        events = EventService(jobs)
        receipt = events.submit(job_id, 'stop', EventType.CANCEL, reason=' Error cleared ')
        assert receipt.outcome == EventOutcome.ACCEPTED
        assert receipt.status == JobStatus.CANCELLED
        assert receipt.payload == {'reason': 'Error cleared'}

    with open_jobs(tmp_path) as jobs:
        events = EventService(jobs)
        assert events.submit(job_id, 'stop', EventType.CANCEL, reason='Error cleared') == receipt
        assert jobs.submit('media', 'upload', ALERT) == job_id
        with pytest.raises(JobError, match='different parameters'):
            events.submit(job_id, 'stop', EventType.CANCEL)

        assert jobs.prepare_next() is None
        job = jobs.status(job_id)
        assert job.events == [receipt]
        assert job.status == JobStatus.CANCELLED
        assert job.steps[0].status == StepStatus.CANCELLED
        assert job.steps[0].attempts == 0


def test_invalid_cancel_does_not_consume_event_id(tmp_path: Path) -> None:
    """Отмена не принимает номер черновика и пустую строку вместо причины."""
    with open_jobs(tmp_path) as jobs:
        jobs.submit('media', 'upload', ALERT)
        events = EventService(jobs)
        with pytest.raises(JobError, match='whole job'):
            events.submit(1, 'stop', EventType.CANCEL, 'draft')
        with pytest.raises(JobError, match='reason'):
            events.submit(1, 'stop', EventType.CANCEL, reason=' ')

        assert events.submit(1, 'stop', EventType.CANCEL).outcome == EventOutcome.ACCEPTED


def test_cancel_during_retry_delay(tmp_path: Path) -> None:
    """Отложенный повтор не удерживает воркер и не оживает по истечении паузы."""
    with open_jobs(tmp_path) as jobs:
        now = 100.0
        jobs.clock = lambda: now
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        jobs.submit('media', 'upload', ALERT)
        jobs.prepare_next()
        with ExitStack() as locks, execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready:
            assert ready
            lease = execution.start(ready)

        execution.finish(lease, {'error': 'Temporary failure'}, retryable=True)
        assert execution.has_pending_work()
        previous = jobs.status(1).steps[-1].history
        EventService(jobs).submit(1, 'stop', EventType.CANCEL)

        now += 10
        assert not execution.has_pending_work()
        with ExitStack() as locks, execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready:
            assert ready is None
        step = jobs.status(1).steps[-1]
        assert step.status == StepStatus.CANCELLED
        assert step.history == previous


@pytest.mark.parametrize('approved', [False, True])
def test_cancel_before_publication(tmp_path: Path, approval: str, approved: bool) -> None:
    """Отменить ожидание либо поставленную в очередь доставку, сохранив черновик."""
    with open_jobs(tmp_path) as jobs:
        events = EventService(jobs)
        before = jobs.status(1)
        if approved:
            events.submit(1, 'approve', EventType.APPROVE, approval)

        receipt = events.submit(1, 'stop', EventType.CANCEL)
        assert receipt.status == JobStatus.CANCELLED
        assert receipt.payload == {}
        late = events.submit(1, 'late', EventType.APPROVE, approval)
        assert late.outcome == EventOutcome.WRONG_STATE
        assert late.status == JobStatus.CANCELLED

        after = jobs.status(1)
        assert after.steps[: len(before.steps)] == before.steps
        assert after.draft == before.draft
        assert (after.final_report is not None) == approved
        if approved:
            assert after.steps[-1].status == StepStatus.CANCELLED
            assert after.steps[-1].attempts == 0

        with (
            ExitStack() as locks,
            ExecutionService(jobs.sessions).scheduler.next_step(locks, StepName.PUBLISH) as ready,
        ):
            assert ready is None


@pytest.mark.parametrize('success', [True, False])
def test_cancel_after_publication_finished(tmp_path: Path, approval: str, success: bool) -> None:
    """Если воркер уже зафиксировал итог, отмена только пополняет журнал."""
    with open_jobs(tmp_path) as jobs:
        events = EventService(jobs)
        events.submit(1, 'approve', EventType.APPROVE, approval)

        def publish(_key: str, _notice: Notice) -> int:
            """Завершить доставку успехом или постоянной ошибкой до отмены."""
            if not success:
                raise StatusPageError('Publication rejected')
            return 17

        PublicationService(ExecutionService(jobs.sessions), publish).run_next()
        before = jobs.status(1)
        assert before.status == (JobStatus.SUCCEEDED if success else JobStatus.FAILED)

        receipt = events.submit(1, 'stop', EventType.CANCEL)
        assert receipt.outcome == EventOutcome.WRONG_STATE
        assert receipt.status == before.status
        assert jobs.status(1).steps == before.steps


def test_receipt_after_cancellation(tmp_path: Path, approval: str) -> None:
    """Номер уже созданной записи можно сверить, но он не меняет исход отмены."""
    with open_jobs(tmp_path) as jobs:
        started_at = jobs.clock()
        now = started_at
        jobs.clock = lambda: now
        events = EventService(jobs)
        events.submit(1, 'approve', EventType.APPROVE, approval)

        def publish(_key: str, _notice: Notice) -> int:
            """Поставить отмену между регистрацией у получателя и возвратом подтверждения."""
            nonlocal now
            events.submit(1, 'stop', EventType.CANCEL)
            now += 3
            return 17

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        service = PublicationService(execution, publish)
        result = service.run_next()
        assert result and result['discarded'] is True
        assert service.run_next() is None

        job = jobs.status(1)
        assert job.status == JobStatus.CANCELLED
        assert job.incident_id == 17
        step = job.steps[-1]
        assert step.status == StepStatus.CANCELLED and step.finished_at == started_at
        assert step.history[0].status == AttemptStatus.CANCELLED
        assert step.history[0].finished_at == started_at + 3


@pytest.mark.parametrize('running', [False, True])
def test_deadline_precedes_cancel(tmp_path: Path, running: bool) -> None:
    """На границе срока выигрывает дедлайн, в том числе при активном вызове."""
    with open_jobs(tmp_path) as jobs:
        now = 100.0
        jobs.clock = lambda: now
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        jobs.submit('media', 'upload', ALERT, timeout=5)
        lease = None
        if running:
            jobs.prepare_next()
            with ExitStack() as locks, execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready:
                assert ready
                lease = execution.start(ready)

        now = 105.0
        receipt = EventService(jobs).submit(1, 'stop', EventType.CANCEL)
        assert receipt.outcome == EventOutcome.EXPIRED
        assert receipt.status == JobStatus.TIMED_OUT
        if lease:
            assert execution.finish(lease, {'action': 'list_metrics'})['discarded']

        job = jobs.status(1)
        assert job.status == JobStatus.TIMED_OUT
        assert job.steps[-1].status == StepStatus.TIMED_OUT
        assert execution.recover_next() is None


def test_cancel_rolls_back_with_event(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """При сбое записи события заявка, шаг и попытка остаются в исходном состоянии."""

    def fail(_manager: EventManager, _event: Event) -> None:
        """Прервать запись после изменения состояния."""
        raise RuntimeError('Cannot store cancellation')

    with open_jobs(tmp_path) as jobs:
        jobs.submit('media', 'upload', ALERT)
        jobs.prepare_next()
        execution = ExecutionService(jobs.sessions)
        with ExitStack() as locks, execution.scheduler.next_step(locks, StepName.INVESTIGATE) as ready:
            assert ready
            execution.start(ready)

        before = jobs.status(1)
        monkeypatch.setattr(EventManager, 'add', fail)
        with pytest.raises(RuntimeError, match='Cannot store'):
            EventService(jobs).submit(1, 'stop', EventType.CANCEL)
        assert jobs.status(1) == before


def test_cancel_races_with_draft_and_approval(tmp_path: Path, snapshots: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Три операции стартуют вместе. Одобрение допустимо только между черновиком и отменой."""
    barrier = Barrier(3, timeout=10)
    approval_id = UUID(int=1)

    with open_jobs(tmp_path) as jobs:
        jobs.submit('media', 'upload', ALERT)
        jobs.prepare_next()
        execution = ExecutionService(jobs.sessions)
        investigation = InvestigationService(execution, Simulator(), partial(read_source, snapshots))

        # Сначала выполняем оба чтения. Отпускаем соперников, когда черновик готов к записи.
        for _ in range(4):
            assert investigation.run_next()

        def draft_id() -> UUID:
            """Подставить известный номер для параллельного ответа инженера."""
            barrier.wait()
            return approval_id

        def send(kind: EventType) -> EventReceipt:
            """Отправить одно независимое событие с собственного соединения."""
            barrier.wait()
            key = approval_id.hex if kind == EventType.APPROVE else None
            return EventService(jobs).submit(1, kind.value, kind, key)

        monkeypatch.setattr('incident_investigator.services.investigation.service.uuid4', draft_id)
        with ThreadPoolExecutor(max_workers=3) as pool:
            draft = pool.submit(investigation.run_next)
            approve = pool.submit(send, EventType.APPROVE)
            cancel = pool.submit(send, EventType.CANCEL)
            assert cancel.result().outcome == EventOutcome.ACCEPTED
            decision = approve.result()
            result = draft.result()

        job = jobs.status(1)
        assert job.status == JobStatus.CANCELLED
        assert not execution.has_pending_work()
        assert result and (result.get('discarded') is True) == (job.draft is None)
        assert decision.outcome in (EventOutcome.ACCEPTED, EventOutcome.WRONG_STATE)
        assert (decision.outcome == EventOutcome.ACCEPTED) == (job.final_report is not None)
        if job.final_report:
            assert job.draft and job.steps[-1].name == StepName.PUBLISH
            assert job.steps[-1].status == StepStatus.CANCELLED
