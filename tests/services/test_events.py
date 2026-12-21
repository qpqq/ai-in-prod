"""Доставка решений инженера, включая дубли, гонки и граничные сроки."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from functools import partial
from pathlib import Path
from threading import Barrier

import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.tables.event import Event
from incident_investigator.schemas.events import EventOutcome, EventReceipt, EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.notice import Notice
from incident_investigator.services.events import EventService
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobError, JobService
from incident_investigator.services.publication import PublicationService, StatusPageError

ALERT = json.loads(Path('scenarios/upload.json').read_text())


def _draft(jobs: JobService, snapshots: Path, job_id: int) -> str:
    """Довести заявку до ожидания теми же шагами, что выполняет воркер."""
    execution = ExecutionService(jobs.sessions, clock=jobs.clock)
    investigation = InvestigationService(execution, Simulator(), partial(read_source, snapshots))
    jobs.prepare_next()
    while investigation.run_next():
        pass

    status = jobs.status(job_id)
    assert status.status == JobStatus.WAITING_EVENT
    assert isinstance(status.approval_id, str)
    return status.approval_id


@pytest.fixture
def waiting(tmp_path: Path, snapshots: Path) -> str:
    """Остановить процесс после черновика и сохранить согласование с дедлайном 105."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 100.0
        job_id = jobs.submit('media', 'upload', ALERT, timeout=5)
        return _draft(jobs, snapshots, job_id)


def test_early_and_wrong_approval(tmp_path: Path, snapshots: Path) -> None:
    """Раннее событие сохраняет исходный ответ, пока новое решение проверяет номер черновика."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('media', 'upload', ALERT)
        events = EventService(jobs)

        early = events.submit(job_id, 'early', EventType.APPROVE, 'unknown')
        assert early.outcome == EventOutcome.WRONG_STATE
        approval = _draft(jobs, snapshots, job_id)

        assert events.submit(job_id, 'early', EventType.APPROVE, 'unknown') == early
        assert events.submit(job_id, 'wrong', EventType.APPROVE, 'other').outcome == EventOutcome.WRONG_APPROVAL

        with pytest.raises(JobError, match='different parameters'):
            events.submit(job_id, 'early', EventType.APPROVE, approval)

        assert jobs.status(job_id).status == JobStatus.WAITING_EVENT
        assert events.submit(job_id, 'new', EventType.APPROVE, approval).outcome == EventOutcome.ACCEPTED


def test_rejection_survives_restart(tmp_path: Path, waiting: str) -> None:
    """Причина хранится в событии, отказ исключает публикацию даже после перезапуска."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 104.0
        events = EventService(jobs)
        with pytest.raises(JobError, match='reason'):
            events.submit(1, 'reject', EventType.REJECT, waiting, reason=' ')

        rejection = events.submit(1, 'reject', EventType.REJECT, waiting, reason='Missing evidence')
        assert rejection.status == JobStatus.REJECTED

    with open_jobs(tmp_path) as jobs:
        events = EventService(jobs)
        assert events.submit(1, 'reject', EventType.REJECT, waiting, reason='Missing evidence') == rejection

        late = events.submit(1, 'late', EventType.APPROVE, waiting)
        assert late.outcome == EventOutcome.WRONG_STATE

        status = jobs.status(1)
        assert status.events == [rejection, late]
        assert status.final_report is None
        assert status.incident_id is None
        assert status.status == JobStatus.REJECTED

        cancelled = events.submit(1, 'stop', EventType.CANCEL)
        assert cancelled.outcome == EventOutcome.WRONG_STATE
        assert cancelled.status == JobStatus.REJECTED


@pytest.mark.parametrize('timer_first', [True, False])
def test_deadline_wins(tmp_path: Path, waiting: str, timer_first: bool) -> None:
    """На границе дедлайна одинаковый результат дают событие и проверка очереди."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 105.0
        if timer_first:
            assert jobs.expire_waiter() is not None

        event = EventService(jobs).submit(1, 'decision', EventType.APPROVE, waiting)
        assert event.outcome == EventOutcome.EXPIRED
        assert jobs.expire_waiter() is None

        status = jobs.status(1)
        assert status.status == JobStatus.TIMED_OUT
        assert status.final_report is None


def test_decision_is_atomic(tmp_path: Path, waiting: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Сбой записи события отменяет создание шага публикации и смену состояния."""

    def fail(_manager: EventManager, _event: Event) -> None:
        """Прервать транзакцию после постановки публикации."""
        raise RuntimeError('Cannot store decision')

    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 101.0
        before = jobs.status(1)
        monkeypatch.setattr(EventManager, 'add', fail)

        with pytest.raises(RuntimeError, match='Cannot store'):
            EventService(jobs).submit(1, 'event', EventType.APPROVE, waiting)

        assert jobs.status(1) == before


def test_concurrent_decisions(tmp_path: Path, waiting: str) -> None:
    """Два независимых соединения одновременно пытаются принять противоположные решения."""
    ready = Barrier(2, timeout=10)

    def send(kind: EventType) -> EventReceipt:
        """Открыть свою сессию и дождаться второго отправителя."""
        with open_jobs(tmp_path) as jobs:
            jobs.clock = lambda: 104.0
            ready.wait()
            reason = 'Wrong timeline' if kind == EventType.REJECT else None
            return EventService(jobs).submit(1, kind.value, kind, waiting, reason=reason)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(send, (EventType.APPROVE, EventType.REJECT)))

    assert {event.outcome for event in results} == {EventOutcome.ACCEPTED, EventOutcome.WRONG_STATE}
    winner = next(event for event in results if event.outcome == EventOutcome.ACCEPTED)

    with open_jobs(tmp_path) as jobs:
        status = jobs.status(1)
        assert status.status == winner.status
        assert (status.final_report is not None) == (winner.type == EventType.APPROVE)


def test_unconfirmed_publication(tmp_path: Path, waiting: str) -> None:
    """Потеря подтверждения сохраняет одобренный текст, но не даёт ложного успеха."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 101.0
        EventService(jobs).submit(1, 'approved', EventType.APPROVE, waiting)
        approved = jobs.status(1).final_report

        def fail(_key: str, notice: Notice) -> int:
            """Параллельная запись подтверждает, что отправитель не держит SQLite."""
            assert isinstance(approved, dict)
            assert asdict(notice) == approved['notice']
            jobs.submit('media', 'next', ALERT)
            raise StatusPageError('Delivery unconfirmed')

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        result = PublicationService(execution, fail).run_next()
        assert result and result['status'] == JobStatus.FAILED

        status = jobs.status(1)
        assert status.final_report == approved
        assert status.incident_id is None


def test_expired_publication(tmp_path: Path, waiting: str) -> None:
    """Если очередь простояла до дедлайна, воркер не отправляет одобренный отчёт."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 104.0
        EventService(jobs).submit(1, 'approved', EventType.APPROVE, waiting)
        jobs.clock = lambda: 105.0

        def unexpected(_key: str, _notice: Notice) -> int:
            """Запретить внешний эффект после срока."""
            pytest.fail('Unexpected publication')

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        result = PublicationService(execution, unexpected).run_next()
        assert result and result['status'] == JobStatus.TIMED_OUT
        assert result['attempts'] == 0


def test_late_publication_receipt(tmp_path: Path, waiting: str) -> None:
    """Поздний ответ сохраняет номер внешней записи вместе с фактом просрочки."""
    with open_jobs(tmp_path) as jobs:
        now = 104.0
        jobs.clock = lambda: now
        EventService(jobs).submit(1, 'approved', EventType.APPROVE, waiting)

        def acknowledge(_key: str, _notice: Notice) -> int:
            """Перенести время на границу срока уже после отправки запроса."""
            nonlocal now
            now = 105.0
            return 17

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        result = PublicationService(execution, acknowledge).run_next()
        assert result and result['status'] == JobStatus.TIMED_OUT

        status = jobs.status(1)
        assert status.status == JobStatus.TIMED_OUT
        assert status.incident_id == 17
