"""Опыты показа используют настоящую очередь и отдельное хранилище получателя."""

import signal
import time
from pathlib import Path

import pytest
from scripts.demo.session import Action, DemoSession, Scene

from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.jobs import JobError
from incident_investigator.telemetry.generator import generate


def test_demo_restart_and_delivery(tmp_path: Path) -> None:
    """Остановить только дочерний воркер и потерять ответ после первой записи у получателя."""
    snapshots = tmp_path / 'snapshots'
    generate(snapshots)
    session = DemoSession(Scene.UPLOAD, snapshots, None)
    try:
        session.perform(Action.PAUSE)
        child = session.child
        assert child is not None

        # Сигнал наблюдателя возникает строго после коммита, независимо от скорости машины.
        until = time.monotonic() + 15
        while not session.view()['checkpoint']:
            assert child.poll() is None and time.monotonic() < until
            time.sleep(0.025)
        before = session.jobs.status(session.job_id)
        assert before.steps[-2].name == StepName.READ

        session.perform(Action.KILL)
        assert child.returncode == -signal.SIGKILL
        assert session.view()['killed'] == child.pid
        session.perform(Action.RESTART)
        assert session.child is not None and session.child.wait(timeout=15) == 0
        draft = session.jobs.status(session.job_id)
        assert draft.status == JobStatus.WAITING_EVENT
        assert draft.steps[: len(before.steps) - 1] == before.steps[:-1]

        # Повтор одного одобрения оставляет одну квитанцию. HTTP-ответ проваливается после коммита.
        session.perform(Action.PUBLISH)
        assert session.child is not None and session.child.wait(timeout=15) == 0
        assert len(session.jobs.status(session.job_id).events) == 1
        assert session.view()['incidents']
        assert session.deliveries[0].dropped

        session.perform(Action.RETRY)
        assert session.child is not None and session.child.wait(timeout=15) == 0
        first, second = session.deliveries
        assert first.key == second.key and first.incident_id == second.incident_id
        assert session.jobs.status(session.job_id).status == JobStatus.SUCCEEDED
        assert session.status_page.incidents()['count'] == 1
    finally:
        session.close()
    assert not session.path.exists()


def test_no_live_api_without_explicit_key(tmp_path: Path) -> None:
    """Наличие ключа в окружении не даёт разрешения на запрос из офлайн-режима."""
    session = DemoSession(Scene.PAYMENT, tmp_path, None)
    try:
        with pytest.raises(ValueError, match='offline'):
            session.perform(Action.START)
        assert session.child is None
        with pytest.raises(ValueError):
            session.perform(Action.KILL)
    finally:
        session.close()


@pytest.mark.parametrize('action', [Action.APPROVE, Action.REJECT])
def test_payment_review(tmp_path: Path, action: Action) -> None:
    """Черновик доступен только инженеру, пока получатель не подтвердит публикацию."""
    snapshots = tmp_path / 'snapshots'
    generate(snapshots)
    session = DemoSession(Scene.PAYMENT, snapshots, None)
    try:
        # Заменяем только выбор инструментов. Согласование, процесс доставки и HTTP настоящие.
        session.mode = ModelMode.SIMULATED
        session.perform(Action.START)
        assert session.child is not None and session.child.wait(timeout=15) == 0
        draft = session.jobs.status(session.job_id)
        assert draft.approval_id and draft.status == JobStatus.WAITING_EVENT
        assert session.status_page.incidents()['count'] == 0
        with pytest.raises(ValueError):
            session.review(action, 'old-draft')

        if action == Action.REJECT:
            with pytest.raises(JobError):
                session.review(action, draft.approval_id, ' ')
            session.review(action, draft.approval_id, 'Check the impact first')
            assert session.jobs.status(session.job_id).status == JobStatus.REJECTED
            assert not session.deliveries
            assert session.status_page.incidents()['count'] == 0
        else:
            session.review(action, draft.approval_id)
            assert session.child.wait(timeout=15) == 0
            assert session.jobs.status(session.job_id).status == JobStatus.SUCCEEDED
            assert len(session.deliveries) == 1
            incidents = session.status_page.incidents()['incidents']
            assert isinstance(incidents, list) and len(incidents) == 1
            incident = incidents[0]
            assert draft.notice and incident['message'] == draft.notice.message
            assert 'draft' not in incident

        # Старая вкладка не может повторно принять решение по уже закрытой заявке.
        with pytest.raises(ValueError):
            session.review(Action.APPROVE, draft.approval_id)
    finally:
        session.close()
