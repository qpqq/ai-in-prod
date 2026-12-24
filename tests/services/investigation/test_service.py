"""Последовательность решений и изоляция данных отдельных расследований."""

import json
from dataclasses import asdict
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.alert import SearchWindow
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.investigation import Action
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source

PAYMENT = json.loads(Path('scenarios/payment.json').read_text())
UPLOAD = json.loads(Path('scenarios/upload.json').read_text())


@pytest.mark.parametrize(('alert', 'resource'), [('upload', 'free space'), ('upload-alt', 'inodes')])
def test_disk_failure_needs_only_two_reads(tmp_path: Path, snapshots: Path, alert: str, resource: str) -> None:
    """Для заполненного диска модель не запрашивает историю выпуска."""
    with open_jobs(tmp_path) as jobs:
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        investigation = InvestigationService(execution, Simulator(), partial(read_source, snapshots))
        data = json.loads(Path(f'scenarios/{alert}.json').read_text())
        job_id = jobs.submit('media', 'upload', data)
        jobs.prepare_next()

        events = [investigation.run_next() for _ in range(5)]
        assert all(events)
        assert investigation.run_next() is None

        status = jobs.status(job_id)
        assert status.status is JobStatus.WAITING_EVENT

        draft = status.draft
        assert draft is not None
        assert draft.sources == ['S1', 'S2']
        assert f'ran out of {resource}' in draft.hypothesis


@pytest.mark.parametrize('bad_config', [{}, {'diff': '-  DB_POOL_SIZE: "100"\n+  DB_POOL_SIZE: "80"'}])
def test_unconfirmed_configuration(tmp_path: Path, snapshots: Path, bad_config: dict[str, str]) -> None:
    """Без конфигурации можно установить исчерпание пула, но нельзя назвать виновным деплой."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('backend', 'key', PAYMENT)
        jobs.prepare_next()

        def read(window: SearchWindow, action: Action, args: dict[str, Any]) -> dict[str, Any]:
            """Параллельная запись при чтении доказывает, что воркер отпустил блокировку."""
            if action == Action.CONFIG:
                jobs.submit('media', 'upload', UPLOAD)
                return bad_config
            return read_source(snapshots, window, action, args)

        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        investigation = InvestigationService(execution, Simulator(), read)
        for _ in range(13):
            assert investigation.run_next() is not None

        draft = jobs.status(job_id).draft
        assert draft is not None
        assert draft.sources == ['S1', 'S2', 'S3', 'S4', 'S5'] + (['S6'] if bad_config else [])
        assert 'unknown' in draft.limitations
        assert 'change' not in draft.hypothesis
        assert jobs.prepare_next() is not None


def test_late_response_cannot_create_a_new_step(tmp_path: Path, snapshots: Path) -> None:
    """Если срок истёк во время вызова, решение не применяется."""
    with open_jobs(tmp_path) as jobs:
        jobs.clock = lambda: 10.0
        job_id = jobs.submit('team', 'key', UPLOAD, timeout=5)
        jobs.prepare_next()

        calls = iter((14.0, 15.0))
        jobs.clock = lambda: next(calls, 15.0)
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        investigation = InvestigationService(execution, Simulator(), partial(read_source, snapshots))

        result = investigation.run_next()

        assert result and result['status'] is JobStatus.TIMED_OUT
        assert jobs.status(job_id).approval_id is None
        assert investigation.run_next() is None


def test_invalid_action_fails_without_reading_files(tmp_path: Path, snapshots: Path) -> None:
    """Сервис сохраняет ошибку неподдерживаемой команды и завершает задачу."""

    class InvalidSimulator(Simulator):
        """Сценарий ошибочного решения."""

        def _choose(self, context: Context) -> dict[str, object]:
            """Вернуть действие, которое может разрешить только инженер."""
            return {'action': 'approve'}

    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('team', 'key', PAYMENT)
        jobs.prepare_next()
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        investigation = InvestigationService(execution, InvalidSimulator(), partial(read_source, snapshots))

        result = investigation.run_next()

        assert result and result['step'] == StepName.INVESTIGATE
        assert jobs.status(job_id).status is JobStatus.FAILED
        assert investigation.run_next() is None


def test_http_usage_is_persisted_separately(tmp_path: Path, snapshots: Path) -> None:
    """Хранить число токенов каждого решения отдельно от результатов чтения источников."""
    responses = iter(
        [
            {'action': 'search_logs', 'arguments': {'level': 'ERROR'}},
            {
                'action': 'draft',
                'hypothesis': 'Write failed.',
                'notice': {'title': 'Trouble uploading files', 'message': 'Some file uploads may fail.'},
                'sources': ['S1'],
                'limitations': 'Disk metrics not checked.',
                'next_check': 'Check free space.',
            },
        ]
    )

    def respond(request: httpx.Request) -> httpx.Response:
        """Отдать два ответа через транспорт в памяти и проверить изоляцию контекста."""
        prompt = json.loads(request.content)['messages'][-1]['content']
        assert 'prompt_tokens' not in prompt

        return httpx.Response(
            200,
            json={
                'usage': {'prompt_tokens': 123, 'completion_tokens': 45},
                'choices': [{'message': {'content': json.dumps(next(responses))}}],
            },
        )

    with open_jobs(tmp_path) as jobs, httpx.Client(transport=httpx.MockTransport(respond)) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        execution = ExecutionService(jobs.sessions, clock=jobs.clock)
        investigation = InvestigationService(execution, model, partial(read_source, snapshots))

        job_id = jobs.submit('media', 'upload', UPLOAD)
        jobs.prepare_next()
        for _ in range(3):
            assert investigation.run_next()

        status = jobs.status(job_id)
        assert status.status is JobStatus.WAITING_EVENT
        decisions = [step.result for step in status.steps if step.name == StepName.INVESTIGATE and step.result]
        assert [item['usage'] for item in decisions] == [{'prompt_tokens': 123, 'completion_tokens': 45}] * 2
        assert isinstance(decisions[-1]['draft'], dict)
        assert 'usage' not in decisions[-1]['draft']
        assert 'notice' not in decisions[-1]['draft']
        assert status.notice is not None
        assert asdict(status.notice) == {
            'status': 'investigating',
            'component': 'file_uploads',
            'title': 'Trouble uploading files',
            'message': 'Some file uploads may fail.',
        }
