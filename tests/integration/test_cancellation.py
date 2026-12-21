"""Доставка отмены через CLI при занятом воркере."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import Event

from incident_investigator.bootstrap import open_jobs
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source


def test_cancel_during_call(tmp_path: Path, snapshots: Path) -> None:
    """Новый процесс видит отмену до возврата старого вызова и не запускает повтор."""
    started, release = Event(), Event()
    executable = Path(sys.executable).with_name('investigator')
    env = {k: v for k, v in os.environ.items() if not k.startswith('INCIDENT_')}
    env.update(INCIDENT_DATA_DIR=str(tmp_path), INCIDENT_SNAPSHOTS=str(snapshots))

    class SlowModel(Simulator):
        """Сохранить открытым окно между выдачей шага и ответом модели."""

        def decide(self, context: Context) -> ModelReply:
            """Дождаться явного разрешения теста и вернуть допустимый запрос инструмента."""
            started.set()
            assert release.wait(timeout=30)
            return super().decide(context)

    def cli(*args: str) -> dict:
        """Выполнить команду через новый процесс с общей файловой базой."""
        output = subprocess.check_output([executable, *args], env=env, timeout=5)
        return json.loads(output) if output else {}

    cli('submit', 'scenarios/upload.json', '--tenant', 'media', '--key', 'request')
    cancel = ('cancel', '1', '--event-id', 'stop', '--reason', 'Alert withdrawn')

    with open_jobs(tmp_path) as jobs, ThreadPoolExecutor(max_workers=1) as pool:
        jobs.prepare_next()
        service = InvestigationService(ExecutionService(jobs.sessions), SlowModel(), partial(read_source, snapshots))
        pending = pool.submit(service.run_next)
        try:
            assert started.wait(timeout=5)
            receipt = cli(*cancel)
            assert receipt['type'] == 'cancel' and receipt['outcome'] == 'accepted'
            assert receipt['payload'] == {'reason': 'Alert withdrawn'}
            assert receipt['status'] == 'CANCELLED'
            assert cli(*cancel) == receipt

            # Старый исполнитель ещё занят. В новой очереди ожидать его ответа уже незачем.
            assert cli('worker', '--drain') == {}
            assert not pending.done()
            step = cli('status', '1')['steps'][-1]
            assert step['status'] == 'CANCELLED'
            assert step['history'][0]['status'] == 'CANCELLED'
            assert step['history'][0]['finished_at'] is None
        finally:
            release.set()

        result = pending.result(timeout=5)
        assert result and result['discarded'] is True

    job = cli('status', '1')
    assert job['status'] == 'CANCELLED' and job['events'] == [receipt]
    assert [s['name'] for s in job['steps']] == ['prepare', 'investigate']
    assert job['steps'][-1]['result'] is None
    assert job['steps'][-1]['history'][0]['finished_at'] >= step['finished_at']
