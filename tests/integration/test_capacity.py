"""Проверка реальных одновременных HTTP-вызовов из отдельных процессов."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread

from incident_investigator.bootstrap import open_jobs
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.services.events import EventService


def test_process_limits(tmp_path: Path, snapshots: Path) -> None:
    """Четыре процесса держат слоты, пятый не может занять слот отменённой заявки."""
    full, release = Event(), Event()
    lock = Lock()
    calls: list[str] = []

    class ModelHandler(BaseHTTPRequestHandler):
        """Удерживать соединения, пока контроллер проверяет заполненную очередь."""

        def do_POST(self) -> None:
            """Зафиксировать реальный вход в модель и отложить ответ."""
            payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            context = json.loads(payload['messages'][-1]['content'])
            with lock:
                calls.append(context['alert']['alert_id'])
                if len(calls) == 4:
                    full.set()
            assert release.wait(timeout=20)

            decision = {'action': 'search_logs', 'arguments': {'level': 'ERROR'}}
            body = json.dumps({'choices': [{'message': {'content': json.dumps(decision)}}]}).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with open_jobs(tmp_path) as jobs, ThreadingHTTPServer(('127.0.0.1', 0), ModelHandler) as server:
        alert = json.loads(Path('scenarios/upload.json').read_text())
        for key in ('a1', 'a2', 'a3', 'a4', 'a5', 'b1'):
            jobs.submit(key[0], key, dict(alert, alert_id=key))
            assert jobs.prepare_next()

        env = {k: v for k, v in os.environ.items() if not k.startswith('INCIDENT_')}
        env.update(
            INCIDENT_DATA_DIR=str(tmp_path),
            INCIDENT_SNAPSHOTS=str(snapshots),
            INCIDENT_MODEL_URL=f'http://127.0.0.1:{server.server_port}/chat/completions',
            INCIDENT_MODEL_NAME='capacity-fixture',
        )
        executable = Path(sys.executable).with_name('investigator')

        def once() -> dict:
            """Каждый процесс независимо выбирает один шаг из общего FIFO."""
            command = [executable, 'worker', '--once', '--mode', 'http', '--scheduling', 'fifo']
            return json.loads(subprocess.check_output(command, env=env, timeout=30))

        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05})
        thread.start()
        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                workers = [pool.submit(once) for _ in range(4)]
                try:
                    assert full.wait(timeout=15)
                    # После трёх вызовов a четвёртый процесс пропускает a4 и a5 ради b1.
                    assert sorted(calls) == ['a1', 'a2', 'a3', 'b1']
                    jobs.submit('c', 'c1', alert)
                    EventService(jobs).submit(1, 'stop', EventType.CANCEL)
                    assert jobs.status(1).status == JobStatus.CANCELLED
                    assert once() == {'status': 'IDLE'}
                    assert all(not worker.done() for worker in workers)
                finally:
                    release.set()

                results = [worker.result() for worker in workers]
            assert [r['job_id'] for r in results if r.get('discarded')] == [1]
            assert once()['job_id'] == 4
            assert len(calls) == 5
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)
