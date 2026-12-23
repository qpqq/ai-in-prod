"""Жёсткая остановка процесса в середине HTTP-вызова после сохранённого чтения."""

import json
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread


def test_kill_during_model_request(tmp_path: Path, snapshots: Path) -> None:
    """Новый процесс подбирает старый шаг без правки базы и повторного чтения логов."""
    entered, release = Event(), Event()
    requests: list[bytes] = []

    class ModelHandler(BaseHTTPRequestHandler):
        """Локальный ответчик Chat Completions с управляемой остановкой на втором решении."""

        def do_POST(self) -> None:
            """Подтвердить первый и повторный запросы, задержав первый вызов после чтения."""
            requests.append(self.rfile.read(int(self.headers['Content-Length'])))
            if len(requests) == 2:
                entered.set()
                release.wait(timeout=15)
                return

            decision = (
                {'action': 'search_logs', 'arguments': {'level': 'ERROR'}}
                if len(requests) == 1
                else {
                    'action': 'draft',
                    'hypothesis': 'File write failed.',
                    'sources': ['S1'],
                    'limitations': 'Disk metrics not checked.',
                    'next_check': 'Check free space.',
                }
            )
            content = json.dumps(decision)
            body = json.dumps({'choices': [{'message': {'content': content}}]}).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(('127.0.0.1', 0), ModelHandler) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05})
        thread.start()
        executable = Path(sys.executable).with_name('investigator')

        # Локальный стенд никогда не наследует ключи провайдера.
        env = {k: v for k, v in os.environ.items() if not k.startswith('INCIDENT_')}
        env.update(
            INCIDENT_DATA_DIR=str(tmp_path),
            INCIDENT_SNAPSHOTS=str(snapshots),
            INCIDENT_MODEL_URL=f'http://127.0.0.1:{server.server_port}/chat/completions',
            INCIDENT_MODEL_NAME='recovery-fixture',
        )
        worker = [executable, 'worker', '--mode', 'http', '--drain', '--lease-seconds', '2', '--retry-delay', '0.1']

        def status() -> dict:
            """Запросить снимок команды из отдельного процесса."""
            return json.loads(subprocess.check_output([executable, 'status', '1'], env=env, timeout=10))

        try:
            # Новый процесс сможет повторить вызов только после освобождения
            # единственного слота операционной системой при SIGKILL.
            subprocess.run(
                [executable, 'limits', '--max-jobs', '1', '--max-running', '1', '--per-tenant', '1'],
                env=env,
                timeout=10,
                check=True,
            )
            subprocess.run(
                [executable, 'submit', 'scenarios/upload.json', '--tenant', 'media', '--key', 'recovery'],
                env=env,
                timeout=10,
                check=True,
            )
            with subprocess.Popen(worker, env=env, stdout=subprocess.PIPE) as victim:
                try:
                    # Сигнал даёт сервер, когда запрос действительно ушёл из воркера.
                    assert entered.wait(timeout=10)
                finally:
                    victim.kill()
                    victim.wait(timeout=5)
                    release.set()

            before = status()
            assert before['status'] == 'RUNNING'
            assert before['steps'][-1]['history'][0]['status'] == 'RUNNING'
            output = subprocess.check_output(worker, env=env, timeout=15, text=True)
            after = status()
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)

    assert after['status'] == 'WAITING_EVENT'
    assert after['steps'][:-1] == before['steps'][:-1]
    step = after['steps'][-1]
    assert step['step_id'] == before['steps'][-1]['step_id']
    assert [row['status'] for row in step['history']] == ['EXPIRED', 'SUCCEEDED']
    first, second = step['history']
    assert first['finished_at'] >= first['lease_until']
    assert second['started_at'] >= first['retry_at']
    assert [json.loads(line)['attempts'] for line in output.splitlines()] == [1, 2]

    # Два логических решения, три физических вызова, один запрос к логам.
    assert len(requests) == 3
    assert requests[1] == requests[2]
    assert sum(s['attempts'] for s in after['steps'] if s['name'] == 'read') == 1
