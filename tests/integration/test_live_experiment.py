"""Проверка стенда HTTP-экспериментов без обращения к внешней модели."""

import csv
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest
from scripts.live.__main__ import UPLOAD, run
from scripts.live.measurement import calculate
from scripts.live.worker import Scenario


class ModelHandler(BaseHTTPRequestHandler):
    """Два последовательных решения с известным расходом токенов."""

    def do_POST(self) -> None:
        """Выдать черновик только после реального чтения файлов воркером."""
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        context = json.loads(body['messages'][-1]['content'])
        if context['observations']:
            decision = {
                'action': 'draft',
                'sources': ['S1'],
                'hypothesis': 'Write failed.',
                'limitations': 'Only logs checked.',
                'next_check': 'Inspect the volume.',
            }
        else:
            decision = {'action': 'search_logs', 'arguments': {'level': 'ERROR'}}

        result = {
            'choices': [{'message': {'content': json.dumps(decision)}}],
            'usage': {'prompt_tokens': 100, 'completion_tokens': 20},
        }
        payload = json.dumps(result).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def test_live_series(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Продолжение между шагами, отброшенный ответ и пересчёт без доступа к API."""
    output = tmp_path / 'series'
    monkeypatch.delenv('INCIDENT_MODEL_KEY_FILE', raising=False)
    monkeypatch.setenv('INCIDENT_MODEL_KEY', 'local-test-token')
    monkeypatch.setenv('INCIDENT_MODEL_NAME', 'test-model')
    monkeypatch.setenv('INCIDENT_MODEL_MAX_TOKENS', '512')
    cases = [(UPLOAD, case) for case in (Scenario.BASELINE, Scenario.BETWEEN, Scenario.CANCEL)]

    with ThreadingHTTPServer(('127.0.0.1', 0), ModelHandler) as server:
        monkeypatch.setenv('INCIDENT_MODEL_URL', f'http://127.0.0.1:{server.server_port}/v1/chat/completions')
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05})
        thread.start()
        try:
            run(output, cases, 1)
        finally:
            server.shutdown()
            thread.join()

    assert all('local-test-token' not in path.read_text() for path in output.iterdir())
    before = (output / 'measurements.csv').read_bytes()
    calculate(output)
    assert (output / 'measurements.csv').read_bytes() == before

    with (output / 'measurements.csv').open() as stream:
        regular, restart, cancelled = csv.DictReader(stream)
    assert regular['incidents'] == restart['incidents'] == '1'
    assert restart['resume_ms'] and not regular['resume_ms']
    assert restart['repeated_requests'] == '0'
    assert cancelled['status'] == 'CANCELLED' and cancelled['incidents'] == '0'
    assert float(cancelled['cancel_ms']) <= float(cancelled['stop_ms'])

    # Второй ответ при отмене не применён, но его статистика известна и должна учитываться.
    assert cancelled['sent'] == '2' and cancelled['unknown_usage'] == '0'
    assert cancelled['known_input_tokens'] == '200' and cancelled['known_output_tokens'] == '40'
