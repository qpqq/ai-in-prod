"""Доставка события и публикация через настоящий HTTP с независимыми хранилищами."""

import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http import HTTPStatus
from pathlib import Path
from threading import Barrier, Thread

import httpx
import pytest

from incident_investigator.bootstrap import open_status_page
from incident_investigator.http.status_page import StatusPageHandler

NOTICE = {
    'component': 'payments',
    'status': 'investigating',
    'title': 'Payment errors',
    'message': 'We are investigating payment errors.',
}


@contextmanager
def _serve(directory: Path) -> Generator[str]:
    """Выделить свободный порт и дождаться остановки потока перед повторным открытием БД."""
    with open_status_page(directory, '127.0.0.1', 0) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05})
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join(timeout=5)


@pytest.mark.parametrize('lose_ack', [False, True])
def test_publish_after_restart(
    tmp_path: Path, snapshots: Path, monkeypatch: pytest.MonkeyPatch, lose_ack: bool
) -> None:
    """После остановки воркера и повтора решения у сервиса статуса остаётся только публичная часть."""
    executable = Path(sys.executable).with_name('investigator')
    env = os.environ | {'INCIDENT_DATA_DIR': str(tmp_path / 'queue'), 'INCIDENT_SNAPSHOTS': str(snapshots)}

    def run(*args: str) -> dict:
        """Каждая команда открывает очередь заново и выходит до следующего вызова."""
        proc = subprocess.run([executable, *args], env=env, text=True, capture_output=True, timeout=15, check=True)
        return json.loads(proc.stdout.splitlines()[-1])

    run('submit', 'scenarios/upload.json', '--tenant', 'media', '--key', 'upload')
    assert run('worker', '--drain')['status'] == 'WAITING_EVENT'
    draft = run('status', '1')
    notice = draft['notice']
    assert notice['component'] == 'file_uploads'
    assert notice['status'] == 'investigating'
    assert set(notice) == {'component', 'status', 'title', 'message'}
    approve = ('approve', '1', '--approval-id', draft['approval_id'], '--event-id', 'e1')

    # Согласование работает даже при остановленном сервисе статуса. HTTP выполняет отдельный шаг.
    receipt = run(*approve)
    assert receipt['status'] == 'QUEUED'
    assert run(*approve) == receipt

    if lose_ack:
        send = StatusPageHandler._send

        def disconnect(handler: StatusPageHandler, status: HTTPStatus, body: dict[str, object]) -> None:
            """Оборвать HTTP после коммита, до отправки первого подтверждения."""
            if status == HTTPStatus.CREATED:
                handler.close_connection = True
                return
            send(handler, status, body)

        monkeypatch.setattr(StatusPageHandler, '_send', disconnect)

    with _serve(tmp_path / 'status_page') as url:
        env['INCIDENT_STATUS_URL'] = url
        assert run('incidents') == {'count': 0, 'incidents': []}

        published = run('worker', '--once', '--retry-delay', '0.1')
        if lose_ack:
            assert published['status'] == 'QUEUED'
            assert published['attempts'] == 1
            assert run('incidents')['count'] == 1

            # Повтор отправляет другой процесс. У получателя уже есть запись с этим ключом.
            published = run('worker', '--drain')
            assert published['attempts'] == 2

        assert published['step'] == 'publish'
        assert published['event_id'] == 'e1'
        assert published['status'] == 'SUCCEEDED'

        # Состояние задачи уже изменилось, подтверждение события осталось прежним.
        assert run(*approve) == receipt
        assert run('worker', '--once') == {'status': 'IDLE'}
        final = run('status', '1')
        assert final['events'] == [receipt]
        history = final['steps'][-1]['history']
        assert [row['status'] for row in history] == (['FAILED', 'SUCCEEDED'] if lose_ack else ['SUCCEEDED'])
        assert {row['publication_key'] for row in history} == {published['key']}
        assert {row['event_id'] for row in history} == {'e1'}
        assert final['incident_id'] == published['result']['incident_id']
        assert final['final_report']['notice'] == notice
        assert draft['approval_id'] not in published['key']
        assert final['final_report']['draft'] == draft['draft']
        assert final['final_report']['alert'] == draft['alert']

    # Даже в собственной базе получателя не должно быть внутренних данных из очереди.
    with closing(sqlite3.connect(tmp_path / 'status_page' / 'status_page.sqlite3')) as database:
        dump = '\n'.join(database.iterdump())
        assert draft['approval_id'] not in dump
        assert draft['draft']['hypothesis'] not in dump
        assert draft['alert']['service'] not in dump

    # Перезапуск получателя не должен обнулять сопоставление ключа и номера публикации.
    with _serve(tmp_path / 'status_page') as url, httpx.Client(base_url=url, trust_env=False) as client:
        env['INCIDENT_STATUS_URL'] = url
        headers = {'Idempotency-Key': published['key']}
        replay = client.post('/incidents', headers=headers, json=notice)
        assert replay.status_code == 200
        assert replay.json() == {'incident_id': final['incident_id']}

        changed = notice | {'message': 'Some users cannot upload files.'}
        assert client.post('/incidents', headers=headers, json=changed).status_code == 409

        records = run('incidents')
        assert records['count'] == 1
        incident = records['incidents'][0]
        assert incident.pop('created_at') > 0
        assert incident == {'incident_id': final['incident_id'], **notice}


def test_concurrent_http_replays(tmp_path: Path) -> None:
    """Одновременно доставленные запросы регистрируют один внешний эффект."""
    ready = Barrier(4, timeout=10)
    with _serve(tmp_path) as url, httpx.Client(base_url=url, trust_env=False) as client:

        def post(_index: int) -> httpx.Response:
            """Повторить один ключ и тело через независимое HTTP-соединение."""
            ready.wait()
            return client.post('/incidents', headers={'Idempotency-Key': 'same'}, json=NOTICE)

        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(post, range(4)))

        assert sorted(r.status_code for r in responses) == [200, 200, 200, 201]
        assert {r.json()['incident_id'] for r in responses} == {1}
        assert client.get('/incidents').json()['count'] == 1


def test_status_page_rejects_missing_key_and_invalid_body(tmp_path: Path) -> None:
    """Некорректный запрос не занимает ключ и не попадает в журнал."""
    with _serve(tmp_path) as url, httpx.Client(base_url=url, trust_env=False) as client:
        assert client.post('/incidents', json=NOTICE).status_code == 400
        for invalid in [[], NOTICE | {'status': 'resolved'}, NOTICE | {'draft': {}}, NOTICE | {'message': ' '}]:
            response = client.post('/incidents', headers={'Idempotency-Key': 'k'}, json=invalid)
            assert response.status_code == 400
        assert client.get('/incidents').json()['count'] == 0
