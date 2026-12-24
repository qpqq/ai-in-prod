"""Запустить локальную презентацию или собрать переносимую версию с записями."""

import argparse
import json
from contextlib import ExitStack, suppress
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

from incident_investigator.services.jobs import JobError
from incident_investigator.services.publication import StatusPageError
from incident_investigator.telemetry.generator import generate

from .page import render
from .session import Action, DemoSession, Scene


def serve(port: int, key: Path | None) -> None:
    """Обрабатывать только команды своего интерфейса на loopback, по одной за раз."""
    sessions: dict[Scene, DemoSession] = {}
    commands = Lock()

    def reset(scene: Scene) -> None:
        """Удалить только временную очередь выбранного опыта."""
        if previous := sessions.pop(scene, None):
            previous.close()

    class Handler(BaseHTTPRequestHandler):
        """Отдавать готовую страницу и только два заранее заданных сценария."""

        def log_message(self, format: str, *args: object) -> None:
            """Опрос состояния не должен заполнять журнал терминала."""

        def send_data(self, data: bytes, kind: str = 'application/json', status: HTTPStatus = HTTPStatus.OK) -> None:
            """Запретить встраивание панели управления и кэширование статуса."""
            self.send_response(status)
            self.send_header('Content-Type', f'{kind}; charset=utf-8')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            with suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(data)

        def do_GET(self) -> None:
            """У стенда нет доступа к файлам через URL."""
            if self.path == '/':
                # Новую вёрстку можно получить после обновления вкладки, не сбрасывая активную очередь.
                self.send_data(render(online=True, deepseek=bool(key)).encode(), 'text/html')
            else:
                self.send_error(404)

        def do_POST(self) -> None:
            """Не принимать команды со сторонних страниц и не отдавать детали исключений."""
            if (
                self.headers.get('Host') != host
                or self.headers.get('Origin') != f'http://{host}'
                or self.headers.get('X-Demo') != '1'
            ):
                self.send_error(403)
                return
            # Браузер может держать запасное соединение. Команды одной сцены всё равно выполняем по порядку.
            with commands:
                self._command()

        def _review(self, session: DemoSession, action: Action) -> None:
            """Ограничить тело команды и проверить типы до обращения к сценарию."""
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 4096:
                raise ValueError
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict) or not isinstance(body.get('approval_id'), str):
                raise ValueError
            reason = body.get('reason')
            if reason is not None and not isinstance(reason, str):
                raise ValueError
            session.review(action, body['approval_id'], reason)

        def _command(self) -> None:
            """Чтение и изменение состояния синхронизированы с остановкой стенда."""
            try:
                _, prefix, target, command = self.path.split('/')
                if prefix != 'api':
                    raise ValueError
                scene = Scene(target)
                if command != 'view':
                    action = Action(command)
                    if action == Action.RESET:
                        reset(scene)
                    elif action in (Action.APPROVE, Action.REJECT):
                        if scene not in sessions:
                            raise ValueError
                        self._review(sessions[scene], action)
                    else:
                        if scene not in sessions:
                            sessions[scene] = DemoSession(scene, snapshots, key)
                        sessions[scene].perform(action)

                state = sessions[scene].view() if scene in sessions else {}
                self.send_data(json.dumps(state).encode())
            except ValueError, JobError, StatusPageError, OSError:
                self.send_data(b'{"error":true}', status=HTTPStatus.CONFLICT)

    with ExitStack() as stack:
        snapshots = Path(stack.enter_context(TemporaryDirectory())) / 'data'
        generate(snapshots)
        server = stack.enter_context(ThreadingHTTPServer(('127.0.0.1', port), Handler))
        host = f'127.0.0.1:{server.server_port}'
        print(f'Incident Investigator    http://{host}/', flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            with commands:
                for scene in Scene:
                    reset(scene)


def main() -> None:
    """Включить API только по явному флагу, запуск расследования оставить ведущему."""
    parser = argparse.ArgumentParser(description='Run the interactive Incident Investigator presentation')
    parser.add_argument('--port', type=int, default=8791)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--deepseek', action='store_true', help='Enable the live DeepSeek demo')
    mode.add_argument('--export', type=Path, help='Save a self-contained HTML replay')
    args = parser.parse_args()
    if args.export:
        args.export.parent.mkdir(parents=True, exist_ok=True)
        args.export.write_text(render())
        return

    key = Path('.secrets/plusvibeapi-api-key.txt') if args.deepseek else None
    if key and not key.is_file():
        parser.error('Missing local model key. Omit --deepseek to use the recording.')
    serve(args.port, key)


if __name__ == '__main__':
    main()
