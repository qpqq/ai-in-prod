"""Разбор аргументов и вывод результата в терминал."""

import argparse
import json
import os
import platform
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path

from incident_investigator.bootstrap import open_jobs, open_status_page, open_status_page_client, open_worker
from incident_investigator.http import DEFAULT_PORT
from incident_investigator.schemas.capacity import Limits
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.events import EventService
from incident_investigator.services.jobs import DEFAULT_TIMEOUT_SECONDS, JobError, JobService, QueueFull
from incident_investigator.services.publication import StatusPageError
from incident_investigator.services.retry import (
    DEFAULT_LEASE_SECONDS,
    DEFAULT_MAX_ATTEMPTS,
    DEFAULT_RETRY_DELAY,
    RetryPolicy,
)
from incident_investigator.services.scheduling import DEFAULT_SCHEDULING
from incident_investigator.services.storage import StorageCheckError, check_storage


def _parser() -> argparse.ArgumentParser:
    """Использовать один и тот же способ выбора каталога для всех команд."""
    parser = argparse.ArgumentParser(prog='investigator', description='Incident investigation service')
    parser.add_argument('--version', action='version', version=f'%(prog)s {version("incident-investigator")}')
    commands = parser.add_subparsers(dest='command', required=True)
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument('--data-dir', type=Path, default=os.getenv('INCIDENT_DATA_DIR', 'var'))

    commands.add_parser('check', parents=[shared], help='Verify SQLite storage and runtime versions')
    limits = commands.add_parser('limits', parents=[shared], help='Show or update limits shared by the queue')
    limits.add_argument('--max-jobs', type=int, help='Maximum number of unfinished jobs')
    limits.add_argument('--max-running', type=int, help='Maximum number of concurrent steps')
    limits.add_argument('--per-tenant', type=int, help='Concurrent steps per team')

    submit = commands.add_parser('submit', parents=[shared], help='Queue an alert from a JSON file')
    submit.add_argument('alert', type=Path)
    submit.add_argument('--tenant', required=True, help='Team submitting the alert')
    submit.add_argument('--key', required=True, help='Idempotency key within the team')
    submit.add_argument(
        '--timeout', type=int, default=DEFAULT_TIMEOUT_SECONDS, help='Job deadline in seconds from submission'
    )

    submit.add_argument(
        '--max-attempts', type=int, default=DEFAULT_MAX_ATTEMPTS, help='Maximum calls per step including the first'
    )

    status = commands.add_parser('status', parents=[shared], help='Show the job and its steps')
    status.add_argument('job_id', type=int)

    # У ещё не запущенной заявки нет черновика. Для отмены достаточно номера задачи и ID события.
    for kind in EventType:
        help_text = 'Cancel an unfinished job' if kind == EventType.CANCEL else f'{kind.value.title()} a draft'
        command = commands.add_parser(kind.value, parents=[shared], help=help_text)
        command.add_argument('job_id', type=int)
        command.add_argument('--event-id', required=True)
        if kind != EventType.CANCEL:
            command.add_argument('--approval-id', required=True)
        if kind in (EventType.REJECT, EventType.CANCEL):
            command.add_argument('--reason', required=kind == EventType.REJECT)

    status_page = commands.add_parser('status-page', parents=[shared], help='Run the test HTTP status service')
    status_page.add_argument('--host', default='127.0.0.1')
    status_page.add_argument('--port', type=int, default=DEFAULT_PORT)
    commands.add_parser('incidents', help='List public incidents')

    worker = commands.add_parser('worker', parents=[shared], help='Process queued alerts')
    worker.add_argument('--mode', choices=list(ModelMode), default=ModelMode.SIMULATED, type=ModelMode)

    worker.add_argument(
        '--scheduling',
        type=SchedulingPolicy,
        choices=list(SchedulingPolicy),
        default=DEFAULT_SCHEDULING,
        help='Choose ready steps across teams (default: %(default)s)',
    )
    worker.add_argument('--lease-seconds', type=float, default=DEFAULT_LEASE_SECONDS, help='Attempt ownership timeout')
    worker.add_argument('--retry-delay', type=float, default=DEFAULT_RETRY_DELAY, help='Initial retry delay in seconds')

    limit = worker.add_mutually_exclusive_group()
    limit.add_argument('--drain', action='store_true', help='Finish queued steps, including delayed retries')
    limit.add_argument('--once', action='store_true', help='Process at most one step and exit')
    return parser


def _emit(data: dict[str, object]) -> None:
    """Печатать каждое событие отдельной строкой без задержек буферизации."""
    print(json.dumps(data, ensure_ascii=False), flush=True)


def main(
    argv: Sequence[str] | None = None,
    *,
    storage_check: Callable[[Path], str] = check_storage,
    jobs_factory: Callable[[Path], AbstractContextManager[JobService]] = open_jobs,
) -> int:
    """Преобразовать входные данные CLI в вызов сервиса и вернуть код завершения."""
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        if args.command == 'check':
            sqlite_version = storage_check(args.data_dir)
            print(f'Python {platform.python_version()} | SQLite {sqlite_version} | WAL OK')
            return 0

        # У сервиса статуса собственное хранилище. Даже просмотр публикаций не требует локальной очереди.
        if args.command == 'status-page':
            with open_status_page(args.data_dir, args.host, args.port) as server:
                _emit({'host': server.server_name, 'port': server.server_port})
                server.serve_forever()
            return 0

        if args.command == 'incidents':
            with open_status_page_client() as client:
                _emit(client.incidents())
            return 0

        with jobs_factory(args.data_dir) as jobs:
            if args.command == 'limits':
                values = args.max_jobs, args.max_running, args.per_tenant
                if any(value is None for value in values) and any(value is not None for value in values):
                    parser.error('Set --max-jobs, --max-running and --per-tenant together')
                try:
                    updated = Limits(*values) if args.max_jobs is not None else None
                except ValueError as exc:
                    parser.error(str(exc))
                _emit(asdict(jobs.limits(updated)))

            elif args.command == 'submit':
                try:
                    alert = json.loads(args.alert.read_text(encoding='utf-8'))
                except (OSError, ValueError) as exc:
                    parser.error(f'Cannot read alert {args.alert}: {exc}')

                job_id = jobs.submit(args.tenant, args.key, alert, timeout=args.timeout, max_attempts=args.max_attempts)
                _emit({'job_id': job_id})

            elif args.command == 'status':
                _emit(asdict(jobs.status(args.job_id)))

            elif args.command in EventType:
                result = EventService(jobs).submit(
                    args.job_id,
                    args.event_id,
                    EventType(args.command),
                    getattr(args, 'approval_id', None),
                    reason=getattr(args, 'reason', None),
                )
                _emit(asdict(result))

            elif args.command == 'worker':
                try:
                    policy = RetryPolicy(lease_seconds=args.lease_seconds, delay_seconds=args.retry_delay)
                except ValueError as exc:
                    parser.error(str(exc))

                with open_worker(jobs, args.mode, policy, scheduling=args.scheduling) as worker:
                    worker.run(once=args.once, drain=args.drain, emit=_emit)

    except StorageCheckError as exc:
        parser.exit(1, f'Storage check failed for {args.data_dir}: {exc}\n')
    except QueueFull as exc:
        # Отказ в приёме отличается от ошибки данных и от отказа инженера по черновику.
        _emit({'error': 'queue_full', 'max_jobs': exc.limit})
        return 2
    except (JobError, StatusPageError) as exc:
        parser.exit(1, f'{exc}\n')
    except KeyboardInterrupt:
        return 130
    return 0
