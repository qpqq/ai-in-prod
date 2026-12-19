"""Генерация логов, метрик, истории выпусков и конфигураций на общей шкале UTC."""

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

DEFAULT_SEED = 42
DEFAULT_OUTPUT = Path('scenarios/snapshots')
REPLICAS = 3
HISTORY_MINUTES = 20
POOL_BEFORE = 100
POOL_AFTER = 5
DISK_MOUNT = '/scratch'


@dataclass(frozen=True)
class Scenario:
    """Часы инцидента задают границы снимка и момент появления ошибок."""

    dataset: str
    service: str
    alert: datetime
    failure: datetime


PAYMENT = Scenario(
    'payments-v1', 'payment-service', datetime(2026, 12, 1, 3, 14, tzinfo=UTC), datetime(2026, 12, 1, 3, 12, tzinfo=UTC)
)
UPLOAD = Scenario(
    'uploads-v1', 'upload-service', datetime(2026, 12, 1, 4, 20, tzinfo=UTC), datetime(2026, 12, 1, 4, 19, tzinfo=UTC)
)


def _timestamp(at: datetime) -> str:
    """Использовать один формат UTC для событий разных процессов."""
    return at.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def _logs(root: Path, case: Scenario, rng: Random) -> None:
    """Сохранить выборку запросов трёх реплик с многострочными исключениями."""
    directory = root / 'logs'
    directory.mkdir()
    payment = case == PAYMENT
    route = '/charge' if payment else '/upload'
    for replica in range(1, REPLICAS + 1):
        path = directory / f'{case.service}-{replica:02}.log'
        with path.open('w', encoding='utf-8') as stream:
            for second in range(-HISTORY_MINUTES * 60, 1):
                at = case.alert + timedelta(seconds=second, milliseconds=rng.randrange(950) if second else 0)
                stamp = _timestamp(at)
                client = f'10.0.2.{rng.randint(2, 50)}:{rng.randint(30000, 64000)}'
                # Сбой кеша проходит до начала деградации. Он виден и в соседних метриках.
                if at.replace(microsecond=0) == case.failure - timedelta(minutes=1):
                    stream.write(f'{stamp} WARNING redis.client Connection reset by peer, retrying\n')
                    stream.write(f'{stamp} INFO redis.client Connection established\n')
                if second % 10 == 0:
                    stream.write(f'{stamp} INFO uvicorn.access {client} - "GET /health HTTP/1.1" 200\n')
                failed = at >= case.failure + timedelta(seconds=5) and rng.random() < (0.34 if payment else 0.8)
                if failed:
                    stream.write(f'{stamp} ERROR app.api Unhandled exception in POST {route}\n')
                    stream.write('Traceback (most recent call last):\n')
                    if payment:
                        stream.write(
                            '  File "/app/services/payment.py", line 84, in charge\n'
                            '    payment = await session.execute(query)\n'
                            f'sqlalchemy.exc.TimeoutError: QueuePool limit of size {POOL_AFTER} overflow 0 reached, '
                            'connection timed out, timeout 5.00\n'
                        )
                    else:
                        stream.write(
                            '  File "/app/services/upload.py", line 38, in save\n'
                            '    stream.write(chunk)\n'
                            'OSError: [Errno 28] No space left on device: '
                            f"'{DISK_MOUNT}/{rng.getrandbits(32):08x}.tmp'\n"
                        )
                status = 500 if failed else 200
                stream.write(f'{stamp} INFO uvicorn.access {client} - "POST {route} HTTP/1.1" {status}\n')


def _samples(case: Scenario, at: datetime, rng: Random) -> dict[str, float]:
    """Рассчитать срез показателей сервиса и его зависимостей раз в минуту."""
    minutes = int((at - case.failure).total_seconds() // 60)
    payment = case == PAYMENT
    limited = payment and minutes >= 0
    traffic = rng.randint(143, 157)
    size = POOL_AFTER if limited else POOL_BEFORE
    errors = 0 if minutes <= 0 else round(traffic * (0.34 if payment else 0.8))
    # Скорость запросов относится к предыдущей минуте, gauges — к моменту замера.
    return {
        'http_requests_per_second': traffic,
        'http_5xx_per_second': errors,
        'http_duration_p95_seconds': 5.01 if errors and payment else rng.randint(35, 54) / 1000,
        'db_query_p95_seconds': rng.randint(11, 13) / 1000,
        'db_pool_size': size,
        'db_pool_busy': size if limited else rng.randint(15, 23),
        'db_pool_waiting': min(46, 6 + minutes * 20) if limited else 0,
        'redis_reconnects_per_minute': REPLICAS if minutes == -1 else 0,
        'process_cpu_ratio': rng.randint(18, 30) / 100,
        'process_resident_memory_bytes': rng.randint(210, 230) * 1024**2,
        'filesystem_avail_bytes': (8192 if payment else max(0, -minutes * 64)) * 1024**2,
        'filesystem_files_free': rng.randint(61600, 62400),
        'filesystem_files': 100000,
    }


def _metrics(root: Path, case: Scenario, rng: Random) -> None:
    """Выгрузить временные ряды в формате матрицы Prometheus с Unix-временем."""
    series: dict[str, list[tuple[int, str]]] = {}
    for minute in range(-HISTORY_MINUTES, 1):
        at = case.alert + timedelta(minutes=minute)
        for name, value in _samples(case, at, rng).items():
            series.setdefault(name, []).append((int(at.timestamp()), str(value)))

    result = []
    for name, values in series.items():
        labels = {'__name__': name, 'service': case.service}
        if name.startswith('filesystem_'):
            labels['mountpoint'] = DISK_MOUNT
        result.append({'metric': labels, 'values': values})
    payload = {'status': 'success', 'data': {'resultType': 'matrix', 'result': result}}
    (root / 'metrics.json').write_text(json.dumps(payload, indent=2) + '\n', encoding='utf-8')


def _deployments(root: Path, case: Scenario, rng: Random) -> None:
    """Смешать релизы нескольких сервисов, сохранив конфиги соседних успешных ревизий."""
    directory = root / 'configs'
    directory.mkdir()
    # Номера ревизий служат ключами для сопоставления истории CI и файлов.
    previous, current = '98bcad7', 'a81f2c9'
    release = case.failure if case == PAYMENT else case.failure - timedelta(minutes=9)
    with (root / 'deployments.jsonl').open('w', encoding='utf-8') as stream:
        for index in range(40):
            at = case.alert - timedelta(seconds=30 * (40 - index))
            target = at == release
            service = case.service if target else rng.choice(['catalog-service', 'mail-service', 'auth-service'])
            record = {
                'deployment_id': 18432 + index,
                'environment': 'production',
                'service': service,
                'previous_revision': previous if target else f'{rng.getrandbits(28):07x}',
                'revision': current if target else f'{rng.getrandbits(28):07x}',
                'started_at': _timestamp(at - timedelta(seconds=18)),
                'finished_at': _timestamp(at),
                'status': 'success' if target or index % 7 else 'failed',
                'replicas': REPLICAS,
            }
            stream.write(json.dumps(record) + '\n')

    for revision in (previous, current):
        latest = revision == current
        pool = POOL_AFTER if latest and case == PAYMENT else POOL_BEFORE
        config = (
            f'image: registry.internal/{case.service}:2.4.{int(latest)}\n'
            f'replicas: {REPLICAS}\n'
            'env:\n'
            f'  DB_POOL_SIZE: "{pool}"\n'
            '  DB_MAX_OVERFLOW: "0"\n'
            '  DB_POOL_TIMEOUT: "5"\n'
            f'  LOG_LEVEL: "{"INFO" if latest else "DEBUG"}"\n'
            'resources:\n'
            '  limits:\n'
            f'    memory: "{768 if latest else 512}Mi"\n'
        )
        (directory / f'{revision}.yaml').write_text(config, encoding='utf-8')


def generate(output: Path = DEFAULT_OUTPUT, seed: int = DEFAULT_SEED) -> None:
    """Опубликовать оба готовых снимка одной операцией без перезаписи имеющихся данных."""
    if output.exists():
        raise FileExistsError(f'Choose a new snapshot directory: {output}')
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staging = Path(temp) / 'snapshots'
        for case in (PAYMENT, UPLOAD):
            root = staging / case.dataset
            root.mkdir(parents=True)
            rng = Random(f'{seed}/{case.dataset}')
            _logs(root, case, rng)
            _metrics(root, case, rng)
            _deployments(root, case, rng)
        (staging / 'seed.txt').write_text(f'{seed}\n', encoding='utf-8')
        staging.rename(output)
