"""Генерация логов, метрик, истории выпусков и конфигураций на общей шкале UTC."""

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from incident_investigator.schemas.telemetry import DeploymentStatus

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
    route: str
    error_rate: float


PAYMENT = Scenario(
    dataset='payments-v1',
    service='payment-service',
    alert=datetime(2026, 12, 1, 3, 14, tzinfo=UTC),
    failure=datetime(2026, 12, 1, 3, 12, tzinfo=UTC),
    route='/charge',
    error_rate=0.34,
)

UPLOAD = Scenario(
    dataset='uploads-v1',
    service='upload-service',
    alert=datetime(2026, 12, 1, 4, 20, tzinfo=UTC),
    failure=datetime(2026, 12, 1, 4, 19, tzinfo=UTC),
    route='/upload',
    error_rate=0.8,
)


def _timestamp(at: datetime) -> str:
    """Использовать один формат UTC для событий разных процессов."""
    return at.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def _exception(case: Scenario, rng: Random) -> str:
    """Сформировать хвост трассировки для неудачного запроса."""
    if case == PAYMENT:
        return (
            '  File "/app/services/payment.py", line 84, in charge\n'
            '    payment = await session.execute(query)\n'
            f'sqlalchemy.exc.TimeoutError: QueuePool limit of size {POOL_AFTER} overflow 0 reached, '
            'connection timed out, timeout 5.00\n'
        )

    # У загрузок разный путь даже при одинаковом типе ошибки.
    filename = f'{rng.getrandbits(32):08x}.tmp'
    return (
        '  File "/app/services/upload.py", line 38, in save\n'
        '    stream.write(chunk)\n'
        f"OSError: [Errno 28] No space left on device: '{DISK_MOUNT}/{filename}'\n"
    )


def _log_sample(case: Scenario, second: int, rng: Random) -> str:
    """Смоделировать одну секунду журнала приложения на отдельной реплике."""
    # Последнее наблюдение должно попасть в окно даже при случайном сдвиге времени.
    jitter = rng.randrange(950) if second else 0
    at = case.alert + timedelta(seconds=second, milliseconds=jitter)
    stamp = _timestamp(at)
    client = f'10.0.2.{rng.randint(2, 50)}:{rng.randint(30000, 64000)}'
    lines = []

    # Сбой кеша проходит до начала деградации. Он виден и в соседних метриках.
    if at.replace(microsecond=0) == case.failure - timedelta(minutes=1):
        lines.append(f'{stamp} WARNING redis.client Connection reset by peer, retrying\n')
        lines.append(f'{stamp} INFO redis.client Connection established\n')

    if second % 10 == 0:
        lines.append(f'{stamp} INFO uvicorn.access {client} - "GET /health HTTP/1.1" 200\n')

    # Первые ошибки появляются с задержкой. У платежей запрос ждёт соединения пять секунд.
    failed = at >= case.failure + timedelta(seconds=5) and rng.random() < case.error_rate
    if failed:
        lines.append(f'{stamp} ERROR app.api Unhandled exception in POST {case.route}\n')
        lines.append('Traceback (most recent call last):\n')
        lines.append(_exception(case, rng))

    status = 500 if failed else 200
    lines.append(f'{stamp} INFO uvicorn.access {client} - "POST {case.route} HTTP/1.1" {status}\n')

    return ''.join(lines)


def _logs(root: Path, case: Scenario, rng: Random) -> None:
    """Сохранить отдельный лог каждой реплики за одинаковый интервал времени."""
    directory = root / 'logs'
    directory.mkdir()

    # В логи попадает выборка из одного запроса в секунду. Полный поток отражён в метриках.
    for replica in range(1, REPLICAS + 1):
        path = directory / f'{case.service}-{replica:02}.log'
        with path.open('w', encoding='utf-8') as stream:
            for second in range(-HISTORY_MINUTES * 60, 1):
                stream.write(_log_sample(case, second, rng))


def _samples(case: Scenario, at: datetime, rng: Random) -> dict[str, float]:
    """Рассчитать срез показателей сервиса и его зависимостей раз в минуту."""
    minutes = int((at - case.failure).total_seconds() // 60)
    payment = case == PAYMENT
    limited = payment and minutes >= 0

    # Пул меняется в момент выпуска. Рост доли ошибок виден в следующем минутном интервале.
    traffic = rng.randint(143, 157)
    size = POOL_AFTER if limited else POOL_BEFORE
    errors = 0 if minutes <= 0 else round(traffic * case.error_rate)

    # В сценарии загрузок заканчиваются байты. Свободных inode остаётся достаточно.
    available_mib = 8192 if payment else max(0, -minutes * 64)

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
        'filesystem_avail_bytes': available_mib * 1024**2,
        'filesystem_files_free': rng.randint(61600, 62400),
        'filesystem_files': 100000,
    }


def _metrics(root: Path, case: Scenario, rng: Random) -> None:
    """Выгрузить временные ряды в формате матрицы Prometheus с Unix-временем."""
    series: dict[str, list[tuple[int, str]]] = {}

    # Каждая точка имеет одну временную метку для всех показателей сервиса.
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
    # Номера ревизий служат ключами для сопоставления истории CI и файлов.
    previous, current = '98bcad7', 'a81f2c9'
    release = case.failure if case == PAYMENT else case.failure - timedelta(minutes=9)

    # В истории загрузок есть успешный выпуск задолго до аварии. Близость релиза нужно проверять.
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
                'status': DeploymentStatus.SUCCESS if target or index % 7 else DeploymentStatus.FAILED,
                'replicas': REPLICAS,
            }
            stream.write(json.dumps(record) + '\n')

    _configs(root, case, previous, current)


def _configs(root: Path, case: Scenario, previous: str, current: str) -> None:
    """Сохранить значения Helm для двух соседних ревизий."""
    directory = root / 'configs'
    directory.mkdir()

    # Лимит памяти и логирование меняются в обоих сценариях, размер пула только у платежей.
    for revision in (previous, current):
        latest = revision == current
        pool = POOL_AFTER if latest and case == PAYMENT else POOL_BEFORE
        log_level = 'INFO' if latest else 'DEBUG'
        memory = 768 if latest else 512

        config = (
            f'image: registry.internal/{case.service}:2.4.{int(latest)}\n'
            f'replicas: {REPLICAS}\n'
            'env:\n'
            f'  DB_POOL_SIZE: "{pool}"\n'
            '  DB_MAX_OVERFLOW: "0"\n'
            '  DB_POOL_TIMEOUT: "5"\n'
            f'  LOG_LEVEL: "{log_level}"\n'
            'resources:\n'
            '  limits:\n'
            f'    memory: "{memory}Mi"\n'
        )
        (directory / f'{revision}.yaml').write_text(config, encoding='utf-8')


def generate(output: Path = DEFAULT_OUTPUT, seed: int = DEFAULT_SEED) -> None:
    """Опубликовать оба готовых снимка одной операцией без перезаписи имеющихся данных."""
    if output.exists():
        raise FileExistsError(f'Choose a new snapshot directory: {output}')

    # Готовим данные рядом с целью, чтобы финальное переименование не пересекало файловые системы.
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staging = Path(temp) / 'snapshots'

        for case in (PAYMENT, UPLOAD):
            root = staging / case.dataset
            root.mkdir(parents=True)

            # У наборов независимые последовательности. Добавление третьего сценария не меняет первые два.
            rng = Random(f'{seed}/{case.dataset}')
            _logs(root, case, rng)
            _metrics(root, case, rng)
            _deployments(root, case, rng)

        (staging / 'seed.txt').write_text(f'{seed}\n', encoding='utf-8')
        staging.rename(output)
