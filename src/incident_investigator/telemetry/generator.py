"""Генерация логов, метрик, истории выпусков и конфигураций на общей шкале UTC."""

import json
from dataclasses import dataclass, replace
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
MIB = 1024**2
VOLUME_MIB = 8192
TOTAL_INODES = 100_000
POOL_TIMEOUT = 5
# Часть загрузок идёт напрямую в объектное хранилище, без временного файла.
SPOOL_SHARE = 0.8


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
    dataset='payments-v2',
    service='payment-service',
    alert=datetime(2026, 12, 1, 3, 14, tzinfo=UTC),
    failure=datetime(2026, 12, 1, 3, 12, tzinfo=UTC),
    route='/charge',
    error_rate=0.34,
)

UPLOAD = Scenario(
    dataset='uploads-v2',
    service='upload-service',
    alert=datetime(2026, 12, 1, 4, 20, tzinfo=UTC),
    failure=datetime(2026, 12, 1, 4, 19, tzinfo=UTC),
    route='/upload',
    error_rate=SPOOL_SHARE,
)


# Две версии одного инцидента. Симптомы, фон, журнал CI и логи у них одинаковые.
UPLOAD_ALT = replace(UPLOAD, dataset='uploads-v2b')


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
            f'connection timed out, timeout {POOL_TIMEOUT:.2f}\n'
        )

    # У загрузок разный путь даже при одинаковом типе ошибки.
    filename = f'{rng.getrandbits(32):08x}.tmp'
    return (
        '  File "/app/services/upload.py", line 38, in save\n'
        '    await spool.write_part(path, chunk)\n'
        f"OSError: [Errno 28] No space left on device: '{DISK_MOUNT}/parts/{filename}'\n"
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

    # У загрузчика ломается только ветка, которая пишет на том. У платежей запрос
    # успевает вернуть таймаут лишь через пять секунд после изменения пула.
    route = ''
    if case == PAYMENT:
        failed = at >= case.failure + timedelta(seconds=POOL_TIMEOUT) and rng.random() < case.error_rate
    else:
        buffered = rng.random() < SPOOL_SHARE
        route = ' mode=spool' if buffered else ' mode=stream'
        failed = at >= case.failure and buffered

    request_id = f'{rng.getrandbits(64):016x}'
    if failed:
        lines.append(f'{stamp} ERROR app.api Unhandled exception in POST {case.route} request_id={request_id}\n')
        lines.append('Traceback (most recent call last):\n')
        lines.append(_exception(case, rng))

    # В выборке встречаются и ошибки валидации. Их видно в access-логе, но они не дают 5xx.
    status = 500 if failed else rng.choices((200, 422), weights=(99, 1))[0]
    access = f'{stamp} INFO uvicorn.access {client} - "POST {case.route} HTTP/1.1" {status}'
    lines.append(f'{access} request_id={request_id}{route}\n')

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


@dataclass(frozen=True)
class Directory:
    """Счётчики одной ветки рабочего тома по данным периодического обхода."""

    path: str
    used_bytes: int
    files: int


def _usage(case: Scenario, minutes: int) -> tuple[Directory, ...]:
    """Рассчитать обе выгрузки из общего распределения места и числа файлов."""
    # Незавершённые загрузки оставляют крупные части, а сеансы — мелкие служебные файлы.
    # После заполнения тома новые объекты создать уже нельзя.
    remaining = max(0, -minutes)
    cache = Directory(f'{DISK_MOUNT}/cache', 1024 * MIB, 4000)
    part_count = 2000
    session_bytes = 4096

    if case == UPLOAD_ALT:
        # При 50 новых файлах в секунду свободные inode заканчиваются к началу сбоя.
        session_count = TOTAL_INODES - cache.files - part_count - remaining * 3000
        parts_bytes = 2048 * MIB
    else:
        # Число файлов стабильно, но части загрузок растут на 64 МиБ в минуту.
        session_count = 32_000
        occupied = cache.used_bytes + session_count * session_bytes
        parts_bytes = (VOLUME_MIB - remaining * 64) * MIB - occupied

    return (
        cache,
        Directory(f'{DISK_MOUNT}/parts', parts_bytes, part_count),
        Directory(f'{DISK_MOUNT}/sessions', session_count * session_bytes, session_count),
    )


def _storage(root: Path, case: Scenario) -> None:
    """Записать отдельные замеры использования тома по каталогам с шагом в пять минут."""
    with (root / 'storage.tsv').open('w', encoding='utf-8') as stream:
        stream.write('timestamp\tservice\tpath\tbytes\tfiles\n')
        for offset in range(-HISTORY_MINUTES, 1, 5):
            at = case.alert + timedelta(minutes=offset)
            for item in _usage(case, int((at - case.failure).total_seconds() // 60)):
                stream.write(f'{_timestamp(at)}\t{case.service}\t{item.path}\t{item.used_bytes}\t{item.files}\n')


def _samples(case: Scenario, at: datetime, rng: Random) -> dict[str, float]:
    """Рассчитать срез показателей сервиса и его зависимостей раз в минуту."""
    minutes = int((at - case.failure).total_seconds() // 60)
    payment = case == PAYMENT
    limited = payment and minutes >= 0

    # Пул меняется в момент выпуска. Рост доли ошибок виден в следующем минутном интервале.
    traffic = rng.randint(143, 157)
    size = POOL_AFTER if limited else POOL_BEFORE
    errors = 0 if minutes <= 0 else round(traffic * case.error_rate)

    # У платежей пять соединений обслуживают около 33 запросов/с на реплику.
    # При входных 50/с и таймауте 5 с к концу первой минуты в очереди порядка 250 запросов.
    waiting = round(traffic * POOL_TIMEOUT / REPLICAS) if minutes > 0 else 0
    latency = rng.randint(180, 240) if payment else rng.randint(35, 54)
    normal_busy = rng.randint(6, 9) if payment else rng.randint(1, 2)
    values: dict[str, float] = {
        'http_requests_per_second': traffic,
        'http_5xx_per_second': errors,
        'http_duration_p95_seconds': POOL_TIMEOUT + 0.01 if errors and payment else latency / 1000,
        'db_query_p95_seconds': rng.randint(11, 13) / 1000,
        'db_pool_size': size,
        'db_pool_busy': size if limited else normal_busy,
        'db_pool_waiting': waiting if limited else 0,
        'redis_reconnects_per_minute': REPLICAS if minutes == -1 else 0,
        'process_cpu_ratio': rng.randint(18, 30) / 100,
        'process_resident_memory_bytes': rng.randint(210, 230) * 1024**2,
    }

    # Общий временный том смонтирован только у загрузчика.
    if not payment:
        directories = _usage(case, minutes)
        values.update(
            filesystem_avail_bytes=VOLUME_MIB * MIB - sum(d.used_bytes for d in directories),
            filesystem_files_free=TOTAL_INODES - sum(d.files for d in directories),
            filesystem_files=TOTAL_INODES,
        )
    return values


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
    previous, current = ('98bcad7', 'a81f2c9') if case == PAYMENT else ('b5b16bf', '045ce65')
    release = case.failure if case == PAYMENT else case.failure - timedelta(minutes=9)
    first_id = 18432 if case == PAYMENT else 18564

    # В истории загрузок есть успешный выпуск задолго до аварии. Близость релиза нужно проверять.
    with (root / 'deployments.jsonl').open('w', encoding='utf-8') as stream:
        for index in range(40):
            at = case.alert - timedelta(seconds=30 * (40 - index))
            target = at == release
            service = case.service if target else rng.choice(['catalog-service', 'mail-service', 'auth-service'])

            record = {
                'deployment_id': first_id + index,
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
            f'  DB_POOL_TIMEOUT: "{POOL_TIMEOUT}"\n'
            f'  LOG_LEVEL: "{log_level}"\n'
            'resources:\n'
            '  limits:\n'
            f'    memory: "{memory}Mi"\n'
        )
        (directory / f'{revision}.yaml').write_text(config, encoding='utf-8')


def generate(output: Path = DEFAULT_OUTPUT, seed: int = DEFAULT_SEED) -> None:
    """Опубликовать готовые снимки одной операцией без перезаписи имеющихся данных."""
    if output.exists():
        raise FileExistsError(f'Choose a new snapshot directory: {output}')

    # Готовим данные рядом с целью, чтобы финальное переименование не пересекало файловые системы.
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staging = Path(temp) / 'snapshots'

        for case in (PAYMENT, UPLOAD, UPLOAD_ALT):
            root = staging / case.dataset
            root.mkdir(parents=True)

            # Для двух вариантов сбоя загрузки меняем только измерения хранилища.
            rng = Random(f'{seed}/{case.service}')
            _logs(root, case, rng)
            _metrics(root, case, rng)
            _deployments(root, case, rng)
            if case != PAYMENT:
                _storage(root, case)

        (staging / 'seed.txt').write_text(f'{seed}\n', encoding='utf-8')
        staging.rename(output)
