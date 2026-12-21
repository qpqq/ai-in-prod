"""Управляемые точки встречи воркера с отправителями внешних событий."""

import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from threading import Barrier, Event

from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.services.execution import ExecutionService, Lease
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.worker import Worker

from ..stand import require
from .trace import Trace

# Таймауты синхронизации защищают от зависания стенда при изменении маршрута.
SYNC_TIMEOUT = 10
REMAINING_CALL_SECONDS = 0.05


@dataclass(frozen=True)
class StartOffsets:
    """Паузы после общего барьера в секундах. Сохранение черновика стартует сразу."""

    approve: float = 0
    cancel: float = 0

    @staticmethod
    def pause(seconds: float) -> None:
        """При нулевом сдвиге не передавать управление планировщику через sleep(0)."""
        if seconds:
            time.sleep(seconds)


# Порядок коммитов определяет SQLite. Сдвиги меняют только момент отправки.
RACE_VARIANTS = (StartOffsets(), StartOffsets(approve=0.002, cancel=0.004), StartOffsets(approve=0.002))


@dataclass(frozen=True)
class Completion:
    """Границы завершения шага и решение воркера о применении результата."""

    start_ns: int
    end_ns: int
    discarded: bool


class DraftRace(ExecutionService):
    """Задержать запись готового черновика до старта двух событий."""

    def __init__(self, trace: Trace) -> None:
        """Открыть независимые транзакции через одну фабрику сессий."""
        super().__init__(trace.jobs.sessions, clock=trace.jobs.clock)
        self.trace = trace
        self.approval = Future[str]()
        self.barrier = Barrier(3, timeout=SYNC_TIMEOUT)
        self.completion: Completion | None = None

    def finish(self, lease: Lease, result: dict[str, object], *, retryable: bool = False) -> dict[str, object]:
        """Передать стенду настоящий ID прямо перед попыткой сохранить черновик."""
        approval = result.get('approval_id')
        if not isinstance(approval, str):
            return super().finish(lease, result, retryable=retryable)

        # В обычном интерфейсе инженер узнаёт этот ID лишь после фиксации черновика.
        self.approval.set_result(approval)
        self.barrier.wait()
        start = time.monotonic_ns()
        outcome = super().finish(lease, result, retryable=retryable)
        self.completion = Completion(start, time.monotonic_ns(), outcome.get('discarded') is True)
        return outcome

    def run(self, worker: Worker, job: int, offsets: StartOffsets) -> Completion:
        """Дать всем трём участникам начать запись без заданного порядка захвата блокировки."""
        worker.investigation.execution = self

        def approve() -> EventOutcome:
            """Подготовить ответ до открытия барьера."""
            approval = self.approval.result(timeout=SYNC_TIMEOUT)
            self.barrier.wait()
            offsets.pause(offsets.approve)
            return self.trace.send(job, 'review', EventType.APPROVE, approval).outcome

        def investigate() -> None:
            """Остановиться сразу после черновика, не забирать публикацию четвёртой операцией."""
            while not self.completion:
                require(worker.run_once() is not None, 'Draft was never produced')

        with ThreadPoolExecutor(max_workers=2) as pool:
            draft = pool.submit(investigate)
            review = pool.submit(approve)
            self.barrier.wait()
            offsets.pause(offsets.cancel)
            cancel = self.trace.send(job, 'stop', EventType.CANCEL)
            draft.result()
            decision = review.result()

        state = self.trace.jobs.status(job)
        require(cancel.outcome == EventOutcome.ACCEPTED, 'Cancellation lost before publication')
        require(decision in (EventOutcome.ACCEPTED, EventOutcome.WRONG_STATE), 'Unexpected approval outcome')
        require((decision == EventOutcome.ACCEPTED) == bool(state.final_report), 'Inconsistent approval')
        if not self.completion:
            raise RuntimeError('Missing draft completion')
        require(self.completion.discarded == (state.draft is None), 'Incorrect late draft handling')
        return self.completion


def cancel_running(worker: Worker, trace: Trace, job: int) -> int:
    """Отменить активный вызов и записать момент возврата управления воркеру."""
    started, release = Event(), Event()

    class SlowModel(Simulator):
        """Имитировать остаток работы внешнего сервиса после подтверждения отмены."""

        def decide(self, context: Context) -> ModelReply:
            """Дождаться отмены без удержания транзакции записи."""
            started.set()
            require(release.wait(SYNC_TIMEOUT), 'Cancellation stalled')
            time.sleep(REMAINING_CALL_SECONDS)
            return super().decide(context)

    def execute() -> tuple[int, dict[str, object] | None]:
        """Отметить окончание обработки до передачи результата управляющему потоку."""
        result = worker.run_once()
        return time.monotonic_ns(), result

    worker.investigation.model = SlowModel()
    worker.run_once()  # Подготовка локальных данных.
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(execute)
        try:
            require(started.wait(SYNC_TIMEOUT), 'Model did not start')
            receipt = trace.send(job, 'stop', EventType.CANCEL)
        finally:
            release.set()
        stopped, result = pending.result()

    require(receipt.status == JobStatus.CANCELLED, 'Cancellation failed')
    require(result is not None and result.get('discarded') is True, 'Late decision applied')
    return stopped
