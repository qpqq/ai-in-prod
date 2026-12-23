"""Выбор и выдача одного шага в общей транзакции SQLite."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass

from sqlalchemy.orm import Session, sessionmaker

from incident_investigator.db.managers.scheduler import SchedulerManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.execution import StepName
from incident_investigator.schemas.scheduling import SchedulingPolicy

DEFAULT_SCHEDULING = SchedulingPolicy.ROUND_ROBIN


@dataclass(frozen=True)
class StepContext:
    """Снимок шага под блокировкой. Действует только внутри текущей транзакции."""

    session: Session
    job: Job
    step: Step
    now: float


class Scheduler:
    """Сериализовать выбор воркеров и сдвиг очереди при успешной выдаче."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        clock: Callable[[], float],
        policy: SchedulingPolicy = DEFAULT_SCHEDULING,
    ) -> None:
        """Задать единое правило выбора для всех типов шагов."""
        self.sessions = sessions
        self.clock = clock
        self.policy = policy

    @contextmanager
    def next_step(self, *names: StepName) -> Generator[StepContext | None]:
        """Удерживать блокировку до регистрации попытки или завершения локальной подготовки."""
        with transaction(self.sessions, write=True) as session:
            # Время могло измениться в ожидании блокировки. Учитываем его и для повторов.
            now = self.clock()
            cursor = SchedulerManager(session)
            after = None
            if self.policy == SchedulingPolicy.ROUND_ROBIN:
                # Пустая строка предшествует любому допустимому идентификатору команды.
                after = cursor.last_tenant(self.policy) or ''

            pair = StepManager(session).first_queued(now, *names, after_tenant=after)
            if pair is None:
                yield None
                return

            job, step = pair
            attempts = step.attempts
            yield StepContext(session, job, step, now)

            # Закрытие просроченной заявки не расходует ход команды. При ошибке
            # откатываются и попытка, и позиция обхода.
            if after is not None and after != job.tenant_id and step.attempts > attempts:
                cursor.advance(self.policy, job.tenant_id)
