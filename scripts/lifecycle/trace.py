"""Два независимых журнала. Входящие запросы и зафиксированные изменения в очереди."""

import time
from dataclasses import dataclass

from incident_investigator.db.sqlite import transaction
from incident_investigator.schemas.events import EventReceipt, EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.services.events import EventService
from incident_investigator.services.jobs import JobService


@dataclass(frozen=True)
class Request:
    """Каждая доставка, включая дубли, с границами вызова по монотонным часам."""

    start_ns: int
    end_ns: int
    receipt: EventReceipt


@dataclass(frozen=True)
class Transition:
    """Порядок записей сохраняется даже у изменений с одинаковым временем."""

    position: int
    job_id: int
    previous: JobStatus
    current: JobStatus
    at: float


class Trace:
    """Наблюдать очередь снаружи, включая изменения из другого процесса."""

    def __init__(self, jobs: JobService) -> None:
        """Установить триггер только во временной базе одного прогона."""
        self.jobs = jobs
        self.events = EventService(jobs)
        self.requests: list[Request] = []

        # Запись откатывается вместе с транзакцией. Опрос status между операциями
        # мог бы пропустить краткое ожидание или выход из конечного состояния.
        with transaction(jobs.sessions, write=True) as session:
            db = session.connection()
            db.exec_driver_sql("""
                CREATE TABLE timeline (job_id INTEGER, previous TEXT, current TEXT, at REAL, event_id TEXT)
            """)
            db.exec_driver_sql("""
                CREATE TRIGGER record_transition AFTER UPDATE OF status ON jobs
                WHEN OLD.status <> NEW.status
                BEGIN
                    INSERT INTO timeline VALUES (NEW.id, OLD.status, NEW.status, unixepoch('subsec'), NULL);
                END
            """)

            # Отклонённое одобрение не меняет статус. Нужна его позиция относительно
            # записи черновика и отмены, даже если все три записи уложились в миллисекунду.
            db.exec_driver_sql("""
                CREATE TRIGGER record_event AFTER INSERT ON events
                BEGIN
                    INSERT INTO timeline (event_id) VALUES (NEW.id);
                END
            """)

    def timeline(self) -> tuple[list[Transition], dict[str, int]]:
        """Прочитать позиции изменений и первых доставок в общем порядке записей SQLite."""
        transitions = []
        positions = {}
        with transaction(self.jobs.sessions) as session:
            rows = session.connection().exec_driver_sql('SELECT rowid, * FROM timeline ORDER BY rowid')
            for pos, job, old, new, at, event in rows:
                if event is not None:
                    positions[event] = pos
                else:
                    transitions.append(Transition(pos, job, JobStatus(old), JobStatus(new), at))
        return transitions, positions

    def send(self, job: int, key: str, kind: EventType, approval: str | None = None) -> EventReceipt:
        """Включить ожидание блокировки и коммит в измеряемый интервал."""
        start = time.monotonic_ns()
        receipt = self.events.submit(job, key, kind, approval)
        end = time.monotonic_ns()

        self.requests.append(Request(start, end, receipt))
        return receipt
