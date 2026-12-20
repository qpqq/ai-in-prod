"""Общее представление решения в ответе отправителю и в истории заявки."""

from incident_investigator.db.tables.event import Event
from incident_investigator.schemas.events import EventReceipt


def event_receipt(event: Event) -> EventReceipt:
    """Отдать сохранённый результат приёма без повторения отчёта в журнале."""
    return EventReceipt(
        event_id=event.id,
        job_id=event.job_id,
        type=event.type,
        payload=event.payload,
        received_at=event.received_at,
        outcome=event.outcome,
        status=event.status,
    )
