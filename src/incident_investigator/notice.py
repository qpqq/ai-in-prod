"""Общий контракт первого сообщения для пользователей платформы."""

import re
from dataclasses import dataclass

from .enums import Component, IncidentStatus

MAX_TITLE_CHARS = 100
MAX_MESSAGE_CHARS = 400

# Компонент назначает приложение. Даже при пустой выборке логов известен источник алерта.
COMPONENTS = {'payment-service': Component.PAYMENTS, 'upload-service': Component.FILE_UPLOADS}
TEMPLATES = {
    Component.PAYMENTS: ('Payment processing errors', 'We are investigating incidents of errors during payment.'),
    Component.FILE_UPLOADS: ('File upload errors', 'We are investigating incidents of failed file uploads.'),
}

# Отсекаем явные технические детали и заявления о восстановлении. Смысл проверяет инженер.
UNSUITABLE = re.compile(
    r'[<>_/]|https?:|\b(?:[a-f0-9]{7,40}|S\d+|HTTP|SQLAlchemy|QueuePool|PostgreSQL|Redis|'
    r'database|deployment|rollback|resolved|identified|fixed|restored|recovered|monitoring)\b|-service\b',
    re.IGNORECASE,
)


def _text(value: object, limit: int) -> str:
    """Проверить одну строку без преобразований после одобрения."""
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ValueError('Invalid notice length')
    if not value.isprintable() or UNSUITABLE.search(value):
        raise ValueError('Expected a plain customer-facing investigation notice')
    return value


@dataclass(frozen=True)
class Notice:
    """Только эти поля допускаются в теле запроса к сервису статуса."""

    component: Component
    status: IncidentStatus
    title: str
    message: str

    @classmethod
    def parse(cls, raw: object) -> Notice:
        """Проверять границу и у отправителя, и у независимого получателя."""
        if not isinstance(raw, dict) or set(raw) != {'component', 'status', 'title', 'message'}:
            raise ValueError('Unexpected public notice fields')

        return cls(
            component=Component(raw['component']),
            status=IncidentStatus(raw['status']),
            title=_text(raw['title'], MAX_TITLE_CHARS),
            message=_text(raw['message'], MAX_MESSAGE_CHARS),
        )


def prepare_notice(service: str, suggestion: object) -> Notice:
    """До согласования подставить шаблон, если модель не предложила пригодный текст."""
    component = COMPONENTS[service]
    status = IncidentStatus.INVESTIGATING

    # Модель может выбрать слова, но не статус, компонент или дополнительные поля.
    if isinstance(suggestion, dict) and set(suggestion) == {'title', 'message'}:
        try:
            return Notice.parse({'component': component, 'status': status, **suggestion})
        except ValueError:
            pass

    title, message = TEMPLATES[component]
    return Notice(component, status, title, message)
