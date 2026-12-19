"""Подготовка публичного текста до согласования с инженером."""

from incident_investigator.schemas.enums import Component, IncidentStatus
from incident_investigator.schemas.notice import Notice

# Компонент назначает приложение. Даже при пустой выборке логов известен источник алерта.
COMPONENTS = {'payment-service': Component.PAYMENTS, 'upload-service': Component.FILE_UPLOADS}
TEMPLATES = {
    Component.PAYMENTS: ('Payment processing errors', 'We are investigating incidents of errors during payment.'),
    Component.FILE_UPLOADS: ('File upload errors', 'We are investigating incidents of failed file uploads.'),
}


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
