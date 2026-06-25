from shared.models.event import Event


class NotificationSent(Event):
    order_id: str
    notification_status: str