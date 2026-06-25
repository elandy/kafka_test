from shared.models.event import Event


class PaymentProcessed(Event):
    order_id: str
    payment_status: str