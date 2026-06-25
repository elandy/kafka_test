from shared.models.event import Event


class OrderCreated(Event):
    order_id: str
    customer_id: str
    total_amount: float