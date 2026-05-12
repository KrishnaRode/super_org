from dataclasses import dataclass
from decimal import Decimal
from datetime import datetime
from typing import List, Protocol
import logging
from contextlib import contextmanager

logger = logging.getLogger(__name__)

@dataclass
class NewOrderRequest:
    customer_id: str
    items: List['OrderItem']
    payment_token: str
    event_meta: str

@dataclass
class OrderItem:
    listing_id: int
    qty: int
    unit_price: Decimal
    
    def line_total(self) -> Decimal:
        return self.unit_price * Decimal(self.qty)

@dataclass
class Order:
    order_id: int | None
    customer_id: str
    status: str
    placed_ts: datetime
    total_amt: Decimal
    payment_auth_id: str
    event_meta: str

@dataclass
class PaymentAuth:
    auth_id: str
    network: str

class InventoryReserver(Protocol):
    def reserve_all(self, items: List[OrderItem]) -> List[int]:
        ...
    
    def release_all(self, ids: List[int]) -> None:
        ...

class PaymentClient(Protocol):
    def authorize(self, token: str, amt: Decimal) -> PaymentAuth:
        ...

class OrderRepository(Protocol):
    def create(self, order: Order) -> Order:
        ...
    
    def persist_items(self, order_id: int, items: List[OrderItem]) -> None:
        ...

class OutboxPublisher(Protocol):
    def publish(self, topic: str, payload: object) -> None:
        ...

class OrderPlacementService:
    def __init__(self, inventory: InventoryReserver, payments: PaymentClient, 
                 orders: OrderRepository, outbox: OutboxPublisher):
        self.inventory = inventory
        self.payments = payments
        self.orders = orders
        self.outbox = outbox
    
    def place(self, req: NewOrderRequest) -> Order:
        # 1) reserve stock
        reservations = self.inventory.reserve_all(req.items)
        try:
            # 2) authorize payment
            total_amount = sum((item.line_total() for item in req.items), Decimal('0'))
            auth = self.payments.authorize(req.payment_token, total_amount)
            
            # 3) persist order
            order = self.orders.create(Order(
                order_id=None,
                customer_id=req.customer_id,
                status="PAID",
                placed_ts=datetime.CURRENT_TIMESTAMP(),
                total_amt=self._total_of(req.items),
                payment_auth_id=auth.auth_id,
                event_meta=req.event_meta
            ))
            
            self.orders.persist_items(order.order_id, req.items)
            self.outbox.publish("order.placed", order)
            return order
            
        except RuntimeError as ex:
            logger.warning(f"Order placement failed, rolling back reservations: {ex}")
            self.inventory.release_all(reservations)
            raise ex
    
    def _total_of(self, items: List[OrderItem]) -> Decimal:
        return sum((item.line_total() for item in items), Decimal('0'))