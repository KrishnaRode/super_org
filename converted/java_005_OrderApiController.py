from decimal import Decimal
from typing import Optional
from dataclasses import dataclass
from abc import ABC, abstractmethod

@dataclass
class PlaceReq:
 customer_id: str
 items: list['ItemReq']
 payment_token: str
 event_meta: str

@dataclass
class ItemReq:
 listing_id: int
 qty: int
 unit_price: Decimal

@dataclass
class OrderItem:
 listing_id: int
 qty: int
 unit_price: Decimal

@dataclass
class NewOrderRequest:
 customer_id: str
 items: list[OrderItem]
 payment_token: str
 event_meta: str

@dataclass
class Order:
 pass

class OrderPlacementService(ABC):
 @abstractmethod
 def place(self, request: NewOrderRequest) -> Order:
 pass

class OrderQueryService(ABC):
 @abstractmethod
 def by_id(self, id: int) -> Optional[Order]:
 pass

class ResponseEntity:
 def __init__(self, body=None, status_code=200):
 self.body = body
 self.status_code = status_code
 
 @classmethod
 def ok(cls, body):
 return cls(body, 200)
 
 @classmethod
 def not_found(cls):
 return cls(None, 404)
 
 def build(self):
 return self

class OrderApiController:
 def __init__(self, placement: OrderPlacementService, query: OrderQueryService):
 self.placement = placement
 self.query = query
 
 def create(self, req: PlaceReq) -> ResponseEntity:
 order_items = [OrderItem(i.listing_id, i.qty, i.unit_price) for i in req.items]
 order = self.placement.place(NewOrderRequest(
 req.customer_id,
 order_items,
 req.payment_token,
 req.event_meta
 ))
 return ResponseEntity.ok(order)
 
 def get(self, id: int) -> ResponseEntity:
 order = self.query.by_id(id)
 if order is not None:
 return ResponseEntity.ok(order)
 else:
 return ResponseEntity.not_found().build()