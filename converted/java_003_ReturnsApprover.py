from dataclasses import dataclass
from decimal import Decimal
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional, Protocol
from abc import ABC, abstractmethod

class ReturnReason(Enum):
 DAMAGED = "DAMAGED"
 WRONG_ITEM = "WRONG_ITEM"
 NOT_AS_DESCRIBED = "NOT_AS_DESCRIBED"
 SIZE_DOES_NOT_FIT = "SIZE_DOES_NOT_FIT"
 OTHER = "OTHER"

@dataclass
class ReturnRequest:
 return_id: int
 order_id: int
 reason: ReturnReason
 refund_amt: Optional[Decimal] = None

@dataclass
class ReturnDecision:
 approved: bool
 reason: Optional[str]
 refund_id: Optional[str]
 
 @staticmethod
 def approve(refund_id: str) -> 'ReturnDecision':
 return ReturnDecision(approved=True, reason=None, refund_id=refund_id)
 
 @staticmethod
 def deny(reason: str) -> 'ReturnDecision':
 return ReturnDecision(approved=False, reason=reason, refund_id=None)

@dataclass
class OrderInfo:
 order_id: int
 status: str
 placed_ts: datetime
 category: str
 payment_auth_id: str
 total_amt: Decimal

@dataclass
class Refund:
 refund_id: str

class OrderLookup(Protocol):
 def find(self, order_id: int) -> Optional[OrderInfo]:
 ...

class ReturnRepo(Protocol):
 def mark_approved(self, return_id: int, refund_id: str) -> None:
 ...

class RefundClient(Protocol):
 def issue_partial(self, auth_id: str, amt: Decimal) -> Refund:
 ...

class ReturnsApprover:
 def __init__(self, orders: OrderLookup, repo: ReturnRepo, refunds: RefundClient):
 self.orders = orders
 self.repo = repo
 self.refunds = refunds
 
 def evaluate(self, req: ReturnRequest) -> ReturnDecision:
 order = self.orders.find(req.order_id)
 if order is None:
 raise ValueError("order not found")
 
 if (datetime.CURRENT_TIMESTAMP() - order.placed_ts).days > 30:
 return ReturnDecision.deny("WINDOW_EXPIRED")
 
 if order.status == "FRAUD":
 return ReturnDecision.deny("FRAUD_FLAGGED")
 
 if req.reason == ReturnReason.SIZE_DOES_NOT_FIT and order.category == "INTIMATES":
 return ReturnDecision.deny("HYGIENE_NON_RETURNABLE")
 
 refund_amount = req.refund_amt if req.refund_amt is not None else order.total_amt
 refund = self.refunds.issue_partial(order.payment_auth_id, refund_amount)
 self.repo.mark_approved(req.return_id, refund.refund_id)
 return ReturnDecision.approve(refund.refund_id)