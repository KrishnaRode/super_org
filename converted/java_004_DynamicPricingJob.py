import logging
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from typing import Protocol
from abc import ABC, abstractmethod
import schedule
import time
from threading import Thread

logger = logging.getLogger(__name__)

@dataclass
class Listing:
 listing_id: int
 sku: str
 price: Decimal
 cost: Decimal
 qty_available: int

class ListingRepo(Protocol):
 def active_batch(self, limit: int) -> list[Listing]:
 ...

class CompetitorPriceClient(Protocol):
 def min_of_peers(self, sku: str) -> Decimal | None:
 ...

class PricePublisher(Protocol):
 def publish(self, listing_id: int, new_price: Decimal) -> None:
 ...

class DynamicPricingJob:
 def __init__(self, listings: ListingRepo, competitors: CompetitorPriceClient, publisher: PricePublisher):
 self.listings = listings
 self.competitors = competitors
 self.publisher = publisher

 def run(self) -> None:
 """Adjusts listing price daily based on competitor scrapes + sell-rate band."""
 for listing in self.listings.active_batch(1000):
 comp_min = self.competitors.min_of_peers(listing.sku)
 floor = listing.cost * Decimal('1.10') # 10% margin floor
 target = self._pick_target(listing, comp_min, floor)
 if target != listing.price:
 self.publisher.publish(listing.listing_id, target)

 def _pick_target(self, listing: Listing, comp_min: Decimal | None, floor: Decimal) -> Decimal:
 candidate = (listing.price if comp_min is None 
 else comp_min - Decimal('0.01'))
 
 if candidate < floor:
 candidate = floor
 
 # Pull aggressively when stock is high
 if listing.qty_available > 100 and candidate > listing.price:
 candidate = listing.price
 
 return candidate.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)

 def schedule_job(self) -> None:
 """Schedule the job to run at 04:30 UTC daily"""
 schedule.every().day.at("04:30").do(self.run)
 
 def run_scheduler():
 while True:
 schedule.run_pending()
 time.sleep(60)
 
 scheduler_thread = Thread(target=run_scheduler, daemon=True)
 scheduler_thread.start()