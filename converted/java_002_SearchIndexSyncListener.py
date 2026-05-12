import logging
from decimal import Decimal
from typing import List
from dataclasses import dataclass
from elasticsearch import Elasticsearch
from confluent_kafka import Consumer, KafkaError
import json
import threading
import time

logger = logging.getLogger(__name__)

@dataclass
class ListingChangeEvent:
 listing_id: int
 kind: str
 title: str
 price: Decimal
 seller_id: int
 qty_available: int
 category: str
 tags: List[str]
 active: bool

class SearchIndexSyncListener:
 def __init__(self, es: Elasticsearch):
 self.es = es
 self.consumer = Consumer({
 'bootstrap.servers': 'localhost:9092',
 'group.id': 'search-index-sync',
 'auto.offset.reset': 'earliest'
 })
 self.consumer.subscribe(['listing.upsert', 'listing.delete'])
 self.running = False
 self.threads = []

 def start(self, concurrency: int = 3):
 self.running = True
 for i in range(concurrency):
 thread = threading.Thread(target=self._consume_messages, daemon=True)
 thread.start()
 self.threads.append(thread)

 def stop(self):
 self.running = False
 for thread in self.threads:
 thread.join()
 self.consumer.close()

 def _consume_messages(self):
 while self.running:
 try:
 msg = self.consumer.poll(timeout=1.0)
 if msg is None:
 continue
 if msg.error():
 if msg.error().code() == KafkaError._PARTITION_EOF:
 continue
 else:
 logger.error(f"Consumer error: {msg.error()}")
 continue
 
 event_data = json.loads(msg.value().decode('utf-8'))
 evt = ListingChangeEvent(
 listing_id=event_data['listing_id'],
 kind=event_data['kind'],
 title=event_data['title'],
 price=Decimal(str(event_data['price'])),
 seller_id=event_data['seller_id'],
 qty_available=event_data['qty_available'],
 category=event_data['category'],
 tags=event_data['tags'],
 active=event_data['active']
 )
 self.on_listing_change(evt)
 except Exception as e:
 logger.error(f"Error processing message: {e}")

 def on_listing_change(self, evt: ListingChangeEvent):
 try:
 match evt.kind:
 case "UPSERT":
 self.es.index(
 index="listings_v3",
 id=str(evt.listing_id),
 document={
 "title": evt.title,
 "price": float(evt.price),
 "seller_id": evt.seller_id,
 "qty_available": evt.qty_available,
 "category": evt.category,
 "tags": evt.tags,
 "active": evt.active
 }
 )
 case "DELETE":
 self.es.delete(index="listings_v3", id=str(evt.listing_id))
 case _:
 logger.warning(f"Unknown kind {evt.kind}")
 except Exception as e:
 logger.error(f"ES sync failed for listing {evt.listing_id}", exc_info=True)
 raise RuntimeError(e)