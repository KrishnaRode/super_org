import redis
from typing import Optional

class FlashSaleStockGuard:
 
 def __init__(self, redis_client: redis.Redis):
 self.redis = redis_client
 
 self.decr_lua = """
 local left = redis.call('GET', KEYS[1])
 if not left then return -1 end
 if tonumber(left) < tonumber(ARGV[1]) then return 0 end
 return redis.call('DECRBY', KEYS[1], ARGV[1])
 """
 
 self.decr_script = self.redis.register_script(self.decr_lua)
 
 def try_reserve(self, listing_id: int, qty: int) -> bool:
 result = self.decr_script(keys=[f"flash:stock:{listing_id}"], args=[str(qty)])
 return result is not None and result >= 0
 
 def release(self, listing_id: int, qty: int) -> None:
 self.redis.incr(f"flash:stock:{listing_id}", qty)
 
 def seed(self, listing_id: int, initial_qty: int) -> None:
 self.redis.setnx(f"flash:stock:{listing_id}", str(initial_qty))