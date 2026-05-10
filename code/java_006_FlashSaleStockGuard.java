package com.superorg.market.flashsale;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class FlashSaleStockGuard {

    private final StringRedisTemplate redis;

    private static final String DECR_LUA = """
        local left = redis.call('GET', KEYS[1])
        if not left then return -1 end
        if tonumber(left) < tonumber(ARGV[1]) then return 0 end
        return redis.call('DECRBY', KEYS[1], ARGV[1])
        """;

    public boolean tryReserve(long listingId, int qty) {
        Long result = redis.execute(
            new org.springframework.data.redis.core.script.DefaultRedisScript<>(DECR_LUA, Long.class),
            java.util.List.of("flash:stock:" + listingId), String.valueOf(qty));
        return result != null && result >= 0;
    }

    public void release(long listingId, int qty) {
        redis.opsForValue().increment("flash:stock:" + listingId, qty);
    }

    public void seed(long listingId, int initialQty) {
        redis.opsForValue().setIfAbsent("flash:stock:" + listingId, String.valueOf(initialQty));
    }
}
