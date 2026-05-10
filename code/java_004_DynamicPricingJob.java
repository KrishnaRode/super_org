package com.superorg.market.pricing;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

// Adjusts listing price daily based on competitor scrapes + sell-rate band.
@Slf4j
@Component
@RequiredArgsConstructor
public class DynamicPricingJob {

    private final ListingRepo listings;
    private final CompetitorPriceClient competitors;
    private final PricePublisher publisher;

    @Scheduled(cron = "0 30 4 * * *")  // 04:30 UTC daily
    public void run() {
        for (Listing l : listings.activeBatch(1000)) {
            BigDecimal compMin = competitors.minOfPeers(l.sku());
            BigDecimal floor   = l.cost().multiply(BigDecimal.valueOf(1.10)); // 10% margin floor
            BigDecimal target  = pickTarget(l, compMin, floor);
            if (target.compareTo(l.price()) != 0) {
                publisher.publish(l.listingId(), target);
            }
        }
    }

    private BigDecimal pickTarget(Listing l, BigDecimal compMin, BigDecimal floor) {
        BigDecimal candidate = compMin == null
            ? l.price()
            : compMin.subtract(BigDecimal.valueOf(0.01));
        if (candidate.compareTo(floor) < 0) candidate = floor;
        // Pull aggressively when stock is high
        if (l.qtyAvailable() > 100 && candidate.compareTo(l.price()) > 0)
            candidate = l.price();
        return candidate.setScale(2, RoundingMode.HALF_UP);
    }
}

record Listing(long listingId, String sku, BigDecimal price, BigDecimal cost, int qtyAvailable) {}
interface ListingRepo { List<Listing> activeBatch(int limit); }
interface CompetitorPriceClient { BigDecimal minOfPeers(String sku); }
interface PricePublisher { void publish(long listingId, BigDecimal newPrice); }
