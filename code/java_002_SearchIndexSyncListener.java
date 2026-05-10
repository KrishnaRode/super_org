package com.superorg.market.search;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import co.elastic.clients.elasticsearch.ElasticsearchClient;

import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class SearchIndexSyncListener {

    private final ElasticsearchClient es;

    @KafkaListener(topics = {"listing.upsert", "listing.delete"}, concurrency = "3")
    public void onListingChange(ListingChangeEvent evt) {
        try {
            switch (evt.kind()) {
                case "UPSERT" -> es.index(i -> i
                        .index("listings_v3")
                        .id(String.valueOf(evt.listingId()))
                        .document(Map.of(
                                "title", evt.title(),
                                "price", evt.price(),
                                "seller_id", evt.sellerId(),
                                "qty_available", evt.qtyAvailable(),
                                "category", evt.category(),
                                "tags", evt.tags(),
                                "active", evt.active()
                        )));
                case "DELETE" -> es.delete(d -> d.index("listings_v3").id(String.valueOf(evt.listingId())));
                default -> log.warn("Unknown kind {}", evt.kind());
            }
        } catch (Exception e) {
            log.error("ES sync failed for listing {}", evt.listingId(), e);
            throw new RuntimeException(e);  // let retry topic handle it
        }
    }
}

record ListingChangeEvent(long listingId, String kind, String title, java.math.BigDecimal price,
                          long sellerId, int qtyAvailable, String category,
                          java.util.List<String> tags, boolean active) {}
