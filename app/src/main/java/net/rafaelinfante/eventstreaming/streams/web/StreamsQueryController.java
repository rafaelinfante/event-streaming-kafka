package net.rafaelinfante.eventstreaming.streams.web;

import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.OrderNotFound;
import net.rafaelinfante.eventstreaming.streams.StreamsQueryService;
import net.rafaelinfante.eventstreaming.streams.StreamsQueryService.RevenueWindow;
import net.rafaelinfante.eventstreaming.streams.model.OrderSummary;
import net.rafaelinfante.eventstreaming.streams.model.ProductSales;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Read-side endpoints backed by Kafka Streams interactive queries (in-memory, low latency). */
@RestController
class StreamsQueryController {

    private final StreamsQueryService queries;

    StreamsQueryController(StreamsQueryService queries) {
        this.queries = queries;
    }

    @GetMapping("/api/streams/orders/{id}")
    OrderSummary orderSummary(@PathVariable String id) {
        return queries.orderSummary(id).orElseThrow(() -> new OrderNotFound(id));
    }

    @GetMapping("/api/stats/products")
    List<ProductSales> productSales() {
        return queries.productSales();
    }

    @GetMapping("/api/stats/revenue")
    List<RevenueWindow> revenue(@RequestParam(defaultValue = "30") long lookbackMinutes) {
        Instant now = Instant.now();
        return queries.revenue(now.minus(Duration.ofMinutes(lookbackMinutes)), now);
    }
}
