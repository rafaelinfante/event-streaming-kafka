package net.rafaelinfante.eventstreaming.overview.web;

import net.rafaelinfante.eventstreaming.overview.LiveCounters;
import net.rafaelinfante.eventstreaming.overview.LiveCounters.DeadLetterEntry;
import net.rafaelinfante.eventstreaming.readmodel.OrderReadModelRepository;
import net.rafaelinfante.eventstreaming.readmodel.OrderReadModelRepository.StatusCount;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A single rollup the dashboard polls: order counts by status plus inventory and dead-letter tallies. */
@RestController
class OverviewController {

    public record Overview(Map<String, Long> ordersByStatus, long totalOrders,
                           long reserved, long rejected, long deadLettered) {
    }

    private final OrderReadModelRepository orders;
    private final LiveCounters counters;

    OverviewController(OrderReadModelRepository orders, LiveCounters counters) {
        this.orders = orders;
        this.counters = counters;
    }

    @GetMapping("/api/stats/overview")
    Overview overview() {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        long total = 0;
        for (StatusCount count : orders.countByStatusGrouped()) {
            byStatus.put(count.getStatus(), count.getCount());
            total += count.getCount();
        }
        return new Overview(byStatus, total,
                counters.reserved(), counters.rejected(), counters.deadLettered());
    }

    @GetMapping("/api/stats/dead-letters")
    List<DeadLetterEntry> deadLetters() {
        return counters.recentDeadLetters();
    }
}
