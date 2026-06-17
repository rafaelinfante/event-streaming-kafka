package net.rafaelinfante.eventstreaming.readmodel.web;

import net.rafaelinfante.eventstreaming.common.web.PageResponse;
import net.rafaelinfante.eventstreaming.readmodel.OrderQueryService;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderEventView;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderView;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Read-side endpoints backed by the durable MySQL projection (SQL-queryable, paginated). */
@RestController
@RequestMapping("/api/orders")
class OrderQueryController {

    private static final int MAX_PAGE_SIZE = 100;

    private final OrderQueryService queries;

    OrderQueryController(OrderQueryService queries) {
        this.queries = queries;
    }

    @GetMapping
    PageResponse<OrderView> list(@RequestParam(required = false) String status,
                                 @RequestParam(defaultValue = "0") int page,
                                 @RequestParam(defaultValue = "20") int size) {
        // updatedAt resolves only to the millisecond, so add the unique id as a tiebreaker;
        // otherwise rows sharing a millisecond can shift across page boundaries.
        PageRequest pageable = PageRequest.of(page, Math.min(size, MAX_PAGE_SIZE),
                Sort.by(Sort.Order.desc("updatedAt"), Sort.Order.asc("orderId")));
        return queries.list(status, pageable);
    }

    @GetMapping("/{id}")
    OrderView get(@PathVariable String id) {
        return queries.get(id);
    }

    @GetMapping("/{id}/events")
    List<OrderEventView> history(@PathVariable String id) {
        return queries.history(id);
    }
}
