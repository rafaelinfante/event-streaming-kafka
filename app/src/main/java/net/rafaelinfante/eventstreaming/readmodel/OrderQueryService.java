package net.rafaelinfante.eventstreaming.readmodel;

import net.rafaelinfante.eventstreaming.common.web.PageResponse;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.OrderNotFound;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderReadModelMapper;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderEventView;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderView;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@Transactional(readOnly = true)
public class OrderQueryService {

    private final OrderReadModelRepository readModel;
    private final OrderEventLogRepository eventLog;
    private final OrderReadModelMapper mapper;

    OrderQueryService(OrderReadModelRepository readModel, OrderEventLogRepository eventLog,
                      OrderReadModelMapper mapper) {
        this.readModel = readModel;
        this.eventLog = eventLog;
        this.mapper = mapper;
    }

    public PageResponse<OrderView> list(String status, Pageable pageable) {
        Page<OrderView> page = (status == null || status.isBlank()
                ? readModel.findAll(pageable)
                : readModel.findByStatus(status.toUpperCase(), pageable))
                .map(mapper::toView);
        return PageResponse.from(page, page.getContent());
    }

    public OrderView get(String orderId) {
        return readModel.findById(orderId)
                .map(mapper::toView)
                .orElseThrow(() -> new OrderNotFound(orderId));
    }

    public List<OrderEventView> history(String orderId) {
        if (!readModel.existsById(orderId)) {
            throw new OrderNotFound(orderId);
        }
        return eventLog.findByOrderIdOrderByVersionAsc(orderId).stream()
                .map(mapper::toEventView)
                .toList();
    }
}
