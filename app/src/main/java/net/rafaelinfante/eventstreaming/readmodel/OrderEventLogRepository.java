package net.rafaelinfante.eventstreaming.readmodel;

import net.rafaelinfante.eventstreaming.readmodel.entity.OrderEventRecordEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OrderEventLogRepository extends JpaRepository<OrderEventRecordEntity, Long> {

    List<OrderEventRecordEntity> findByOrderIdOrderByVersionAsc(String orderId);
}
