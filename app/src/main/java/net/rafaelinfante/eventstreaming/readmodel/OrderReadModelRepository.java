package net.rafaelinfante.eventstreaming.readmodel;

import net.rafaelinfante.eventstreaming.readmodel.entity.OrderReadModelEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface OrderReadModelRepository extends JpaRepository<OrderReadModelEntity, String> {

    Page<OrderReadModelEntity> findByStatus(String status, Pageable pageable);

    @Query("select e.status as status, count(e) as count from OrderReadModelEntity e group by e.status")
    List<StatusCount> countByStatusGrouped();

    interface StatusCount {
        String getStatus();

        long getCount();
    }
}
