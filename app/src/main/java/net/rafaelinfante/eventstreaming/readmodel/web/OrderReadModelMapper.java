package net.rafaelinfante.eventstreaming.readmodel.web;

import net.rafaelinfante.eventstreaming.readmodel.entity.OrderEventRecordEntity;
import net.rafaelinfante.eventstreaming.readmodel.entity.OrderReadModelEntity;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderEventView;
import net.rafaelinfante.eventstreaming.readmodel.web.OrderViews.OrderView;
import org.mapstruct.Mapper;

@Mapper(componentModel = "spring")
public interface OrderReadModelMapper {

    OrderView toView(OrderReadModelEntity entity);

    OrderEventView toEventView(OrderEventRecordEntity entity);
}
