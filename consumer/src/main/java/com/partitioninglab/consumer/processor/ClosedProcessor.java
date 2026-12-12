package com.partitioninglab.consumer.processor;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ClosedProcessor implements ServiceOrderProcessor {

    @Override
    public boolean supports(StatusType status) {
        return status == StatusType.CLOSED;
    }

    @Override
    public void handle(ServiceOrderEvent event) {
        log.debug("Evento {}: registraria a data de fechamento", event.id());
    }
}
