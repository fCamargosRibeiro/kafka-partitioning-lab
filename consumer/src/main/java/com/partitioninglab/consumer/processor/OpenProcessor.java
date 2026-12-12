package com.partitioninglab.consumer.processor;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class OpenProcessor implements ServiceOrderProcessor {

    @Override
    public boolean supports(StatusType status) {
        return status == StatusType.OPEN;
    }

    @Override
    public void handle(ServiceOrderEvent event) {
        log.debug("Evento {}: mudaria o status para PROCESSING", event.id());
    }
}
