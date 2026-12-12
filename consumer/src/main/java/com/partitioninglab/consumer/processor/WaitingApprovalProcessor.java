package com.partitioninglab.consumer.processor;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class WaitingApprovalProcessor implements ServiceOrderProcessor {

    @Override
    public boolean supports(StatusType status) {
        return status == StatusType.WAITING_APPROVAL;
    }

    @Override
    public void handle(ServiceOrderEvent event) {
        log.debug("Evento {}: agendaria o fechamento para daqui a 3 dias", event.id());
    }
}
