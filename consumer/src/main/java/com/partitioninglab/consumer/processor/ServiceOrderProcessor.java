package com.partitioninglab.consumer.processor;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;

/**
 * Uma estratégia por status, como num serviço de ordens de serviço real. No experimento os processors só registram
 * o que fariam: o custo de processamento é simulado pelo handler, igual para todos os status.
 */
public interface ServiceOrderProcessor {

    boolean supports(StatusType status);

    void handle(ServiceOrderEvent event);
}
