package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;

/**
 * Uma estratégia por status, como num serviço de ordens de serviço real. No experimento os processors só registram
 * o que fariam: o custo de processamento é simulado pelo {@link ServiceOrderService}, igual para todos os status.
 */
interface ServiceOrderProcessor {

    boolean supports(StatusType status);

    void handle(ServiceOrderEvent event);
}
