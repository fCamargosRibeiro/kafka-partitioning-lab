package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;

/** Envia um evento ao tópico de um cenário, sem esperar a confirmação do broker. */
interface EventSender {

    void send(ExperimentTopic topic, ServiceOrderEvent event);
}
