package com.partitioninglab.consumer.serviceorder.api;

import com.partitioninglab.serviceorder.api.ExperimentTopic;

/** O que os outros componentes enxergam do consumo de ordens de serviço. */
public interface ServiceOrderComponent {

    /** Eventos já processados no braço, somando todas as partições. */
    long processedCount(ExperimentTopic topic);

    /** Consumer group do braço, para ler os offsets commitados. */
    String groupId(ExperimentTopic topic);

    /** Protocolo de consumer group em uso: {@code classic} ou {@code consumer} (KIP-848). */
    String groupProtocol();
}
