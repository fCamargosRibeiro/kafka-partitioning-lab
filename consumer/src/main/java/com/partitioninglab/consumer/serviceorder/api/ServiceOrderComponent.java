package com.partitioninglab.consumer.serviceorder.api;

import com.partitioninglab.serviceorder.api.ExperimentTopic;

import java.util.Optional;

/** O que os outros componentes enxergam do consumo de ordens de serviço. */
public interface ServiceOrderComponent {

    /** Eventos já processados no braço, somando todas as partições. */
    long processedCount(ExperimentTopic topic);

    /** Latência de todas as mensagens processadas no braço; vazia antes do primeiro evento. */
    Optional<LatencySnapshot> latency(ExperimentTopic topic);

    /** Descarta as latências do braço, para os percentis cobrirem só o start atual. */
    void resetLatency(ExperimentTopic topic);

    /** Consumer group do braço, para ler os offsets commitados. */
    String groupId(ExperimentTopic topic);

    /** Protocolo de consumer group em uso: {@code classic} ou {@code consumer} (KIP-848). */
    String groupProtocol();
}
