package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

/**
 * Processa um evento: aplica o custo simulado e despacha para o processor do status.
 * O custo vale para todo evento, inclusive os status sem processor (PROCESSING, PAUSED, READY_RUN),
 * para nenhum cenário ganhar mensagens "de graça".
 */
@Service
class ServiceOrderService {

    private final List<ServiceOrderProcessor> processors;
    private final ServiceOrderMetrics metrics;
    private final Duration processingCost;

    ServiceOrderService(List<ServiceOrderProcessor> processors,
                        ServiceOrderMetrics metrics,
                        ServiceOrderProperties properties) {
        this.processors = processors;
        this.metrics = metrics;
        this.processingCost = properties.processingCost();
    }

    void handle(ExperimentTopic topic, ConsumerRecord<String, ServiceOrderEvent> record) {
        ServiceOrderEvent event = record.value();
        simulateWork();
        processors.stream()
                .filter(processor -> processor.supports(event.statusType()))
                .findFirst()
                .ifPresent(processor -> processor.handle(event));
        metrics.recordProcessed(topic, record.partition(), record.timestamp());
    }

    private void simulateWork() {
        if (processingCost.isZero()) {
            return;
        }
        try {
            Thread.sleep(processingCost);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
