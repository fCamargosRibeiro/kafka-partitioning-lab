package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

/**
 * Métricas do lado do processamento. A tag {@code group} é o braço ({@code balanced} ou {@code by-type-status}).
 * <ul>
 *   <li>{@code experiment.events.processed{group,partition}}: mensagens processadas por partição; mostra as ociosas</li>
 *   <li>{@code experiment.event.latency{group}}: da produção até o fim do processamento</li>
 * </ul>
 * O throughput por thread vem do timer {@code spring.kafka.listener{name="balanced-0"...}} do próprio Spring Kafka.
 */
@Component
public class ExperimentMetrics {

    private final Map<ExperimentTopic, Counter[]> processed = new EnumMap<>(ExperimentTopic.class);
    private final Map<ExperimentTopic, Timer> latency = new EnumMap<>(ExperimentTopic.class);

    public ExperimentMetrics(MeterRegistry registry) {
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            Counter[] counters = new Counter[Topics.PARTITIONS];
            for (int partition = 0; partition < Topics.PARTITIONS; partition++) {
                counters[partition] = Counter.builder("experiment.events.processed")
                        .description("Eventos processados por partição")
                        .tag("group", topic.arm())
                        .tag("partition", String.valueOf(partition))
                        .register(registry);
            }
            processed.put(topic, counters);
            latency.put(topic, Timer.builder("experiment.event.latency")
                    .description("Tempo entre a produção do evento e o fim do processamento")
                    .tag("group", topic.arm())
                    .register(registry));
        }
    }

    public void recordProcessed(ExperimentTopic topic, int partition, ServiceOrderEvent event) {
        processed.get(topic)[partition].increment();
        if (event.producedAt() != null) {
            latency.get(topic).record(Duration.between(event.producedAt(), Instant.now()));
        }
    }

    public long processedCount(ExperimentTopic topic) {
        long total = 0;
        for (Counter counter : processed.get(topic)) {
            total += (long) counter.count();
        }
        return total;
    }
}
