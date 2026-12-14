package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

/**
 * Métricas do lado do processamento. A tag {@code group} é o cenário ({@code round-robin}, {@code by-type-status},
 * {@code kafka-default} ou {@code kafka-default-small-batch}).
 * <ul>
 *   <li>{@code experiment.events.processed{group,partition}}: mensagens processadas por partição; mostra as ociosas</li>
 *   <li>{@code experiment.event.latency{group}}: do timestamp do registro Kafka até o fim do processamento</li>
 * </ul>
 * O throughput por thread vem do timer {@code spring.kafka.listener{name="round-robin-0"...}} do próprio Spring Kafka.
 */
@Component
class ServiceOrderMetrics {

    private static final Duration MAX_EXPECTED_LATENCY = Duration.ofMinutes(30);

    private final Map<ExperimentTopic, Counter[]> processed = new EnumMap<>(ExperimentTopic.class);
    private final Map<ExperimentTopic, Timer> latency = new EnumMap<>(ExperimentTopic.class);
    // Percentis do status: acumulados desde o start, ao contrário do timer, que o Prometheus lê por janela
    private final Map<ExperimentTopic, LatencyRecorder> latencyRecorders = new EnumMap<>(ExperimentTopic.class);
    private final Clock clock;

    ServiceOrderMetrics(MeterRegistry registry, Clock clock) {
        this.clock = clock;
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            latencyRecorders.put(topic, new LatencyRecorder());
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
                    .description("Tempo entre o timestamp do registro Kafka e o fim do processamento")
                    .tag("group", topic.arm())
                    // Buckets até 30 min: as latências longas do by-type-status não caem todas no +Inf
                    .publishPercentileHistogram()
                    .maximumExpectedValue(MAX_EXPECTED_LATENCY)
                    .register(registry));
        }
    }

    /**
     * Usa o timestamp do registro ({@code CreateTime}, gravado pelo producer no mesmo relógio deste processo),
     * e não o {@code producedAt} do corpo. Sem timestamp (valor negativo), não gera amostra de latência.
     */
    void recordProcessed(ExperimentTopic topic, int partition, long recordTimestampMillis) {
        processed.get(topic)[partition].increment();
        if (recordTimestampMillis < 0) {
            return;
        }
        long latencyMillis = clock.millis() - recordTimestampMillis;
        latency.get(topic).record(Duration.ofMillis(latencyMillis));
        latencyRecorders.get(topic).record(latencyMillis);
    }

    Optional<LatencySnapshot> latency(ExperimentTopic topic) {
        return latencyRecorders.get(topic).snapshot();
    }

    void resetLatency(ExperimentTopic topic) {
        latencyRecorders.get(topic).reset();
    }

    long processedCount(ExperimentTopic topic) {
        long total = 0;
        for (Counter counter : processed.get(topic)) {
            total += (long) counter.count();
        }
        return total;
    }
}
