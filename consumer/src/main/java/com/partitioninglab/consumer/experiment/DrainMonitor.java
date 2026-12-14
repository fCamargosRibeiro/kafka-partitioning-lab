package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.experiment.api.ArmStatusResponse;
import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
import com.partitioninglab.consumer.serviceorder.api.ServiceOrderComponent;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Mede o drain de cada cenário: lê pelo AdminClient o offset de fim de cada partição e o offset commitado do group.
 * Quando o lag total chega a zero depois do start, registra o tempo de drain.
 *
 * <p>Gauges publicados (tag {@code group}):
 * {@code experiment.partition.lag{partition}}, {@code experiment.lag.total}, {@code experiment.partitions.empty},
 * {@code experiment.drain.seconds} (NaN até terminar).
 */
@Component
@Slf4j
class DrainMonitor {

    private static final long ADMIN_TIMEOUT_SECONDS = 5;

    private final AdminClient adminClient;
    private final ServiceOrderComponent serviceOrder;
    private final AssignmentTracker assignmentTracker;
    private final String groupProtocol;
    private final Map<ExperimentTopic, Arm> arms = new EnumMap<>(ExperimentTopic.class);

    DrainMonitor(AdminClient adminClient,
                 ServiceOrderComponent serviceOrder,
                 AssignmentTracker assignmentTracker,
                 MeterRegistry meterRegistry) {
        this.adminClient = adminClient;
        this.serviceOrder = serviceOrder;
        this.assignmentTracker = assignmentTracker;
        this.groupProtocol = serviceOrder.groupProtocol();
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            arms.put(topic, new Arm(topic, meterRegistry));
        }
    }

    // Timeout curto: com o broker fora do ar, o close padrão segura o shutdown por até 60 s.
    // Fecha aqui, e não num bean à parte, para o cliente não sumir antes do monitor que o usa
    @PreDestroy
    void closeAdminClient() {
        adminClient.close(Duration.ofSeconds(2));
    }

    void markStarted(ExperimentTopic topic, Instant now) {
        arms.get(topic).markStarted(now);
        serviceOrder.resetLatency(topic);
    }

    List<ArmStatusResponse> status() {
        return arms.values().stream().map(Arm::status).toList();
    }

    @Scheduled(fixedDelayString = "${experiment.monitor.interval:500ms}")
    void monitor() {
        for (Arm arm : arms.values()) {
            try {
                arm.refresh();
            } catch (InterruptedException e) {
                // Shutdown em andamento: devolve o sinal à thread e encerra a rodada sem esperar pelos outros cenários
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // Tópico ainda não existe, broker fora do ar etc.: tenta de novo na próxima rodada
                log.debug("Não foi possível ler os offsets de {}: {}", arm.topic.arm(), e.getMessage());
            }
        }
    }

    private final class Arm {

        private final ExperimentTopic topic;
        private final String groupId;
        private final Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        private final Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
        private final AtomicLongArray partitionLag = new AtomicLongArray(Topics.PARTITIONS);

        private volatile long totalLag;
        private volatile long totalEvents;
        private volatile int emptyPartitions;
        private volatile Instant startedAt;
        private volatile Double drainSeconds;
        private volatile long maxPartitionLagPeak;

        Arm(ExperimentTopic topic, MeterRegistry registry) {
            this.topic = topic;
            this.groupId = serviceOrder.groupId(topic);
            for (int partition = 0; partition < Topics.PARTITIONS; partition++) {
                TopicPartition tp = new TopicPartition(topic.topicName(), partition);
                latest.put(tp, OffsetSpec.latest());
                earliest.put(tp, OffsetSpec.earliest());
                int p = partition;
                Gauge.builder("experiment.partition.lag", partitionLag, lags -> lags.get(p))
                        .tag("group", topic.arm()).tag("partition", String.valueOf(partition))
                        .strongReference(true).register(registry);
            }
            Gauge.builder("experiment.lag.total", this, arm -> arm.totalLag)
                    .tag("group", topic.arm()).strongReference(true).register(registry);
            Gauge.builder("experiment.partitions.empty", this, arm -> arm.emptyPartitions)
                    .tag("group", topic.arm()).strongReference(true).register(registry);
            Gauge.builder("experiment.drain.seconds", this, arm -> arm.drainSeconds == null ? Double.NaN : arm.drainSeconds)
                    .tag("group", topic.arm()).strongReference(true).register(registry);
        }

        // Sincronizado com a atualização do pico e do drain: uma leitura em andamento não grava o lag de antes do start
        synchronized void markStarted(Instant now) {
            startedAt = now;
            drainSeconds = null;
            maxPartitionLagPeak = 0;
        }

        void refresh() throws Exception {
            // Capturado antes de ler os offsets: se o start mudar durante a leitura, ela é anterior a ele
            Instant started = startedAt;
            Map<TopicPartition, ListOffsetsResultInfo> ends =
                    adminClient.listOffsets(latest).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, ListOffsetsResultInfo> starts =
                    adminClient.listOffsets(earliest).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, OffsetAndMetadata> committed = adminClient.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            long lagSum = 0;
            long maxLag = 0;
            long eventSum = 0;
            int empty = 0;
            for (Map.Entry<TopicPartition, ListOffsetsResultInfo> entry : ends.entrySet()) {
                TopicPartition tp = entry.getKey();
                long end = entry.getValue().offset();
                long start = starts.get(tp).offset();
                OffsetAndMetadata commit = committed.get(tp);
                long position = commit == null ? start : Math.max(commit.offset(), start);
                long lag = Math.max(0, end - position);

                partitionLag.set(tp.partition(), lag);
                lagSum += lag;
                maxLag = Math.max(maxLag, lag);
                eventSum += end - start;
                if (end == start) {
                    empty++;
                }
            }
            totalLag = lagSum;
            totalEvents = eventSum;
            emptyPartitions = empty;
            // Pico e drain só valem se a leitura inteira for do start atual
            updateRun(started, maxLag, lagSum, eventSum);
        }

        private synchronized void updateRun(Instant started, long maxLag, long lagSum, long eventSum) {
            if (started == null || !started.equals(startedAt)) {
                return;
            }
            // A maior fila que uma partição chegou a ter na rodada; o maxPartitionLag é só a última leitura
            maxPartitionLagPeak = Math.max(maxPartitionLagPeak, maxLag);
            if (drainSeconds == null && eventSum > 0 && lagSum == 0) {
                drainSeconds = Duration.between(started, Instant.now()).toMillis() / 1000.0;
                log.info("Braço {} drenou {} eventos em {} s", topic.arm(), eventSum, drainSeconds);
            }
        }

        // Última mudança de atribuição depois do start; antes do fim do drain o valor ainda pode mudar
        Optional<Double> settledSeconds() {
            Instant started = startedAt;
            if (started == null) {
                return Optional.empty();
            }
            return assignmentTracker.lastChange(topic.topicName())
                    .filter(lastChange -> !lastChange.isBefore(started))
                    .map(lastChange -> Duration.between(started, lastChange).toMillis() / 1000.0);
        }

        ArmStatusResponse status() {
            String state = startedAt == null ? "IDLE" : drainSeconds == null ? "RUNNING" : "DRAINED";
            long maxLag = 0;
            for (int i = 0; i < partitionLag.length(); i++) {
                maxLag = Math.max(maxLag, partitionLag.get(i));
            }
            // Os campos nulos fazem parte do contrato JSON da resposta
            Double settled = settledSeconds().orElse(null);
            Double stable = drainSeconds == null || settled == null ? null : Math.max(0, Math.round((drainSeconds - settled) * 1000) / 1000.0);
            Optional<LatencySnapshot> latency = serviceOrder.latency(topic);
            return new ArmStatusResponse(topic.arm(), topic.topicName(), groupProtocol, state, startedAt, drainSeconds, settled, stable,
                    totalLag, totalEvents, emptyPartitions, maxLag, serviceOrder.processedCount(topic),
                    latency.map(LatencySnapshot::p50Ms).orElse(null),
                    latency.map(LatencySnapshot::p95Ms).orElse(null),
                    latency.map(LatencySnapshot::p99Ms).orElse(null),
                    latency.map(LatencySnapshot::maxMs).orElse(null),
                    maxPartitionLagPeak);
        }
    }
}
