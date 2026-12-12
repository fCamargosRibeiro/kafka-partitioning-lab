package com.partitioninglab.consumer.experiment;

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
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Liga os listeners de cada braço e mede o drain: lê pelo AdminClient o offset de fim de cada partição
 * e o offset commitado do group. Quando o lag total chega a zero depois do start, registra o tempo de drain.
 *
 * <p>Gauges publicados (tag {@code group}):
 * {@code experiment.partition.lag{partition}}, {@code experiment.lag.total}, {@code experiment.partitions.empty},
 * {@code experiment.drain.seconds} (NaN até terminar).
 */
@Service
@Slf4j
public class ExperimentService {

    private static final long ADMIN_TIMEOUT_SECONDS = 5;

    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final AdminClient adminClient;
    private final ServiceOrderComponent serviceOrder;
    private final AssignmentTracker assignmentTracker;
    private final String groupProtocol;
    private final Map<ExperimentTopic, Arm> arms = new EnumMap<>(ExperimentTopic.class);

    public ExperimentService(KafkaListenerEndpointRegistry listenerRegistry,
                             KafkaAdmin kafkaAdmin,
                             ServiceOrderComponent serviceOrder,
                             AssignmentTracker assignmentTracker,
                             MeterRegistry meterRegistry) {
        this.listenerRegistry = listenerRegistry;
        this.adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        this.serviceOrder = serviceOrder;
        this.assignmentTracker = assignmentTracker;
        this.groupProtocol = serviceOrder.groupProtocol();
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            arms.put(topic, new Arm(topic, meterRegistry));
        }
    }

    // Timeout curto: com o broker fora do ar, o close padrão segura o shutdown por até 60 s
    @PreDestroy
    void closeAdminClient() {
        adminClient.close(Duration.ofSeconds(2));
    }

    public List<ArmStatus> start(List<ExperimentTopic> topics) {
        for (ExperimentTopic topic : topics) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(topic.arm());
            if (container == null || container.isRunning()) {
                continue;
            }
            arms.get(topic).markStarted(Instant.now());
            container.start();
            log.info("Listener {} iniciado", topic.arm());
        }
        return status();
    }

    public List<ArmStatus> status() {
        return arms.values().stream().map(Arm::status).toList();
    }

    @Scheduled(fixedDelayString = "${experiment.monitor.interval:500ms}")
    void monitor() {
        arms.values().forEach(arm -> {
            try {
                arm.refresh();
            } catch (Exception e) {
                // Tópico ainda não existe, broker fora do ar etc.: tenta de novo na próxima rodada
                log.debug("Não foi possível ler os offsets de {}: {}", arm.topic.arm(), e.getMessage());
            }
        });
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

        void markStarted(Instant now) {
            startedAt = now;
            drainSeconds = null;
        }

        void refresh() throws Exception {
            Map<TopicPartition, ListOffsetsResultInfo> ends =
                    adminClient.listOffsets(latest).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, ListOffsetsResultInfo> starts =
                    adminClient.listOffsets(earliest).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, OffsetAndMetadata> committed = adminClient.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            long lagSum = 0;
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
                eventSum += end - start;
                if (end == start) {
                    empty++;
                }
            }
            totalLag = lagSum;
            totalEvents = eventSum;
            emptyPartitions = empty;

            if (startedAt != null && drainSeconds == null && eventSum > 0 && lagSum == 0) {
                drainSeconds = Duration.between(startedAt, Instant.now()).toMillis() / 1000.0;
                log.info("Braço {} drenou {} eventos em {} s", topic.arm(), eventSum, drainSeconds);
            }
        }

        // Última mudança de atribuição depois do start; antes do fim do drain o valor ainda pode mudar
        Double settledSeconds() {
            Instant lastChange = assignmentTracker.lastChange(topic.topicName());
            if (startedAt == null || lastChange == null || lastChange.isBefore(startedAt)) {
                return null;
            }
            return Duration.between(startedAt, lastChange).toMillis() / 1000.0;
        }

        ArmStatus status() {
            String state = startedAt == null ? "IDLE" : drainSeconds == null ? "RUNNING" : "DRAINED";
            long maxLag = 0;
            for (int i = 0; i < partitionLag.length(); i++) {
                maxLag = Math.max(maxLag, partitionLag.get(i));
            }
            Double settled = settledSeconds();
            Double stable = drainSeconds == null || settled == null ? null : Math.max(0, Math.round((drainSeconds - settled) * 1000) / 1000.0);
            return new ArmStatus(topic.arm(), topic.topicName(), groupProtocol, state, startedAt, drainSeconds, settled, stable,
                    totalLag, totalEvents, emptyPartitions, maxLag, serviceOrder.processedCount(topic));
        }
    }
}
