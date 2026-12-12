package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderType;
import com.partitioninglab.serviceorder.api.StatusType;
import com.partitioninglab.consumer.processor.OpenProcessor;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;

/**
 * Corretude do fluxo (não é o benchmark): os eventos chegam aos dois tópicos, a chave tipo+status
 * ocupa no máximo 30 partições, os dois braços drenam e o evento OPEN chega ao processor de OPEN.
 * Precisa de Docker; sem Docker o teste é pulado.
 */
@SpringBootTest(properties = {
        "spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
        "spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JacksonJsonSerializer",
        "spring.kafka.producer.properties.spring.json.add.type.headers=false",
        "experiment.consumer.concurrency=4",
        "experiment.consumer.processing-cost=0ms",
        "experiment.monitor.interval=200ms"
})
@Testcontainers(disabledWithoutDocker = true)
class PartitioningExperimentIntegrationTest {

    private static final int EVENTS = 300;

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    @Autowired
    private KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate;

    @Autowired
    private ExperimentService experiment;

    @MockitoSpyBean
    private OpenProcessor openProcessor;

    @Test
    void bothArmsDrainAndTypeStatusKeyUsesFewPartitions() throws Exception {
        Map<ExperimentTopic, Set<Integer>> partitions = new EnumMap<>(ExperimentTopic.class);
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            partitions.put(topic, new TreeSet<>());
        }
        Random random = new Random(42);
        int openEvents = 0;

        for (int i = 0; i < EVENTS; i++) {
            ServiceOrderEvent event = new ServiceOrderEvent(UUID.randomUUID(),
                    ServiceOrderType.values()[random.nextInt(ServiceOrderType.values().length)],
                    StatusType.values()[random.nextInt(StatusType.values().length)],
                    Instant.now());
            if (event.statusType() == StatusType.OPEN) {
                openEvents++;
            }
            for (ExperimentTopic topic : ExperimentTopic.values()) {
                int partition = kafkaTemplate.send(topic.topicName(), topic.key(event), event)
                        .get().getRecordMetadata().partition();
                partitions.get(topic).add(partition);
            }
        }

        assertThat(partitions.get(ExperimentTopic.BY_TYPE_STATUS)).hasSizeLessThanOrEqualTo(30);
        assertThat(partitions.get(ExperimentTopic.BALANCED)).hasSizeGreaterThan(30);

        experiment.start(List.of(ExperimentTopic.values()));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(experiment.status()).allSatisfy(arm -> {
                    assertThat(arm.state()).isEqualTo("DRAINED");
                    assertThat(arm.processed()).isEqualTo(EVENTS);
                    assertThat(arm.totalLag()).isZero();
                }));

        ArgumentCaptor<ServiceOrderEvent> handled = ArgumentCaptor.forClass(ServiceOrderEvent.class);
        verify(openProcessor, atLeastOnce()).handle(handled.capture());
        assertThat(handled.getAllValues())
                .hasSize(openEvents * ExperimentTopic.values().length)
                .allSatisfy(event -> assertThat(event.statusType()).isEqualTo(StatusType.OPEN));
    }
}
