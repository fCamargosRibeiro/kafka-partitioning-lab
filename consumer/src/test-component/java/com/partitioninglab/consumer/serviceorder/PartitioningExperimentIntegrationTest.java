package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.PartitioningStrategy;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderEventProvider;
import com.partitioninglab.serviceorder.api.StatusType;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Corretude do fluxo (não é o benchmark): os eventos chegam aos três tópicos, a chave tipo+status
 * ocupa no máximo 30 partições, o round-robin (publicado com o {@code RoundRobinPartitioner}, como no load-producer)
 * espalha os eventos por mais partições, os três braços drenam com percentis de latência e pico de fila no status,
 * e o evento OPEN chega ao processor de OPEN.
 * O experimento é ligado e acompanhado pelos endpoints públicos, como no script dos cenários.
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
@AutoConfigureMockMvc
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
@Testcontainers(disabledWithoutDocker = true)
class PartitioningExperimentIntegrationTest {

    private static final int EVENTS = 300;

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    private final KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate;
    private final MockMvc mockMvc;

    @MockitoSpyBean
    private OpenProcessor openProcessor;

    PartitioningExperimentIntegrationTest(KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate, MockMvc mockMvc) {
        this.kafkaTemplate = kafkaTemplate;
        this.roundRobinTemplate = new KafkaTemplate<>(kafkaTemplate.getProducerFactory(),
                Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class));
        this.mockMvc = mockMvc;
    }

    @AfterEach
    void closeRoundRobinProducer() {
        roundRobinTemplate.destroy();
    }

    // R30: limita só o método (sem a subida do container e do contexto); o tempo total por protocolo é medido na T6
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void dadoMesmosEventosNosTresBracos_quandoIniciarOExperimento_deveDrenarTudoComPoucasParticoesPorTipoStatus() throws Exception {
        // Given
        Map<ExperimentTopic, Set<Integer>> partitions = new EnumMap<>(ExperimentTopic.class);
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            partitions.put(topic, new TreeSet<>());
        }
        Random random = new Random(42);
        int openEvents = 0;

        for (int i = 0; i < EVENTS; i++) {
            ServiceOrderEvent event = ServiceOrderEventProvider.randomTypeAndStatus(random);
            if (event.statusType() == StatusType.OPEN) {
                openEvents++;
            }
            for (ExperimentTopic topic : ExperimentTopic.values()) {
                int partition = templateFor(topic).send(topic.topicName(), topic.key(event), event)
                        .get().getRecordMetadata().partition();
                partitions.get(topic).add(partition);
            }
        }

        // When
        mockMvc.perform(post("/experiment/start").param("group", "all"))
                .andExpect(status().isOk());

        // Then
        assertThat(partitions.get(ExperimentTopic.BY_TYPE_STATUS)).hasSizeLessThanOrEqualTo(30);
        assertThat(partitions.get(ExperimentTopic.ROUND_ROBIN)).hasSizeGreaterThan(30);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                mockMvc.perform(get("/experiment/status"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$[*].group", containsInAnyOrder("round-robin", "by-type-status", "kafka-default")))
                        .andExpect(jsonPath("$[*].state", everyItem(equalTo("DRAINED"))))
                        .andExpect(jsonPath("$[*].processed", everyItem(equalTo(EVENTS))))
                        .andExpect(jsonPath("$[*].totalLag", everyItem(equalTo(0))))
                        .andExpect(jsonPath("$[*].latencyP50Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyP95Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyP99Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyMaxMs", everyItem(notNullValue())))
                        // Os eventos já estão nos tópicos no start: o monitor vê a fila antes de ela ser drenada
                        .andExpect(jsonPath("$[*].maxPartitionLagPeak", everyItem(greaterThan(0)))));

        // Cada evento OPEN passa uma vez em cada braço, e o processor de OPEN só recebe eventos OPEN
        int expectedOpenCalls = openEvents * ExperimentTopic.values().length;
        assertThat(openEvents).isPositive();
        verify(openProcessor, times(expectedOpenCalls)).handle(argThat(event -> event.statusType() == StatusType.OPEN));
        verify(openProcessor, times(expectedOpenCalls)).handle(any());
    }

    private KafkaTemplate<String, ServiceOrderEvent> templateFor(ExperimentTopic topic) {
        return topic.strategy() == PartitioningStrategy.ROUND_ROBIN ? roundRobinTemplate : kafkaTemplate;
    }
}
