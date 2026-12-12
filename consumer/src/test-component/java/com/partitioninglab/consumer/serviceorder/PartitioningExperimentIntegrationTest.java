package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderEventProvider;
import com.partitioninglab.serviceorder.api.StatusType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.KafkaTemplate;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Corretude do fluxo (não é o benchmark): os eventos chegam aos dois tópicos, a chave tipo+status
 * ocupa no máximo 30 partições, os dois braços drenam e o evento OPEN chega ao processor de OPEN.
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
@Testcontainers(disabledWithoutDocker = true)
class PartitioningExperimentIntegrationTest {

    private static final int EVENTS = 300;

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    @Autowired
    private KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate;

    @Autowired
    private MockMvc mockMvc;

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
            ServiceOrderEvent event = ServiceOrderEventProvider.randomTypeAndStatus(random);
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

        mockMvc.perform(post("/experiment/start").param("group", "both"))
                .andExpect(status().isOk());

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                mockMvc.perform(get("/experiment/status"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$", hasSize(ExperimentTopic.values().length)))
                        .andExpect(jsonPath("$[*].state", everyItem(equalTo("DRAINED"))))
                        .andExpect(jsonPath("$[*].processed", everyItem(equalTo(EVENTS))))
                        .andExpect(jsonPath("$[*].totalLag", everyItem(equalTo(0)))));

        ArgumentCaptor<ServiceOrderEvent> handled = ArgumentCaptor.forClass(ServiceOrderEvent.class);
        verify(openProcessor, atLeastOnce()).handle(handled.capture());
        assertThat(handled.getAllValues())
                .hasSize(openEvents * ExperimentTopic.values().length)
                .allSatisfy(event -> assertThat(event.statusType()).isEqualTo(StatusType.OPEN));
    }
}
