package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderEventProvider;
import com.partitioninglab.serviceorder.api.StatusType;
import com.partitioninglab.serviceorder.api.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.awaitility.core.ConditionTimeoutException;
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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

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
 * Corretude do fluxo (não é o benchmark): os eventos chegam aos quatro tópicos, a chave tipo+status
 * ocupa no máximo 30 partições, o round-robin (publicado com o {@code RoundRobinPartitioner}, como no load-producer)
 * espalha os eventos por mais partições, o kafka-default-small-batch é publicado com lotes de 1 KB (como no load-producer),
 * os quatro braços drenam com percentis de latência e pico de fila no status,
 * as métricas do dashboard saem separadas por braço, e o evento OPEN chega ao processor de OPEN.
 * Também confere que toda métrica {@code experiment_*} consultada no dashboard do Grafana existe no scrape do Prometheus.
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
    // Nome de métrica do Prometheus: letras, dígitos, _ e :
    private static final Pattern EXPERIMENT_METRIC = Pattern.compile("experiment_[a-zA-Z0-9_:]*");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    private final KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> smallBatchTemplate;
    private final MockMvc mockMvc;
    private final MeterRegistry meterRegistry;

    @MockitoSpyBean
    private OpenProcessor openProcessor;

    PartitioningExperimentIntegrationTest(KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate, MockMvc mockMvc,
                                          MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.roundRobinTemplate = new KafkaTemplate<>(kafkaTemplate.getProducerFactory(),
                Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class));
        this.smallBatchTemplate = new KafkaTemplate<>(kafkaTemplate.getProducerFactory(),
                Map.of(ProducerConfig.BATCH_SIZE_CONFIG, 1024));
        this.mockMvc = mockMvc;
        this.meterRegistry = meterRegistry;
    }

    @AfterEach
    void closeArmProducers() {
        roundRobinTemplate.destroy();
        smallBatchTemplate.destroy();
    }

    // R30: limita só o método (sem a subida do container e do contexto); o tempo total por protocolo é medido na T6
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void givenSameEventsInAllArms_whenExperimentStarts_thenDrainsEverythingWithFewTypeStatusPartitions() throws Exception {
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

        try {
            awaitDrained();
        } catch (ConditionTimeoutException e) {
            // Diagnóstico da instabilidade com KIP-848: um braço fica em RUNNING com lag que não zera
            throw new AssertionError(drainDiagnostics(), e);
        }

        // Cada evento OPEN passa uma vez em cada braço, e o processor de OPEN só recebe eventos OPEN
        int expectedOpenCalls = openEvents * ExperimentTopic.values().length;
        assertThat(openEvents).isPositive();
        verify(openProcessor, times(expectedOpenCalls)).handle(argThat(event -> event.statusType() == StatusType.OPEN));
        verify(openProcessor, times(expectedOpenCalls)).handle(any());

        // particionamento-round-robin R14: as métricas que o dashboard consulta, separadas por braço pela tag group
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            String arm = topic.arm();
            Collection<Counter> processed = meterRegistry.find("experiment.events.processed").tag("group", arm).counters();
            assertThat(processed).as("séries de processados por partição em %s", arm).hasSize(Topics.PARTITIONS);
            assertThat(processed.stream().mapToDouble(Counter::count).sum())
                    .as("processados em %s", arm)
                    .isEqualTo(EVENTS);
            assertThat(meterRegistry.get("experiment.event.latency").tag("group", arm).timer().count())
                    .as("amostras de latência em %s", arm)
                    .isEqualTo(EVENTS);
            assertThat(meterRegistry.get("experiment.lag.total").tag("group", arm).gauge().value())
                    .as("lag total em %s", arm)
                    .isZero();
            assertThat(meterRegistry.find("experiment.partition.lag").tag("group", arm).gauges())
                    .as("lag por partição em %s", arm)
                    .hasSize(Topics.PARTITIONS);
        }
    }

    private void awaitDrained() {
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                mockMvc.perform(get("/experiment/status"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$[*].group", containsInAnyOrder("round-robin", "by-type-status", "kafka-default", "kafka-default-small-batch")))
                        .andExpect(jsonPath("$[*].state", everyItem(equalTo("DRAINED"))))
                        .andExpect(jsonPath("$[*].processed", everyItem(equalTo(EVENTS))))
                        .andExpect(jsonPath("$[*].totalLag", everyItem(equalTo(0))))
                        .andExpect(jsonPath("$[*].latencyP50Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyP95Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyP99Ms", everyItem(notNullValue())))
                        .andExpect(jsonPath("$[*].latencyMaxMs", everyItem(notNullValue())))
                        // Os eventos já estão nos tópicos no start: o monitor vê a fila antes de ela ser drenada
                        .andExpect(jsonPath("$[*].maxPartitionLagPeak", everyItem(greaterThan(0)))));
    }

    // O status completo e, por braço, as partições com lag e os processados por partição
    private String drainDiagnostics() {
        StringBuilder out = new StringBuilder("Os braços não drenaram em 60 s.\n");
        try {
            out.append("status: ").append(mockMvc.perform(get("/experiment/status"))
                    .andReturn().getResponse().getContentAsString()).append('\n');
        } catch (Exception e) {
            out.append("status indisponível: ").append(e).append('\n');
        }
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            String arm = topic.arm();
            Map<Integer, Long> lagging = new TreeMap<>();
            for (Gauge gauge : meterRegistry.find("experiment.partition.lag").tag("group", arm).gauges()) {
                if (gauge.value() > 0) {
                    lagging.put(Integer.valueOf(gauge.getId().getTag("partition")), (long) gauge.value());
                }
            }
            Map<Integer, Long> processed = new TreeMap<>();
            for (Counter counter : meterRegistry.find("experiment.events.processed").tag("group", arm).counters()) {
                if (counter.count() > 0) {
                    processed.put(Integer.valueOf(counter.getId().getTag("partition")), (long) counter.count());
                }
            }
            out.append(arm).append(": lag por partição ").append(lagging)
                    .append(", processados por partição (só as que têm algum) ").append(processed).append('\n');
        }
        return out.toString();
    }

    // lotes-menores-e-readme-ingles R14: um nome que o dashboard consulta e o consumer não expõe deixa o painel vazio sem nenhum erro
    @Test
    void givenDashboardQueries_whenScrapingPrometheusEndpoint_thenEveryExperimentMetricExists() throws Exception {
        // Given
        Set<String> queried = experimentMetricNames(Files.readString(dashboard()));

        // When
        String scrape = mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // Then
        Set<String> exposed = scrape.lines()
                .filter(line -> !line.startsWith("#") && !line.isBlank())
                .map(line -> line.split("[{ ]", 2)[0])
                .filter(name -> name.startsWith("experiment_"))
                .collect(Collectors.toSet());
        assertThat(queried).isNotEmpty();
        assertThat(exposed).containsAll(queried);
    }

    // Só as consultas (targets[].expr): títulos e descrições podem citar nomes que nenhum painel consulta
    private static Set<String> experimentMetricNames(String dashboard) {
        Set<String> found = new TreeSet<>();
        for (JsonNode expr : JsonMapper.builder().build().readTree(dashboard).findValues("expr")) {
            Matcher names = EXPERIMENT_METRIC.matcher(expr.asString());
            while (names.find()) {
                found.add(names.group());
            }
        }
        return found;
    }

    // R12: o filtro por thread de um braço não pode pegar as threads de outro; "kafka-default-.*" pegava as do
    // kafka-default-small-batch. O Prometheus ancora o =~ nas duas pontas, como o String.matches
    @Test
    void givenPerThreadPanels_whenMatchingListenerThreadNames_thenEachFilterMatchesExactlyOneArm() throws Exception {
        // Given
        Matcher filters = Pattern.compile("name=~\\\\\"([^\\\\]+)\\\\\"").matcher(Files.readString(dashboard()));
        Set<String> armsWithPanel = new TreeSet<>();

        // When
        while (filters.find()) {
            String filter = filters.group(1);
            List<String> matched = Arrays.stream(ExperimentTopic.values())
                    .map(ExperimentTopic::arm)
                    .filter(arm -> (arm + "-0").matches(filter) && (arm + "-99").matches(filter))
                    .toList();

            // Then
            assertThat(matched).as("braços cujas threads casam com %s", filter).hasSize(1);
            armsWithPanel.addAll(matched);
        }
        assertThat(armsWithPanel).as("braços com painel por thread")
                .containsExactlyInAnyOrderElementsOf(Arrays.stream(ExperimentTopic.values()).map(ExperimentTopic::arm).toList());
    }

    // Caminho absoluto passado pelo Gradle, que também declara o JSON como input da task. Lido só nos testes do
    // dashboard, para que os outros testes da classe rodem fora da task testComponent
    private static Path dashboard() {
        String path = System.getProperty("dashboard.path");
        if (path == null) {
            throw new IllegalStateException("propriedade dashboard.path ausente: rode pela task :consumer:testComponent");
        }
        return Path.of(path);
    }

    private KafkaTemplate<String, ServiceOrderEvent> templateFor(ExperimentTopic topic) {
        return switch (topic.strategy()) {
            case ROUND_ROBIN -> roundRobinTemplate;
            case CLIENT_DEFAULT_SMALL_BATCH -> smallBatchTemplate;
            case KEY_HASH, CLIENT_DEFAULT -> kafkaTemplate;
        };
    }
}
