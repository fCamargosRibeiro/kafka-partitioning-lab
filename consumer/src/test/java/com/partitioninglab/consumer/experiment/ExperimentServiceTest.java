package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.serviceorder.api.ServiceOrderComponent;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Caracteriza o monitor de drain pela superfície pública atual do {@link ExperimentService}: os offsets vêm de um
 * AdminClient falso, montado a partir de tabelas de offset de início, de fim e commitados.
 */
@ExtendWith(MockitoExtension.class)
class ExperimentServiceTest {

    private static final String BALANCED_TOPIC = ExperimentTopic.BALANCED.topicName();
    private static final String BALANCED_GROUP = "group-balanced";

    @Mock
    private AdminClient adminClient;

    @Mock
    private KafkaAdmin kafkaAdmin;

    @Mock
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Mock
    private MessageListenerContainer container;

    @Mock
    private ServiceOrderComponent serviceOrder;

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AssignmentTracker assignmentTracker = new AssignmentTracker();
    private final Map<String, long[]> startOffsets = new HashMap<>();
    private final Map<String, long[]> endOffsets = new HashMap<>();
    private final Map<String, Map<TopicPartition, OffsetAndMetadata>> committedOffsets = new HashMap<>();

    private ExperimentService service;

    @BeforeEach
    void setUp() {
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            startOffsets.put(topic.topicName(), new long[Topics.PARTITIONS]);
            endOffsets.put(topic.topicName(), new long[Topics.PARTITIONS]);
        }
        when(adminClient.listOffsets(anyMap())).thenAnswer(invocation -> listOffsets(invocation.getArgument(0)));
        when(adminClient.listConsumerGroupOffsets(anyString()))
                .thenAnswer(invocation -> committed(invocation.getArgument(0)));
        // Ids arbitrários: o que importa é o monitor ler os commits do group que o componente informa
        when(serviceOrder.groupId(any())).thenAnswer(invocation -> "group-" + invocation.<ExperimentTopic>getArgument(0).arm());
        when(serviceOrder.groupProtocol()).thenReturn("classic");
        try (MockedStatic<AdminClient> adminFactory = mockStatic(AdminClient.class)) {
            adminFactory.when(() -> AdminClient.create(anyMap())).thenReturn(adminClient);
            service = new ExperimentService(listenerRegistry, kafkaAdmin, serviceOrder, assignmentTracker, registry);
        }
    }

    @Test
    void dadoMensagensComCommitParcial_quandoMonitorar_deveCalcularLagEventosEParticoesVazias() {
        // Given
        partition(0, 0, 10);
        partition(1, 5, 8);
        commit(0, 4);

        // When
        service.monitor();

        // Then
        ArmStatus balanced = balancedStatus();
        assertThat(balanced.totalLag()).isEqualTo(9);
        assertThat(balanced.totalEvents()).isEqualTo(13);
        assertThat(balanced.emptyPartitions()).isEqualTo(Topics.PARTITIONS - 2);
        assertThat(balanced.maxPartitionLag()).isEqualTo(6);
        assertThat(gauge("experiment.lag.total")).isEqualTo(9);
        assertThat(gauge("experiment.partitions.empty")).isEqualTo(Topics.PARTITIONS - 2);
        assertThat(partitionLagGauge(0)).isEqualTo(6);
        assertThat(partitionLagGauge(1)).isEqualTo(3);
    }

    @Test
    void dadoCommitAnteriorAoInicioDoLog_quandoMonitorar_deveContarOLagAPartirDoInicio() {
        // Given
        partition(0, 5, 10);
        commit(0, 2);

        // When
        service.monitor();

        // Then
        assertThat(balancedStatus().totalLag()).isEqualTo(5);
    }

    @Test
    void dadoLagZeradoAntesDoStart_quandoMonitorar_deveFicarIdleSemDrain() {
        // Given
        partition(0, 0, 10);
        commit(0, 10);

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.state()).isEqualTo("IDLE");
        assertThat(status.groupProtocol()).isEqualTo("classic");
        assertThat(status.startedAt()).isNull();
        assertThat(status.drainSeconds()).isNull();
        assertThat(gauge("experiment.drain.seconds")).isNaN();
    }

    @Test
    void dadoBracoIniciadoComLag_quandoMonitorar_deveFicarRunningSemDrain() {
        // Given
        partition(0, 0, 10);
        startBalanced();

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.drainSeconds()).isNull();
    }

    @Test
    void dadoBracoIniciadoETopicoVazio_quandoMonitorar_deveFicarRunningSemDrain() {
        // Given
        startBalanced();

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.totalEvents()).isZero();
        assertThat(status.drainSeconds()).isNull();
    }

    @Test
    void dadoBracoIniciadoELagZerado_quandoMonitorar_deveMarcarDrainedComTempoDeDrain() {
        // Given
        partition(0, 0, 10);
        startBalanced();
        service.monitor();
        commit(0, 10);

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.state()).isEqualTo("DRAINED");
        assertThat(status.drainSeconds()).isNotNull().isGreaterThanOrEqualTo(0.0);
        assertThat(gauge("experiment.drain.seconds")).isEqualTo(status.drainSeconds());
    }

    @Test
    void dadoMudancaDeAtribuicaoAntesDoStart_quandoDrenar_deveIgnorarAEstabilizacao() {
        // Given
        partition(0, 0, 10);
        assignmentTracker.onPartitionsAssigned(List.of(new TopicPartition(BALANCED_TOPIC, 0)));
        waitUntilClockPasses(assignmentTracker.lastChange(BALANCED_TOPIC));
        startBalanced();
        commit(0, 10);

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.state()).isEqualTo("DRAINED");
        assertThat(status.assignmentSettledSeconds()).isNull();
        assertThat(status.stableDrainSeconds()).isNull();
    }

    @Test
    void dadoMudancaDeAtribuicaoDepoisDoStart_quandoDrenar_deveCalcularDrainEstavelArredondado() {
        // Given
        partition(0, 0, 10);
        startBalanced();
        assignmentTracker.onPartitionsAssigned(List.of(new TopicPartition(BALANCED_TOPIC, 0)));
        commit(0, 10);

        // When
        service.monitor();

        // Then
        ArmStatus status = balancedStatus();
        assertThat(status.assignmentSettledSeconds()).isNotNull().isGreaterThanOrEqualTo(0.0);
        assertThat(status.stableDrainSeconds()).isNotNull()
                .isGreaterThanOrEqualTo(0.0)
                .isLessThanOrEqualTo(status.drainSeconds());
        double millis = status.stableDrainSeconds() * 1000;
        assertThat(millis).isEqualTo(Math.rint(millis));
    }

    @Test
    void dadoListenerJaRodando_quandoIniciar_deveNaoReiniciarNemMarcarStart() {
        // Given
        when(listenerRegistry.getListenerContainer("balanced")).thenReturn(container);
        when(container.isRunning()).thenReturn(true);

        // When
        service.start(List.of(ExperimentTopic.BALANCED));
        service.monitor();

        // Then
        verify(container, never()).start();
        assertThat(balancedStatus().state()).isEqualTo("IDLE");
    }

    private void startBalanced() {
        when(listenerRegistry.getListenerContainer("balanced")).thenReturn(container);
        when(container.isRunning()).thenReturn(false);
        service.start(List.of(ExperimentTopic.BALANCED));
        verify(container).start();
    }

    // Atribuição e start no mesmo Instant contam como "depois do start"; o relógio precisa avançar entre os dois
    private static void waitUntilClockPasses(Instant instant) {
        while (!Instant.now().isAfter(instant)) {
            Thread.onSpinWait();
        }
    }

    private void partition(int partition, long start, long end) {
        startOffsets.get(BALANCED_TOPIC)[partition] = start;
        endOffsets.get(BALANCED_TOPIC)[partition] = end;
    }

    private void commit(int partition, long offset) {
        committedOffsets.computeIfAbsent(BALANCED_GROUP, group -> new HashMap<>())
                .put(new TopicPartition(BALANCED_TOPIC, partition), new OffsetAndMetadata(offset));
    }

    private ListOffsetsResult listOffsets(Map<TopicPartition, OffsetSpec> request) {
        Map<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> result = new HashMap<>();
        request.forEach((tp, spec) -> {
            long[] offsets = spec instanceof OffsetSpec.EarliestSpec ? startOffsets.get(tp.topic()) : endOffsets.get(tp.topic());
            result.put(tp, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offsets[tp.partition()], -1, Optional.empty())));
        });
        return new ListOffsetsResult(result);
    }

    // O construtor de ListConsumerGroupOffsetsResult não é público: o mock responde qualquer chamada com os commits do group
    private ListConsumerGroupOffsetsResult committed(String groupId) {
        Map<TopicPartition, OffsetAndMetadata> offsets = committedOffsets.getOrDefault(groupId, Map.of());
        return mock(ListConsumerGroupOffsetsResult.class, invocation -> KafkaFuture.completedFuture(offsets));
    }

    private ArmStatus balancedStatus() {
        return service.status().stream()
                .filter(arm -> arm.group().equals("balanced"))
                .findFirst()
                .orElseThrow();
    }

    private double gauge(String name) {
        return registry.get(name).tag("group", "balanced").gauge().value();
    }

    private double partitionLagGauge(int partition) {
        return registry.get("experiment.partition.lag")
                .tag("group", "balanced").tag("partition", String.valueOf(partition))
                .gauge().value();
    }
}

