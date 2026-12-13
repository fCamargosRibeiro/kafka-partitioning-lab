package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.experiment.api.ArmStatusResponse;
import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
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
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Caracteriza o monitor de drain: os offsets vêm de um
 * AdminClient falso, montado a partir de tabelas de offset de início, de fim e commitados. A leitura de um tópico
 * também pode ser interrompida ou falhar, para os casos de erro.
 */
@ExtendWith(MockitoExtension.class)
class DrainMonitorTest {

    private static final String ROUND_ROBIN_TOPIC = ExperimentTopic.ROUND_ROBIN.topicName();
    private static final String ROUND_ROBIN_GROUP = "group-round-robin";
    private static final String BY_TYPE_STATUS_TOPIC = ExperimentTopic.BY_TYPE_STATUS.topicName();

    @Mock
    private ServiceOrderComponent serviceOrder;

    private final AdminClient adminClient = mock(AdminClient.class, this::fakeAdmin);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AssignmentTracker assignmentTracker = new AssignmentTracker();
    private final Map<String, long[]> startOffsets = new HashMap<>();
    private final Map<String, long[]> endOffsets = new HashMap<>();
    private final Map<String, Map<TopicPartition, OffsetAndMetadata>> committedOffsets = new HashMap<>();
    private String interruptedTopic;
    private String failingTopic;
    private Runnable whileReadingCommits = () -> { };

    private DrainMonitor drainMonitor;

    @BeforeEach
    void setUp() {
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            startOffsets.put(topic.topicName(), new long[Topics.PARTITIONS]);
            endOffsets.put(topic.topicName(), new long[Topics.PARTITIONS]);
        }
        // Ids arbitrários: o que importa é o monitor ler os commits do group que o componente informa
        when(serviceOrder.groupId(any())).thenAnswer(invocation -> "group-" + invocation.<ExperimentTopic>getArgument(0).arm());
        when(serviceOrder.groupProtocol()).thenReturn("classic");
        drainMonitor = new DrainMonitor(adminClient, serviceOrder, assignmentTracker, registry);
    }

    @Test
    void dadoMensagensComCommitParcial_quandoMonitorar_deveCalcularLagEventosEParticoesVazias() {
        // Given
        partition(0, 0, 10);
        partition(1, 5, 8);
        commit(0, 4);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse roundRobin = roundRobinStatus();
        assertThat(roundRobin.totalLag()).isEqualTo(9);
        assertThat(roundRobin.totalEvents()).isEqualTo(13);
        assertThat(roundRobin.emptyPartitions()).isEqualTo(Topics.PARTITIONS - 2);
        assertThat(roundRobin.maxPartitionLag()).isEqualTo(6);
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
        drainMonitor.monitor();

        // Then
        assertThat(roundRobinStatus().totalLag()).isEqualTo(5);
    }

    @Test
    void dadoLagZeradoAntesDoStart_quandoMonitorar_deveFicarIdleSemDrain() {
        // Given
        partition(0, 0, 10);
        commit(0, 10);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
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
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.drainSeconds()).isNull();
    }

    @Test
    void dadoBracoIniciadoETopicoVazio_quandoMonitorar_deveFicarRunningSemDrain() {
        // Given
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.totalEvents()).isZero();
        assertThat(status.drainSeconds()).isNull();
    }

    @Test
    void dadoBracoIniciadoELagZerado_quandoMonitorar_deveMarcarDrainedComTempoDeDrain() {
        // Given
        partition(0, 0, 10);
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        drainMonitor.monitor();
        commit(0, 10);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("DRAINED");
        assertThat(status.drainSeconds()).isNotNull().isGreaterThanOrEqualTo(0.0);
        assertThat(gauge("experiment.drain.seconds")).isEqualTo(status.drainSeconds());
    }

    @Test
    void dadoMudancaDeAtribuicaoAntesDoStart_quandoDrenar_deveIgnorarAEstabilizacao() {
        // Given
        partition(0, 0, 10);
        assignmentTracker.onPartitionsAssigned(List.of(new TopicPartition(ROUND_ROBIN_TOPIC, 0)));
        waitUntilClockPasses(assignmentTracker.lastChange(ROUND_ROBIN_TOPIC).orElseThrow());
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        commit(0, 10);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("DRAINED");
        assertThat(status.assignmentSettledSeconds()).isNull();
        assertThat(status.stableDrainSeconds()).isNull();
    }

    @Test
    void dadoMudancaDeAtribuicaoDepoisDoStart_quandoDrenar_deveCalcularDrainEstavelArredondado() {
        // Given
        partition(0, 0, 10);
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        assignmentTracker.onPartitionsAssigned(List.of(new TopicPartition(ROUND_ROBIN_TOPIC, 0)));
        commit(0, 10);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.assignmentSettledSeconds()).isNotNull().isGreaterThanOrEqualTo(0.0);
        assertThat(status.stableDrainSeconds()).isNotNull()
                .isGreaterThanOrEqualTo(0.0)
                .isLessThanOrEqualTo(status.drainSeconds());
        double millis = status.stableDrainSeconds() * 1000;
        assertThat(millis).isEqualTo(Math.rint(millis));
    }

    @Test
    void dadoLagQueSobeEDepoisZera_quandoMonitorar_deveGuardarOMaiorLagDeUmaParticaoComoPico() {
        // Given
        partition(0, 0, 10);
        partition(1, 0, 4);
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        drainMonitor.monitor();
        commit(0, 10);
        commit(1, 4);

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.maxPartitionLag()).isZero();
        assertThat(status.maxPartitionLagPeak()).isEqualTo(10);
    }

    @Test
    void dadoPicoDeUmaRodadaAnterior_quandoIniciarDeNovo_deveZerarOPico() {
        // Given
        partition(0, 0, 10);
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        drainMonitor.monitor();
        commit(0, 7);

        // When
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());
        drainMonitor.monitor();

        // Then
        assertThat(roundRobinStatus().maxPartitionLagPeak()).isEqualTo(3);
    }

    @Test
    void dadoLagAntesDoStart_quandoMonitorar_deveIgnorarEsseLagNoPico() {
        // Given
        partition(0, 0, 10);

        // When
        drainMonitor.monitor();

        // Then
        assertThat(roundRobinStatus().maxPartitionLagPeak()).isZero();
    }

    @Test
    void dadoStartDuranteUmaLeituraDeOffsets_quandoALeituraTerminar_deveIgnorarOLagAnteriorNoPico() {
        // Given: a leitura começa antes do start (thread do agendador) e termina depois dele (thread HTTP)
        partition(0, 0, 5_000);
        whileReadingCommits = () -> drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.maxPartitionLagPeak()).isZero();
    }

    @Test
    void dadoStartDuranteUmaLeituraComLagZerado_quandoALeituraTerminar_deveManterANovaRodadaEmAndamento() {
        // Given: os commits já estão no fim (consumer reiniciado sem recriar o tópico) e o start chega no meio da leitura
        partition(0, 0, 10);
        commit(0, 10);
        whileReadingCommits = () -> drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());

        // When
        drainMonitor.monitor();

        // Then
        ArmStatusResponse status = roundRobinStatus();
        assertThat(status.state()).isEqualTo("RUNNING");
        assertThat(status.drainSeconds()).isNull();
    }

    @Test
    void dadoBracoIniciado_quandoMarcarOStart_deveZerarALatenciaDoBraco() {
        // Given / When
        drainMonitor.markStarted(ExperimentTopic.ROUND_ROBIN, Instant.now());

        // Then
        verify(serviceOrder).resetLatency(ExperimentTopic.ROUND_ROBIN);
        verify(serviceOrder, never()).resetLatency(ExperimentTopic.KAFKA_DEFAULT);
    }

    @Test
    void dadoLatenciasNoComponente_quandoConsultarStatus_deveTrazerPercentisEMaximoDoBraco() {
        // Given
        when(serviceOrder.latency(ExperimentTopic.ROUND_ROBIN))
                .thenReturn(Optional.of(new LatencySnapshot(120.0, 950.0, 1_480.0, 2_003.0)));

        // When
        ArmStatusResponse status = roundRobinStatus();

        // Then
        assertThat(status.latencyP50Ms()).isEqualTo(120.0);
        assertThat(status.latencyP95Ms()).isEqualTo(950.0);
        assertThat(status.latencyP99Ms()).isEqualTo(1_480.0);
        assertThat(status.latencyMaxMs()).isEqualTo(2_003.0);
    }

    @Test
    void dadoBracoSemEventosProcessados_quandoConsultarStatus_deveTrazerLatenciasNulas() {
        // Given
        when(serviceOrder.latency(ExperimentTopic.ROUND_ROBIN)).thenReturn(Optional.empty());

        // When
        ArmStatusResponse status = roundRobinStatus();

        // Then
        assertThat(status.latencyP50Ms()).isNull();
        assertThat(status.latencyP95Ms()).isNull();
        assertThat(status.latencyP99Ms()).isNull();
        assertThat(status.latencyMaxMs()).isNull();
    }

    @Test
    void dadoLeituraInterrompidaNoPrimeiroBraco_quandoMonitorar_deveRestaurarAInterrupcaoSemLerOSegundoBraco() {
        // Given
        interruptedTopic = ROUND_ROBIN_TOPIC;

        // When
        drainMonitor.monitor();

        // Then
        boolean interrupted = Thread.interrupted(); // lê e limpa o sinal, para não vazar para os outros testes
        assertThat(interrupted).isTrue();
        verify(adminClient, never()).listOffsets(argThat(request -> topicOf(request).equals(BY_TYPE_STATUS_TOPIC)));
    }

    @Test
    void dadoErroDeLeituraNoPrimeiroBraco_quandoMonitorar_deveLerOSegundoBracoMesmoAssim() {
        // Given
        failingTopic = ROUND_ROBIN_TOPIC;

        // When
        drainMonitor.monitor();

        // Then
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        verify(adminClient, times(2)).listOffsets(argThat(request -> topicOf(request).equals(BY_TYPE_STATUS_TOPIC)));
    }

    // Atribuição e start no mesmo Instant contam como "depois do start"; o relógio precisa avançar entre os dois
    private static void waitUntilClockPasses(Instant instant) {
        while (!Instant.now().isAfter(instant)) {
            Thread.onSpinWait();
        }
    }

    private void partition(int partition, long start, long end) {
        startOffsets.get(ROUND_ROBIN_TOPIC)[partition] = start;
        endOffsets.get(ROUND_ROBIN_TOPIC)[partition] = end;
    }

    private void commit(int partition, long offset) {
        committedOffsets.computeIfAbsent(ROUND_ROBIN_GROUP, group -> new HashMap<>())
                .put(new TopicPartition(ROUND_ROBIN_TOPIC, partition), new OffsetAndMetadata(offset));
    }

    // Fake em vez de stubs: cada caso consulta só os métodos de que precisa, sem stub sem uso
    private Object fakeAdmin(InvocationOnMock invocation) throws Throwable {
        return switch (invocation.getMethod().getName()) {
            case "listOffsets" -> listOffsets(invocation.getArgument(0));
            case "listConsumerGroupOffsets" -> committed(invocation.getArgument(0));
            default -> RETURNS_DEFAULTS.answer(invocation);
        };
    }

    private static String topicOf(Map<TopicPartition, OffsetSpec> request) {
        return request.keySet().iterator().next().topic();
    }

    private ListOffsetsResult listOffsets(Map<TopicPartition, OffsetSpec> request) {
        String topic = topicOf(request);
        if (topic.equals(interruptedTopic)) {
            // A thread é interrompida enquanto espera a resposta do broker, que não chega
            Thread.currentThread().interrupt();
            return resultOf(request, tp -> new KafkaFutureImpl<>());
        }
        if (topic.equals(failingTopic)) {
            return resultOf(request, tp -> failed(new TimeoutException("broker fora do ar")));
        }
        Map<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> result = new HashMap<>();
        request.forEach((tp, spec) -> {
            long[] offsets = spec instanceof OffsetSpec.EarliestSpec ? startOffsets.get(tp.topic()) : endOffsets.get(tp.topic());
            result.put(tp, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offsets[tp.partition()], -1, Optional.empty())));
        });
        return new ListOffsetsResult(result);
    }

    private static ListOffsetsResult resultOf(Map<TopicPartition, OffsetSpec> request,
                                              Function<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> future) {
        Map<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> result = new HashMap<>();
        request.keySet().forEach(tp -> result.put(tp, future.apply(tp)));
        return new ListOffsetsResult(result);
    }

    private static KafkaFuture<ListOffsetsResultInfo> failed(Exception error) {
        KafkaFutureImpl<ListOffsetsResultInfo> future = new KafkaFutureImpl<>();
        future.completeExceptionally(error);
        return future;
    }

    // O construtor de ListConsumerGroupOffsetsResult não é público: o mock responde os commits do group e o padrão no resto
    private ListConsumerGroupOffsetsResult committed(String groupId) {
        Runnable hook = whileReadingCommits;
        whileReadingCommits = () -> { }; // só na primeira leitura: os outros braços não podem refazer o start
        hook.run();
        Map<TopicPartition, OffsetAndMetadata> offsets = committedOffsets.getOrDefault(groupId, Map.of());
        return mock(ListConsumerGroupOffsetsResult.class, invocation -> invocation.getMethod().getName().equals("partitionsToOffsetAndMetadata")
                ? KafkaFuture.completedFuture(offsets)
                : RETURNS_DEFAULTS.answer(invocation));
    }

    private ArmStatusResponse roundRobinStatus() {
        return drainMonitor.status().stream()
                .filter(arm -> arm.group().equals("round-robin"))
                .findFirst()
                .orElseThrow();
    }

    private double gauge(String name) {
        return registry.get(name).tag("group", "round-robin").gauge().value();
    }

    private double partitionLagGauge(int partition) {
        return registry.get("experiment.partition.lag")
                .tag("group", "round-robin").tag("partition", String.valueOf(partition))
                .gauge().value();
    }
}

