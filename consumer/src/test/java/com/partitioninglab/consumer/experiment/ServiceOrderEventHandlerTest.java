package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.processor.ServiceOrderProcessor;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderType;
import com.partitioninglab.serviceorder.api.StatusType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ServiceOrderEventHandlerTest {

    private static final int PARTITION = 7;

    @Mock
    private ServiceOrderProcessor closedProcessor;

    @Mock
    private ServiceOrderProcessor openProcessor;

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ExperimentMetrics metrics = new ExperimentMetrics(registry);

    @Test
    void dadoEventoOpen_quandoProcessar_deveDespacharSoParaOProcessorDeOpen() {
        // Given
        stubSupports(closedProcessor, StatusType.CLOSED);
        stubSupports(openProcessor, StatusType.OPEN);
        ServiceOrderEventHandler handler = handlerWithCost(Duration.ZERO);
        ServiceOrderEvent event = event(StatusType.OPEN);

        // When
        handler.handle(ExperimentTopic.BALANCED, record(event));

        // Then
        verify(openProcessor).handle(event);
        verify(closedProcessor, never()).handle(any());
    }

    @Test
    void dadoStatusSemProcessor_quandoProcessar_deveNaoDespacharERegistrarAMetrica() {
        // Given
        stubSupports(closedProcessor, StatusType.CLOSED);
        stubSupports(openProcessor, StatusType.OPEN);
        ServiceOrderEventHandler handler = handlerWithCost(Duration.ZERO);

        // When
        handler.handle(ExperimentTopic.BY_TYPE_STATUS, record(event(StatusType.PAUSED)));

        // Then
        verify(openProcessor, never()).handle(any());
        verify(closedProcessor, never()).handle(any());
        assertThat(metrics.processedCount(ExperimentTopic.BY_TYPE_STATUS)).isEqualTo(1);
        assertThat(metrics.processedCount(ExperimentTopic.BALANCED)).isZero();
    }

    @Test
    void dadoEventoProcessado_quandoProcessar_deveContarNaParticaoENaLatenciaDoBraco() {
        // Given
        stubSupports(closedProcessor, StatusType.CLOSED);
        stubSupports(openProcessor, StatusType.OPEN);
        ServiceOrderEventHandler handler = handlerWithCost(Duration.ZERO);

        // When
        handler.handle(ExperimentTopic.BALANCED, record(event(StatusType.OPEN)));

        // Then
        double processedOnPartition = registry.get("experiment.events.processed")
                .tag("group", "balanced").tag("partition", String.valueOf(PARTITION))
                .counter().count();
        long latencySamples = registry.get("experiment.event.latency").tag("group", "balanced").timer().count();
        assertThat(processedOnPartition).isEqualTo(1.0);
        assertThat(latencySamples).isEqualTo(1);
    }

    @Test
    void dadoCustoDeProcessamentoEStatusSemProcessor_quandoProcessar_deveAplicarOCustoMesmoAssim() {
        // Given
        stubSupports(closedProcessor, StatusType.CLOSED);
        stubSupports(openProcessor, StatusType.OPEN);
        Duration cost = Duration.ofMillis(50);
        ServiceOrderEventHandler handler = handlerWithCost(cost);

        // When
        long start = System.nanoTime();
        handler.handle(ExperimentTopic.BALANCED, record(event(StatusType.READY_RUN)));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        // Then
        assertThat(elapsed).isGreaterThanOrEqualTo(cost);
    }

    private ServiceOrderEventHandler handlerWithCost(Duration cost) {
        // closed antes de open: os dois são consultados para um evento OPEN, e nenhum stub fica sem uso
        return new ServiceOrderEventHandler(List.of(closedProcessor, openProcessor), metrics,
                new ExperimentProperties(1, cost, "classic"));
    }

    private static void stubSupports(ServiceOrderProcessor processor, StatusType supported) {
        when(processor.supports(any())).thenAnswer(invocation -> invocation.getArgument(0) == supported);
    }

    private static ServiceOrderEvent event(StatusType status) {
        return new ServiceOrderEvent(UUID.randomUUID(), ServiceOrderType.SERVICE_REQUEST, status, Instant.now());
    }

    private static ConsumerRecord<String, ServiceOrderEvent> record(ServiceOrderEvent event) {
        return new ConsumerRecord<>("topic", PARTITION, 0L, "key", event);
    }
}
