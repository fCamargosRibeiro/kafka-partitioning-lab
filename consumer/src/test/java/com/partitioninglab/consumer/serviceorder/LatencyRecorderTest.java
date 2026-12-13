package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

class LatencyRecorderTest {

    private final LatencyRecorder recorder = new LatencyRecorder();

    @Test
    void dadoLatenciasDeUmADezMilMs_quandoTirarSnapshot_deveDarPercentisAteUmPorCentoDoExatoEMaximoExato() {
        // Given: percentil exato por posição (ceil(p × n)) em 1..10.000 é o próprio valor dessa posição
        for (long millis = 1; millis <= 10_000; millis++) {
            recorder.record(millis);
        }

        // When
        LatencySnapshot snapshot = recorder.snapshot().orElseThrow();

        // Then
        assertThat(snapshot.p50Ms()).isCloseTo(5_000, withinPercentage(1));
        assertThat(snapshot.p95Ms()).isCloseTo(9_500, withinPercentage(1));
        assertThat(snapshot.p99Ms()).isCloseTo(9_900, withinPercentage(1));
        assertThat(snapshot.maxMs()).isEqualTo(10_000);
    }

    @Test
    void dadoMaximoQueNaoCaiNoLimiteDoBucket_quandoTirarSnapshot_deveDevolverOMaximoExato() {
        // Given: com 2 dígitos significativos, 123.457 ms divide o bucket com vizinhos, mas o máximo é exato
        recorder.record(10);
        recorder.record(123_457);

        // When
        LatencySnapshot snapshot = recorder.snapshot().orElseThrow();

        // Then
        assertThat(snapshot.maxMs()).isEqualTo(123_457);
    }

    @Test
    void dadoTodasAsAmostrasIguaisForaDoLimiteDoBucket_quandoTirarSnapshot_naoDeveDarPercentilAcimaDoMaximo() {
        // Given: 10.001 ms cai num bucket cujo topo passa do valor real; o status não pode dizer P99 > máximo
        for (int i = 0; i < 100; i++) {
            recorder.record(10_001);
        }

        // When
        LatencySnapshot snapshot = recorder.snapshot().orElseThrow();

        // Then
        assertThat(snapshot.maxMs()).isEqualTo(10_001);
        assertThat(snapshot.p50Ms()).isLessThanOrEqualTo(snapshot.p95Ms());
        assertThat(snapshot.p95Ms()).isLessThanOrEqualTo(snapshot.p99Ms());
        assertThat(snapshot.p99Ms()).isLessThanOrEqualTo(snapshot.maxMs());
    }

    @Test
    void dadoAmostrasDeUmStartAnterior_quandoZerar_deveDevolverVazioEContarSoAsNovas() {
        // Given
        recorder.record(50_000);
        recorder.reset();

        // When
        Optional<LatencySnapshot> empty = recorder.snapshot();
        recorder.record(10);
        LatencySnapshot snapshot = recorder.snapshot().orElseThrow();

        // Then
        assertThat(empty).isEmpty();
        assertThat(snapshot.maxMs()).isEqualTo(10);
        assertThat(snapshot.p99Ms()).isLessThanOrEqualTo(10);
    }

    @Test
    void dadoLatenciaNegativa_quandoGravar_deveIgnorarSemFalharComoOTimer() {
        // Given: timestamp do registro alguns ms à frente do relógio do consumer
        recorder.record(-3);

        // When
        Optional<LatencySnapshot> snapshot = recorder.snapshot();

        // Then
        assertThat(snapshot).isEmpty();
    }

    @Test
    void dadoNenhumaAmostra_quandoTirarSnapshot_deveDevolverVazio() {
        // Given / When
        Optional<LatencySnapshot> snapshot = recorder.snapshot();

        // Then
        assertThat(snapshot).isEmpty();
    }
}
