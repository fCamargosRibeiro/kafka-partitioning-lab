package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/** Lê o mesmo texto que o {@code /actuator/prometheus} expõe. */
class ServiceOrderMetricsTest {

    private static final Instant NOW = Instant.parse("2026-12-12T10:00:00Z");

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final ServiceOrderMetrics metrics = new ServiceOrderMetrics(registry, Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void dadoTimerDeLatencia_quandoRegistrarUmaAmostraEmCadaBraco_devePublicarBucketsFinitosAcimaDeDezMinutosNosTres() {
        // Given
        long twentyMinutesAgo = NOW.minusSeconds(20 * 60).toEpochMilli();

        // When
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            metrics.recordProcessed(topic, 0, twentyMinutesAgo);
        }

        // Then
        String scrape = registry.scrape();
        for (ExperimentTopic topic : ExperimentTopic.values()) {
            Pattern bucketBound = Pattern.compile(
                    "experiment_event_latency_seconds_bucket\\{group=\"" + topic.arm() + "\",le=\"([^\"]+)\"}");
            assertThat(bucketBound.matcher(scrape).results().map(match -> match.group(1)))
                    .as("buckets do braço %s", topic.arm())
                    .filteredOn(bound -> !bound.equals("+Inf"))
                    .anyMatch(bound -> Double.parseDouble(bound) > 600);
        }
    }

    @Test
    void dadoLatenciaDeUmStartAnterior_quandoZerarOBraco_deveEsvaziarSoOsPercentisDele() {
        // Given
        long oneSecondAgo = NOW.minusSeconds(1).toEpochMilli();
        metrics.recordProcessed(ExperimentTopic.ROUND_ROBIN, 0, oneSecondAgo);
        metrics.recordProcessed(ExperimentTopic.KAFKA_DEFAULT, 0, oneSecondAgo);

        // When
        metrics.resetLatency(ExperimentTopic.ROUND_ROBIN);

        // Then
        assertThat(metrics.latency(ExperimentTopic.ROUND_ROBIN)).isEmpty();
        assertThat(metrics.latency(ExperimentTopic.KAFKA_DEFAULT)).isPresent();
    }
}
