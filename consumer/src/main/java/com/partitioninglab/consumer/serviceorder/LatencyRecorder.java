package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
import org.HdrHistogram.Histogram;

import java.util.Optional;

/**
 * Acumula as latências de um cenário desde o start, sem janela deslizante, para os percentis do status.
 * Com 2 dígitos significativos o HdrHistogram erra no máximo 1%; o máximo fica à parte para ser exato.
 * Um único lock cobre histograma e máximo: as threads do listener gravam ao mesmo tempo que o status lê, e o
 * snapshot precisa sair inteiro de um mesmo instante para os percentis ficarem em ordem e abaixo do máximo.
 */
class LatencyRecorder {

    private static final int SIGNIFICANT_DIGITS = 2;

    private final Histogram histogram = new Histogram(SIGNIFICANT_DIGITS);
    private long maxMillis;

    // Negativo só com o timestamp à frente deste relógio: o HdrHistogram lançaria exceção, e o timer também ignora
    synchronized void record(long millis) {
        if (millis < 0) {
            return;
        }
        histogram.recordValue(millis);
        maxMillis = Math.max(maxMillis, millis);
    }

    synchronized void reset() {
        histogram.reset();
        maxMillis = 0;
    }

    // O percentil vem do topo do bucket, que pode passar do maior valor real: limitado ao máximo exato
    synchronized Optional<LatencySnapshot> snapshot() {
        if (histogram.getTotalCount() == 0) {
            return Optional.empty();
        }
        return Optional.of(new LatencySnapshot(
                percentile(50),
                percentile(95),
                percentile(99),
                maxMillis));
    }

    private long percentile(double percentile) {
        return Math.min(histogram.getValueAtPercentile(percentile), maxMillis);
    }
}
