package com.partitioninglab.loadproducer;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLongArray;

/** Quantos eventos caíram em cada partição de um tópico. Seguro para os callbacks do producer. */
public class PartitionHistogram {

    private final AtomicLongArray counts;

    public PartitionHistogram(int partitions) {
        this.counts = new AtomicLongArray(partitions);
    }

    public void record(int partition) {
        counts.incrementAndGet(partition);
    }

    public long[] snapshot() {
        long[] values = new long[counts.length()];
        for (int i = 0; i < values.length; i++) {
            values[i] = counts.get(i);
        }
        return values;
    }

    public long usedPartitions() {
        return Arrays.stream(snapshot()).filter(c -> c > 0).count();
    }

    /**
     * Resumo de uma linha. O "fator" é a partição mais cheia dividida pela média em todas as partições:
     * 1,0 é distribuição perfeita. Com N threads, o drain termina quando acaba a thread mais carregada,
     * então esse fator dá uma ideia de quanto o braço vai demorar a mais.
     */
    public String summary() {
        long[] values = snapshot();
        long total = Arrays.stream(values).sum();
        long max = Arrays.stream(values).max().orElse(0);
        long min = Arrays.stream(values).min().orElse(0);
        double avg = (double) total / values.length;
        return "eventos=%d, partições usadas=%d/%d, mín=%d, máx=%d, média=%.1f, fator máx/média=%.2f"
                .formatted(total, usedPartitions(), values.length, min, max, avg, avg == 0 ? 0 : max / avg);
    }
}
