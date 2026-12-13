package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Publica a uma taxa fixa durante um tempo fixo: o evento i sai em {@code início + i/rate}, e o mesmo evento
 * vai a todos os tópicos alvo no mesmo instante.
 */
@Component
class PacedPublisher {

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private final Ticker ticker;
    private final EventSender sender;

    PacedPublisher(Ticker ticker, EventSender sender) {
        this.ticker = ticker;
        this.sender = sender;
    }

    PublishSummary publish(List<ExperimentTopic> topics, EventGenerator generator, int rate, Duration duration)
            throws InterruptedException {
        long events = eventCount(rate, duration);
        long start = ticker.nanoTime();
        long maxDelayNanos = 0;
        for (long i = 0; i < events; i++) {
            // Atrasado, o sleep volta na hora: os pendentes saem em seguida, sem pular nenhum
            long scheduled = start + offsetNanos(i, rate);
            ticker.sleepUntil(scheduled);
            maxDelayNanos = Math.max(maxDelayNanos, ticker.nanoTime() - scheduled);
            ServiceOrderEvent event = generator.next();
            topics.forEach(topic -> sender.send(topic, event));
        }
        return new PublishSummary(events, Duration.ofNanos(maxDelayNanos));
    }

    // rate × duração em nanos estoura o long a partir de ~10 dias a 10.000/s: a conta separa segundos e resto
    static long eventCount(int rate, Duration duration) {
        long wholeSeconds = Math.multiplyExact((long) rate, duration.getSeconds());
        return Math.addExact(wholeSeconds, (long) rate * duration.getNano() / NANOS_PER_SECOND);
    }

    // Mesmo resultado de index × 10^9 / rate, sem multiplicar o índice inteiro por 10^9
    static long offsetNanos(long index, int rate) {
        return index / rate * NANOS_PER_SECOND + index % rate * NANOS_PER_SECOND / rate;
    }
}
