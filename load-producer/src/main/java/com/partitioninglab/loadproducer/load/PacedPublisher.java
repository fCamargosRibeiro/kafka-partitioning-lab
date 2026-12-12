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
        long events = rate * duration.toNanos() / NANOS_PER_SECOND;
        long start = ticker.nanoTime();
        long maxDelayNanos = 0;
        for (long i = 0; i < events; i++) {
            // Atrasado, o sleep volta na hora: os pendentes saem em seguida, sem pular nenhum
            long scheduled = start + i * NANOS_PER_SECOND / rate;
            ticker.sleepUntil(scheduled);
            maxDelayNanos = Math.max(maxDelayNanos, ticker.nanoTime() - scheduled);
            ServiceOrderEvent event = generator.next();
            topics.forEach(topic -> sender.send(topic, event));
        }
        return new PublishSummary(events, Duration.ofNanos(maxDelayNanos));
    }
}
