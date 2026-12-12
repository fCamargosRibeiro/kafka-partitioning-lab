package com.partitioninglab.loadproducer;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

/** Gera eventos sintéticos de forma reproduzível: a mesma semente produz a mesma sequência. */
public class EventGenerator {

    private final Distribution distribution;
    private final Random random;

    public EventGenerator(Distribution distribution, long seed) {
        this.distribution = distribution;
        this.random = new Random(seed);
    }

    public ServiceOrderEvent next() {
        UUID id = new UUID(random.nextLong(), random.nextLong());
        return new ServiceOrderEvent(id, distribution.nextType(random), distribution.nextStatus(random), Instant.now());
    }
}
