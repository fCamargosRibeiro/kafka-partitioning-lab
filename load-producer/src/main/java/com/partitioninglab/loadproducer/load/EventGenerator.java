package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

/** Gera eventos sintéticos de forma reproduzível: a mesma semente produz a mesma sequência. */
class EventGenerator {

    private final Distribution distribution;
    private final Random random;

    EventGenerator(Distribution distribution, long seed) {
        this.distribution = distribution;
        this.random = new Random(seed);
    }

    ServiceOrderEvent next() {
        UUID id = new UUID(random.nextLong(), random.nextLong());
        return new ServiceOrderEvent(id, distribution.nextType(random), distribution.nextStatus(random), Instant.now());
    }
}
