package com.partitioninglab.serviceorder.api;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

/** Eventos de ordem de serviço para os testes: id aleatório e produzido agora, salvo quando o cenário pede outra coisa. */
public final class ServiceOrderEventProvider {

    private static final ServiceOrderType DEFAULT_TYPE = ServiceOrderType.SERVICE_REQUEST;

    private ServiceOrderEventProvider() {
    }

    public static ServiceOrderEvent withStatus(StatusType status) {
        return withTypeAndStatus(DEFAULT_TYPE, status);
    }

    public static ServiceOrderEvent withTypeAndStatus(ServiceOrderType type, StatusType status) {
        return new ServiceOrderEvent(UUID.randomUUID(), type, status, Instant.now());
    }

    /** Tipo e status sorteados nesta ordem, para a mesma semente gerar a mesma sequência de combinações. */
    public static ServiceOrderEvent randomTypeAndStatus(Random random) {
        ServiceOrderType type = pick(ServiceOrderType.values(), random);
        StatusType status = pick(StatusType.values(), random);
        return withTypeAndStatus(type, status);
    }

    private static <T> T pick(T[] values, Random random) {
        return values[random.nextInt(values.length)];
    }
}
