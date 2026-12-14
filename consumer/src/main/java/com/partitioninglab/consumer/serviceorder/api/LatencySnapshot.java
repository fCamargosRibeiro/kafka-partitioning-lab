package com.partitioninglab.consumer.serviceorder.api;

/**
 * Latência (timestamp do registro Kafka até o fim do processamento) de todas as mensagens processadas num cenário.
 * Os percentis têm erro relativo de até 1%; o máximo é exato.
 */
public record LatencySnapshot(double p50Ms, double p95Ms, double p99Ms, double maxMs) {
}
