package com.partitioninglab.serviceorder.api;

/** Nomes e configuração dos tópicos, como constantes para poderem ir em anotações. */
public final class Topics {

    public static final String ROUND_ROBIN = "service-orders.round-robin";
    public static final String BY_TYPE_STATUS = "service-orders.by-type-status";
    public static final String KAFKA_DEFAULT = "service-orders.kafka-default";
    public static final String KAFKA_DEFAULT_SMALL_BATCH = "service-orders.kafka-default-small-batch";

    public static final int PARTITIONS = 100;
    public static final short REPLICATION_FACTOR = 1;

    private Topics() {
    }
}
