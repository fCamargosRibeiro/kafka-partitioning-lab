package com.partitioninglab.serviceorder.api;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.Function;

/**
 * Os quatro cenários do experimento: tópicos idênticos (mesmo número de partições, mesma configuração de tópico)
 * que só diferem no producer: no particionador ou, no kafka-default-small-batch, no tamanho do lote.
 */
public enum ExperimentTopic {

    /** Sem chave, em rodízio: uma mensagem por partição, a fila mais curta possível. */
    ROUND_ROBIN(Topics.ROUND_ROBIN, "round-robin", PartitioningStrategy.ROUND_ROBIN, event -> null),

    /** Chave de baixa cardinalidade (tipo+status): no máximo 5 x 6 = 30 chaves para 100 partições. */
    BY_TYPE_STATUS(Topics.BY_TYPE_STATUS, "by-type-status", PartitioningStrategy.KEY_HASH,
            event -> event.serviceOrderType() + ":" + event.statusType()),

    /** Sem chave e sem particionador configurado: o sticky do cliente manda rajadas para a mesma partição. */
    KAFKA_DEFAULT(Topics.KAFKA_DEFAULT, "kafka-default", PartitioningStrategy.CLIENT_DEFAULT, event -> null),

    /** Como o kafka-default, mas com lotes menores: o sticky troca de partição mais cedo e as rajadas encolhem. */
    KAFKA_DEFAULT_SMALL_BATCH(Topics.KAFKA_DEFAULT_SMALL_BATCH, "kafka-default-small-batch",
            PartitioningStrategy.CLIENT_DEFAULT_SMALL_BATCH, event -> null);

    private final String topicName;
    private final String arm;
    private final PartitioningStrategy strategy;
    private final Function<ServiceOrderEvent, String> keyFunction;

    ExperimentTopic(String topicName, String arm, PartitioningStrategy strategy, Function<ServiceOrderEvent, String> keyFunction) {
        this.topicName = topicName;
        this.arm = arm;
        this.strategy = strategy;
        this.keyFunction = keyFunction;
    }

    public String topicName() {
        return topicName;
    }

    /** Nome curto do cenário: id do listener e tag {@code group} das métricas. */
    public String arm() {
        return arm;
    }

    public PartitioningStrategy strategy() {
        return strategy;
    }

    /** Chave do registro; nula nos cenários sem chave, para o particionador decidir sozinho. */
    public String key(ServiceOrderEvent event) {
        return keyFunction.apply(event);
    }

    /** Cenário pelo nome curto, ou vazio se ninguém tiver esse nome. */
    public static Optional<ExperimentTopic> findByArm(String arm) {
        return Arrays.stream(values())
                .filter(topic -> topic.arm.equals(arm))
                .findFirst();
    }

    public static ExperimentTopic fromArm(String arm) {
        return findByArm(arm).orElseThrow(() -> new IllegalArgumentException("Braço desconhecido: " + arm));
    }
}
