package com.partitioninglab.serviceorder.api;

import java.util.function.Function;

/**
 * Os dois braços do experimento: tópicos idênticos (mesmo número de partições, mesma configuração)
 * que só diferem na chave usada para particionar.
 */
public enum ExperimentTopic {

    /** Chave de alta cardinalidade (id da ordem): o hash espalha os eventos por todas as partições. */
    BALANCED(Topics.BALANCED, "balanced", event -> event.id().toString()),

    /** Chave de baixa cardinalidade (tipo+status): no máximo 5 x 6 = 30 chaves para 100 partições. */
    BY_TYPE_STATUS(Topics.BY_TYPE_STATUS, "by-type-status",
            event -> event.serviceOrderType() + ":" + event.statusType());

    private final String topicName;
    private final String arm;
    private final Function<ServiceOrderEvent, String> keyFunction;

    ExperimentTopic(String topicName, String arm, Function<ServiceOrderEvent, String> keyFunction) {
        this.topicName = topicName;
        this.arm = arm;
        this.keyFunction = keyFunction;
    }

    public String topicName() {
        return topicName;
    }

    /** Nome curto do braço: id do listener e tag {@code group} das métricas. */
    public String arm() {
        return arm;
    }

    public String key(ServiceOrderEvent event) {
        return keyFunction.apply(event);
    }

    public static ExperimentTopic fromArm(String arm) {
        for (ExperimentTopic topic : values()) {
            if (topic.arm.equals(arm)) {
                return topic;
            }
        }
        throw new IllegalArgumentException("Braço desconhecido: " + arm);
    }
}
