package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

/**
 * @param events      quantos eventos gerar (cada um vai para todos os tópicos alvo)
 * @param distribution como sortear tipo e status
 * @param target      {@code all}, {@code round-robin}, {@code by-type-status} ou {@code kafka-default}
 * @param resetTopics apaga e recria os tópicos antes de publicar, para cada rodada começar do zero
 * @param seed        semente do sorteio, para as rodadas serem reproduzíveis
 */
@ConfigurationProperties("load")
record LoadProperties(int events,
                             Distribution distribution,
                             String target,
                             boolean resetTopics,
                             long seed) {

    List<ExperimentTopic> targetTopics() {
        if ("all".equals(target)) {
            return List.of(ExperimentTopic.values());
        }
        return List.of(ExperimentTopic.fromArm(target));
    }
}
