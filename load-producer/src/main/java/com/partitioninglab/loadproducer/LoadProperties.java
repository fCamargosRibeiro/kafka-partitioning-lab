package com.partitioninglab.loadproducer;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

/**
 * @param events      quantos eventos gerar (cada um vai para os dois tópicos)
 * @param distribution como sortear tipo e status
 * @param target      {@code both}, {@code balanced} ou {@code by-type-status}
 * @param resetTopics apaga e recria os tópicos antes de publicar, para cada rodada começar do zero
 * @param seed        semente do sorteio, para as rodadas serem reproduzíveis
 */
@ConfigurationProperties("load")
public record LoadProperties(int events,
                             Distribution distribution,
                             String target,
                             boolean resetTopics,
                             long seed) {

    public List<ExperimentTopic> targetTopics() {
        if ("both".equals(target)) {
            return List.of(ExperimentTopic.values());
        }
        return List.of(ExperimentTopic.fromArm(target));
    }
}
