package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;

/**
 * @param rate         eventos por segundo em cada tópico alvo
 * @param duration     por quanto tempo publicar; {@code 0s} só recria os tópicos
 * @param distribution como sortear tipo e status
 * @param target       {@code all}, {@code round-robin}, {@code by-type-status}, {@code kafka-default} ou {@code kafka-default-small-batch}
 * @param resetTopics  apaga e recria os tópicos antes de publicar, para cada rodada começar do zero
 * @param seed         semente do sorteio, para as rodadas serem reproduzíveis
 */
@ConfigurationProperties("load")
record LoadProperties(int rate,
                      Duration duration,
                      Distribution distribution,
                      String target,
                      boolean resetTopics,
                      long seed) {

    // O binding chama este construtor: um valor inválido derruba o startup antes de qualquer envio
    LoadProperties {
        if (rate <= 0) {
            throw new IllegalArgumentException(
                    "--rate deve ser maior que zero (eventos por segundo em cada tópico): " + rate);
        }
        // --duration= (vazio) chega como null
        if (duration == null) {
            throw new IllegalArgumentException("--duration é obrigatória (por exemplo 10m; 0s só recria os tópicos)");
        }
        if (duration.isNegative()) {
            throw new IllegalArgumentException(
                    "--duration não pode ser negativa (0s só recria os tópicos): " + duration);
        }
    }

    List<ExperimentTopic> targetTopics() {
        if ("all".equals(target)) {
            return List.of(ExperimentTopic.values());
        }
        return List.of(ExperimentTopic.fromArm(target));
    }
}
