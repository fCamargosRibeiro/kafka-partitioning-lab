package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Publica os MESMOS eventos em cada tópico alvo; só a chave e o particionador mudam. Assim a única variável
 * do experimento é a estratégia de particionamento.
 */
@Component
@Slf4j
class LoadRunner implements CommandLineRunner {

    private final PacedPublisher publisher;
    private final KafkaEventSender sender;
    private final TopicResetter topicResetter;
    private final LoadProperties properties;

    LoadRunner(PacedPublisher publisher,
               KafkaEventSender sender,
               TopicResetter topicResetter,
               LoadProperties properties) {
        this.publisher = publisher;
        this.sender = sender;
        this.topicResetter = topicResetter;
        this.properties = properties;
    }

    @Override
    public void run(String... args) throws Exception {
        List<ExperimentTopic> topics = properties.targetTopics();
        log.info("Carga: {} eventos/s por tópico durante {}, distribuição {}, tópicos {}, semente {}",
                properties.rate(), properties.duration(), properties.distribution(), topics, properties.seed());

        if (properties.resetTopics()) {
            topicResetter.reset(topics);
        }
        if (properties.duration().isZero()) {
            log.info("Duração 0s: nada a publicar");
            return;
        }

        EventGenerator generator = new EventGenerator(properties.distribution(), properties.seed());
        PublishSummary summary = publisher.publish(topics, generator, properties.rate(), properties.duration());
        sender.flush();

        long maxDelayMs = summary.maxDelay().toMillis();
        topics.forEach(topic -> log.info("{}: {}, maior atraso={} ms",
                topic.topicName(), sender.histogramOf(topic).summary(), maxDelayMs));
        if (sender.failedSends() > 0) {
            throw new IllegalStateException("Envios com falha: " + sender.failedSends());
        }
    }
}
