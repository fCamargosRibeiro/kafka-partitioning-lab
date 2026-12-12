package com.partitioninglab.loadproducer;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Publica os MESMOS eventos em cada tópico alvo; só a chave muda. Assim a única variável do experimento
 * é a estratégia de particionamento.
 */
@Component
@Slf4j
public class LoadRunner implements CommandLineRunner {

    private final KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate;
    private final TopicResetter topicResetter;
    private final LoadProperties properties;

    public LoadRunner(KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate,
                      TopicResetter topicResetter,
                      LoadProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicResetter = topicResetter;
        this.properties = properties;
    }

    @Override
    public void run(String... args) throws Exception {
        List<ExperimentTopic> topics = properties.targetTopics();
        log.info("Carga: {} eventos, distribuição {}, tópicos {}, semente {}",
                properties.events(), properties.distribution(), topics, properties.seed());

        if (properties.resetTopics()) {
            topicResetter.reset(topics);
        }

        Map<ExperimentTopic, PartitionHistogram> histograms = new EnumMap<>(ExperimentTopic.class);
        topics.forEach(topic -> histograms.put(topic, new PartitionHistogram(Topics.PARTITIONS)));

        EventGenerator generator = new EventGenerator(properties.distribution(), properties.seed());
        List<CompletableFuture<?>> sends = new ArrayList<>(properties.events() * topics.size());
        long start = System.nanoTime();

        for (int i = 0; i < properties.events(); i++) {
            ServiceOrderEvent event = generator.next();
            for (ExperimentTopic topic : topics) {
                PartitionHistogram histogram = histograms.get(topic);
                sends.add(kafkaTemplate.send(topic.topicName(), topic.key(event), event)
                        .thenAccept(result -> histogram.record(result.getRecordMetadata().partition())));
            }
        }
        kafkaTemplate.flush();
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        log.info("Publicados {} registros em {} ms", sends.size(), (System.nanoTime() - start) / 1_000_000);
        histograms.forEach((topic, histogram) -> log.info("{}: {}", topic.topicName(), histogram.summary()));
    }
}
