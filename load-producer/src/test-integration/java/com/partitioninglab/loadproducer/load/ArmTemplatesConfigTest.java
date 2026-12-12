package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class ArmTemplatesConfigTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withBean(ProducerFactory.class, () -> new DefaultKafkaProducerFactory<String, ServiceOrderEvent>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class)))
            .withUserConfiguration(ArmTemplatesConfig.class, ArmTemplates.class);

    @Test
    void dadoProducerDoRoundRobinAberto_quandoFecharOContexto_deveFecharOProducer() {
        // Given
        List<String> removedProducers = new CopyOnWriteArrayList<>();

        // When
        contextRunner.run(context -> {
            ProducerFactory<String, ServiceOrderEvent> roundRobinFactory =
                    context.getBean(ArmTemplates.class).templateFor(ExperimentTopic.ROUND_ROBIN).getProducerFactory();
            roundRobinFactory.addListener(new ProducerFactory.Listener<>() {
                @Override
                public void producerRemoved(String id, Producer<String, ServiceOrderEvent> producer) {
                    removedProducers.add(id);
                }
            });
            roundRobinFactory.createProducer();
        });

        // Then
        assertThat(removedProducers).hasSize(1);
    }
}
