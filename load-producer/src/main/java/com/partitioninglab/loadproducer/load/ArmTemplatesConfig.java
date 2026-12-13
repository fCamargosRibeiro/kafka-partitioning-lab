package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.Map;

/**
 * Os dois templates do experimento, como beans: o Spring chama o destroy de cada um ao fechar o contexto,
 * e o template do round-robin fecha a cópia da factory que ele criou com o particionador.
 * <p>
 * De propósito, estes beans fazem o {@code kafkaTemplate} do Spring Boot recuar
 * ({@code @ConditionalOnMissingBean}): as propriedades {@code spring.kafka.template.*} e um
 * {@code ProducerListener} declarado como bean não valem para nenhum dos dois. A configuração do producer
 * ({@code spring.kafka.producer.*}) continua valendo, porque vem da {@code ProducerFactory}.
 */
@Configuration
class ArmTemplatesConfig {

    // Sem particionador configurado: hash da chave no by-type-status e sticky padrão no kafka-default
    @Bean
    KafkaTemplate<String, ServiceOrderEvent> defaultKafkaTemplate(ProducerFactory<String, ServiceOrderEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    // O particionador é configuração do producer, e não do envio: o round-robin precisa de um producer próprio
    @Bean
    KafkaTemplate<String, ServiceOrderEvent> roundRobinKafkaTemplate(ProducerFactory<String, ServiceOrderEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory,
                Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class));
    }
}
