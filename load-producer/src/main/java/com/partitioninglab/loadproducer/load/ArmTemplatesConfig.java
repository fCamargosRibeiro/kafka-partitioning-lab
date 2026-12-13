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
 * Os três templates do experimento, como beans: o Spring chama o destroy de cada um ao fechar o contexto,
 * e os templates do round-robin e dos lotes menores fecham a cópia da factory que cada um criou.
 * <p>
 * De propósito, estes beans fazem o {@code kafkaTemplate} do Spring Boot recuar
 * ({@code @ConditionalOnMissingBean}): as propriedades {@code spring.kafka.template.*} e um
 * {@code ProducerListener} declarado como bean não valem para nenhum deles. A configuração do producer
 * ({@code spring.kafka.producer.*}) continua valendo, porque vem da {@code ProducerFactory}.
 */
@Configuration
class ArmTemplatesConfig {

    static final int SMALL_BATCH_BYTES = 1024;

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

    // 1 KB em vez dos 16 KB padrão: com eventos de ~150 bytes, o sticky troca de partição a cada ~7 eventos, e não a cada ~100
    @Bean
    KafkaTemplate<String, ServiceOrderEvent> smallBatchKafkaTemplate(ProducerFactory<String, ServiceOrderEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory, Map.of(ProducerConfig.BATCH_SIZE_CONFIG, SMALL_BATCH_BYTES));
    }
}
