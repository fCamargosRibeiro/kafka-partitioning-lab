package com.partitioninglab.consumer.serviceorder;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(ServiceOrderProperties.class)
class ServiceOrderKafkaConfig {

    // Protocolo de consumer group (clássico ou KIP-848), igual para os dois braços
    @Bean
    DefaultKafkaConsumerFactoryCustomizer groupProtocolCustomizer(ServiceOrderProperties properties) {
        return consumerFactory -> consumerFactory.updateConfigs(properties.groupProtocolConfigs());
    }
}
