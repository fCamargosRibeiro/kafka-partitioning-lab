package com.partitioninglab.consumer.serviceorder;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
@EnableConfigurationProperties(ServiceOrderProperties.class)
class ServiceOrderKafkaConfig {

    // Fim do processamento na latência; nos testes, um relógio fixo
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    // Protocolo de consumer group (clássico ou KIP-848), igual para todos os cenários
    @Bean
    DefaultKafkaConsumerFactoryCustomizer groupProtocolCustomizer(ServiceOrderProperties properties) {
        return consumerFactory -> consumerFactory.updateConfigs(properties.groupProtocolConfigs());
    }
}
