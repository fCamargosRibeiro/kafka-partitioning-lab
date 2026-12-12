package com.partitioninglab.loadproducer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class LoadProducerApplication {

    public static void main(String[] args) {
        // Publica, imprime o resumo e encerra
        System.exit(SpringApplication.exit(SpringApplication.run(LoadProducerApplication.class, args)));
    }
}
