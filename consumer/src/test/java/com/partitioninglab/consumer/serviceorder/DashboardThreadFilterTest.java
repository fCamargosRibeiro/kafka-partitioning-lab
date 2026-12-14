package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Lê só o JSON do dashboard do Grafana, sem Kafka: fica na suíte de unitários para rodar também onde não há Docker.
 */
class DashboardThreadFilterTest {

    // R12: o filtro por thread de um cenário não pode pegar as threads de outro; "kafka-default-.*" pegava as do
    // kafka-default-small-batch. O Prometheus ancora o =~ nas duas pontas, como o String.matches
    @Test
    void givenPerThreadPanels_whenMatchingListenerThreadNames_thenEachFilterMatchesExactlyOneArm() throws Exception {
        // Given
        Matcher filters = Pattern.compile("name=~\\\\\"([^\\\\]+)\\\\\"").matcher(Files.readString(dashboard()));
        Set<String> armsWithPanel = new TreeSet<>();

        // When
        while (filters.find()) {
            String filter = filters.group(1);
            List<String> matched = Arrays.stream(ExperimentTopic.values())
                    .map(ExperimentTopic::arm)
                    .filter(arm -> (arm + "-0").matches(filter) && (arm + "-99").matches(filter))
                    .toList();

            // Then
            assertThat(matched).as("braços cujas threads casam com %s", filter).hasSize(1);
            armsWithPanel.addAll(matched);
        }
        assertThat(armsWithPanel).as("braços com painel por thread")
                .containsExactlyInAnyOrderElementsOf(Arrays.stream(ExperimentTopic.values()).map(ExperimentTopic::arm).toList());
    }

    // Caminho relativo ao módulo, passado pelo Gradle, que também declara o JSON como input da task
    private static Path dashboard() {
        String path = System.getProperty("dashboard.path");
        if (path == null) {
            throw new IllegalStateException("propriedade dashboard.path ausente: rode pela task :consumer:test");
        }
        return Path.of(path);
    }
}
