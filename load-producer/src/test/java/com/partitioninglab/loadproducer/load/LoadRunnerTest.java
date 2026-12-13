package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LoadRunnerTest {

    private final PacedPublisher publisher = mock(PacedPublisher.class);
    private final KafkaEventSender sender = mock(KafkaEventSender.class);
    private final TopicResetter topicResetter = mock(TopicResetter.class);
    private final LoadProperties properties =
            new LoadProperties(10, Duration.ofSeconds(5), Distribution.UNIFORM, "all", false, 42L);
    private final LoadRunner runner = new LoadRunner(publisher, sender, topicResetter, properties);

    @Test
    void dadoEnvioQueFalhaNaHora_quandoRodar_deveDescarregarEResumirCadaTopicoAntesDeFalhar() throws Exception {
        // Given: o send lança no meio da rodada, por exemplo com o buffer cheio depois do max.block.ms
        IllegalStateException sendError = new IllegalStateException("buffer cheio");
        when(publisher.publish(any(), any(), anyInt(), any())).thenThrow(sendError);
        when(sender.histogramOf(any())).thenReturn(new PartitionHistogram(Topics.PARTITIONS));

        // When
        IllegalStateException error = assertThrows(IllegalStateException.class, runner::run);

        // Then
        assertThat(error).isSameAs(sendError);
        verify(sender).flush();
        List.of(ExperimentTopic.values()).forEach(topic -> verify(sender).histogramOf(topic));
    }

    @Test
    void dadoEnvioEFlushQueFalham_quandoRodar_deveManterOErroDoEnvioComOFlushSuprimido() throws Exception {
        // Given: o producer fechado faz o envio e o flush falharem
        IllegalStateException sendError = new IllegalStateException("producer fechado");
        IllegalStateException flushError = new IllegalStateException("flush com producer fechado");
        when(publisher.publish(any(), any(), anyInt(), any())).thenThrow(sendError);
        doThrow(flushError).when(sender).flush();

        // When
        IllegalStateException error = assertThrows(IllegalStateException.class, runner::run);

        // Then
        assertThat(error).isSameAs(sendError);
        assertThat(error.getSuppressed()).containsExactly(flushError);
    }
}
