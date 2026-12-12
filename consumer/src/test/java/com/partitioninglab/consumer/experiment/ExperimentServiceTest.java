package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ExperimentServiceTest {

    @Mock
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Mock
    private MessageListenerContainer container;

    @Mock
    private DrainMonitor drainMonitor;

    @Test
    void dadoListenerParado_quandoIniciar_deveLigarOListenerEMarcarOInicioDoDrain() {
        // Given
        when(listenerRegistry.getListenerContainer("balanced")).thenReturn(container);
        when(container.isRunning()).thenReturn(false);
        ExperimentService service = new ExperimentService(listenerRegistry, drainMonitor);

        // When
        service.start(List.of(ExperimentTopic.BALANCED));

        // Then
        verify(drainMonitor).markStarted(eq(ExperimentTopic.BALANCED), any());
        verify(container).start();
    }

    @Test
    void dadoListenerJaRodando_quandoIniciar_deveNaoReiniciarNemMarcarStart() {
        // Given
        when(listenerRegistry.getListenerContainer("balanced")).thenReturn(container);
        when(container.isRunning()).thenReturn(true);
        ExperimentService service = new ExperimentService(listenerRegistry, drainMonitor);

        // When
        service.start(List.of(ExperimentTopic.BALANCED));

        // Then
        verify(container, never()).start();
        verify(drainMonitor, never()).markStarted(any(), any());
    }
}
