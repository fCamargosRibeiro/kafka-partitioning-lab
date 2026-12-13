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
    void givenStoppedListener_whenStarting_thenStartsListenerAndMarksDrainStart() {
        // Given
        when(listenerRegistry.getListenerContainer("round-robin")).thenReturn(container);
        when(container.isRunning()).thenReturn(false);
        ExperimentService service = new ExperimentService(listenerRegistry, drainMonitor);

        // When
        service.start(List.of(ExperimentTopic.ROUND_ROBIN));

        // Then
        verify(drainMonitor).markStarted(eq(ExperimentTopic.ROUND_ROBIN), any());
        verify(container).start();
    }

    @Test
    void givenListenerAlreadyRunning_whenStarting_thenNeitherRestartsNorMarksStart() {
        // Given
        when(listenerRegistry.getListenerContainer("round-robin")).thenReturn(container);
        when(container.isRunning()).thenReturn(true);
        ExperimentService service = new ExperimentService(listenerRegistry, drainMonitor);

        // When
        service.start(List.of(ExperimentTopic.ROUND_ROBIN));

        // Then
        verify(container, never()).start();
        verify(drainMonitor, never()).markStarted(any(), any());
    }
}
