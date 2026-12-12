package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.junit.jupiter.api.Test;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(ExperimentController.class)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class ExperimentControllerTest {

    private final MockMvc mockMvc;

    @MockitoBean
    private ExperimentService service;

    ExperimentControllerTest(MockMvc mockMvc) {
        this.mockMvc = mockMvc;
    }

    @Test
    void dadoGroupDesconhecido_quandoIniciar_deveResponder400ComProblemDetailSemIniciarNada() throws Exception {
        // When / Then
        mockMvc.perform(post("/experiment/start").param("group", "balance"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail", allOf(
                        containsString("balance"),
                        containsString("round-robin"),
                        containsString("by-type-status"),
                        containsString("kafka-default"),
                        containsString("all"))));
        verify(service, never()).start(any());
    }

    @Test
    void dadoGroupAll_quandoIniciar_deveIniciarOsTresBracos() throws Exception {
        // When
        mockMvc.perform(post("/experiment/start").param("group", "all"))
                .andExpect(status().isOk());

        // Then
        verify(service).start(List.of(ExperimentTopic.values()));
    }

    @Test
    void dadoGroupOmitido_quandoIniciar_deveIniciarOsTresBracos() throws Exception {
        // When
        mockMvc.perform(post("/experiment/start"))
                .andExpect(status().isOk());

        // Then
        verify(service).start(List.of(ExperimentTopic.values()));
    }

    @Test
    void dadoGroupDeUmBraco_quandoIniciar_deveIniciarSoEsseBraco() throws Exception {
        // When
        mockMvc.perform(post("/experiment/start").param("group", "by-type-status"))
                .andExpect(status().isOk());

        // Then
        verify(service).start(List.of(ExperimentTopic.BY_TYPE_STATUS));
    }
}
