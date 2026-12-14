package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.experiment.api.ArmStatusResponse;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@RestController
@RequestMapping("/experiment")
@RequiredArgsConstructor
class ExperimentController {

    private static final String ALL = "all";

    private final ExperimentService service;

    /**
     * Liga os listeners e marca o início do drain. group: round-robin, by-type-status, kafka-default, kafka-default-small-batch ou all.
     * Com outro valor, responde 400 com ProblemDetail e não liga nada.
     */
    @PostMapping("/start")
    public ResponseEntity<?> start(@RequestParam(defaultValue = ALL) String group) {
        Optional<List<ExperimentTopic>> topics = ALL.equals(group)
                ? Optional.of(List.of(ExperimentTopic.values()))
                : ExperimentTopic.findByArm(group).map(List::of);
        if (topics.isEmpty()) {
            return ResponseEntity.of(unknownGroup(group)).build();
        }
        return ResponseEntity.ok(service.start(topics.get()));
    }

    /** Lag, partições vazias, estabilização do group e tempo de drain de cada cenário. */
    @GetMapping("/status")
    public List<ArmStatusResponse> status() {
        return service.status();
    }

    private static ProblemDetail unknownGroup(String group) {
        String accepted = Stream.concat(Arrays.stream(ExperimentTopic.values()).map(ExperimentTopic::arm), Stream.of(ALL))
                .collect(Collectors.joining(", "));
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "group desconhecido: " + group + ". Valores aceitos: " + accepted);
    }
}
