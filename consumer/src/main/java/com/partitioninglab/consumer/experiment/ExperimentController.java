package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.experiment.api.ArmStatusResponse;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/experiment")
@RequiredArgsConstructor
class ExperimentController {

    private final ExperimentService service;

    /** Liga os listeners e marca o início do drain. group: balanced, by-type-status ou both. */
    @PostMapping("/start")
    public List<ArmStatusResponse> start(@RequestParam(defaultValue = "both") String group) {
        List<ExperimentTopic> topics = "both".equals(group)
                ? List.of(ExperimentTopic.values())
                : List.of(ExperimentTopic.fromArm(group));
        return service.start(topics);
    }

    /** Lag, partições vazias, estabilização do group e tempo de drain de cada braço. */
    @GetMapping("/status")
    public List<ArmStatusResponse> status() {
        return service.status();
    }
}
