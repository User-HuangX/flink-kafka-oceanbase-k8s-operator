package top.hxdbk.operator.operations.controller;

import java.time.Instant;
import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OperationsController {

    @GetMapping("/overview")
    public Overview overview() {
        return new Overview(List.of(
                "service-registry",
                "tcp-ingress",
                "kafka-boundary",
                "stream-processing",
                "oceanbase-sink"
        ), Instant.now());
    }

    public record Overview(List<String> services, Instant observedAt) {
    }
}
