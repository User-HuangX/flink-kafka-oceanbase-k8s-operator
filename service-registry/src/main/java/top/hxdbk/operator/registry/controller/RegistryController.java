package top.hxdbk.operator.registry.controller;

import java.time.Instant;
import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class RegistryController {

    @GetMapping("/registry/services")
    public RegistrySnapshot services() {
        return new RegistrySnapshot(List.of(
                new ServiceRegistration("tcp-ingress", "remote-data-ingress"),
                new ServiceRegistration("kafka-boundary", "topic-boundary"),
                new ServiceRegistration("stream-processing", "stream-processor"),
                new ServiceRegistration("oceanbase-sink", "persistence-sink"),
                new ServiceRegistration("operations-api", "ops-api")
        ), Instant.now());
    }

    public record RegistrySnapshot(List<ServiceRegistration> services, Instant observedAt) {
    }

    public record ServiceRegistration(String name, String role) {
    }
}
