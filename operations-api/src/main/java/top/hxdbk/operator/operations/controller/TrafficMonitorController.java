package top.hxdbk.operator.operations.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import top.hxdbk.operator.operations.monitor.TrafficMonitorService;
import top.hxdbk.operator.operations.monitor.TrafficSnapshotVO;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Exposes unified traffic monitoring endpoints for persisted pipeline flow.
 */
@RestController
public class TrafficMonitorController {

    private final TrafficMonitorService trafficMonitorService;

    public TrafficMonitorController(TrafficMonitorService trafficMonitorService) {
        this.trafficMonitorService = trafficMonitorService;
    }

    /**
     * Author: User-HuangX
     * Date: 2026-05-23 00:00
     * Purpose: Returns current traffic snapshot and estimated QPS for given window.
     */
    @GetMapping("/monitor/traffic")
    public TrafficSnapshotVO traffic(@RequestParam(defaultValue = "60") int windowSeconds) {
        return trafficMonitorService.snapshot(windowSeconds);
    }
}
