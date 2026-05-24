package top.hxdbk.operator.processing.registry;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class NacosServiceRegistrar {

    private static final Logger log = LoggerFactory.getLogger(NacosServiceRegistrar.class);

    @Value("${app.nacos.server-addr}")
    private String serverAddr;
    @Value("${app.nacos.namespace}")
    private String namespace;
    @Value("${app.nacos.service-name}")
    private String serviceName;
    @Value("${app.nacos.ip}")
    private String ip;
    @Value("${app.nacos.port}")
    private int port;

    private NamingService namingService;
    private final AtomicBoolean registered = new AtomicBoolean(false);
    private volatile boolean running = true;

    @PostConstruct
    public void register() {
        Thread registerThread = new Thread(this::registerWithRetry, "nacos-register-stream-processing");
        registerThread.setDaemon(true);
        registerThread.start();
    }

    private void registerWithRetry() {
        while (running && !registered.get()) {
            try {
                if (namingService == null) {
                    Properties properties = new Properties();
                    properties.setProperty("serverAddr", serverAddr);
                    properties.setProperty("namespace", namespace);
                    namingService = NacosFactory.createNamingService(properties);
                }
                Instance instance = new Instance();
                instance.setIp(ip);
                instance.setPort(port);
                instance.setEphemeral(true);
                instance.setHealthy(true);
                namingService.registerInstance(serviceName, instance);
                registered.set(true);
                log.info("Nacos service registered: {} {}:{}", serviceName, ip, port);
                return;
            } catch (Exception exception) {
                log.warn("Nacos register retry for {} failed: {}", serviceName, exception.getMessage());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @PreDestroy
    public void deregister() {
        running = false;
        if (namingService == null) {
            return;
        }
        try {
            if (registered.get()) {
                namingService.deregisterInstance(serviceName, ip, port);
            }
            namingService.shutDown();
        } catch (Exception ignored) {
        }
    }
}
