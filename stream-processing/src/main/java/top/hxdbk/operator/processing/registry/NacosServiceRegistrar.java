package top.hxdbk.operator.processing.registry;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Properties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class NacosServiceRegistrar {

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

    @PostConstruct
    public void register() throws NacosException {
        Properties properties = new Properties();
        properties.setProperty("serverAddr", serverAddr);
        properties.setProperty("namespace", namespace);
        namingService = NacosFactory.createNamingService(properties);

        Instance instance = new Instance();
        instance.setIp(ip);
        instance.setPort(port);
        instance.setEphemeral(true);
        instance.setHealthy(true);
        namingService.registerInstance(serviceName, instance);
    }

    @PreDestroy
    public void deregister() {
        if (namingService == null) {
            return;
        }
        try {
            namingService.deregisterInstance(serviceName, ip, port);
            namingService.shutDown();
        } catch (Exception ignored) {
        }
    }
}
