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

/**
 * Nacos 服务注册器 — 在 Spring 启动后自动将当前实例注册到 Nacos 服务发现中心。
 * <p>
 * 注册行为：
 * <ul>
 *   <li>使用 {@code @PostConstruct} 在 Bean 初始化后以独立守护线程发起注册</li>
 *   <li>若注册失败（如 Nacos 尚未就绪），每隔 2 秒自动重试，直到成功</li>
 *   <li>注册模式为临时实例（{@code ephemeral=true}），Nacos 会通过心跳检测健康状态</li>
 *   <li>使用 {@code @PreDestroy} 在应用关闭时优雅注销并关闭 NamingService</li>
 * </ul>
 * <p>
 * 配置项（通过 {@code @Value} 从 {@code application.properties} 注入）：
 * <ul>
 *   <li>{@code app.nacos.server-addr} — Nacos 服务地址（默认 127.0.0.1:8848）</li>
 *   <li>{@code app.nacos.namespace}   — Nacos 命名空间（默认 public）</li>
 *   <li>{@code app.nacos.service-name} — 注册的服务名（默认 stream-processing）</li>
 *   <li>{@code app.nacos.ip}  — 当前实例的 IP（默认 127.0.0.1，K8s 中应设为 Pod IP）</li>
 *   <li>{@code app.nacos.port} — 当前实例的端口（默认 8082）</li>
 * </ul>
 */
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

    /** Nacos NamingService 客户端实例（延迟初始化） */
    private NamingService namingService;
    /** 是否已注册成功 */
    private final AtomicBoolean registered = new AtomicBoolean(false);
    /** 应用运行标志，用于在 @PreDestroy 时停止重试循环 */
    private volatile boolean running = true;

    /** 注册重试间隔（毫秒） */
    private static final long RETRY_INTERVAL_MS = 2000;

    @PostConstruct
    public void register() {
        Thread registerThread = new Thread(this::registerWithRetry, "nacos-register-stream-processing");
        registerThread.setDaemon(true);
        registerThread.start();
    }

    /**
     * 带重试的注册循环：
     * 1. 创建 NamingService 客户端（若未创建）
     * 2. 构造临时实例（ephemeral=true），注册到 Nacos
     * 3. 失败则等待 2 秒后重试，直到成功或应用关闭
     */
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
                    Thread.sleep(RETRY_INTERVAL_MS);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * 应用关闭时优雅注销：
     * 1. 如果曾注册成功，向 Nacos 发送 deregister 请求
     * 2. 关闭 NamingService 客户端连接
     */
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
