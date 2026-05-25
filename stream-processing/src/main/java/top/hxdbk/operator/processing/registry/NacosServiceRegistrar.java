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
        // 使用独立后台线程注册，不阻塞 Spring 主线程的 Bean 初始化流程
        // 因为此时 Nacos 服务可能尚未就绪（K8s 中服务间启动顺序不确定）
        Thread registerThread = new Thread(this::registerWithRetry, "nacos-register-stream-processing");
        // 设为守护线程：防止线程泄漏导致 JVM 无法退出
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
        // 循环条件: 应用正在运行 且 尚未注册成功
        while (running && !registered.get()) {
            try {
                // 延迟初始化 NamingService：只在首次循环时创建
                // 避免在 Spring 属性注入完成前就尝试连接
                if (namingService == null) {
                    Properties properties = new Properties();
                    properties.setProperty("serverAddr", serverAddr);
                    properties.setProperty("namespace", namespace);
                    namingService = NacosFactory.createNamingService(properties);
                }
                // 构造临时实例信息：IP + 端口，ephemeral=true 表示由心跳保活
                Instance instance = new Instance();
                instance.setIp(ip);
                instance.setPort(port);
                // 临时实例: Nacos 通过客户端心跳维持健康状态，实例退出后自动摘除
                instance.setEphemeral(true);
                instance.setHealthy(true);
                namingService.registerInstance(serviceName, instance);
                // 注册成功: 设置标志位，下次循环条件不满足自动退出
                registered.set(true);
                log.info("Nacos service registered: {} {}:{}", serviceName, ip, port);
                return;
            } catch (Exception exception) {
                // 注册失败（网络不通/Nacos 未就绪）：记录警告并等待后重试
                log.warn("Nacos register retry for {} failed: {}", serviceName, exception.getMessage());
                try {
                    Thread.sleep(RETRY_INTERVAL_MS);
                } catch (InterruptedException interruptedException) {
                    // 收到中断信号（应用关闭）：恢复中断状态并退出循环
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * 应用关闭时优雅注销：
     * 1. 如果曾注册成功，向 Nacos 发送 deregister 请求，避免 Nacos 残留僵尸实例
     * 2. 关闭 NamingService 客户端连接，释放线程池资源
     */
    @PreDestroy
    public void deregister() {
        // 通知后台重试线程不再重试（虽然 @PreDestroy 时线程已几乎不会执行）
        running = false;
        if (namingService == null) {
            // 从未创建 NamingService（可能是注册尚未开始就关闭），无需清理
            return;
        }
        try {
            if (registered.get()) {
                // 主动摘除本实例，使 Nacos 立即更新服务列表，下游消费者快速感知
                namingService.deregisterInstance(serviceName, ip, port);
            }
            // 关闭 NamingService 客户端（释放 HTTP/gRPC 连接和内部线程池）
            namingService.shutDown();
        } catch (Exception ignored) {
            // 关闭阶段异常忽略，不影响 Spring 正常退出流程
        }
    }
}
