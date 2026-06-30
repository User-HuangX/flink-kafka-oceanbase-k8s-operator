package top.hxdbk.operator.ingress.gateway;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.socket.SocketChannel;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;
import top.hxdbk.operator.ingress.handler.protocol.AbstractProtocolHandler;
import top.hxdbk.operator.ingress.handler.ProtocolDispatchHandler;

import java.util.List;

/**
 * Netty TCP 服务器组件，作为整个数据管道的入口层。
 * 负责在 Spring 应用启动完成后绑定指定端口，接收外部原始 TCP 连接，
 * 将收到的每条连接经由 Netty Pipeline 中的 ProtocolDispatchHandler
 * 进行协议嗅探（HTTP / MQTT / RAW），再由对应的协议处理器
 * 将数据发布到 Kafka 的 raw topic，供 stream-processing 模块消费。
 * <p>
 * 数据路径：TCP 客户端 -> TcpIngressServer -> ProtocolDispatchHandler -> Kafka raw topic
 *
 * @author User-HuangX
 * @since 2026-05-23
 */
@Component
public class TcpIngressServer {

    private static final Logger log = LoggerFactory.getLogger(TcpIngressServer.class);

    /** TCP 服务配置（绑定主机、端口、目标 topic 等） */
    private final TcpIngressProperties properties;

    /** 所有已注册的协议处理器（用于将数据写入 Kafka 不同 topic） */
    private final List<AbstractProtocolHandler> protocolHandlers;

    /** Boss 线程组：负责接收新连接 */
    private EventLoopGroup bossGroup;

    /** Worker 线程组：负责处理已建立连接的 I/O 事件 */
    private EventLoopGroup workerGroup;

    /** 绑定端口的异步结果，用于后续优雅关闭 */
    private ChannelFuture channelFuture;

    public TcpIngressServer(TcpIngressProperties properties, List<AbstractProtocolHandler> protocolHandlers) {
        this.properties = properties;
        this.protocolHandlers = protocolHandlers;
    }

    /**
     * 在 Spring 容器启动完成后启动 Netty TCP 服务器。
     * 创建 NIO 事件循环组，配置 ServerBootstrap，绑定 host:port 并阻塞等待绑定完成。
     * 每个新连接建立时，在 Pipeline 末尾添加 ProtocolDispatchHandler
     * 用于协议嗅探和数据分发。
     */
    @EventListener(ApplicationReadyEvent.class)
    public void start() throws InterruptedException {
        // Epoll boss 线程组，负责 accept 新连接
        int cores = Runtime.getRuntime().availableProcessors();
        bossGroup = new EpollEventLoopGroup(Math.max(1, cores));
        // Worker 线程组，负责读写 I/O
        workerGroup = new EpollEventLoopGroup(Math.max(2, cores));
        ServerBootstrap bootstrap = new ServerBootstrap()
                // 关联 boss/worker 线程组
                .group(bossGroup, workerGroup)
                // 使用 Epoll 服务端 SocketChannel
                .channel(EpollServerSocketChannel.class)
                // 设置 TCP accept 队列最大长度
                .option(ChannelOption.SO_BACKLOG, 16384)
                .option(ChannelOption.SO_RCVBUF, 256 * 1024)
                // 启用 TCP keepalive 探测和优化
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_RCVBUF, 256 * 1024)
                .childOption(ChannelOption.SO_SNDBUF, 256 * 1024)
                // 每个新连接初始化时添加协议分发处理器到 Netty Pipeline
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new ProtocolDispatchHandler(protocolHandlers));
                    }
                });
        // 同步阻塞直到端口绑定成功
        channelFuture = bootstrap.bind(properties.host(), properties.port()).sync();
        log.info("TCP 入口服务已启动，监听 {}:{}，数据发布至 topic: {}",
                properties.host(), properties.port(), properties.rawTopic());
    }

    /**
     * Spring 容器销毁前释放 Netty 资源。
     * 先关闭服务端 Channel，再依次关闭 boss 和 worker 线程组。
     */
    @PreDestroy
    public void stop() {
        // 关闭监听 Channel，停止接受新连接
        if (channelFuture != null) {
            channelFuture.channel().close();
        }
        // 关闭 boss 线程组
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        // 关闭 worker 线程组
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
    }
}
