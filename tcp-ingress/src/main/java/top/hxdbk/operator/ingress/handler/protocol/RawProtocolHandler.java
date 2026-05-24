package top.hxdbk.operator.ingress.handler.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.netty.handler.codec.LineBasedFrameDecoder;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import java.nio.charset.StandardCharsets;

import org.springframework.core.annotation.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;

/**
 * RAW（兜底）协议处理器（最低优先级 Ordered.LOWEST_PRECEDENCE）。
 * <p>
 * 当 HTTP 和 MQTT 均无法识别时由它处理。{@code supports()} 始终返回 true，
 * Pipeline 追加简单的 StringDecoder / StringEncoder，
 * 将客户端的 UTF-8 字符串消息直接发往 Kafka raw topic。
 */
@Component
@Order()
public class RawProtocolHandler extends DefaultKafkaProtocolHandler {

    public RawProtocolHandler(KafkaTemplate<String, String> kafkaTemplate, TcpIngressProperties properties) {
        super(kafkaTemplate, properties);
    }

    /** 始终返回 true，作为兜底处理器 */
    @Override
    public boolean supports(ByteBuf inbound) {
        return true;
    }

    /**
     * 编排 RAW Pipeline：
     * 1. StringDecoder(UTF-8) — 字节 → 字符串
     * 2. StringEncoder(UTF-8) — 字符串 → 字节
     * 3. 业务 Handler — 收到字符串后发往 Kafka，并回 "OK\n"
     */
    @Override
    public void configure(ChannelPipeline pipeline) {
        pipeline.addLast(new LineBasedFrameDecoder(1024 * 1024));
        pipeline.addLast(new StringDecoder(StandardCharsets.UTF_8));
        pipeline.addLast(new StringEncoder(StandardCharsets.UTF_8));
        pipeline.addLast(new SimpleChannelInboundHandler<String>() {
            @Override
            protected void channelRead0(ChannelHandlerContext context, String message) {
                Entry entry = null;
                try {
                    entry = SphU.entry("tcp-ingress.raw.inbound");
                    kafkaTemplate.send(topic, remoteAddress(context), message);
                } catch (BlockException ignored) {
                    kafkaTemplate.send(topic, remoteAddress(context), message);
                } finally {
                    if (entry != null) {
                        entry.exit();
                    }
                }
                context.writeAndFlush("OK\n");
            }
        });
    }
}
