package top.hxdbk.operator.ingress.handler.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;
import org.springframework.core.annotation.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;

/**
 * HTTP 协议处理器（优先级 10）。
 * <p>
 * 识别逻辑：检查数据前 8 字节是否以标准 HTTP 方法名（GET/POST 等）开头。
 * Pipeline 编排：追加 {@link HttpServerCodec}（HTTP 编解码）+ {@link HttpObjectAggregator}（消息聚合）
 * + 业务 Handler（提取 body 发 Kafka，返回 "OK" 响应后关闭连接）。
 */
@Component
@Order(10)
public class HttpProtocolHandler extends DefaultKafkaProtocolHandler {

    /** HTTP 消息最大长度限制（1 MB） */
    private static final int MAX_HTTP_CONTENT_LENGTH = 1024 * 1024;

    /** 固定响应体 "OK\n" */
    private static final byte[] RESPONSE_BODY = "OK\n".getBytes(StandardCharsets.UTF_8);

    /** 标准 HTTP 方法集合，用于协议嗅探 */
    private static final Set<String> HTTP_METHODS = Set.of(
            "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT"
    );

    public HttpProtocolHandler(KafkaTemplate<String, String> kafkaTemplate, TcpIngressProperties properties) {
        super(kafkaTemplate, properties);
    }

    /**
     * 读取前 min(8, readableBytes) 字节转大写 ASCII，
     * 判断是否以 HTTP 方法开头。
     */
    @Override
    public boolean supports(ByteBuf inbound) {
        int readableBytes = Math.min(inbound.readableBytes(), 8);
        byte[] bytes = new byte[readableBytes];
        inbound.getBytes(inbound.readerIndex(), bytes);
        String prefix = new String(bytes, StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
        for (String method : HTTP_METHODS) {
            if (prefix.startsWith(method)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 编排 HTTP Pipeline：
     * 1. HttpServerCodec — HTTP 请求/响应编解码
     * 2. HttpObjectAggregator — 将 HttpMessage + HttpContent 聚合成 FullHttpRequest
     * 3. 业务 Handler — 提取 body → Kafka，回 "OK" → 关闭连接
     */
    @Override
    public void configure(ChannelPipeline pipeline) {
        pipeline.addLast(new HttpServerCodec());
        pipeline.addLast(new HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH));
        pipeline.addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
            @Override
            protected void channelRead0(ChannelHandlerContext context, FullHttpRequest request) {
                ByteBuf content = request.content();
                String payload = content.toString(StandardCharsets.UTF_8);
                Entry entry = null;
                try {
                    entry = SphU.entry("tcp-ingress.http.inbound");
                    kafkaTemplate.send(topic, remoteAddress(context), payload);
                } catch (BlockException ignored) {
                    kafkaTemplate.send(topic, remoteAddress(context), payload);
                } finally {
                    if (entry != null) {
                        entry.exit();
                    }
                }

                boolean keepAlive = HttpUtil.isKeepAlive(request);
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1,
                        HttpResponseStatus.OK,
                        Unpooled.wrappedBuffer(RESPONSE_BODY)
                );
                response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, RESPONSE_BODY.length);
                if (keepAlive) {
                    response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                }
                context.writeAndFlush(response);
                if (!keepAlive) {
                    context.close();
                }
            }
        });
    }
}
