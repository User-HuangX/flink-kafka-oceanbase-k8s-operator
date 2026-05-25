package top.hxdbk.operator.ingress.handler.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;

/**
 * 协议处理器抽象基类 — 定义协议嗅探与 Pipeline 编排的通用契约。
 * <p>
 * 子类（如 HttpProtocolHandler、MqttProtocolHandler、RawProtocolHandler）需实现：
 * <ul>
 *   <li>{@link #supports(ByteBuf)} — 根据首字节数据判断是否匹配本协议</li>
 *   <li>{@link #configure(ChannelPipeline)} — 往 Netty Pipeline 追加该协议专属的编解码 Handler</li>
 * </ul>
 * <p>
 * 在 ProtocolDispatchHandler.channelRead 中被调用，完成"嗅探 → 编排 → 自移除"的引导流程。
 */
public abstract class AbstractProtocolHandler extends SimpleChannelInboundHandler<Object> {

    protected AbstractProtocolHandler() {
        super(false);
    }

    public abstract boolean supports(ByteBuf inbound);

    public abstract void configure(ChannelPipeline pipeline);

    protected String remoteAddress(ChannelHandlerContext context) {
        return String.valueOf(context.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, Object message) {
        context.fireChannelRead(message);
    }
}
