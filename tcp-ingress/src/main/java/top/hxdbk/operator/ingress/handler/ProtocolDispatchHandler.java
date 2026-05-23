package top.hxdbk.operator.ingress.handler;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import top.hxdbk.operator.ingress.handler.protocol.AbstractProtocolHandler;

import java.util.List;

/**
 * Netty Inbound Handler — 协议嗅探分发器（一次性引导 Handler）。
 * <p>
 * 每条 TCP 连接 Pipeline 初始只有此 Handler。首次收到数据时：
 * <ol>
 *   <li>遍历 {@link AbstractProtocolHandler} 列表，通过 {@code supports(buffer)} 嗅探协议</li>
 *   <li>调用匹配到的 Handler 的 {@code configure(pipeline)}，动态追加该协议专属的编解码 Handler</li>
 *   <li>将自己从 Pipeline 中移除，后续 I/O 直接走协议专用 Handler</li>
 * </ol>
 * 职责单一：嗅探 → 编排 → 自移除，不参与后续业务处理。
 */
public class ProtocolDispatchHandler extends ChannelInboundHandlerAdapter {

    /** 所有已注册的协议处理器（按 {@code @Order} 排序） */
    private final List<AbstractProtocolHandler> protocolHandlers;

    public ProtocolDispatchHandler(List<AbstractProtocolHandler> protocolHandlers) {
        this.protocolHandlers = protocolHandlers;
    }

    /**
     * 首次读数据时触发：嗅探协议 → 编排 Pipeline → 自移除 → 重新触发 channelRead。
     * 非 ByteBuf 消息直接透传下游。
     */
    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (!(message instanceof ByteBuf buffer)) {
            context.fireChannelRead(message);
            return;
        }
        // 1. 遍历已注册 Handler，找到能处理当前数据的协议
        AbstractProtocolHandler handler = detectHandler(buffer);
        // 2. 让该 Handler 往 Pipeline 追加协议专属编解码 Handler
        handler.configure(context.pipeline());
        // 3. 自己使命完成，从 Pipeline 移除
        context.pipeline().remove(this);
        // 4. 重新触发 channelRead，让新追加的 Handler 处理数据
        context.fireChannelRead(message);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable throwable) {
        context.close();
    }

    /**
     * 遍历已注册 Handler，调用 {@code supports(buffer)} 找出第一个匹配的协议处理器。
     * 若无匹配则抛异常（理论上不应发生，因为 RawProtocolHandler 始终兜底）。
     */
    private AbstractProtocolHandler detectHandler(ByteBuf buffer) {
        for (AbstractProtocolHandler handler : protocolHandlers) {
            if (handler.supports(buffer)) {
                return handler;
            }
        }
        throw new IllegalStateException("No protocol handler registered");
    }
}
