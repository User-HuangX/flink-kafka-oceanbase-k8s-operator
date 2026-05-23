package top.hxdbk.operator.ingress.handler.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;

/**
 * 通用协议处理抽象基类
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
