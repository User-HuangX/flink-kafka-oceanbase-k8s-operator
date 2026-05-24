package top.hxdbk.operator.ingress.handler.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnAckVariableHeader;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import org.springframework.core.annotation.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;

/**
 * MQTT 协议处理器（优先级 20）。
 * <p>
 * 识别逻辑：解析 MQTT 固定头 → 控制包类型为 CONNECT(1) → 校验剩余长度 → 读取协议名是否为 "MQTT" / "MQIsdp"。
 * Pipeline 编排：追加 {@link MqttDecoder} + {@link MqttEncoder} + 业务 Handler，支持 CONNECT / SUBSCRIBE / PUBLISH 三种报文应答。
 * PUBLISH 消息的 payload 会发送到 Kafka raw topic。
 */
@Component
@Order(20)
public class MqttProtocolHandler extends DefaultKafkaProtocolHandler {

    public MqttProtocolHandler(KafkaTemplate<String, String> kafkaTemplate, TcpIngressProperties properties) {
        super(kafkaTemplate, properties);
    }

    /**
     * 解析 MQTT CONNECT 报文协议名段：
     * 固定头高 4 位 == 1（CONNECT）且可读字节 >= 8
     * → 解码剩余长度
     * → 读取协议长度 + 协议名称，判为 "MQTT" 或 "MQIsdp"。
     */
    @Override
    public boolean supports(ByteBuf inbound) {
        int start = inbound.readerIndex();
        int first = inbound.getUnsignedByte(start);
        int controlType = first >> 4;
        if (controlType != 1 || inbound.readableBytes() < 8) {
            return false;
        }

        int multiplier = 1;
        int consumed = 0;
        int remainingLength = 0;
        int index = start + 1;
        while (consumed < 4 && index < start + inbound.readableBytes()) {
            int encoded = inbound.getUnsignedByte(index++);
            consumed++;
            remainingLength += (encoded & 127) * multiplier;
            if ((encoded & 128) == 0) {
                break;
            }
            multiplier *= 128;
        }
        if (consumed == 4 && (inbound.getUnsignedByte(index - 1) & 128) != 0) {
            return false;
        }
        if (remainingLength < 6 || index + 6 > start + inbound.readableBytes()) {
            return false;
        }

        int protocolLengthMsb = inbound.getUnsignedByte(index);
        int protocolLengthLsb = inbound.getUnsignedByte(index + 1);
        int protocolLength = (protocolLengthMsb << 8) | protocolLengthLsb;
        if (protocolLength != 4 && protocolLength != 6) {
            return false;
        }

        String protocolName = inbound.toString(index + 2, protocolLength, StandardCharsets.US_ASCII);
        return "MQTT".equals(protocolName) || "MQIsdp".equals(protocolName);
    }

    /**
     * 编排 MQTT Pipeline：
     * 1. MqttDecoder — MQTT 报文解码
     * 2. MqttEncoder.INSTANCE — MQTT 报文编码（单例）
     * 3. 业务 Handler — 处理 CONNECT（回 CONNACK）/ SUBSCRIBE（回 SUBACK）/ PUBLISH（body → Kafka）
     */
    @Override
    public void configure(ChannelPipeline pipeline) {
        pipeline.addLast(new MqttDecoder());
        pipeline.addLast(MqttEncoder.INSTANCE);
        pipeline.addLast(new SimpleChannelInboundHandler<MqttMessage>() {
            @Override
            protected void channelRead0(ChannelHandlerContext context, MqttMessage message) {
                if (message.fixedHeader() == null) {
                    return;
                }
                MqttMessageType messageType = message.fixedHeader().messageType();
                switch (messageType) {
                    case CONNECT -> {
                        MqttConnAckMessage ack = new MqttConnAckMessage(
                                new MqttFixedHeader(MqttMessageType.CONNACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
                                new MqttConnAckVariableHeader(MqttConnectReturnCode.CONNECTION_ACCEPTED, false)
                        );
                        context.writeAndFlush(ack);
                    }
                    case SUBSCRIBE -> {
                        if (message instanceof MqttSubscribeMessage subscribeMessage) {
                            int size = subscribeMessage.payload().topicSubscriptions().size();
                            MqttQoS[] grantedQosLevels = new MqttQoS[size];
                            Arrays.fill(grantedQosLevels, MqttQoS.AT_LEAST_ONCE);
                            MqttSubAckMessage subAck = MqttMessageBuilders.subAck()
                                    .packetId(subscribeMessage.variableHeader().messageId())
                                    .addGrantedQoses(grantedQosLevels)
                                    .build();
                            context.writeAndFlush(subAck);
                        }
                    }
                    case PUBLISH -> {
                        if (message instanceof MqttPublishMessage publishMessage) {
                            ByteBuf payload = publishMessage.payload();
                            String content = payload.toString(StandardCharsets.UTF_8);
                            Entry entry = null;
                            try {
                                entry = SphU.entry("tcp-ingress.mqtt.inbound");
                                kafkaTemplate.send(topic, remoteAddress(context), content);
                            } catch (BlockException ignored) {
                                kafkaTemplate.send(topic, remoteAddress(context), content);
                            } finally {
                                if (entry != null) {
                                    entry.exit();
                                }
                            }
                        }
                    }
                }
            }
        });
    }
}
