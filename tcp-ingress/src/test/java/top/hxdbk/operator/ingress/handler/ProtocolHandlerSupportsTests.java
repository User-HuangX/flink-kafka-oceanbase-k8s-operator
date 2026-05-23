package top.hxdbk.operator.ingress.handler;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaTemplate;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;
import top.hxdbk.operator.ingress.handler.protocol.HttpProtocolHandler;
import top.hxdbk.operator.ingress.handler.protocol.MqttProtocolHandler;

class ProtocolHandlerSupportsTests {

    private final KafkaTemplate<String, String> kafkaTemplate = Mockito.mock(KafkaTemplate.class);
    private final TcpIngressProperties properties = new TcpIngressProperties("0.0.0.0", 9000, "remote-raw-data");

    @Test
    void shouldDetectHttpByMethodPrefix() {
        HttpProtocolHandler handler = new HttpProtocolHandler(kafkaTemplate, properties);
        ByteBuf buffer = Unpooled.copiedBuffer("POST /ingress HTTP/1.1\r\n", StandardCharsets.US_ASCII);
        Assertions.assertTrue(handler.supports(buffer));
    }

    @Test
    void shouldDetectMqttConnectPacket() {
        MqttProtocolHandler handler = new MqttProtocolHandler(kafkaTemplate, properties);
        ByteBuf buffer = Unpooled.wrappedBuffer(new byte[]{
                0x10, 0x0C, 0x00, 0x04, 0x4D, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3C, 0x00, 0x00
        });
        Assertions.assertTrue(handler.supports(buffer));
    }

    @Test
    void shouldNotDetectMqttForPlainText() {
        MqttProtocolHandler handler = new MqttProtocolHandler(kafkaTemplate, properties);
        ByteBuf buffer = Unpooled.copiedBuffer("plain-text-message", StandardCharsets.UTF_8);
        Assertions.assertFalse(handler.supports(buffer));
    }
}
