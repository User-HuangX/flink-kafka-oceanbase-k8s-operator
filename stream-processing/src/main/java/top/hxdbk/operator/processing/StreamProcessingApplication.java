package top.hxdbk.operator.processing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.kafka.annotation.EnableKafka;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

@EnableKafka
@SpringBootApplication
@EnableConfigurationProperties(StreamProcessingProperties.class)
public class StreamProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamProcessingApplication.class, args);
    }
}
