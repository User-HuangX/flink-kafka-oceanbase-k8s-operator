package top.hxdbk.operator.processing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

@SpringBootApplication
@EnableConfigurationProperties(StreamProcessingProperties.class)
public class StreamProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamProcessingApplication.class, args);
    }
}
