package top.hxdbk.operator.processing.registry;

import com.alibaba.csp.sentinel.init.InitExecutor;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * 初始化 Sentinel 客户端通信端口。
 *
 * @author User-HuangX
 * @since 2026-05-25 16:01
 */
@Component
public class SentinelClientInitializer implements ApplicationRunner {

    @Override
    public void run(ApplicationArguments args) {
        InitExecutor.doInit();
    }
}
