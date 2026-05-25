package top.hxdbk.operator.processing.chain.process;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class SnowflakeWorkerIdResolverTests {

    @Test
    void shouldUseConfiguredWorkerIdWhenProvided() {
        Assertions.assertEquals(7L, SnowflakeWorkerIdResolver.resolve(7L, "10.244.0.20"));
    }

    @Test
    void shouldDeriveWorkerIdFromPodIpWhenConfiguredValueIsNegative() {
        Assertions.assertEquals(20L, SnowflakeWorkerIdResolver.resolve(-1L, "10.244.0.20"));
    }

    @Test
    void shouldKeepWorkerIdWithinHutoolSnowflakeRange() {
        Assertions.assertEquals(8L, SnowflakeWorkerIdResolver.resolve(-1L, "10.244.0.40"));
    }
}
