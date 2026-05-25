package top.hxdbk.operator.processing.chain.process;

/**
 * 解析 Hutool Snowflake workerId。
 *
 * @author User-HuangX
 * @since 2026-05-25 16:10
 */
final class SnowflakeWorkerIdResolver {

    private static final long MAX_WORKER_ID = 31L;

    private SnowflakeWorkerIdResolver() {
    }

    static long resolve(long configuredWorkerId, String podIp) {
        if (configuredWorkerId >= 0) {
            return configuredWorkerId & MAX_WORKER_ID;
        }
        if (podIp != null && !podIp.isBlank()) {
            int lastDot = podIp.lastIndexOf('.');
            String value = lastDot >= 0 ? podIp.substring(lastDot + 1) : podIp;
            try {
                return Long.parseLong(value) & MAX_WORKER_ID;
            } catch (NumberFormatException ignored) {
                return Math.abs(podIp.hashCode()) & MAX_WORKER_ID;
            }
        }
        return 1L;
    }
}
