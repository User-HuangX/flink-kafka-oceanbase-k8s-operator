package top.hxdbk.operator.load.client;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public class RawTcpLoadClient {

    public static void main(String[] args) throws InterruptedException {
        String host = env("LOAD_HOST", "192.168.49.2");
        int port = envInt("LOAD_PORT", 30900);
        int totalQps = envInt("LOAD_QPS", 50000);
        int connections = Math.max(1, envInt("LOAD_CONNECTIONS", 20));
        int payloadBytes = Math.max(1, envInt("LOAD_PAYLOAD_BYTES", 64));
        int connectTimeoutMs = Math.max(200, envInt("LOAD_CONNECT_TIMEOUT_MS", 3000));

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong sentTotal = new AtomicLong();
        AtomicLong errorTotal = new AtomicLong();
        String runId = "raw-load-" + Instant.now().toEpochMilli();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            System.out.println("\n停止发送，正在退出...");
        }));

        System.out.println("启动 RAW 压测客户端");
        System.out.println("目标: " + host + ":" + port);
        System.out.println("总 QPS: " + totalQps + ", 连接数: " + connections + ", payload bytes: " + payloadBytes);
        System.out.println("批次ID: " + runId);
        System.out.println("按 Ctrl+C 手动停止。\n");

        List<Thread> workers = new ArrayList<>();
        int baseQps = totalQps / connections;
        int remainder = totalQps % connections;
        for (int i = 0; i < connections; i++) {
            int workerQps = baseQps + (i < remainder ? 1 : 0);
            Thread worker = new Thread(
                    new Worker(host, port, workerQps, payloadBytes, connectTimeoutMs, runId, i, running, sentTotal, errorTotal),
                    "raw-load-worker-" + i
            );
            worker.setDaemon(true);
            workers.add(worker);
            worker.start();
        }

        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor();
        reporter.scheduleAtFixedRate(new Reporter(sentTotal, errorTotal), 1, 1, TimeUnit.SECONDS);

        while (running.get()) {
            Thread.sleep(200);
        }
        reporter.shutdownNow();
        for (Thread worker : workers) {
            worker.join(2000);
        }
        System.out.println("发送总数: " + sentTotal.get() + ", 错误总数: " + errorTotal.get());
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }

    private static int envInt(String name, int defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Integer.parseInt(value.trim());
    }

    private record Reporter(AtomicLong sent, AtomicLong errors) implements Runnable {
        private static long lastSent;
        private static long lastErrors;

        @Override
        public void run() {
            long nowSent = sent.get();
            long nowErrors = errors.get();
            long deltaSent = nowSent - lastSent;
            long deltaErrors = nowErrors - lastErrors;
            lastSent = nowSent;
            lastErrors = nowErrors;
            System.out.println("当前发送QPS=" + deltaSent + ", 当前错误QPS=" + deltaErrors + ", 累计发送=" + nowSent);
        }
    }

    private record Worker(
            String host,
            int port,
            int qps,
            int payloadBytes,
            int connectTimeoutMs,
            String runId,
            int workerId,
            AtomicBoolean running,
            AtomicLong sentTotal,
            AtomicLong errorTotal
    ) implements Runnable {

        @Override
        public void run() {
            if (qps <= 0) {
                return;
            }
            long intervalNanos = Math.max(1, 1_000_000_000L / qps);
            long sequence = 0L;
            Socket socket = null;
            BufferedOutputStream out = null;
            while (running.get()) {
                long started = System.nanoTime();
                try {
                    if (socket == null || socket.isClosed() || !socket.isConnected()) {
                        socket = new Socket();
                        socket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
                        socket.setTcpNoDelay(true);
                        out = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
                    }
                    String msg = buildMessage(runId, workerId, sequence++, payloadBytes);
                    out.write(msg.getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    sentTotal.incrementAndGet();
                } catch (Exception ex) {
                    errorTotal.incrementAndGet();
                    closeQuietly(out, socket);
                    out = null;
                    socket = null;
                }
                long elapsed = System.nanoTime() - started;
                long waitNanos = intervalNanos - elapsed;
                if (waitNanos > 0) {
                    LockSupport.parkNanos(waitNanos);
                }
            }
            closeQuietly(out, socket);
        }

        private static String buildMessage(String runId, int workerId, long sequence, int payloadBytes) {
            String prefix = runId + "-w" + workerId + "-" + sequence + "-";
            int fillerLen = Math.max(0, payloadBytes - prefix.length() - 1);
            StringBuilder builder = new StringBuilder(prefix.length() + fillerLen + 1);
            builder.append(prefix);
            for (int i = 0; i < fillerLen; i++) {
                builder.append((char) ('a' + (i % 26)));
            }
            builder.append('\n');
            return builder.toString();
        }

        private static void closeQuietly(BufferedOutputStream out, Socket socket) {
            if (out != null) {
                try {
                    out.close();
                } catch (IOException ignored) {
                }
            }
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }
}
