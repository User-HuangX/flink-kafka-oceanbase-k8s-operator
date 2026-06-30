# Fix: 批量参数回退 — 从 190K→50K 的回归修复

## 项目路径
/home/hx/Project/flink-kafka-oceanbase-k8s-operator

## 问题诊断
上次三 agent 并行优化导致 QPS 从 190K 暴跌到 50K。根因：

**数学错误**: 2500 连接默认值 × 80 QPS/conn = 每连接每 12.5ms 一条消息。所有批量参数都基于更高的 per-conn QPS 假设。

| 参数 | 之前 | 实际效果 |
|------|------|---------|
| FLUSH_BATCH=50 | 5 | 需 625ms 填满，全走 timeout |
| FLUSH_INTERVAL=10ms | 2ms | 每次只发 0.8 条消息 |
| BATCH_SIZE=100 | - | 10ms 攒 0.8 条，triggers timeout |
| Kafka linger=20ms | 10ms | 配合小批次更糟 |

## 要修改的文件 (全部都要改)

### 1. RawTcpLoadClient.java
路径: load-client/src/main/java/top/hxdbk/operator/load/client/RawTcpLoadClient.java

精确修改:
- `BUF_SIZE = 512 * 1024` → `BUF_SIZE = 256 * 1024`  (回退，512K 过大会延迟 flush)
- `FLUSH_BATCH = 50` → `FLUSH_BATCH = 8`  (8 条消息约 65 字节×8=520 字节，合理 TCP 分段)
- `FLUSH_INTERVAL_NS = 10_000_000` → `FLUSH_INTERVAL_NS = 1_000_000`  (1ms，保持低延迟)
- `connections = Math.max(1, envInt("LOAD_CONNECTIONS", 2500))` → `connections = Math.max(1, envInt("LOAD_CONNECTIONS", 8000))`  (更多连接 = 更低 per-conn QPS = 更好的批处理)
- 保留: reusableBuf, setReuseAddress, setSoLinger, setSendBufferSize 等 socket 优化
- 删除: `import java.nio.ByteBuffer` (不再使用，reusableBuf 替代了)

### 2. RawProtocolHandler.java
路径: tcp-ingress/src/main/java/top/hxdbk/operator/ingress/handler/protocol/RawProtocolHandler.java

精确修改:
- `BATCH_SIZE = 100` → `BATCH_SIZE = 20`  (20 条消息，合理批次)
- `BATCH_TIMEOUT_MS = 10` → `BATCH_TIMEOUT_MS = 5`  (5ms，快速发送)
- 线程池: core=POOL_SIZE*4(64), max=POOL_SIZE*8(128) → 回退到 core=POOL_SIZE*2(32), max=POOL_SIZE*4(64) (避免过多线程)
- 保留: StringDecoder 移除 (直接用 ByteBuf), 批量发送逻辑

### 3. application.properties
路径: tcp-ingress/src/main/resources/application.properties

精确修改:
- `spring.kafka.producer.linger-ms=20` → `spring.kafka.producer.linger-ms=5`  (5ms，更快的批次发送)
- `spring.kafka.producer.batch-size=2097152` → 保持 (2MB)
- `spring.kafka.producer.max-in-flight-requests-per-connection=1` → `spring.kafka.producer.max-in-flight-requests-per-connection=5` (恢复并发)

### 4. TcpIngressServer.java (不要改！)
上次的 Netty 线程调优和 buffer 增大保持不变（这些是好的改动）。

## 验证
修改全部三个文件后运行:
```
mvn clean compile -DskipTests
```
确保 BUILD SUCCESS。
