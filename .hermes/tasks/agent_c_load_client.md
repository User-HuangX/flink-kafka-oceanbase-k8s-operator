# Agent C: RawTcpLoadClient 客户端优化

## 项目路径
/home/hx/Project/flink-kafka-oceanbase-k8s-operator

## 目标
优化压测客户端以突破 190,878 → 200,000 QPS 的最后瓶颈 (差 9,122 QPS)

## 背景
- 当前峰值 190,878 QPS，瓶颈是单节点 Kafka Broker Producer Buffer
- 客户端优化可以减轻服务端压力：更大的批次 → 更少的 TCP 分段 → 更少的 Netty channelRead 触发 → 更少的 Kafka send 调用

## 当前实现 (Read first!)
文件: load-client/src/main/java/top/hxdbk/operator/load/client/RawTcpLoadClient.java

```java
private static final int BUF_SIZE = 256 * 1024;       // 256KB 输出缓冲
private static final int FLUSH_BATCH = 5;             // 每 5 条 flush
private static final long FLUSH_INTERVAL_NS = 2_000_000; // 或每 2ms flush
```

默认配置:
- LOAD_CONNECTIONS=5000 (但 deploy 只用 2000?)
- LOAD_PAYLOAD_BYTES=64
- LOAD_QPS=50000 (但用户目标 200K)

每个连接: `qps = totalQps / connections`, 每条消息间隔 `1_000_000_000L / qps` 纳秒

## 要做的优化

### 1. 【关键】增大 FLUSH_BATCH 和 FLUSH_INTERVAL
- FLUSH_BATCH: 5 → 50 或 100（更大的批处理 → 更少的系统调用）
- FLUSH_INTERVAL_NS: 2ms → 5ms 或 10ms（允许更大的批次积累）
- 更大的批次意味着每个 TCP segment 携带更多消息，减少 Netty 端 channelRead 触发次数

### 2. 优化 Socket 选项
- 已设置 setTcpNoDelay(true) ✓
- 可添加 setSoLinger 控制关闭行为
- 可尝试更大的 SO_SNDBUF

### 3. 优化连接数 vs 每连接 QPS
- 当前 5000 连接，200K/5000 = 40 QPS/连接
- 减少连接数到 2000-3000，每连接 QPS 提升到 66-100
- 更少的连接 = 更少的 Netty channel/socket 开销
- 但每连接 QPS 更高 = 每连接批处理更有效
- 建议: LOAD_CONNECTIONS 默认改为 2000-3000

### 4. 减少 per-message 内存分配
- 当前每条消息: ByteBuffer.allocate(prefix.length + fillerLen + 1)
- 可以预分配一个 buffer，每次覆盖写入（减少 GC 压力）
- 或者使用 reusable byte[] array

### 5. 文件范围
- 只修改: load-client/src/main/java/top/hxdbk/operator/load/client/RawTcpLoadClient.java
- 不要修改 RawProtocolHandler.java (Agent A)
- 不要修改 TcpIngressServer.java 或 application.properties (Agent B)

## 验证
修改完成后运行: mvn -pl load-client -am -DskipTests compile
