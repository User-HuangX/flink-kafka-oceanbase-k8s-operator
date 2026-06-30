# Agent B: TcpIngressServer + Kafka 配置系统调优

## 项目路径
/home/hx/Project/flink-kafka-oceanbase-k8s-operator

## 目标
调优 Netty 和 Kafka 配置以突破 190,878 → 200,000 QPS 的最后瓶颈 (差 9,122 QPS)

## 背景
- 当前峰值 190,878 QPS
- 瓶颈是单节点 Kafka Broker Producer Buffer 被 128 条写入通道打满
- 需要从服务端优化 Netty 线程模型和 Kafka producer 配置

## 当前配置

### Netty (TcpIngressServer.java)
```java
int cores = Runtime.getRuntime().availableProcessors();
bossGroup = new EpollEventLoopGroup(Math.max(2, cores));
workerGroup = new EpollEventLoopGroup(Math.max(4, cores * 2));
// SO_BACKLOG=16384, SO_RCVBUF=256K(server)/128K(child), SO_SNDBUF=128K, TCP_NODELAY=true
```

### Kafka Producer (application.properties)
```properties
spring.kafka.producer.acks=1
spring.kafka.producer.linger-ms=10
spring.kafka.producer.batch-size=1048576
spring.kafka.producer.compression-type=lz4
spring.kafka.producer.max-in-flight-requests-per-connection=5
spring.kafka.producer.buffer-memory=536870912
```

## 要做的优化

### 1. Netty Worker 线程数调优
- 当前 worker=cores*2, 在 8 副本部署下可能过多
- 对纯 I/O 密集型（接收 TCP → 转发 Kafka），worker 线程不需要太多
- 建议: workerGroup = cores 或 cores（降低上下文切换开销）
- 但 bossGroup 保持 = cores（接收连接需要足够线程）

实际上对于高吞吐场景：每个 worker 线程处理多个 channel 的 I/O。过少会瓶颈，过多会增加上下文切换。保持 cores*2 是合理的。但可以尝试:
- bossGroup: Math.max(1, cores) → 减少 boss 线程数（接收连接不需要太多线程）
- workerGroup: Math.max(2, cores) → 略微减少 worker 线程

### 2. SO_RCVBUF / SO_SNDBUF 调优
- child SO_RCVBUF 从 128K → 256K 或 512K
- child SO_SNDBUF 从 128K → 256K
- 更大的接收缓冲在高吞吐下减少 TCP 窗口限制

### 3. Kafka Producer 进一步优化
- `linger.ms`: 10 → 5（更快批量发送，减少单条消息延迟但增加批次频率）
  或 10 → 20（更大批次，减少 Kafka 调用次数但增加延迟）
  对于压测场景，选 20（减少调用次数更重要）
- `batch.size`: 1048576 (1MB) → 保持或增到 2097152 (2MB)
- `buffer.memory`: 536870912 (512MB) → 保持
- `max.in.flight.requests.per.connection`: 5 → 1（减少重排序开销，acks=1 时无所谓）
  或 5 → 10（更多并行请求）
- 添加 `spring.kafka.producer.properties.max.block.ms=60000`（防止 buffer full 时阻塞）

### 4. 文件范围
- 只修改: tcp-ingress/src/main/java/top/hxdbk/operator/ingress/gateway/TcpIngressServer.java
- 只修改: tcp-ingress/src/main/resources/application.properties
- 不要修改 RawProtocolHandler.java (Agent A)
- 不要修改 RawTcpLoadClient.java (Agent C)

## 验证
修改完成后运行: mvn -pl tcp-ingress -am compile
