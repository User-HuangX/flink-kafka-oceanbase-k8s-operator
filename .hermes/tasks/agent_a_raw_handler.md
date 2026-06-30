# Agent A: RawProtocolHandler 字节级零拷贝优化

## 项目路径
/home/hx/Project/flink-kafka-oceanbase-k8s-operator

## 目标
优化 RawProtocolHandler 以突破 190,878 → 200,000 QPS 的最后瓶颈 (差 9,122 QPS)

## 背景
- 当前峰值 190,878 QPS，瓶颈是单节点 Kafka Broker 被 128 条并发写入通道打满 Producer Buffer
- 需要从应用层减少 Kafka 写入次数来缓解 Broker 压力

## 当前实现 (Read first!)
文件: tcp-ingress/src/main/java/top/hxdbk/operator/ingress/handler/protocol/RawProtocolHandler.java

当前流程：
1. LineBasedFrameDecoder(1MB) → StringDecoder(UTF-8) → SimpleChannelInboundHandler<String>
2. 每条消息: round-robin 选 KafkaTemplate → kafkaExecutor.execute(() -> tpl.send(topic, key, msg))
3. 16 个 KafkaTemplate 实例轮询
4. 线程池: core=32, max=64, queue=131072, CallerRunsPolicy

## 要做的优化

### 1. 【关键】批量 Kafka 发送 — 减少 Kafka Producer 调用次数
当前每条消息调用一次 tpl.send()，200K QPS = 200K 次 Kafka 调用/秒。改为每个连接本地积攒 N 条消息（比如 50-100 条），然后用 KafkaTemplate.sendDefault() 或 send() 批量发送。

实现方式：
- 每个 Channel 维护一个 List<String> 或 List<byte[]> 缓冲区
- 累积到 BATCH_SIZE 条（建议 50-100）或超时（建议 5-10ms）时批量发送
- 批量发送时用单独的线程池执行，避免阻塞 Netty I/O 线程

### 2. 【重要】消除 String 编码/解码开销
当前 LineBasedFrameDecoder → StringDecoder 每条消息都要 new String(bytes, UTF-8)。对于纯 ASCII payload（压测用的 load-xxx-w0-0-aabbcc...），可以直接用 ByteBuf.toString(Charset) 或保持 ByteBuf 原生处理。

或者更激进：完全跳过 StringDecoder，直接处理 ByteBuf：
- 保留 LineBasedFrameDecoder（它输出 ByteBuf，按行分割）
- 移除 StringDecoder
- 在 channelRead0 中直接处理 ByteBuf，按需转 String 或传 byte[] 给 Kafka

### 3. 线程池调优
- 适当增大 core pool size (32→64 或更高)
- 考虑用 Disruptor 替代 ThreadPoolExecutor 以减少锁竞争（可选，收益较小）

### 4. 注意事项
- 不要修改 TcpIngressServer.java（Agent B 负责）
- 不要修改 RawTcpLoadClient.java（Agent C 负责）
- 不要修改 application.properties（Agent B 负责）
- 只修改 RawProtocolHandler.java
- 保留所有现有日志和注释风格
- 批量发送时要正确处理 Channel 关闭时的残留消息
- 确保 channelRead0 不在 Netty I/O 线程中做重量级操作

## 验证
修改完成后运行: mvn -pl tcp-ingress -am compile
