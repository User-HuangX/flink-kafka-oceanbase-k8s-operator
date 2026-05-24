# flink-kafka-oceanbase-k8s-operator

面向远程高吞吐数据接入的大数据处理服务骨架，当前按微服务边界拆成 2 个 Maven 模块（注册中心使用独立 Nacos 镜像）：

| 模块 | 职责 | 默认端口 |
| --- | --- | --- |
| `tcp-ingress` | 远程 TCP 数据接入网关，接收数据并写入 Kafka 原始主题 | HTTP `8081` / TCP `9000` |
| `stream-processing` | 处理主调用链，消费 Kafka 原始主题，抽象处理后直接写入 OceanBase | 无固定 HTTP 端口 |
| `load-client` | 独立压测客户端，持续发送 RAW TCP 消息（默认 5 万条/秒） | 本地 CLI |

## 通信链路

当前不引入 RPC 框架。服务之间通过中间件和数据库边界解耦：

```text
Remote Producers
    -> tcp-ingress
    -> Kafka topic: remote-raw-data
    -> stream-processing
    -> OceanBase
```

如果后续确实需要同步服务调用，再单独引入 Dubbo，并把接口契约独立成 API 模块。

## 构建

```bash
mvn -DskipTests package
```

## 单模块启动

```bash
mvn -pl tcp-ingress spring-boot:run
mvn -pl stream-processing spring-boot:run
```

## 压测客户端（手动停止）

```bash
mvn -pl load-client -DskipTests package
LOAD_HOST=$(minikube ip) LOAD_PORT=30900 LOAD_QPS=50000 LOAD_CONNECTIONS=20 \
java -jar load-client/target/load-client-0.0.1-SNAPSHOT.jar
```

- 按 `Ctrl+C` 可手动停止。

## 关键环境变量

| 变量 | 默认值 |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_RAW_TOPIC` | `remote-raw-data` |
| `OCEANBASE_URL` | `jdbc:mysql://localhost:2881/test` |
| `OCEANBASE_USERNAME` | `root` |
| `OCEANBASE_PASSWORD` | 空 |
| `TCP_INGRESS_PORT` | `9000` |
