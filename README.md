# my-kafka-app

基于 [segmentio/kafka-go](https://github.com/segmentio/kafka-go) 的 Kafka 生产者与消费者示例。

## 前置条件

1. 本机或可访问的 Kafka 已启动（默认 `localhost:9092`）
2. Topic `demo-topic` 已存在，或 broker 已开启 `auto.create.topics.enable`

### 创建 Topic（可选）

```bash
# Kafka 安装目录下示例
kafka-topics.sh --create --topic demo-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Windows 下请使用你环境中的 `kafka-topics.bat` 或运维工具创建同名 topic。

## 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `KAFKA_BROKERS` | `localhost:9092` | Broker 地址，多个用逗号分隔 |
| `KAFKA_TOPIC` | `demo-topic` | Topic 名称 |
| `KAFKA_GROUP_ID` | `demo-group` | 消费者组 ID（仅 consumer） |

示例：

```powershell
$env:KAFKA_BROKERS = "192.168.1.10:9092"
$env:KAFKA_TOPIC = "demo-topic"
```

## 运行

在项目根目录 `my-kafka-app` 下：

```bash
# 终端 1：先启动消费者（会持续监听）
go run consumer/main.go

# 终端 2：再启动生产者（发送 5 条消息后退出）
go run producer/main.go
```

也可先启动 producer 再启动 consumer：未提交 offset 前，consumer 使用 `StartOffset: FirstOffset` 会从 topic 最早可读位置开始消费（同 group 已提交 offset 后则从已提交位置继续）。

## 验证

1. Consumer 终端打印 `consumer started` 后阻塞等待
2. Producer 终端打印 `sent 5 messages`
3. Consumer 终端应陆续打印 5 条 `received`，包含 partition、offset、key、value

按 `Ctrl+C` 可优雅退出 consumer。

## 说明

- 示例未配置 SASL / TLS，若连接失败请检查 broker 地址与认证方式
- Producer 使用 `RequireOne` ack；Consumer 在打印后调用 `CommitMessages` 提交 offset
