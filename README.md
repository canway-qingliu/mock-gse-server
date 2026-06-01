# gse-mock

`bk-gse-server` 的 mock 后端，用于在测试环境替代真实 gse agent，转发采集器上报的数据。

## 作用

`bkmonitor-datalink` 的 collector 通过 Unix socket 与 bk-gse-server 通信（拿 agent info、推数据）。本项目伪造一个 gse-server，对外保持协议兼容，对内把收到的事件透传到 Kafka，供下游消费验证。

## 数据流

```
collector  ──[Unix socket]──>  gse-mock  ──[Kafka]──>  下游
                                  │
                                  └─[stderr]──>  本地 JSON 日志（调试）
```

- **入站**：模拟 gse-server，响应 `GSE_TYPE_GET_CONF`（返回 agent info），透传 `GSE_TYPE_DYNAMIC` 业务消息
- **出站**：每条解码后的 JSON 写入 Kafka（按 `gseindex` 分区，保证顺序）

## 协议要点

- 请求头：`GseCommonMsgHead`，24 字节（type 4B + dataid 4B + utctime 4B + bodylen 4B + resv 8B）
- 响应头：`GseLocalCommandMsg`，8 字节（type 4B + bodylen 4B）
- 请求/响应均用 `type=10` 表示 agent info（无独立 response 类型）
- type=9 业务数据 body 可能是 JSON 字符串（前缀若干 `\x00`）或二进制 `GseDynamicMsg` 结构

## 运行

```bash
go run ./cmd/gse-server -config config.example.yaml
```

或者 VSCode 直接 `F5`（配置已就绪 `.vscode/launch.json`）。

## 配置

`config.example.yaml`：

```yaml
server:
  transport: unix                    # unix | tcp
  address: /tmp/ipc.state.report
  socket_mode: 438

agent:                                # 返回给 collector 的 agent info
  bizid: 1
  cloudid: 0
  ip: 127.0.0.1
  hostname: mock-host
  bk_agent_id: "0001"
  bk_host_id: 1001
  extras:                             # 透传字段
    bk_biz_id: 1
    operator: mock
    version: "1.0.0"

kafka:
  enabled: true
  brokers: ["localhost:9092"]
  topic: gse-mock-events
```

## 项目结构

```
cmd/gse-server/        入口（flag 解析、log level、装载 config）
internal/config/       YAML 加载 + 校验
internal/protocol/     24B 头解析、type=9 解码
internal/server/       accept loop、连接处理、agent info 响应
internal/kafkasink/    Kafka producer（segmentio/kafka-go）
```
