# 设备接入与开放接口

## 设备登记与上报

选择内置标准 JSON 协议 `iot-standard@1.0.0` 或[上传预编译 Go 协议包](PROTOCOL_SDK.md)，绑定设备模板后登记设备。支持独立设备、网关及子设备，子设备可按协议在首次上报时自动登记。

| 通道 | 接入方式 |
|---|---|
| HTTP | 单条标准协议使用 `POST /api/v1/device-ingest/standard/:tenantId/:productId/:deviceId/:kind`，批量上报（1~1000 条，支持 `Content-Encoding: gzip`）使用 `POST /api/v1/ingest/batch`（`X-Device-Key` / `X-Device-Secret` 鉴权），自定义协议使用 `POST /api/v1/device-ingest/:deviceId`。 |
| MQTT | 使用 EMQX 或外部 Broker，按设备连接配置中的主题发布；分布式模式自动使用 `$share/firepulse/...` 共享订阅在多台 `ingestor` 间负载均衡，确认入 Kafka 后回发 `PUBACK`。 |
| TCP / UDP | 协议包实现 `Ingress`，模板启用 `listener`，配置 `network`、`port` 和 `idleTimeoutSec`。平台按协议拆帧并识别设备，并发数由 `IOT_PROTOCOL_INGRESS_WORKERS` 控制；分布式模式通过 Redis 会话路由表与 `fp.cmd.downlink` 跨节点回发下行指令。 |

MQTT 应用回执通过 `/iot/down/{tenantId}/{productId}/{deviceId}/receipt` 下发，与 Broker 的 `PUBACK` 独立。单机归档成功后返回 `status=archived` 和毫秒时间戳 `archivedAt`。分布式写入 Kafka 成功后返回 `status=queued`，省略 `archivedAt`。如需确认最终归档结果，请按回执中的 `rawMessageId` 查询原始报文。

接入批次详情 `GET /api/v1/onboarding/batches/:id` 支持 `page/pageSize` 和 `offset/limit`，每页默认及上限均为 30 条，页码按实际每页条数计算。停用模板会同步停用全部关联设备。单个和批量停用均要求具备全部设备范围，范围不足时在写入前返回 403。

## 原始报文与回放

- 单机模式：`RawMessage → 归档与索引（PostgreSQL）→ PG Bus → 协议解析 → StandardMessage → 设备状态、规则与告警`
- 分布式模式：`RawMessage → Kafka (fp.raw.ingest) → processor 单跳合并（去重 → 批量解码 → 规则/Stage-1 流编排 → 3~5s 状态合并）→ ClickHouse 分片直写（原文表 + 遥测表 + 小时物化视图）`

「模拟设备测试」可准备测试设备并发送正常、告警、恢复和事件报文。「原始报文」可核对原文和解析结果。解析失败时保留原文，不生成标准消息。详情、下载和回放均使用原始报文 ID（`rawMessageId`）。可回放的时间范围受[数据保留设置](OPERATIONS.md#数据保留)限制。

调用 `POST /api/v1/raw-messages/replay` 时选择一种范围，执行结果可在「回放记录」查询。

- **按报文回放**时提交 `{"mode":"REINGEST","messageIds":["raw-a","raw-c"]}`。传入 1 至 500 个不重复的原始报文 ID。服务端在当前租户和设备范围内核对全部 ID，按接收时间顺序回放。任一报文不可用会拒绝整批请求。
- **按时间回放**时传入 `start`、`end` 和可选的 `deviceId`、`productId`，不能同时传 `messageIds`。

分布式 `REINGEST` 的任务成功数表示已提交到 Kafka 的报文数。处理器保留原文和首次归档时间，异步更新解析结果、标准消息及受影响设备的小时统计。重新解析失败时清除旧标准消息并记录失败原因。大批量回放会增加 ClickHouse 读写量，处理器需能对遥测表和小时统计表执行 `DELETE FROM`。

## 外部访问

- `/api/open/v1` 的 API Key 绑定平台用户，继承其租户和设备范围，能力只能收窄。方法、路径和操作权限见[接口清单](API.md)。
- `/mcp` 与 Eino 工作流共享受控工具。查询按授权范围执行，获准保存的规则草稿默认禁用。禁止设备控制、直接修改告警或自动启用规则。
