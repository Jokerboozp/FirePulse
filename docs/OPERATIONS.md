# 运维手册

安装、组件配置与停机命令见[部署指南](DEPLOYMENT.md)。

## 健康检查

| 入口 | 判断依据 |
|---|---|
| `GET /health/live` | 进程存活。`platform-api` 的容器探针 `/app/iot-platform healthcheck` 调用此接口。 |
| `GET /health/ready` | 从 API 端口检查存储、事件总线、实时通道、文件归档和已配置的知识库。任一检查失败返回 503，可查看 `checks` 和 `durationsMs`。Web 反向代理不转发此接口。 |
| `GET /api/v1/capabilities` | 登录后核对当前启用的模块和 AI 插件。 |

使用 MQTT 时，实时通道检查会反映连接状态。知识库就绪检查确认数据库扩展和表结构，Embedding 服务需单独验证。协议运行器复用 API 镜像，由 `/app/iot-platform runner-healthcheck` 检查套接字。

PostgreSQL 启动未完成或网络暂不可达时，API 首次连接最多重试 30 秒，认证和迁移错误直接报告。Web 通过 Docker DNS 跟踪 API 容器地址，解析结果缓存 5 秒。

## 数据备份与恢复

先核对 Compose 项目、数据库和数据卷，暂停写入，保持 PostgreSQL 运行。以下命令在仓库根目录执行，默认使用 `compose.yaml` 和 `.env.online`。

```bash
bash scripts/pg-backup.sh ./backups/site.dump --with-files
bash scripts/pg-restore.sh ./backups/site.dump --verify-only
```

- **数据库备份**包含新上报的原始报文和归档索引。`--with-files` 另存 `platform-api` 的 `/app/data`，其中有协议包、知识库原件、附件和可能仍在使用的历史报文文件。
- **本地源码运行**时先执行 `export IOT_COMPOSE_FILE=compose.local.yaml`。带文件备份还需执行 `export IOT_BACKUP_DATA_DIR=./data`，如已调整 `IOT_DATA_DIR`，改用宿主机实际数据目录。备份输出须放在源目录外。其他环境可通过 `IOT_COMPOSE_FILE` 和 `IOT_ENV_FILE` 选择配置，自定义库名和用户需导出 `POSTGRES_DB` 和 `POSTGRES_USER`。
- **直连数据库**时，导出的 `IOT_POSTGRES_DSN` 优先于 Compose 和 `POSTGRES_DB`。脚本使用宿主机 PostgreSQL 工具，备份文件卷时须指定 `IOT_BACKUP_DATA_DIR`。

将数据库归档、同名 `.sha256` 和 `.files.tar` 一起保管，原环境的加密密钥需单独安全保存。校验会核对摘要和归档可读性，缺少摘要的历史备份只能检查数据库归档可读性。

仅从可信备份恢复。在隔离环境准备空库和所需扩展，确认未导出指向原库的直连配置，再执行恢复演练。

```bash
POSTGRES_DB=restored bash scripts/pg-restore.sh ./backups/site.dump --files-to ./restored-data
```

脚本先解包到新目录，再在单个事务中恢复数据库。恢复失败时解包目录仍保留。默认不清理已有对象，`--clean` 会先删除归档对应的对象。验收时将恢复目录挂载到隔离平台的 `/app/data`，确认运行用户有读写权限，核对协议包、原文、附件与数据库记录后再切换。保留原数据卷。

## 常见故障排查

| 现象 | 优先检查 |
|---|---|
| 协议包上传失败 | `manifest.json` 中是否有运行平台对应的入口，二进制架构和 SHA-256 是否匹配，内置样例是否通过。 |
| 研判或巡检没有 AI 建议 | 检查 `ai-diagnosis`、`ai-inspection` 和模型配置。`GET /api/v1/ai/workflows` 的 `configured` 仅表示引擎已装配。DeepSeek 缺少密钥时，`healthy` 和能力清单的 `aiConfigured` 为 `false`，聊天和新研判请求返回 503。设置 `IOT_AI_API_KEY` 或在「模型管理」保存密钥，再测试连接。 |
| 知识库检索无命中 | 确认 `knowledge` 已启用、文档已索引且用户有权访问。向量检索还需核对 Embedding 服务。向量不可用时仍可使用 `pg_bigm` 关键词检索。 |
| 国标设备无法注册或播放 | 核对 `cameras` 插件和[视频组件配置](DEPLOYMENT.md#在线部署)。平台与 ZLMediaKit 的 `IOT_ZLM_SECRET` 须一致。检查 SIP 主机、媒体地址、允许网段及端口 `5060`（SIP TCP/UDP）、`8000`（WebRTC）、`30000-30500`（国标 RTP）。 |
| 录像留证不完整 | ZLMediaKit 按北京时间保存 MP4。外置网关应使用相同时区，设 `protocol.mp4_as_player=1` 和 `protocol.auto_close=0` 并接通无人观看回调。历史 MP4 按文件起录时间筛选，包含开始和结束时刻。国标设备的录像查询由设备响应。 |

若国标画面停在首帧、WebRTC 收包数持续增长但解码帧数不变，切换 WS-FLV 也未恢复，用 `ffprobe -show_packets` 在内网检查网关输出的视频 PTS、DTS 是否递增。时间戳始终为零时优先检查发送端的 PS 封装。用 FFmpeg 模拟国标 H.264 流时，可用 `-f vob` 输出 MPEG-2 PS，避免 `-f mpeg` 的 MPEG-1 PS 在解复用后丢失时间戳。

## 规则、巡检与协议升级核对

- 规则试算需要规则菜单、设备菜单和试算权限，沿用规则菜单的全部设备范围要求。仅对指定设备最近 50 条标准消息逐条匹配，不模拟持续时间、冷却或联动，不写入告警。
- 巡检摘要匹配启用的通知策略第一级，可选择“智能巡检摘要”（`INSPECTION_SUMMARY`）。按产品和等级过滤，至少有一项严重或高危才发送。SMTP 按收件人统计，群机器人按渠道统计，不附设备明细。
- 新接入只使用 Go 协议包和内置标准协议。升级前由授权运维人员在目标数据库只读核对旧绑定。历史回放仍可能依赖旧解析器，查询无结果也不能据此删除历史版本。

```sql
SELECT b.tenant_id, b.product_id, b.protocol_id, b.version, r.parser_type
FROM product_protocol_binding b
LEFT JOIN protocol_release r USING (tenant_id, protocol_id, version)
WHERE r.parser_type IS NULL OR r.parser_type NOT IN ('go_protocol_parser', 'iot_standard_parser');
```

## 多智能体协作

平台在 Go 进程内运行 Eino ADK。环境变量 `IOT_AI_MULTI_AGENT_SCENES` 默认为空，使用单智能体。可按需填写下列场景，多个值用逗号分隔。移除场景并重启 API 后，新任务恢复单智能体，无须更改表结构或重建知识索引。

| 场景 | 生效条件与分工 |
|---|---|
| `alarm-manual` | 手动研判同时有设备信号和关联证据时，两位专家分别分析设备与关联信息。自动研判仍走单智能体。 |
| `inspection` | 巡检快照中有多台需关注设备和多类问题时，分别分析共同故障与独立劣化。 |
| `ops-chat` | 运维助手可将本轮已授权的只读查询结果交给历史或趋势专家复核。一次性运维报告不委派。 |

告警和巡检在证据或预算不足时跳过并行分析。专家意见需经校验，由主智能体汇总。可在运行记录中核对阶段和用量。放开协作前，建议用相同模型、已核实案例和当时可见的证据对比首因命中、真实火警低判、耗时和 Token 用量，不将事后核实结论作为输入。

## 数据保留

- **单机模式**：内置清理任务默认按北京时间每天 03:30 执行。原始报文（`IOT_RETENTION_RAW_DAYS`）与审计日志（`IOT_RETENTION_AUDIT_DAYS`）默认和最大保留期均为 7 天。缩短原始报文保留期时，同步检查去重预留期 `IOT_RETENTION_RESERVATION_DAYS`，其值须在 1 天至原始报文保留天数之间。
- **分布式模式**：ClickHouse 自动按 TTL 清理 `fp_raw_message_local`（`IOT_RETENTION_RAW_DAYS`，默认 7 天）、`fp_telemetry_local`（`IOT_RETENTION_TELEMETRY_DAYS`，默认 90 天）、`fp_telemetry_hourly_local`（同遥测保留天数）和 `fp_flow_trace_local`（`IOT_RETENTION_FLOW_TRACE_DAYS`，默认 14 天）。部署时须确保所有角色的 `IOT_CLICKHOUSE_ADDRS` 分片顺序完全一致，且各 `ingestor` 不复用相同的 `IOT_INSTANCE_ID`。排障可用 `rpk group describe firepulse-processor` 查看消费积压与重平衡状态。
