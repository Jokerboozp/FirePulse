# FirePulse（烽哨）

FirePulse 是面向消防与园区的独立物联网平台。通过 Go 协议包接入 MQTT、HTTP（单条与 Gzip 批量）、TCP 和 UDP 设备后，平台可接收设备直报的告警、按告警规则触发联动（视频抓拍/录像留证、多渠道通知与云端 Eino AI 归因），并通过独立的 Node-RED 可视化「数据流编排」（`rule-flow`）完成设备数据清洗、死区去重、单位换算、条件分流及向 Kafka、MQTT、HTTP 的北向转发。值班人员可在楼层图上定位设备，结合现场视频和 AI 建议核实处置。

平台采用 Go 单二进制多角色架构与 Vue 3 前端，支持双模运行：
- **单机极简模式（默认，`IOT_DATA_PLANE=standalone`）**：仅依赖 PostgreSQL（`pgvector`、`pg_bigm`、PG Bus）和本地文件卷，开箱即用；
- **分布式高吞吐模式（`IOT_DATA_PLANE=distributed`）**：同一二进制按 `IOT_PROCESS_ROLE` 拆分为 `ingestor` / `processor` / `api` 横向扩展，对接 Kafka/Redpanda、ClickHouse 分片列存（含小时预聚合物化视图）、S3（RustFS/MinIO）与 Redis。

可按需通过 `IOT_ENABLED_PLUGINS` 启停 `rule-flow`、GB/T 28181 视频联动、知识库和两段式智能巡检。巡检先用确定性规则识别离线、死值和劣化趋势，再由 AI 归纳原因和整改顺序。

## 快速开始

在 Linux 环境准备 Go、Node.js 和 Docker，版本要求见 [go.mod](go.mod) 和 [package.json](iot_front/package.json)。在仓库根目录运行以下命令，首次执行会生成 `.env.local`、安装依赖并启动 PostgreSQL、EMQX、视频网关、向量与检索重排服务。

```bash
bash scripts/setup-local.sh
go run ./cmd/iot-platform --env-file .env.local
```

另开终端，在仓库根目录执行 `cd iot_front && npm run dev`。访问 [本地前端](http://localhost:5173)，初始登录信息见 `.env.local`。仅需 PostgreSQL 时加 `--minimal`，跳过指定组件时加 `--exclude video,reranker`。分布式全量部署使用 [deploy-distributed.sh](docs/DEPLOYMENT.md#分布式部署)。

首次体验可在「模拟设备测试」准备测试设备并上报告警，在「原始报文」核对解析结果，再到「告警中心」接警和核实。使用 AI 研判前需在「模型管理」配置可用模型。

## 功能预览

消控室值守大屏（`/wallboard`）集中展示楼层点位、接警队列和设备状态。点击告警可定位现场，查看遥测、关联视频和研判结果。

![消控室值守大屏](docs/images/wallboard.png)

| 平面监控 | 告警中心 |
|---|---|
| ![楼层点位与设备状态](docs/images/floorplan.png) | ![告警列表与核实结果](docs/images/alarms.png) |
| **智能巡检** | **智能助手** |
| ![设备健康趋势与巡检建议](docs/images/inspection.png) | ![智能助手对话](docs/images/ai-assistant.png) |

## 文档入口

| 任务 | 参考文档 |
|---|---|
| 了解告警、视频、巡检和权限 | [平台业务说明](docs/PLATFORM.md) |
| 运行与交付 | [本地运行](docs/DEPLOYMENT.md#本地运行) · [在线部署](docs/DEPLOYMENT.md#在线部署) · [离线部署](docs/DEPLOYMENT.md#离线部署) · [分布式部署](docs/DEPLOYMENT.md#分布式部署) |
| 性能与压测 | [性能与最大承载能力报告](docs/BENCHMARK.md) |
| 排障、备份与恢复 | [运维手册](docs/OPERATIONS.md) · [AI 多智能体配置](docs/OPERATIONS.md#多智能体协作) |
| 接入设备与外部系统 | [设备接入与回放](docs/INTEGRATION.md) · [HTTP 接口清单](docs/API.md) |
| 开发与扩展 | [开发与测试](docs/DEVELOPMENT.md) · [协议包 SDK](docs/PROTOCOL_SDK.md) · [插件与能力裁剪](docs/PLUGINS.md) |
| 参与维护 | [协作规范](AGENTS.md) · [安全问题报告](SECURITY.md) |
