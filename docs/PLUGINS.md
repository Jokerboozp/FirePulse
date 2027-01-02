# 插件扩展与能力裁剪

## 联动重试与核对

`rule-flow` 在 PostgreSQL 保存异步任务及各外部动作的执行结果。完成后清除任务正文，保留 72 小时去重记录，覆盖默认 48 小时的流任务主题保留期。重投同一任务时，已完成的动作沿原结果继续。Webhook 同时携带稳定的 `Idempotency-Key`。

若服务在发出指令与记录结果之间中断，平台会阻止自动重发并在执行轨迹中提示核对。值班人员应先核对设备、录像或外部系统的实际结果，再决定是否补做。停用流会使旧版本尚未开始的任务失效，已发出的指令无法撤销。

## 选择模块

`IOT_ENABLED_PLUGINS` 使用逗号分隔的模块或子插件 ID。留空时全部启用，`core` 始终运行。容器组件另见[部署指南](DEPLOYMENT.md)。

| 配置示例 | 启用范围 |
|---|---|
| `-knowledge,-notifications` | 仅关闭知识库和告警通知 |
| `sites,ai-diagnosis` | 核心、单位建筑和全部研判插件 |
| `sites,offline_comm` | 核心、单位建筑和智能巡检，巡检只运行通信检查 |

指定子插件会启用父模块，并限制同类子插件的选择。显式排除父模块优先。登录后前端根据 `GET /api/v1/capabilities` 调整菜单、路由、内嵌面板和权限选项。

| 模块 ID | 菜单 ID | 关闭后的影响 |
|---|---|---|
| `core` | `dashboard`、`alarms`、`devices`、`products`、`protocols`、`rules`、`access` | 不可关闭 |
| `rule-flow` | `dataFlows` | 隐藏「数据流编排」菜单与 `/data-flows` 路由，不挂载 `/api/v1/rule-flows*`，移除 `query_rule_flows` 和 `get_flow_execution_trace`，不启动流编排执行器与定时任务 |
| `raw-ingest` | `raw`、`integration` | 不挂载 `/api/v1/raw-messages*`、`/api/v1/replays*` 和 `/api/v1/test-devices*` |
| `sites` | `sites`、`floorplan` | 不挂载 `/api/v1/sites*`，移除 `query_site_topology` |
| `cameras` | `cameras` | 停止 SIP 监听和离线扫描，不挂载 `/api/v1/cameras*` 和 `/api/v1/alarms/:id/cameras*` |
| `notifications` | `notifications` | 停止通知消费和重试，不挂载 `/api/v1/notifications*` |
| `ai-diagnosis` | `ai`、`aiProviders` | 关闭研判、质量统计、规则草稿、对话和助手管理接口 |
| `ai-inspection` | `inspection`、`aiProviders` | 停止调度，不挂载 `/api/v1/ai/health-inspection*`，移除 `query_inspection_summary` |
| `knowledge` | `knowledge`、`aiProviders` | 停止向量索引，不挂载 `/api/v1/knowledge*`，移除 `query_knowledge_base` |

研判和巡检共享模型配置及运行记录。知识库可独立使用向量配置和 `GET /api/v1/ai/workflows?purpose=knowledge`。

## 开发插件

[插件接口](../internal/plugin/registry.go)在编译期注册，运行时按配置启用。内置研判与巡检的注册入口是 [RegisterDefaultPlugins](../internal/aiworkflow/diagnosis_plugins.go)。设备协议扩展见[协议包 SDK](PROTOCOL_SDK.md)。

### 告警研判

`DiagnosisProvider` 用 `Match` 判断是否适用，`Collect` 返回带标识的证据块。匹配的插件并发收集证据，单个插件超时为 3 秒。

| 插件 ID | 证据 |
|---|---|
| `protocol_fault_codes` | 协议故障码和物模型 |
| `verified_root_cause_memory` | 近 180 天同设备、同告警类型的人工核实案例 |
| `smoke_false_alarm` | 烟感近 30 天的误报率与时段特征 |
| `water_system_correlation` | 近 2 小时其他设备的消防水系统告警 |
| `electrical_fire_trend` | 剩余电流和线缆温度的基线漂移 |
| `spatial_storm_correlation` | 10 分钟内同建筑、同楼层的多点并发告警 |
| `visual_attachment_evidence` | 模型开启 `supportsVision` 后，最多选最近 2 张 JPEG/PNG 附件。单张超过 512 KiB 时在内存中缩放和重编码，保留原件。 |

研判按置信度排列可能原因，引用当次证据。首次现场核实时冻结预测快照，后续更正核实结果仍沿用原预测。首选根因命中率只统计预测与人工分类均存在的记录。误报判断准确率排除未判断、测试和维护记录。

### 智能巡检

[InspectionChecker](../internal/aiworkflow/inspection_checkers.go) 的 `Check` 接收已按租户和条件过滤的分页设备数据，返回结构化隐患。AI 根据全量分组统计和高优先级样本归纳原因及整改清单。检查失败会单独列出，未完整覆盖的设备不能据此认定正常。

| 检查器 ID | 检查内容 |
|---|---|
| `offline_comm` | 离线、疑似离线、通信静默超过 24 小时，或近 24 小时在线与离线切换至少 6 次 |
| `sensor_stuck` | 量程越界、近 24 小时至少 5 次读数恒定、5 分钟内跳变达到量程的 30%。允许正常为零的测点不因恒为零判定死值。 |
| `degradation_trend` | 电量、水压、液位和漏电异常。近 7 天的趋势判断至少需要 3 个样本且跨度满 24 小时。 |
| `alarm_noise` | 近 30 天至少 3 次核实误报，或活动告警滞留超过 24 小时 |

全设备权限用户可调用 `POST /api/v1/ai/health-inspection/run`，按 `siteId`（单位）、`buildingId`、`deviceCategory` 和 `checkers` 筛选。条件取交集，留空时检查全部设备。`GET /api/v1/ai/health-inspection/reports` 按 `page` 和 `pageSize` 分页返回历史摘要。巡检页面可切换历史报告并下载 PDF。

定时巡检默认关闭，启用后覆盖 `IOT_ADMIN_TENANTS` 和动态发现的活跃租户。`IOT_INSPECTION_SCHEDULE_AT=02:00` 指定北京时间每日执行时刻，优先于 `IOT_INSPECTION_SCHEDULE_INTERVAL=24h`（最小间隔 5 分钟）。固定时刻留空且间隔为 `0s` 时关闭。每日任务及间隔至少 30 分钟的任务失败后，15 分钟后重试一次。

### 业务模块

实现 `ModulePlugin` 的 `ID`、`Name` 和 `MenuIDs`，在 [app.go](../internal/platformapp/app.go) 中调用 `a.plugins.RegisterModule`。模块可按需实现两个扩展接口。

- `ToolRegistrar.ReadOnlyTools` 向 Eino 和 `/mcp` 注册只读工具。实现必须遵守请求上下文中的租户和 `devicescope` 限制，禁止改变业务状态或控制设备。
- `JobRegistrar.RegisterJobs` 通过 `JobRunner` 注册定时或常驻任务。任务仅随启用的模块启动，随宿主进程停止。
