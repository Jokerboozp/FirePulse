# 部署指南

在 Linux 上用 Bash 执行脚本。本地、在线从仓库根目录运行，离线部署从解压后的包目录运行。部署脚本默认启用全部可用组件。脚本在环境文件中同步组件列表和内置服务地址，保留现有凭据与自定义外部地址。请分别保管各环境的凭据，进程环境变量优先于文件配置。

| 环境 | 配置 | 核心服务 |
|---|---|---|
| [本地运行](#本地运行) | [compose.local.yaml](../compose.local.yaml) 和 `.env.local` | Docker 运行 PostgreSQL，Go API 和 Vite 在宿主机运行 |
| [在线部署](#在线部署) | [compose.yaml](../compose.yaml) 和 `.env.online` | `postgres`、`platform-api`、`platform-web` |
| [离线部署](#离线部署) | 包内 `compose.yaml`、[compose.offline.yaml](../compose.offline.yaml) 和 `.env.offline` | 同在线部署，使用包内镜像 |
| [分布式部署](#分布式部署) | [compose.distributed.yaml](../compose.distributed.yaml) | `postgres`、`redpanda`、`ch1`/`ch2`、`rustfs`、`redis`、`web`、`api`、`ingestor`、`processor` |

用 `--minimal` 仅保留核心服务，用 `--profile emqx --profile embedding` 选配指定组件，或用 `--exclude video,reranker` 排除部分组件。`--exclude` 也可写成 `--without`，可多次指定。平台的菜单、接口和后台任务由 [IOT_ENABLED_PLUGINS](PLUGINS.md) 单独控制。

## 本地运行

按 [README 快速开始](../README.md#快速开始) 准备本地环境。需要 MQTT 等依赖时，以下命令会保留已有配置并跳过 Go 和 npm 依赖安装。

```bash
bash scripts/setup-local.sh --skip-code-deps --exclude video,reranker
```

- API 默认监听 `8081`。Vite 入口为 `http://localhost:5173`，可用 `VITE_API_PROXY_TARGET` 覆盖代理目标。VS Code 可使用 [launch.json](../.vscode/launch.json) 的「运行 IoT Platform (API + Web)」或「调试 IoT Platform (API + Web)」。
- PostgreSQL 默认映射到 `127.0.0.1:15432`，密码取自 `POSTGRES_PASSWORD`。在虚拟机准备依赖时，首次运行可加 `--dependency-host 主机名` 生成宿主机可用的 DSN。配置依赖机的 `IOT_LOCAL_BIND_ADDRESS`，已有 `IOT_POSTGRES_DSN` 要单独核对主机和端口。
- 宿主机连接本机向量服务可设 `IOT_LOCAL_AI_HOSTS=127.0.0.1` 和 `IOT_EMBEDDING_URL=http://127.0.0.1:18093/v1`。仅信任实际运行服务的主机。

## 在线部署

```bash
bash scripts/deploy-online.sh
```

首次执行生成 `.env.online`。Web 默认端口为 `8080`，API 为 `8081`。脚本会配置内置服务地址。使用外部服务时填写对应地址，并用 `--exclude` 跳过内置容器。

| 组件参数 | 用途与配置 |
|---|---|
| `emqx` | MQTT 接入，配置 `IOT_MQTT_BROKER=tcp://emqx:1883` 和对应账号。 |
| `video` | 设置 `IOT_ZLM_URL=http://zlmediakit:80`、`IOT_ZLM_SECRET`、`IOT_ZLM_RTC_HOST`、`IOT_ZLM_RTP_HOST`、`IOT_GB28181_SIP_HOST` 和 `IOT_CAMERA_ALLOWED_CIDRS`。端口与排障见[运维手册](OPERATIONS.md)。 |
| `protocol-runner` | 隔离执行协议包，设置 `IOT_PROTOCOL_RUNNER_SOCKET=/run/torchlink/runner.sock`。仅在线和离线环境提供此组件。 |
| `embedding` | 内网 CPU 向量服务 `bge-m3`，设置 `IOT_EMBEDDING_URL=http://embedding:8080/v1`。 |
| `reranker` | 内网 CPU 重排服务 `bge-reranker-v2-m3`，按服务地址配置 `IOT_RERANK_URL`。 |

产品监听端口由 `IOT_LISTENER_PORTS` 同时映射 TCP 和 UDP，默认 `26875`，可设连续范围如 `26875-26880`。仅开放实际需要的端口。对外提供抓拍或详情链接时配置 `IOT_PUBLIC_WEB_URL`。

## 离线部署

1. 在与目标机架构相同的联网构建机打包。目标机已有 Docker 时可加 `--skip-docker-runtime`。可选组件须在打包时包含。

   ```bash
   bash scripts/package-offline.sh --output-dir offline-bundles
   ```

2. 传输并解压归档，切换到包含 `compose.yaml` 的目录。限制 `.env.offline` 的访问权限，按[在线部署](#在线部署)配置地址。升级时沿用原环境配置、Compose 项目名和数据卷。
3. 启动离线包。脚本校验镜像 SHA-256 后导入，禁止在线拉取和构建。默认启动包内 `COMPOSE_PROFILES` 选中的组件，可用 `--exclude` 暂时排除部分组件。

   ```bash
   bash scripts/deploy-offline.sh
   ```

## 分布式部署

默认单机模式为 `IOT_DATA_PLANE=standalone`（仅需 PostgreSQL 与本地文件卷）。高吞吐多机场景可切换至 `IOT_DATA_PLANE=distributed`，启用 Kafka/Redpanda、ClickHouse 分片、S3（RustFS/MinIO）与 Redis，并通过 `IOT_PROCESS_ROLE` 将同一二进制按需拆分为 `combined`（默认）、`ingestor`、`processor` 与 `api` 角色。

在仓库根目录运行，使用支持 `!override` 的 Docker Compose 2.24.4 或更高版本。首次部署生成 `.env.distributed`，已有部署须沿用原环境文件、项目名和数据卷。默认启动 2 个 API、2 个接入副本、3 个处理副本，以及 EMQX、视频网关、向量、重排和协议隔离服务。首次构建会下载并校验两个模型。

```bash
bash scripts/deploy-distributed.sh
```

例如，只排除视频和重排服务时运行 `bash scripts/deploy-distributed.sh --exclude video,reranker`。部署成功后脚本停止本次排除的容器，保留数据卷。再次不带参数运行恢复全量。可通过命令前的环境变量 `FP_API_REPLICAS`、`FP_INGESTOR_REPLICAS`、`FP_PROCESSOR_REPLICAS` 调整副本数。

| 本机入口 | 用途 |
|---|---|
| `http://127.0.0.1:18080` | 前端和同源 API，端口变量 `FP_WEB_PORT` |
| `http://127.0.0.1:18081` | 控制面 API、开发代理，端口变量 `FP_API_PORT` |
| `http://127.0.0.1:18082` | HTTP 设备接入，端口变量 `FP_INGEST_PORT` |

在 `.env.distributed` 中设置 `FP_ADMIN_PASSWORD` 可单独指定管理员密码，未设置时沿用 `FP_PASSWORD`。修改后需重建 API 容器，管理员须重新登录。

本机视频预览使用 HTTP-FLV 或 WebRTC（本机可设 `IOT_ZLM_RTC_HOST=127.0.0.1`，端口 8000 TCP/UDP）。外部国标设备还需单独规划 SIP 和 RTP 端口及可达地址。

只有 `web` 发布以上端口。Nginx 每 5 秒刷新 Docker DNS，按服务名分发请求。滚动重启时已有长连接可能中断，客户端需要重连。各副本须共用 JWT 密钥、插件配置、数据库和相同顺序的分片地址，实例编号保持唯一。此开发编排仅绑定本机，外部设备的 MQTT、TCP、UDP 和生产 HTTPS 入口需另配。单个 Nginx 和各单实例中间件仍是单点。

分布式自动研判通过 Redis 共享同源抑制和区域限额（120 秒内同一区域最多 3 次），每个 API 进程仍有本地并发上限。Redis 故障时暂停新自动研判，单机模式沿用内存限频。

主要扩展配置见 [plane.go](../internal/config/plane.go)（含 `IOT_KAFKA_*`、`IOT_CLICKHOUSE_*`、`IOT_CH_BATCH_*`、`IOT_S3_*`、`IOT_REDIS_*`、`IOT_STATE_FLUSH_*`、`IOT_PROTOCOL_INGRESS_WORKERS`、`IOT_PROTOCOL_DECODE_BATCH_SIZE`、`IOT_FLOW_*`）。可使用 `go run ./cmd/bench-ingest` 对测试环境 `/api/v1/ingest/batch` 发起 Gzip 批量压测。

## 停止与升级

本地 API 和 Vite 可在各自终端按 Ctrl+C 停止。停止容器时使用对应的环境文件和 Compose 配置。以下示例停止在线环境的所有组件并保留数据卷。

```bash
docker compose --env-file .env.online -f compose.yaml --profile '*' stop
```

升级前按[运维手册](OPERATIONS.md#数据备份与恢复)核对数据卷并备份。仅修改环境文件中的 `POSTGRES_PASSWORD` 不会更改已有数据库密码。勿用 `docker compose down -v` 做日常停机。
