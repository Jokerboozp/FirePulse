# 离线部署指南

离线打包与部署脚本默认包含**全部组件**（核心 `postgres` + `platform-api` + `platform-web`，以及 `emqx`、`video`、`embedding`、`reranker`、`protocol-runner`）；不需要的组件可通过 `--exclude` 明确排除，或用 `--minimal` 仅保留核心服务。

## 1. 准备离线镜像
在与目标机架构相同的联网构建机运行，默认打包全部组件；如需排除部分组件可添加 `--exclude video --exclude reranker`（或逗号分隔 `--exclude video,reranker`）。已有 Docker 的目标可用 `--skip-docker-runtime` 省去 Linux 运行包。

```bash
# 默认打包全部组件
bash scripts/package-offline.sh --output-dir offline-bundles

# 排除不需要的组件
bash scripts/package-offline.sh --output-dir offline-bundles --exclude video,reranker
```

## 2. 目标机导入与启动

传输并解压生成的归档，进入包含 `compose.yaml` 的目录。离线包内含独立的 `.env.offline`，请限制访问；已有部署先沿用原配置。按[部署总览](DEPLOYMENT.md)设置组件地址，默认会启动离线包 `COMPOSE_PROFILES` 中打包的全部组件，也可在部署时追加 `--exclude` 跳过暂不需要的组件。

```bash
# 默认部署离线包中的全部组件
bash scripts/deploy-offline.sh

# 部署时排除不需要的组件
bash scripts/deploy-offline.sh --exclude video,reranker
```

脚本检查镜像 SHA-256 后导入，启动时禁用拉取和构建。

- 若内网无法访问外部 Embedding API，保持默认的 `embedding` 组件即可使用本地 CPU `bge-m3` 向量服务，并将 `IOT_EMBEDDING_URL` 指向 `http://embedding:8080/v1`。
- 升级时保持 Compose 项目名与数据卷不变，切勿执行 `docker compose down -v`。
