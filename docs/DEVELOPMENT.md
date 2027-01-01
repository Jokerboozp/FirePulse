# 开发与测试

模块入口和协作要求见 [AGENTS.md](../AGENTS.md)，本地依赖与 IDE 配置见 [本地运行](DEPLOYMENT.md#本地运行)。开发新能力可参考 [协议包 SDK](PROTOCOL_SDK.md) 和 [插件扩展指南](PLUGINS.md)。

## 日常检查

以下命令从仓库根目录执行。日常改动按涉及的包选用，合并前可参照 [CI](../.github/workflows/ci.yml) 运行全部测试。

```bash
gofmt -l cmd internal pkg examples
go vet ./cmd/... ./internal/... ./pkg/... ./examples/...
go build ./cmd/... ./internal/... ./pkg/... ./examples/...
go test ./...
(cd iot_front && npm run lint && npm test && npm run build)
```

需要 PostgreSQL 集成测试时，将 `IOT_TEST_POSTGRES_DSN` 指向独立测试库。表结构变动须同步维护 [GORM 模型](../internal/adapters/postgres/models.go) 与[新增编号迁移](../internal/adapters/postgres/migrations/README.md)。

ClickHouse 回放集成测试可用 `IOT_TEST_CLICKHOUSE_ADDR=127.0.0.1:9000 go test ./internal/adapters/clickhouse` 运行。请指向独立的测试实例，测试使用默认用户创建临时数据库，结束时删除该库。

## 更新生成文件

- HTTP 路由或授权变化后，运行下列命令并核对[接口清单](API.md)中的方法、路径和权限差异。

  ```bash
  IOT_UPDATE_ROUTES=1 go test ./internal/httpapi -run TestRegisteredRoutesMatchSnapshot
  ```

- 修改 [runner.proto](../internal/protocolrunner/proto/runner.proto) 后重新生成协议运行器代码。

  ```bash
  (cd internal/protocolrunner/proto && buf generate)
  ```
