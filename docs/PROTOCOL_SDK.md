# 协议包 SDK 开发与打包

用 [protocolsdk](../pkg/protocolsdk) 编写 Go 协议，在本地用 [proto-pack](../cmd/proto-pack) 校验并打包。平台只接收预编译产物，上传需要平台级账号。

## 接口契约

每个协议都要实现 [protocolsdk.Protocol](../pkg/protocolsdk/types.go)。

```go
type Protocol interface {
    Meta() Metadata
    Decode(raw []byte, ctx Context) (Message, error)
    Samples() []Sample
}
```

`Meta()` 声明设备品类 `DeviceCategory`、物模型 `Properties` 和故障码词典 `FaultCodes`。绑定模板后，巡检用属性量程 `Min/Max` 判断越界和跳变，告警研判用故障码解释设备异常。

| 可选接口 | 方法 | 用途 |
|---|---|---|
| `IngressHandler` | `Ingress(buf []byte, ctx Context) (Frame, error)` | TCP/UDP 拆帧、心跳应答和设备识别 |
| `CommandEncoder` | `Encode(cmd Command, ctx Context) (Frame, error)` | 编码下行指令 |
| `OperationSampler` | `OperationSamples() []OperationSample` | 提供 `ingress` 和 `encode` 校验样例 |

监听配置 `frameMaxBytes` 限制单帧字节数，取值 1 至 65536，省略或填 0 时按 65536 处理。TCP 超限仍未成帧时断开连接，UDP 丢弃超限数据报。

## 参考协议

| 示例 | 适用场景 |
|---|---|
| [smoke-mqtt](../examples/protocols/smoke-mqtt) | 光电烟感的 MQTT JSON 上报 |
| [electrical-fire-http](../examples/protocols/electrical-fire-http) | 电气火灾 HTTP JSON 上报和下行指令 |
| [water-pressure-tcp](../examples/protocols/water-pressure-tcp) | 消防水压 TCP HEX 拆帧 |
| [fire-modbus-tcp](../examples/protocols/fire-modbus-tcp) | MBAP 拆帧，水压、液位、剩余电流和线温寄存器解析，消音、复位和轮询指令 |
| [gb26875-tcp](../examples/protocols/gb26875-tcp) | GB/T 26875.3 主机接入、粘包分帧、`0x03` 自动确认和部件发现 |
| [gb26875-component-hex](../examples/protocols/gb26875-component-hex) | 独立解码子设备的遥测、火警和故障 |

GB/T 26875 和消防 Modbus TCP 示例从 1.0.1 起通过 `event.components` 按部件上报告警和恢复。若要自动登记子设备，使用 `gb26875-tcp` 1.1.0 或以上版本，在主机接入配置 `childProducts` 中将 `gb26875_component` 绑定到使用 `gb26875-component-hex` 的子设备模板。主机注册后，逐条或批量上报的部件由 `Frame.Children` 分发。

## 本地测试与打包

在仓库根目录执行。批量打包默认使用当前系统和架构，可设 `TARGET_OS=linux TARGET_ARCH=amd64`。多架构参数 `TARGET_PLATFORMS=linux/amd64,linux/arm64` 优先。

```bash
go test -count=1 ./examples/protocols/...
bash scripts/build-example-protocols.sh ./dist/protocols
```

单独打包光电烟感协议时，可直接指定目标平台。

```bash
go run ./cmd/proto-pack \
  -dir ./examples/protocols/smoke-mqtt \
  -out ./fire-smoke-mqtt-1.0.0.zip \
  -platforms linux/amd64
```

ZIP 中的 `manifest.json` 记录元数据、样例、各架构入口和 SHA-256 校验和，并默认声明 `batchDecode: true`。Linux 二进制位于 `bin/linux_<arch>/protocol`，支持 `describe`、单次执行、带 `requestId` 的常驻 `serve` 模式，以及 `decodeBatch` 批量帧解码（配合 `protocol-runner` 的 gRPC `InvokeBatch` 将同版本多条报文合并为单次 IPC 调用）。

## 发布与接入

1. 在「协议开发」上传 ZIP，或调用 `POST /api/v2/protocols/packages`，表单提交 `package` 和 `publish=true`。平台检查清单、二进制校验和及内置样例。分布式模式下上传时自动同步至 S3，其他节点按需拉取并校验 SHA-256 缓存。通过常驻模式探测的协议包使用 Worker 池。
2. 在「设备模板」选择已发布版本。升级前先用「模拟设备测试」只读预览，按同一连接的顺序输入报警帧和正常帧，核对部件标识与状态变化。预览不写入业务告警。旧版设备级活动告警需人工核实，新部件标识不会自动关闭旧告警。模板可用 `POST /api/v2/products/:id/protocol-binding/rollback` 回滚版本。
3. 在「设备管理」登记设备并绑定点位，按[设备接入说明](INTEGRATION.md)配置监听并核对上报结果。
