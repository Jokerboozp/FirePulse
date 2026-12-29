package platformapp

import (
	"context"
	"net"
	"net/http"
	"strings"
	"time"

	"iot-platform/internal/netguard"
	"iot-platform/internal/protocolrunner"
)

// healthcheck 实现 `iot-platform healthcheck` 容器健康探针：
// distroless 镜像不含 Shell 或 HTTP 客户端，因此直接请求本进程的 /health/live
// 并返回退出码，无需其他配置。
func healthcheck(addr string) int {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		host, port = "", "8080"
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := http.Client{Timeout: 3 * time.Second, Transport: netguard.Direct()}
	response, err := client.Get("http://" + net.JoinHostPort(host, port) + "/health/live")
	if err != nil {
		return 1
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

// runnerHealthcheck 实现 `iot-platform runner-healthcheck`，用于探测无网络环境的
// protocol-runner 容器：通过运行器的 Unix Socket 调用 gRPC Health 接口。
func runnerHealthcheck(socket string) int {
	socket = strings.TrimSpace(socket)
	if socket == "" {
		return 1
	}
	client := protocolrunner.NewClient(socket)
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if client.Health(ctx) != nil {
		return 1
	}
	return 0
}
