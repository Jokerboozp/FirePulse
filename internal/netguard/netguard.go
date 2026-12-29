// Package netguard 阻止平台主动发起的 HTTP 请求访问内部网络。
// 凡拉取运维配置 URL 的集成（外部数据、第三方媒体、通知 Webhook、AI 提供商）
// 均通过 Policy 建立连接；它在 DNS 解析后校验实际拨号地址，从而同时拦截重绑定到内网的公网域名。
package netguard

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"
)

// ErrDenied 标识目标地址未被策略放行而拒绝连接。
var ErrDenied = errors.New("目标地址属于内网、回环或元数据地址，未列入允许网段")

// AlwaysDenied 定义绝对禁止访问的网段，即使配置在允许 CIDR 中也不放行：
// 包含云元数据服务、链路本地、多播、广播及未指定地址段。
var AlwaysDenied = []netip.Prefix{
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("100.100.100.200/32"), // 阿里云元数据地址
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("fd00:ec2::254/128"), // AWS IPv6 元数据地址
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("ff00::/8"),
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("255.255.255.255/32"),
}

// internal 定义仅在列入 Policy.Allowed 时才允许访问的内网地址段。
var internal = []netip.Prefix{
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("100.64.0.0/10"), // 运营商级 NAT（CGNAT），同时用于云内部服务
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("198.18.0.0/15"),
}

// Policy 允许访问公网地址以及 Allowed 中指定的内网网段。
type Policy struct {
	Allowed []netip.Prefix
}

// Denied 返回 addr 是否落入 AlwaysDenied 网段。
func Denied(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, p := range AlwaysDenied {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// AllowedAddr 返回策略是否允许连接目标地址 addr。
func (p Policy) AllowedAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsUnspecified() || Denied(addr) {
		return false
	}
	for _, prefix := range p.Allowed {
		if prefix.Contains(addr) {
			return true
		}
	}
	for _, prefix := range internal {
		if prefix.Contains(addr) {
			return false
		}
	}
	return !addr.IsLoopback() && !addr.IsPrivate() && !addr.IsLinkLocalUnicast() && !addr.IsMulticast()
}

// Control 作为 net.Dialer 的 Control 回调函数，对每次连接（含重定向与重试）
// 解析后的实际地址强制执行访问策略。
func (p Policy) Control(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !p.AllowedAddr(addr) {
		return fmt.Errorf("%w：%s", ErrDenied, host)
	}
	return nil
}

// Transport 返回仅拨号允许地址的 HTTP Transport，并忽略代理环境变量，
// 防止请求（及其凭据）绕过地址校验被发往代理。
func (p Policy) Transport() *http.Transport {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: p.Control}
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// directTransport 供平台内部组件客户端共享。
var directTransport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	return t
}()

// Direct 返回面向平台内部组件的 Transport，忽略 HTTP_PROXY 等代理变量，
// 避免内部请求及服务凭据被发往外部代理。
func Direct() *http.Transport { return directTransport }

// FromIPNets 将旧配置字段使用的 net.IPNet 列表转换为 netip.Prefix 切片。
func FromIPNets(networks []*net.IPNet) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(networks))
	for _, n := range networks {
		if n == nil {
			continue
		}
		addr, ok := netip.AddrFromSlice(n.IP)
		if !ok {
			continue
		}
		ones, _ := n.Mask.Size()
		out = append(out, netip.PrefixFrom(addr.Unmap(), ones).Masked())
	}
	return out
}

// PrivateNetworks 放行所有内网网段（仍始终禁止元数据与链路本地地址），
// 适用于连接平台管理员自建服务的客户端（例如局域网内自托管模型）。
var PrivateNetworks = Policy{Allowed: internal}

// LocalHost 返回 host（主机名或 IP 字面量）是否指向本地网络：
// 回环或私有 IP 字面量、"localhost" 或单标签主机名（如 Compose 服务名）。
// 发往此类主机的明文 HTTP 流量不会跨越公网。
func LocalHost(host string) bool {
	host = strings.Trim(strings.ToLower(strings.TrimSpace(host)), "[]")
	if host == "" {
		return false
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if Denied(addr) {
			return false
		}
		for _, prefix := range internal {
			if prefix.Contains(addr) {
				return true
			}
		}
		return false
	}
	return host == "localhost" || !strings.Contains(host, ".")
}

// Loopback 仅允许访问本地回环地址，供测试中访问 httptest 服务使用。
var Loopback = Policy{Allowed: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}}
