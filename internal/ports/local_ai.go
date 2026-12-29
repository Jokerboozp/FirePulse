package ports

import (
	"net"
	"net/url"
	"strings"
)

// DefaultLocalAIHosts 为随平台一同部署的向量与重排服务主机名（Compose 服务名）。
const DefaultLocalAIHosts = "embedding,reranker"

// LocalAIEndpoint 判断 rawURL 是否指向本地自部署模型服务：其主机名位于逗号分隔的 hosts（主机名、IP 或 CIDR）中。
// 此类服务可使用明文 HTTP、内网地址且无需 API 密钥；其余外部模型端点均须使用 HTTPS API。
func LocalAIEndpoint(rawURL, hosts string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	host := strings.ToLower(u.Hostname())
	ip := net.ParseIP(host)
	for _, entry := range strings.Split(hosts, ",") {
		entry = strings.ToLower(strings.TrimSpace(entry))
		switch {
		case entry == "":
		case entry == host:
			return true
		case ip != nil && strings.Contains(entry, "/"):
			if _, network, err := net.ParseCIDR(entry); err == nil && network.Contains(ip) {
				return true
			}
		}
	}
	return false
}
