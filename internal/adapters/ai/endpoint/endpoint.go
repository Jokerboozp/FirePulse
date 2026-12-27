// Package endpoint shares the deployment's local model host list and provider HTTP policy.
package endpoint

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/netguard"
	"iot-platform/internal/ports"
)

var (
	hostsMu          sync.RWMutex
	hosts            = ports.DefaultLocalAIHosts
	transport        = netguard.PrivateNetworks.Transport()
	ErrHTTPSRequired = errors.New("AI provider base URL must use HTTPS unless it is on the local network")
)

func SetLocalHosts(value string) {
	hostsMu.Lock()
	hosts = value
	hostsMu.Unlock()
}

func LocalHosts() string {
	hostsMu.RLock()
	defer hostsMu.RUnlock()
	return hosts
}

func ProviderURL(raw, localHosts string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "?#") || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("AI provider base URL must be an absolute HTTP(S) URL without credentials, query or fragment")
	}
	if u.Scheme != "https" && !netguard.LocalHost(u.Hostname()) && !ports.LocalAIEndpoint(raw, localHosts) {
		return nil, ErrHTTPSRequired
	}
	return u, nil
}

func Client(origin *url.URL, timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("too many AI provider redirects")
		}
		if !strings.EqualFold(req.URL.Scheme, origin.Scheme) || !strings.EqualFold(req.URL.Host, origin.Host) {
			return errors.New("cross-origin AI provider redirect rejected")
		}
		return nil
	}}
}
