package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
)

// CameraConfig 配置可选的摄像头视频接入（GB/T 28181 SIP +
// ZLMediaKit 媒体网关）及 RTSP/RTMP 出站拉流白名单。
type CameraConfig struct {
	ZLMURL          string
	ZLMSecret       string
	ZLMRTCPublicIP  string
	ZLMWebRTCHost   string
	SIPID           string
	SIPDomain       string
	SIPHost         string
	SIPPort         int
	SIPPassword     string
	AllowedCIDRs    []*net.IPNet
	HeartbeatExpiry int // 静默的 GB28181 设备被标记为离线前的超时秒数
	loadErr         error
}

// GB28181Configured 返回是否应启动 GB/T 28181 SIP 监听器。
func (c CameraConfig) GB28181Configured() bool {
	return c.ZLMURL != "" && c.SIPPort > 0 && c.SIPID != ""
}

func loadCameras() CameraConfig {
	sipID := strings.TrimSpace(get("IOT_GB28181_SIP_ID", "34020000002000000001"))
	sipDomain := strings.TrimSpace(get("IOT_GB28181_SIP_DOMAIN", ""))
	if sipDomain == "" && len(sipID) >= 10 {
		sipDomain = sipID[:10]
	}
	c := CameraConfig{
		ZLMURL:          strings.TrimRight(strings.TrimSpace(os.Getenv("IOT_ZLM_URL")), "/"),
		ZLMSecret:       strings.TrimSpace(os.Getenv("IOT_ZLM_SECRET")),
		ZLMRTCPublicIP:  strings.TrimSpace(os.Getenv("IOT_ZLM_RTP_HOST")),
		ZLMWebRTCHost:   strings.TrimSpace(os.Getenv("IOT_ZLM_RTC_HOST")),
		SIPID:           sipID,
		SIPDomain:       sipDomain,
		SIPHost:         strings.TrimSpace(os.Getenv("IOT_GB28181_SIP_HOST")),
		SIPPort:         int(int64ValueOrZero("IOT_GB28181_SIP_PORT", 5060)),
		SIPPassword:     strings.TrimSpace(os.Getenv("IOT_GB28181_DEFAULT_PASSWORD")),
		HeartbeatExpiry: int(int64Value("IOT_GB28181_HEARTBEAT_EXPIRY", 180)),
	}
	if c.ZLMRTCPublicIP == "" {
		c.ZLMRTCPublicIP = c.ZLMWebRTCHost
	}
	if c.ZLMRTCPublicIP == "" {
		c.ZLMRTCPublicIP = c.SIPHost
	}
	var errs []error
	if c.ZLMURL != "" {
		if u, err := url.Parse(c.ZLMURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			errs = append(errs, fmt.Errorf("IOT_ZLM_URL must be an HTTP(S) URL without embedded credentials"))
		}
	}
	if c.SIPPort < 0 || c.SIPPort > 65535 {
		errs = append(errs, fmt.Errorf("IOT_GB28181_SIP_PORT must be between 0 and 65535"))
	}
	rawCIDRs := get("IOT_CAMERA_ALLOWED_CIDRS", "10.0.0.0/8,172.16.0.0/12,192.168.0.0/16")
	for _, item := range strings.Split(rawCIDRs, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		_, network, err := net.ParseCIDR(item)
		if err != nil {
			errs = append(errs, fmt.Errorf("IOT_CAMERA_ALLOWED_CIDRS contains an invalid CIDR %q", item))
			continue
		}
		c.AllowedCIDRs = append(c.AllowedCIDRs, network)
	}
	c.loadErr = errors.Join(errs...)
	return c
}
