package onboarding

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/parser"

	"iot-platform/internal/ratelimit"
)

var segment = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
var ErrAuth = errors.New("invalid or disabled device credential")
var ErrRate = errors.New("device rate limit exceeded")

// ErrUnavailable 表示因仓储故障暂时无法校验设备凭据；
// 调用方应返回 503 让设备重试，避免把有效凭据误判为已吊销。
var ErrUnavailable = errors.New("device credential check temporarily unavailable")

type Service struct {
	RevokeUsername func(context.Context, string) error
	PublishCommand func(context.Context, string, []byte, byte, bool) error
	Repo           Store

	AllowedCIDRs []string
	// Limiter 维护按设备与按接入键维度的限流配额。
	Limiter        *ratelimit.Local
	ListenerStatus func(string, string) (string, string, int64)
	MQTTHealth     func(context.Context) error
	LoadRaw        func(context.Context, model.RawArchiveIndex) (model.RawMessage, error)
	PublicHTTP     string
	PublicMQTT     string
}

func New(repo Store, cidrs []string) *Service {
	return &Service{Repo: repo, AllowedCIDRs: cidrs, Limiter: ratelimit.NewLocal()}
}

func Hash(secret string) string { h := sha256.Sum256([]byte(secret)); return hex.EncodeToString(h[:]) }
func Credential() (model.DeviceCredential, error) {
	b := make([]byte, 40)
	if _, err := rand.Read(b); err != nil {
		return model.DeviceCredential{}, err
	}
	return model.DeviceCredential{AccessKey: "dk_" + hex.EncodeToString(b[:8]), Secret: "ds_" + hex.EncodeToString(b[8:])}, nil
}
func (s *Service) Authenticate(ctx context.Context, key, secret string) (model.ManagedDevice, error) {
	d, _, err := s.authenticate(ctx, key, secret)
	return d, err
}

func (s *Service) AuthenticateForIngest(ctx context.Context, key, secret string) (model.ManagedDevice, error) {
	d, p, err := s.authenticate(ctx, key, secret)
	if err != nil {
		return model.ManagedDevice{}, err
	}
	if p.Status != "ENABLED" || (d.Connector != "MQTT" && d.Connector != "HTTP") {
		return model.ManagedDevice{}, ErrAuth
	}
	return d, nil
}

func (s *Service) authenticate(ctx context.Context, key, secret string) (model.ManagedDevice, model.Product, error) {
	if key == "" || secret == "" {
		return model.ManagedDevice{}, model.Product{}, ErrAuth
	}
	d, err := s.Repo.GetManagedDeviceByAccessKey(ctx, key)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return model.ManagedDevice{}, model.Product{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	if err != nil || d.Status != "ENABLED" || !hmac.Equal([]byte(d.SecretHash), []byte(Hash(secret))) {
		return model.ManagedDevice{}, model.Product{}, ErrAuth
	}
	p, err := s.Repo.GetProduct(ctx, d.TenantID, d.ProductID)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return model.ManagedDevice{}, model.Product{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	if err != nil || !d.UsesPlatformCredentials(p) {
		return model.ManagedDevice{}, model.Product{}, ErrAuth
	}
	return d, p, nil
}
func (s *Service) Allow(key string) bool { return s.AllowRate(key, 20) }

// AllowRate 对 key 施加每秒 perSecond 次请求的固定 1 秒时间窗限流。
func (s *Service) AllowRate(key string, perSecond int) bool {
	return s.Limiter.Allow("rate\x00"+key, perSecond, time.Second)
}

// StandardRaw 绝不从载荷中信任租户/设备身份或解析器元数据。
func StandardRaw(tenant, product, device, kind, transport string, payload []byte) (model.RawMessage, error) {
	r := model.RawMessage{TenantID: tenant, ProductID: product, DeviceID: device, Protocol: parser.StandardProtocolID, ProtocolID: parser.StandardProtocolID, ProtocolVersion: "1.0.0", Transport: transport, Source: "standard-" + strings.ToLower(transport), PayloadFormat: "json", Payload: append(json.RawMessage(nil), payload...), Headers: map[string]string{"messageKind": kind}}
	if !segment.MatchString(tenant) || !segment.MatchString(product) || !segment.MatchString(device) || len(payload) > 64<<10 {
		return r, fmt.Errorf("%w: invalid identity or payload exceeds 64 KiB", model.ErrInvalidIngress)
	}
	r.Normalize(time.Now())
	std, err := (parser.StandardParser{}).Parse(r)
	if err != nil {
		return r, fmt.Errorf("%w: %v", model.ErrInvalidIngress, err)
	}
	clientID, _ := std.Raw["id"].(string)
	r.Metadata = map[string]any{"clientMessageId": clientID, "deviceTimestamp": std.Timestamp}
	r.MessageID = "raw_std_" + Hash(tenant + "\x00" + product + "\x00" + device + "\x00" + kind + "\x00" + clientID)[:32]
	return r, nil
}
func (s *Service) PrepareStandard(ctx context.Context, tenant, product, device, kind, transport string, payload []byte) (model.RawMessage, error) {
	d, err := s.Repo.GetManagedDevice(ctx, tenant, device)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return model.RawMessage{}, err
	}
	if err != nil || d.Status != "ENABLED" || d.SecretHash == "" || d.ProductID != product {
		return model.RawMessage{}, ErrAuth
	}
	if d.Connector != "MQTT" && d.Connector != "HTTP" {
		return model.RawMessage{}, ErrAuth
	}
	p, err := s.Repo.GetProduct(ctx, tenant, product)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return model.RawMessage{}, err
	}
	if err != nil || p.Status != "ENABLED" || !d.UsesPlatformCredentials(p) {
		return model.RawMessage{}, ErrAuth
	}
	if !s.Allow(tenant + "\x00" + device) {
		return model.RawMessage{}, ErrRate
	}
	return StandardRaw(tenant, product, device, kind, transport, payload)
}
