package cameras

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

const (
	AccessTypeGB28181 = "gb28181"
	AccessTypeRTSP    = "rtsp"
	AccessTypeRTMP    = "rtmp"
	AccessTypeHLS     = "hls"
	AccessTypeFLV     = "flv"

	TransportTCPPassive = "tcp_passive"
	TransportUDP        = "udp"

	StatusOnline  = "online"
	StatusOffline = "offline"
	StatusUnknown = "unknown"

	BindDevice   = "device"
	BindFloor    = "floor"
	BindBuilding = "building"
	BindUnit     = "unit"
)

var (
	ErrNotFound         = errors.New("资源不存在")
	ErrConflict         = errors.New("资源已存在")
	ErrMediaUnavailable = errors.New("流媒体服务未配置，请设置 IOT_ZLM_URL 并启动 video profile")
	ErrGBUnavailable    = errors.New("国标 GB/T 28181 服务未启用")
	ErrDeviceOffline    = errors.New("国标设备当前离线，无法发起点播或目录同步")

	gbCodePattern = regexp.MustCompile(`^[0-9]{10,20}$`)
)

// ValidationError 标识调用方输入校验错误，映射为 HTTP 422。
type ValidationError struct{ Msg string }

func (e ValidationError) Error() string { return e.Msg }

func Invalid(msg string) error { return ValidationError{Msg: msg} }

// GBDevice 表示通过 GB/T 28181 SIP 注册的 IPC 或 NVR 设备。
type GBDevice struct {
	ID              string `json:"id"`
	TenantID        string `json:"tenantId"`
	GBDeviceID      string `json:"gbDeviceId"`
	Name            string `json:"name"`
	Vendor          string `json:"vendor,omitempty"`
	Transport       string `json:"transport"`
	PasswordEnc     string `json:"-"`
	HasPassword     bool   `json:"hasPassword"`
	RemoteIP        string `json:"remoteIp,omitempty"`
	RemotePort      int    `json:"remotePort,omitempty"`
	Status          string `json:"status"`
	LastHeartbeatAt int64  `json:"lastHeartbeatAt,omitempty"`
	SiteID          string `json:"siteId,omitempty"`
	BuildingID      string `json:"buildingId,omitempty"`
	Enabled         bool   `json:"enabled"`
	CreatedAt       int64  `json:"createdAt"`
	UpdatedAt       int64  `json:"updatedAt"`
}

// Camera 表示单个视频通道（GB/T 28181 通道或 RTSP/RTMP/HLS/FLV 摄像头）。
type Camera struct {
	ID              string   `json:"id"`
	TenantID        string   `json:"tenantId"`
	Name            string   `json:"name"`
	Code            string   `json:"code,omitempty"`
	AccessType      string   `json:"accessType"`
	GBDeviceID      string   `json:"gbDeviceId,omitempty"`
	GBChannelID     string   `json:"gbChannelId,omitempty"`
	StreamURLEnc    string   `json:"-"`
	SubStreamURLEnc string   `json:"-"`
	StreamURL       string   `json:"streamUrl,omitempty"`    // 仅用于脱敏展示的拉流地址
	SubStreamURL    string   `json:"subStreamUrl,omitempty"` // 仅用于脱敏展示的子码流地址
	HasStreamURL    bool     `json:"hasStreamUrl"`
	HasSubStreamURL bool     `json:"hasSubStreamUrl"`
	Vendor          string   `json:"vendor,omitempty"`
	SiteID          string   `json:"siteId,omitempty"`
	BuildingID      string   `json:"buildingId,omitempty"`
	FloorID         string   `json:"floorId,omitempty"`
	X               *float64 `json:"x,omitempty"`
	Y               *float64 `json:"y,omitempty"`
	Status          string   `json:"status"`
	LastCheckedAt   int64    `json:"lastCheckedAt,omitempty"`
	LastError       string   `json:"lastError,omitempty"`
	Enabled         bool     `json:"enabled"`
	CreatedAt       int64    `json:"createdAt"`
	UpdatedAt       int64    `json:"updatedAt"`
}

// CameraBinding 将摄像头关联到设备、楼层、建筑或单位，用于告警联动。
type CameraBinding struct {
	ID         string `json:"id"`
	TenantID   string `json:"tenantId"`
	CameraID   string `json:"cameraId"`
	TargetType string `json:"targetType"`
	TargetID   string `json:"targetId"`
	Priority   int    `json:"priority"`
	AutoPopup  bool   `json:"autoPopup"`
	CreatedAt  int64  `json:"createdAt"`
}

// LinkedCamera 表示与告警匹配到的摄像头及其联动元数据。
type LinkedCamera struct {
	Camera
	MatchSource string `json:"matchSource"` // 匹配来源：device | floor | floor_point | building
	Priority    int    `json:"priority"`
	AutoPopup   bool   `json:"autoPopup"`
}

// PlaySession 描述已鉴权的短时效播放会话。
type PlaySession struct {
	CameraID     string `json:"cameraId"`
	CameraName   string `json:"cameraName"`
	Profile      string `json:"profile"` // 码流类型：main | sub
	App          string `json:"app"`
	Stream       string `json:"stream"`
	Token        string `json:"token"`
	ExpiresAt    int64  `json:"expiresAt"`
	WebRTCURL    string `json:"webrtcUrl"`
	FLVURL       string `json:"flvUrl"`
	MP4URL       string `json:"mp4Url,omitempty"`
	Preferred    string `json:"preferred"` // 首选播放协议：webrtc | mp4
	HasSubStream bool   `json:"hasSubStream"`
}

// RecordingItem 描述单条历史录像片段（GB/T 28181 NVR 或本地 ZLMediaKit MP4 片段）。
type RecordingItem struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Source    string `json:"source"` // 录像来源：gb28181 | zlm_mp4
	StartTime string `json:"startTime"`
	EndTime   string `json:"endTime,omitempty"`
	FilePath  string `json:"filePath,omitempty"`
}

// CameraFilter 用于按租户筛选摄像头列表。
type CameraFilter struct {
	TenantID   string
	SiteID     string
	BuildingID string
	FloorID    string
	AccessType string
	GBDeviceID string
	Keyword    string
}

// Store 定义持久化契约，由 PostgreSQL 及测试用内存存储实现。
type Store interface {
	ListGBDevices(ctx context.Context, tenantID string) ([]GBDevice, error)
	GetGBDevice(ctx context.Context, tenantID, id string) (GBDevice, error)
	FindGBDeviceByCode(ctx context.Context, gbDeviceID string) (GBDevice, error)
	SaveGBDevice(ctx context.Context, dev GBDevice) (GBDevice, error)
	UpdateGBDeviceRuntime(ctx context.Context, id, remoteIP string, remotePort int, status string, heartbeatAt int64) error
	MarkExpiredGBDevicesOffline(ctx context.Context, cutoff int64) ([]string, error)
	DeleteGBDevice(ctx context.Context, tenantID, id string) error

	ListCameras(ctx context.Context, filter CameraFilter) ([]Camera, error)
	GetCamera(ctx context.Context, tenantID, id string) (Camera, error)
	SaveCamera(ctx context.Context, cam Camera) (Camera, error)
	UpsertGBChannel(ctx context.Context, cam Camera) (Camera, error)
	UpdateCameraStatus(ctx context.Context, tenantID, id, status string, checkedAt int64, lastErr string) error
	UpdateGBDeviceCamerasStatus(ctx context.Context, gbDeviceID, status string, checkedAt int64) error
	DeleteCamera(ctx context.Context, tenantID, id string) error

	ListCameraBindings(ctx context.Context, tenantID, cameraID string) ([]CameraBinding, error)
	ListTenantBindings(ctx context.Context, tenantID string) ([]CameraBinding, error)
	MatchAlarmCandidates(ctx context.Context, tenantID, deviceID, floorID, buildingID, unitID string) ([]Camera, []CameraBinding, error)
	ReplaceCameraBindings(ctx context.Context, tenantID, cameraID string, bindings []CameraBinding) ([]CameraBinding, error)
}

// Cipher 使用 AES-256-GCM 加密摄像头流地址与 GB/T 28181 密码。
type Cipher struct{ aead cipher.AEAD }

func NewCipher(secret string) (*Cipher, error) {
	if strings.TrimSpace(secret) == "" {
		return nil, errors.New("摄像头凭据加密密钥未配置")
	}
	sum := sha256.Sum256([]byte("firepulse/cameras/secrets/v1\x00" + secret))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Cipher{aead: aead}, nil
}

func (c *Cipher) Seal(tenant, entityID, plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := c.aead.Seal(nonce, nonce, []byte(plain), []byte(tenant+"\x00"+entityID))
	return "v1:" + base64.RawStdEncoding.EncodeToString(sealed), nil
}

func (c *Cipher) Open(tenant, entityID, value string) (string, error) {
	if value == "" {
		return "", nil
	}
	if !strings.HasPrefix(value, "v1:") {
		return "", errors.New("摄像头凭据格式无效")
	}
	sealed, err := base64.RawStdEncoding.DecodeString(strings.TrimPrefix(value, "v1:"))
	if err != nil || len(sealed) < c.aead.NonceSize() {
		return "", errors.New("摄像头凭据解密失败")
	}
	plain, err := c.aead.Open(nil, sealed[:c.aead.NonceSize()], sealed[c.aead.NonceSize():], []byte(tenant+"\x00"+entityID))
	if err != nil {
		return "", errors.New("摄像头凭据解密失败")
	}
	return string(plain), nil
}

// MaskStreamURL 剔除流地址中的内嵌凭据，便于前端安全展示。
func MaskStreamURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "***"
	}
	if u.User != nil {
		u.User = url.User("***")
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			lower := strings.ToLower(k)
			if strings.Contains(lower, "pass") || strings.Contains(lower, "pwd") || strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "key") {
				q.Set(k, "***")
			}
		}
		u.RawQuery = q.Encode()
	}
	return u.String()
}

func NewID(prefix string) string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(buf))
}

func ValidGBCode(code string) bool {
	return gbCodePattern.MatchString(strings.TrimSpace(code))
}

func ValidAccessType(v string) bool {
	switch v {
	case AccessTypeGB28181, AccessTypeRTSP, AccessTypeRTMP, AccessTypeHLS, AccessTypeFLV:
		return true
	default:
		return false
	}
}

func ValidBindTargetType(v string) bool {
	switch v {
	case BindDevice, BindFloor, BindBuilding, BindUnit:
		return true
	default:
		return false
	}
}
