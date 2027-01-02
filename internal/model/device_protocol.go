package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

type Product struct {
	VerificationRules *VerificationRules `json:"verificationRules,omitempty"`
	PreparationStatus string             `json:"preparationStatus,omitempty"`
	Reusable          bool               `json:"reusable"`
	ThingModel        *ThingModel        `json:"thingModel,omitempty"`
	ID                string             `json:"id"`
	TenantID          string             `json:"tenantId"`
	Name              string             `json:"name"`
	Category          string             `json:"category"`
	ProtocolPackageID string             `json:"protocolPackageId"`
	Transport         string             `json:"transport"`
	PayloadFormat     string             `json:"payloadFormat"`
	Status            string             `json:"status"`
	Description       string             `json:"description,omitempty"`
	Metadata          map[string]any     `json:"metadata,omitempty"`
	// ReportIntervalSec 为该模板下设备的上报周期，OfflineToleranceSec 为判定离线前的离线容差；
	// 为 0 时使用 DefaultReportIntervalSec / DefaultOfflineToleranceSec。
	ReportIntervalSec   int64                  `json:"reportIntervalSec,omitempty"`
	OfflineToleranceSec int64                  `json:"offlineToleranceSec,omitempty"`
	OfflineAlarmEnabled bool                   `json:"offlineAlarmEnabled,omitempty"`
	OfflineAlarmLevel   string                 `json:"offlineAlarmLevel,omitempty"`
	Listener            *ProductListenerConfig `json:"listener,omitempty"`
	CreatedAt           int64                  `json:"createdAt"`
	UpdatedAt           int64                  `json:"updatedAt"`
}

// ProductListenerConfig 直接在产品上配置产品级 TCP/UDP 监听，无需单独创建 DeviceAccessProfile。
type ProductListenerConfig struct {
	Enabled        bool   `json:"enabled"`
	Network        string `json:"network,omitempty"` // "tcp" 或 "udp"
	Host           string `json:"host,omitempty"`
	PublicHost     string `json:"publicHost,omitempty"`
	Port           int    `json:"port,omitempty"`
	AutoRegister   bool   `json:"autoRegister,omitempty"`
	IdleTimeoutSec int    `json:"idleTimeoutSec,omitempty"`
	FrameMaxBytes  int    `json:"frameMaxBytes,omitempty"`
}

// 模板与设备登记均未配置时的默认上报周期与离线容差。
const (
	DefaultReportIntervalSec   = 300
	DefaultOfflineToleranceSec = 60
)

// ValidateDeviceTiming 校验上报周期与离线容差配置；0 表示未设置。
func ValidateDeviceTiming(interval, tolerance int64) error {
	if interval != 0 && (interval < 10 || interval > 7*24*3600) {
		return fmt.Errorf("上报周期须在 10 秒到 7 天之间")
	}
	if tolerance < 0 || tolerance > 24*3600 {
		return fmt.Errorf("离线容差须在 0 到 1 天之间")
	}
	return nil
}

// ProtocolPackage 记录内置标准协议或预编译 Go 协议包的版本与运行配置。
type ProtocolPackage struct {
	ID            string         `json:"id"`
	TenantID      string         `json:"tenantId"`
	Name          string         `json:"name"`
	Version       string         `json:"version"`
	Protocol      string         `json:"protocol"`
	Transport     string         `json:"transport"`
	PayloadFormat string         `json:"payloadFormat"`
	ParserType    string         `json:"parserType"`
	Status        string         `json:"status"`
	Description   string         `json:"description,omitempty"`
	Config        map[string]any `json:"config,omitempty"`
	CreatedAt     int64          `json:"createdAt"`
	UpdatedAt     int64          `json:"updatedAt"`
}

// ProtocolDefinition 是协议族的稳定标识；可执行产物与映射内容保存在不可变的 ProtocolRelease 记录中。
type ProtocolDefinition struct {
	ID          string `json:"id"`
	TenantID    string `json:"tenantId"`
	Name        string `json:"name"`
	Vendor      string `json:"vendor,omitempty"`
	Description string `json:"description,omitempty"`
	CreatedAt   int64  `json:"createdAt"`
	UpdatedAt   int64  `json:"updatedAt"`
}

type ProtocolRelease struct {
	TenantID          string         `json:"tenantId"`
	ProtocolID        string         `json:"protocolId"`
	Version           string         `json:"version"`
	Transport         string         `json:"transport"`
	PayloadFormat     string         `json:"payloadFormat"`
	ParserType        string         `json:"parserType"`
	Status            string         `json:"status"`
	PointTableVersion string         `json:"pointTableVersion,omitempty"`
	Capabilities      []string       `json:"capabilities,omitempty"`
	Config            map[string]any `json:"config,omitempty"`
	Artifact          map[string]any `json:"artifact,omitempty"`
	CreatedAt         int64          `json:"createdAt"`
	PublishedAt       int64          `json:"publishedAt,omitempty"`
}

type ProductProtocolBinding struct {
	TenantID           string `json:"tenantId"`
	ProductID          string `json:"productId"`
	ProtocolID         string `json:"protocolId"`
	Version            string `json:"version"`
	PreviousVersion    string `json:"previousVersion,omitempty"`
	PreviousProtocolID string `json:"previousProtocolId,omitempty"`
	UpdatedAt          int64  `json:"updatedAt"`
}

type DeviceAccessProfile struct {
	ConnectionMode string                `json:"connectionMode,omitempty"` // listen（默认）或 dial
	WireFormat     string                `json:"wireFormat,omitempty"`     // modbus_tcp（默认）或 rtu_over_tcp
	Queries        []ProtocolQuery       `json:"queries,omitempty"`
	ChildProducts  []ChildProductBinding `json:"childProducts,omitempty"`

	CredentialRef string `json:"credentialRef,omitempty"`
	EndpointPath  string `json:"endpointPath,omitempty"`
	SerialPort    string `json:"serialPort,omitempty"`
	BaudRate      int    `json:"baudRate,omitempty"`
	Parity        string `json:"parity,omitempty"`
	StopBits      int    `json:"stopBits,omitempty"`
	// EdgeNodeID 仅保留用于拒绝历史遗留的远端节点分配请求。
	EdgeNodeID        string `json:"edgeNodeId,omitempty"`
	Mode              string `json:"mode,omitempty"`
	Network           string `json:"network,omitempty"`
	AutoRegister      bool   `json:"autoRegister,omitempty"`
	ID                string `json:"id"`
	TenantID          string `json:"tenantId"`
	DeviceID          string `json:"deviceId"`
	ProductID         string `json:"productId"`
	ProtocolID        string `json:"protocolId"`
	ProtocolVersion   string `json:"protocolVersion"`
	PointTableVersion string `json:"pointTableVersion"`
	CollectorID       string `json:"collectorId,omitempty"`
	Host              string `json:"host"`
	PublicHost        string `json:"publicHost,omitempty"` // 监听模式配置下提供给现场设备连接的地址。
	Port              int    `json:"port"`
	UnitID            int    `json:"unitId"`
	TimeoutMs         int    `json:"timeoutMs"`
	IdleTimeoutSec    int    `json:"idleTimeoutSec,omitempty"`
	FrameMaxBytes     int    `json:"frameMaxBytes,omitempty"`
	Retries           int    `json:"retries"`
	Enabled           bool   `json:"enabled"`
	RuntimeStatus     string `json:"runtimeStatus"`
	LastSuccessAt     int64  `json:"lastSuccessAt,omitempty"`
	LastErrorAt       int64  `json:"lastErrorAt,omitempty"`
	LastError         string `json:"lastError,omitempty"`
	CreatedAt         int64  `json:"createdAt"`
	UpdatedAt         int64  `json:"updatedAt"`
}

// AccessProfileSaveOptions 在编辑连接配置时原子施加管理 API 守卫；内部快照恢复使用独立事务。
type AccessProfileSaveOptions struct{ GuardTemplate bool }

// AccessProfileDisable 判断本次变更是否为纯运维停用而非未验证配置变更：仅允许 Enabled 标志及运行/配置时间戳不同。
func AccessProfileDisable(current, next DeviceAccessProfile) bool {
	if !current.Enabled || next.Enabled {
		return false
	}
	next.Enabled, next.UpdatedAt = current.Enabled, current.UpdatedAt
	return current.Configuration() == next.Configuration()
}

// Configuration 仅清除运行期观测字段，保留 UpdatedAt 作为配置版本号。
func (p DeviceAccessProfile) Configuration() string {
	p.RuntimeStatus, p.LastError = "", ""
	p.LastSuccessAt, p.LastErrorAt = 0, 0
	b, err := json.Marshal(p)
	if err != nil {
		return "invalid"
	}
	return string(b)
}

// ConfigurationFingerprint 标识网关使用的精确连接配置快照，运行期观测数据不会改变该归档指纹。
func (p DeviceAccessProfile) ConfigurationFingerprint() string {
	sum := sha256.Sum256([]byte(p.Configuration()))
	return hex.EncodeToString(sum[:])
}

type InspectionScope struct {
	SiteID         string   `json:"siteId,omitempty"`
	BuildingID     string   `json:"buildingId,omitempty"`
	DeviceCategory string   `json:"deviceCategory,omitempty"`
	Checkers       []string `json:"checkers,omitempty"`
}
type InspectionSamples struct {
	Messages []StandardMessage
	Switches int
}
type DeviceHealthItem struct {
	RepeatedFindings []string         `json:"repeatedFindings,omitempty"`
	BuildingID       string           `json:"buildingId,omitempty"`
	GatewayID        string           `json:"gatewayId,omitempty"`
	DeviceCategory   string           `json:"deviceCategory,omitempty"`
	Evidence         []map[string]any `json:"evidence,omitempty"`
	DeviceID         string           `json:"deviceId"`
	DeviceName       string           `json:"deviceName,omitempty"`
	ProductID        string           `json:"productId"`
	BusinessStatus   string           `json:"businessStatus"`
	DataStatus       string           `json:"dataStatus"`
	LastSeenAt       int64            `json:"lastSeenAt,omitempty"`
	ActiveAlarmCount int              `json:"activeAlarmCount"`
	Severity         string           `json:"severity"`
	Findings         []string         `json:"findings"`
}

type DeviceHealthReport struct {
	Scope         InspectionScope    `json:"scope"`
	Checks        []PluginResult     `json:"checks,omitempty"`
	ReportID      string             `json:"reportId,omitempty"`
	TriggerSource string             `json:"triggerSource,omitempty"` // "scheduled"（定时）| "manual"（手动）
	TotalItems    int                `json:"totalItems"`
	TenantID      string             `json:"tenantId,omitempty"`
	GeneratedAt   int64              `json:"generatedAt"`
	Summary       string             `json:"summary"`
	AIAdvice      string             `json:"aiAdvice,omitempty"`
	Counts        map[string]int     `json:"counts"`
	Items         []DeviceHealthItem `json:"items"`
	Warnings      []string           `json:"warnings,omitempty"`
}

// HealthInspectionJob 是单次巡检任务的持久化进度与结果记录，用于保证重启后进度和最新报告不丢失，且在所有 API 副本间可见。
type HealthInspectionJob struct {
	Scope   InspectionScope `json:"scope"`
	Attempt int             `json:"attempt,omitempty"`

	ID                   string             `json:"jobId"`
	TenantID             string             `json:"tenantId"`
	Actor                string             `json:"actor,omitempty"`
	Status               string             `json:"status"`
	Stage                string             `json:"stage"`
	Message              string             `json:"message"`
	Progress             int                `json:"progress"`
	EstimatedRemainingMs int64              `json:"estimatedRemainingMs"`
	StartedAt            int64              `json:"startedAt"`
	UpdatedAt            int64              `json:"updatedAt"`
	FinishedAt           int64              `json:"finishedAt"`
	Report               DeviceHealthReport `json:"report"`
	Error                string             `json:"error,omitempty"`
}

// AlarmAnalysisJob 是单次手动告警研判的持久化进度与结果记录。
// 同一告警在同一知识库作用域下同一时刻仅运行一个任务；持久化后重启不丢进度且所有 API 副本均可读取。
type AlarmAnalysisJob struct {
	DeviceAudience       string     `json:"deviceAudience,omitempty"`
	ID                   string     `json:"jobId"`
	TenantID             string     `json:"tenantId"`
	AlarmID              string     `json:"alarmId"`
	KnowledgeScope       string     `json:"knowledgeScope,omitempty"`
	Actor                string     `json:"actor,omitempty"`
	Status               string     `json:"status"`
	Stage                string     `json:"stage"`
	Message              string     `json:"message"`
	Progress             int        `json:"progress"`
	EstimatedRemainingMs int64      `json:"estimatedRemainingMs"`
	StartedAt            int64      `json:"startedAt"`
	UpdatedAt            int64      `json:"updatedAt"`
	FinishedAt           int64      `json:"finishedAt"`
	Analysis             AIAnalysis `json:"analysis"`
	Error                string     `json:"error,omitempty"`
}

// ManagedDevice 是设备台账/控制面记录；运行期在线状态单独存于 DeviceState，由 API 层关联返回。
type ManagedDevice struct {
	ID                 string            `json:"id"`
	TenantID           string            `json:"tenantId"`
	ProductID          string            `json:"productId"`
	Name               string            `json:"name"`
	Status             string            `json:"status"`
	DeviceRole         string            `json:"deviceRole"`
	GatewayID          string            `json:"gatewayId,omitempty"`
	RegistrationSource string            `json:"registrationSource,omitempty"`
	AutoRegistered     bool              `json:"autoRegistered,omitempty"`
	AccessKey          string            `json:"accessKey,omitempty"`
	SecretHash         string            `json:"-"`
	SecretHint         string            `json:"secretHint,omitempty"`
	Description        string            `json:"description,omitempty"`
	Tags               map[string]string `json:"tags,omitempty"`
	CreatedAt          int64             `json:"createdAt"`
	UpdatedAt          int64             `json:"updatedAt"`

	// 平台维护的连接字段；用户自定义标签保留在 Tags 中。
	Connector             string `json:"connector,omitempty"`
	ConnectorProfileID    string `json:"connectorProfileId,omitempty"`
	ChildAddress          string `json:"childAddress,omitempty"`
	ChildType             string `json:"childType,omitempty"`
	OnboardingRequestHash string `json:"onboardingRequestHash,omitempty"`
	// ReportIntervalSec 和 OfflineToleranceSec 非零时覆盖产品模板的默认上报与离线时序。
	ReportIntervalSec   int64 `json:"reportIntervalSec,omitempty"`
	OfflineToleranceSec int64 `json:"offlineToleranceSec,omitempty"`
	// MaintenanceUntil 在该 Unix 毫秒时间戳之前静默新的规则告警与离线告警。
	MaintenanceUntil  int64  `json:"maintenanceUntil,omitempty"`
	MaintenanceReason string `json:"maintenanceReason,omitempty"`
}

type DeviceCredential struct {
	AccessKey string `json:"accessKey"`
	Secret    string `json:"secret"`
}

const productListenerPrefix = "product-listener-"

func ProductListenerID(product string) string { return productListenerPrefix + product }

func IsProductListenerID(id string) bool {
	return strings.HasPrefix(id, productListenerPrefix) && len(id) > len(productListenerPrefix)
}

func ProductListenerProductID(id string) (string, bool) {
	if !IsProductListenerID(id) {
		return "", false
	}
	return strings.TrimPrefix(id, productListenerPrefix), true
}

func (p Product) ListenerProfile() (DeviceAccessProfile, bool) {
	l := p.Listener
	if p.Status != "ENABLED" || l == nil || !l.Enabled || l.Port < 1 || l.Port > 65535 {
		return DeviceAccessProfile{}, false
	}
	network := strings.ToLower(strings.TrimSpace(l.Network))
	if network == "" {
		network = "tcp"
		if strings.EqualFold(p.Transport, "udp") {
			network = "udp"
		}
	}
	host := strings.TrimSpace(l.Host)
	if host == "" {
		host = "0.0.0.0"
	}
	return DeviceAccessProfile{
		ID:             ProductListenerID(p.ID),
		TenantID:       p.TenantID,
		ProductID:      p.ID,
		Mode:           "listener",
		Network:        network,
		Host:           host,
		PublicHost:     strings.TrimSpace(l.PublicHost),
		Port:           l.Port,
		AutoRegister:   l.AutoRegister,
		TimeoutMs:      5000,
		IdleTimeoutSec: l.IdleTimeoutSec,
		FrameMaxBytes:  l.FrameMaxBytes,
		Enabled:        true,
	}, true
}
