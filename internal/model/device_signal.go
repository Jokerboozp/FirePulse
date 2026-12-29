package model

// 设备健康信号类型常量，基于上报数据直接通过确定性规则计算，无需大模型。
const (
	// SignalStuckValue：数值属性在统计窗口内无变化（死值）。
	SignalStuckValue = "STUCK_VALUE"
	// SignalReportDrift：平均上报间隔与配置的上报周期偏差过大。
	SignalReportDrift = "REPORT_DRIFT"
	// SignalOutOfRange：一定比例的上报值超出物模型有效范围。
	SignalOutOfRange = "OUT_OF_RANGE"
	// SignalPeerOutlier：某属性均值与同模板其他设备显著偏离。
	SignalPeerOutlier = "PEER_OUTLIER"
)

// DeviceSignal 表示设备的单条健康信号。设备级信号（如上报漂移）的 Property 为空，Strength 取值范围为 0..1。
type DeviceSignal struct {
	TenantID    string         `json:"tenantId"`
	DeviceID    string         `json:"deviceId"`
	ProductID   string         `json:"productId"`
	SignalType  string         `json:"signalType"`
	Property    string         `json:"property,omitempty"`
	Strength    float64        `json:"strength"`
	WindowStart int64          `json:"windowStart"`
	WindowEnd   int64          `json:"windowEnd"`
	Evidence    map[string]any `json:"evidence,omitempty"`
	UpdatedAt   int64          `json:"updatedAt"`
}

// PropertyRange 为物模型有效值范围，用于统计越界值；边界为 nil 表示无限制。
type PropertyRange struct {
	ProductID string
	Property  string
	Min, Max  *float64
}

// DevicePropertyStat 汇总单个设备某数值属性在统计窗口内的指标。
type DevicePropertyStat struct {
	DeviceID   string  `json:"deviceId"`
	ProductID  string  `json:"productId"`
	Property   string  `json:"property"`
	Count      int64   `json:"count"`
	Min        float64 `json:"min"`
	Max        float64 `json:"max"`
	Mean       float64 `json:"mean"`
	StdDev     float64 `json:"stdDev"`
	OutOfRange int64   `json:"outOfRange"`
}

// DeviceReportStat 统计单个设备在窗口内的上报次数与起止时间。
type DeviceReportStat struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	Count     int64  `json:"count"`
	FirstAt   int64  `json:"firstAt"`
	LastAt    int64  `json:"lastAt"`
}
