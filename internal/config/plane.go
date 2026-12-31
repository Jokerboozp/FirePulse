package config

import (
	"fmt"
	"regexp"
	"runtime"
	"time"
)

type Plane struct {
	Cluster, Compression                                  string
	RawDays, TelemetryDays, TraceDays                     int
	DecodeBatch, FlowWorkers, MaxNodes, MaxHops           int
	DataPlane, ProcessRole                                string
	Brokers, Shards                                       []string
	CHDatabase, CHUser, CHPassword                        string
	S3Endpoint, S3Key, S3Secret, RedisAddr, RedisPassword string
	S3SSL                                                 bool
	IngressWorkers, BatchRows, StateRows                  int
	BatchInterval, StateInterval                          time.Duration
}

func loadPlane() Plane {
	p := Plane{DataPlane: get("IOT_DATA_PLANE", "standalone"), ProcessRole: get("IOT_PROCESS_ROLE", "combined"), IngressWorkers: int(int64Value("IOT_PROTOCOL_INGRESS_WORKERS", int64(max(256, runtime.NumCPU()*64))))}
	p.DecodeBatch = int(int64Value("IOT_PROTOCOL_DECODE_BATCH_SIZE", 256))
	p.FlowWorkers = int(int64Value("IOT_FLOW_ASYNC_WORKERS", 4))
	p.MaxNodes = int(int64Value("IOT_FLOW_MAX_NODES", 32))
	p.MaxHops = int(int64Value("IOT_FLOW_MAX_HOPS", 3))
	if !p.Distributed() {
		return p
	}
	p.Cluster = get("IOT_CLICKHOUSE_CLUSTER", "")
	p.RawDays = int(int64Value("IOT_RETENTION_RAW_DAYS", 7))
	p.TelemetryDays = int(int64Value("IOT_RETENTION_TELEMETRY_DAYS", 90))
	p.TraceDays = int(int64Value("IOT_RETENTION_FLOW_TRACE_DAYS", 14))
	p.Compression = get("IOT_KAFKA_COMPRESSION", "lz4")
	p.Brokers = split(get("IOT_KAFKA_BROKERS", ""))
	p.Shards = split(get("IOT_CLICKHOUSE_ADDRS", ""))
	p.CHDatabase = get("IOT_CLICKHOUSE_DATABASE", "firepulse")
	p.CHUser = get("IOT_CLICKHOUSE_USER", "iot")
	p.CHPassword = get("IOT_CLICKHOUSE_PASSWORD", "")
	p.S3Endpoint = get("IOT_S3_ENDPOINT", "")
	p.S3Key = get("IOT_S3_ACCESS_KEY", "")
	p.S3Secret = get("IOT_S3_SECRET_KEY", "")
	p.S3SSL = boolValue("IOT_S3_USE_SSL", true)
	p.RedisAddr = get("IOT_REDIS_ADDR", "")
	p.RedisPassword = get("IOT_REDIS_PASSWORD", "")
	p.BatchRows = int(int64Value("IOT_CH_BATCH_ROWS", 10000))
	p.BatchInterval = duration("IOT_CH_BATCH_INTERVAL", 200*time.Millisecond)
	p.StateRows = int(int64Value("IOT_STATE_FLUSH_BATCH_SIZE", 3000))
	p.StateInterval = duration("IOT_STATE_FLUSH_INTERVAL", 3*time.Second)
	return p
}
func (p Plane) Distributed() bool { return p.DataPlane == "distributed" }
func (p Plane) API() bool {
	return p.ProcessRole == "" || p.ProcessRole == "combined" || p.ProcessRole == "api"
}
func (p Plane) Ingress() bool {
	return p.ProcessRole == "" || p.ProcessRole == "combined" || p.ProcessRole == "ingestor"
}
func (p Plane) Process() bool {
	return p.ProcessRole == "" || p.ProcessRole == "combined" || p.ProcessRole == "processor"
}
func (p Plane) validate(dsn string) error {
	if p.DataPlane != "" && p.DataPlane != "standalone" && !p.Distributed() {
		return fmt.Errorf("invalid IOT_DATA_PLANE")
	}
	if p.DataPlane != "" && (p.DecodeBatch < 1 || p.DecodeBatch > 256 || p.FlowWorkers < 1 || p.FlowWorkers > 256 || p.MaxNodes < 1 || p.MaxNodes > 32 || p.MaxHops < 1 || p.MaxHops > 3) {
		return fmt.Errorf("invalid protocol batch or flow limits")
	}
	if !p.API() && !p.Process() && !p.Ingress() {
		return fmt.Errorf("invalid IOT_PROCESS_ROLE")
	}
	if p.IngressWorkers < 0 || p.IngressWorkers > 65536 || p.DataPlane != "" && p.IngressWorkers == 0 {
		return fmt.Errorf("invalid IOT_PROTOCOL_INGRESS_WORKERS")
	}
	if !p.Distributed() {
		if !p.Ingress() || !p.API() {
			return fmt.Errorf("split roles require distributed mode")
		}
		return nil
	}
	if p.Cluster != "" && !regexp.MustCompile("^[a-zA-Z_][a-zA-Z_0-9]*$").MatchString(p.Cluster) {
		return fmt.Errorf("invalid ClickHouse cluster")
	}
	if min(p.RawDays, p.TelemetryDays, p.TraceDays) < 1 || max(p.RawDays, p.TelemetryDays, p.TraceDays) > 36500 {
		return fmt.Errorf("invalid retention days")
	}
	if p.Compression != "lz4" && p.Compression != "zstd" && p.Compression != "none" {
		return fmt.Errorf("invalid Kafka compression")
	}
	if dsn == "" || len(p.Brokers) == 0 || len(p.Shards) == 0 || p.S3Endpoint == "" || p.S3Key == "" || p.S3Secret == "" || p.RedisAddr == "" {
		return fmt.Errorf("distributed mode requires PostgreSQL, Kafka, ClickHouse, S3 credentials and Redis")
	}
	if p.BatchRows < 1 || p.BatchRows > 100000 || p.StateRows < 1 || p.StateRows > 10000 || p.BatchInterval <= 0 || p.StateInterval <= 0 {
		return fmt.Errorf("invalid distributed batch settings")
	}
	return nil
}
