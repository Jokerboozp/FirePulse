package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// RetentionConfig 限制流量驱动型数据在 PostgreSQL 中的保留时长。
// 天数为 0 表示永久保留。由运维人员维护的业务记录（设备、规则、用户）
// 不会被此策略清理。
type RetentionConfig struct {
	Enabled bool
	// At 是每日清理任务的执行时刻（格式 "HH:MM"，按 Timezone 解释）。
	At string
	// Timezone 定义每日数据保留清理任务的时区。
	Timezone string
	// BatchSize 控制每条语句删除的行数，语句间短暂休眠以避免清理独占数据库。
	BatchSize  int
	BatchPause time.Duration

	AlarmDays       int
	AuditDays       int
	StandardDays    int
	RawDays         int
	StateEventDays  int
	AILogDays       int
	ReservationDays int
	// TaskDays 控制已完成指令、接入批次、回放记录和健康巡检记录的保留天数。
	TaskDays       int
	retentionError error
}

func loadRetention() RetentionConfig {
	c := RetentionConfig{
		Enabled:    boolValue("IOT_RETENTION_ENABLED", true),
		At:         strings.TrimSpace(get("IOT_RETENTION_TIME", "03:30")),
		Timezone:   strings.TrimSpace(get("IOT_RETENTION_TIMEZONE", "Asia/Shanghai")),
		BatchSize:  int(int64Value("IOT_RETENTION_BATCH_SIZE", 5000)),
		BatchPause: duration("IOT_RETENTION_BATCH_PAUSE", 200*time.Millisecond),
	}
	for _, item := range []struct {
		target   *int
		name     string
		fallback int
	}{
		{&c.AlarmDays, "IOT_RETENTION_ALARM_DAYS", 1095},
		{&c.AuditDays, "IOT_RETENTION_AUDIT_DAYS", 7},
		{&c.StandardDays, "IOT_RETENTION_STANDARD_DAYS", 90},
		{&c.RawDays, "IOT_RETENTION_RAW_DAYS", 7},
		{&c.StateEventDays, "IOT_RETENTION_STATE_EVENT_DAYS", 90},
		{&c.AILogDays, "IOT_RETENTION_AI_LOG_DAYS", 180},
		{&c.ReservationDays, "IOT_RETENTION_RESERVATION_DAYS", 7},
		{&c.TaskDays, "IOT_RETENTION_TASK_DAYS", 180},
	} {
		value, err := daysValue(item.name, item.fallback)
		if err != nil && c.retentionError == nil {
			c.retentionError = err
		}
		*item.target = value
	}
	// 原始报文与审计日志最多保留 7 天，超期由后台清理任务自动删除。
	if c.RawDays == 0 || c.RawDays > 7 {
		c.RawDays = 7
	}
	if c.AuditDays == 0 || c.AuditDays > 7 {
		c.AuditDays = 7
	}
	return c
}

// daysValue 与 intValue 不同，允许 0（表示永久保留）。
func daysValue(name string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 || v > 36500 {
		return fallback, fmt.Errorf("%s must be a number of days between 0 and 36500", name)
	}
	return v, nil
}

// Validate 检查数据保留配置是否合法。
func (c RetentionConfig) Validate() error {
	if c.retentionError != nil {
		return c.retentionError
	}
	if _, err := time.Parse("15:04", c.At); err != nil {
		return fmt.Errorf("IOT_RETENTION_TIME must be HH:MM")
	}
	if _, err := time.LoadLocation(c.Timezone); err != nil {
		return fmt.Errorf("IOT_RETENTION_TIMEZONE is not a valid time zone")
	}
	// 重传原始报文的去重依赖预留记录与原始索引；预留记录保留期不能长于原始索引。
	if c.ReservationDays == 0 || (c.RawDays > 0 && c.ReservationDays > c.RawDays) {
		return fmt.Errorf("IOT_RETENTION_RESERVATION_DAYS must be between 1 and IOT_RETENTION_RAW_DAYS")
	}
	return nil
}

// Cutoff 返回指定保留天数下应保留的最早时间点；天数为 0（永久保留）时返回零值时间。
func Cutoff(now time.Time, days int) time.Time {
	if days <= 0 {
		return time.Time{}
	}
	return now.AddDate(0, 0, -days)
}
