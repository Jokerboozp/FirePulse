package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"iot-platform/internal/auth"
	"iot-platform/internal/idgen"
	"iot-platform/internal/logkey"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
	"iot-platform/internal/sites"
)

type Engine struct {
	DecodeBatch     int
	SubmitReplay    func(context.Context, string, model.RawMessage) error
	pendingDuration sync.Map
	OnState         func(context.Context, model.DeviceState) error
	SubmitRaw       func(context.Context, []model.RawMessage) error
	OnTelemetry     func(context.Context, model.StandardMessage) error
	managed         lookupCache[managedStatus]

	standardLocks [256]sync.Mutex
	stateLocks    [64]sync.Mutex
	rules         ruleCache
	protocols     protocolCache
	ingestLocks   [256]sync.Mutex
	outboxMu      sync.Mutex
	outboxWake    chan struct{}
	uiActionsMu   sync.RWMutex
	uiActions     map[string][]model.UIActionEvent
	Repo          ports.Repository
	Archive       ports.Archive
	// Locator 非空时，会将设备所在的单位/建筑/楼层/点位信息复制到新产生的告警中。
	Locator     *sites.Service
	RawStore    ports.RawMessageStore
	Bus         ports.EventBus
	Realtime    ports.RealtimePublisher
	AI          ports.AIClient
	AIWorkflows ports.AIWorkflowRuntime
	// AIRuns 非空时，持久化每次已完成的 AI 运行记录。
	AIRuns ports.AIRunStore
	// AIConversations 非空时，按用户保存助手对话记录。
	AIConversations ports.AIConversationStore
	// DeviceSignals 与 TelemetryStats 非空时，用于计算并存储设备健康信号（见 ComputeDeviceSignalsOnce）。
	DeviceSignals  ports.DeviceSignalStore
	TelemetryStats ports.DeviceTelemetryStats
	SignalOptions  DeviceSignalOptions
	// MCPTokens 为 AI 业务运行签发短期 MCP 凭证。
	MCPTokens        *auth.Manager
	KB               ports.KnowledgeBase
	KnowledgeReindex *KnowledgeReindexer
	Parsers          *parser.Registry
	Plugins          *plugin.Registry
	Clock            ports.Clock
	Log              *slog.Logger
	Metrics          interface{ Inc(string) }
	ingestPaused     atomic.Bool
	// replays 跟踪本进程运行中的回放任务；runCtx 在引擎停止时统一取消这些任务。
	replays      replayRegistry
	runCtx       context.Context
	identity     string
	identityOnce sync.Once
	// BusinessRunTimeout 限制单次业务 AI 运行超时时间（为 0 时默认 4 分钟）。
	BusinessRunTimeout time.Duration
	// ChatRunTimeout 限制单轮对话超时时间（为 0 时默认 90 秒）。
	ChatRunTimeout time.Duration
	// CaptureAlarmSnapshot 由 cameras 插件注入时，从优先级最高的关联摄像头抓拍实时画面并挂载到告警。
	CaptureAlarmSnapshot func(ctx context.Context, alarm model.Alarm) error
	// RecordAlarmClip 由 cameras 插件注入时，从优先级最高的关联摄像头录制短 MP4 片段并挂载到告警。
	RecordAlarmClip  func(ctx context.Context, alarm model.Alarm, seconds int) error
	snapshotInflight sync.Map
	clipInflight     sync.Map
}

func New(repo ports.Repository, archive ports.Archive, bus ports.EventBus, realtime ports.RealtimePublisher, parsers *parser.Registry, log *slog.Logger) *Engine {
	engine := &Engine{Repo: repo, Archive: archive, Bus: bus, Realtime: realtime, Parsers: parsers, Clock: ports.RealClock{}, Log: log, outboxWake: make(chan struct{}, 1), uiActions: map[string][]model.UIActionEvent{}}
	if rawStore, ok := archive.(ports.RawMessageStore); ok {
		engine.RawStore = rawStore
	}
	engine.Locator = sites.New(repo)
	return engine
}

func (e *Engine) GetRaw(ctx context.Context, index model.RawArchiveIndex) (model.RawMessage, error) {
	if e.RawStore == nil {
		return model.RawMessage{}, errors.New("raw message store is not configured")
	}
	return e.RawStore.GetRaw(ctx, index)
}

// SetIngestPaused 控制背压暂停：处理积压过大时，IngestRaw 将以 model.ErrBackpressure 拒绝新报文。
func (e *Engine) SetIngestPaused(paused bool) { e.ingestPaused.Store(paused) }

func (e *Engine) IngestRaw(ctx context.Context, raw model.RawMessage) (model.RawArchiveIndex, bool, error) {
	if e.ingestPaused.Load() {
		return model.RawArchiveIndex{}, false, model.ErrBackpressure
	}
	raw.Normalize(e.Clock.Now())
	if e.SubmitRaw != nil {
		if err := e.IngestBatch(ctx, []model.RawMessage{raw}); err != nil {
			return model.RawArchiveIndex{}, false, err
		}
		return rawIndex(raw), true, nil
	}
	digest := sha256.Sum256([]byte(raw.TenantID + "\x00" + raw.MessageID))
	lock := &e.ingestLocks[digest[0]]
	lock.Lock()
	defer lock.Unlock()
	if raw.ProtocolID == "" || raw.ProtocolVersion == "" {
		if binding, err := e.productBinding(ctx, raw.TenantID, raw.ProductID); err == nil {
			raw.ProtocolID, raw.ProtocolVersion = binding.ProtocolID, binding.Version
			if release, releaseErr := e.protocolRelease(ctx, raw.TenantID, binding.ProtocolID, binding.Version); releaseErr == nil {
				raw.PointTableVersion = release.PointTableVersion
			}
		}
	}
	if err := raw.Validate(); err != nil {
		return model.RawArchiveIndex{}, false, err
	}
	if err := e.ensureGatewayChild(ctx, raw); err != nil {
		return model.RawArchiveIndex{}, false, err
	}
	// 先占位预留对新报文仅需一次写入；只有已出现过的消息标识才需要读取归档索引。
	reserved, newReservation, reserveErr := e.Repo.ReserveRawMessage(ctx, raw)
	if errors.Is(reserveErr, model.ErrRawConflict) {
		if e.Log != nil {
			e.Log.Warn("raw message id conflict", logkey.Tenant, raw.TenantID, "messageId", raw.MessageID)
		}
		existing, _ := e.Repo.GetRawIndex(ctx, raw.TenantID, raw.MessageID)
		return existing, false, model.ErrRawConflict
	}
	if reserveErr != nil {
		return model.RawArchiveIndex{}, false, reserveErr
	}
	if !newReservation {
		// 预留记录保存了首次接收时间，用于精确定位归档分区。
		existing, err := e.Repo.GetRawIndexAt(ctx, raw.TenantID, raw.MessageID, reserved.ReceivedAt)
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			// 归档库中可能已存在该报文；在瞬态读错误后重复归档会造成副本，因此直接返回错误以便重试。
			return model.RawArchiveIndex{}, false, fmt.Errorf("read reserved raw index: %w", err)
		}
		if err == nil {
			if existing.PayloadHash != raw.PayloadHash() || existing.DeviceID != raw.DeviceID || existing.ProductID != raw.ProductID {
				if e.Log != nil {
					e.Log.Warn("raw message id conflict", logkey.Tenant, raw.TenantID, "messageId", raw.MessageID)
				}
				return existing, false, model.ErrRawConflict
			}
			if existing.PublishedAt == 0 {
				stored, readErr := e.GetRaw(ctx, existing)
				if readErr != nil {
					return existing, false, fmt.Errorf("read pending raw: %w", readErr)
				}
				if publishErr := e.publishArchivedRaw(ctx, existing, stored); publishErr != nil {
					return existing, false, publishErr
				}
			}
			return existing, false, nil
		}
	}
	raw = reserved
	if e.RawStore == nil {
		return model.RawArchiveIndex{}, false, errors.New("raw message store is not configured")
	}
	idx, err := e.RawStore.PutRaw(ctx, raw)
	if err != nil {
		if e.Metrics != nil {
			e.Metrics.Inc("raw_archive_failed_total")
		}
		return idx, false, fmt.Errorf("archive raw: %w", err)
	}
	created, err := e.Repo.SaveRawIndex(ctx, idx)
	if err != nil {
		return idx, false, fmt.Errorf("index raw: %w", err)
	}
	if !created {
		existing, err := e.Repo.GetRawIndexAt(ctx, raw.TenantID, raw.MessageID, raw.ReceivedAt)
		if err != nil {
			return idx, false, err
		}
		if existing.PayloadHash != raw.PayloadHash() || existing.DeviceID != raw.DeviceID || existing.ProductID != raw.ProductID {
			return existing, false, model.ErrRawConflict
		}
		return existing, false, nil
	}
	if e.Metrics != nil {
		e.Metrics.Inc("mqtt_ingest_qps")
		e.Metrics.Inc("raw_archive_success_total")
	}
	if err := e.publishArchivedRaw(ctx, idx, raw); err != nil {
		return idx, true, err
	}
	return idx, true, nil
}

func (e *Engine) publishArchivedRaw(ctx context.Context, idx model.RawArchiveIndex, raw model.RawMessage) error {
	b, _ := json.Marshal(raw)
	if err := e.Bus.Publish(ctx, model.TopicRaw, model.DeviceKey(raw.TenantID, raw.DeviceID), b); err != nil {
		_ = e.Repo.MarkRawPublished(ctx, idx.TenantID, idx.MessageID, idx.ReceivedAt, 0, err.Error())
		if e.Metrics != nil {
			e.Metrics.Inc("raw_publish_failed_total")
		}
		return fmt.Errorf("publish archived raw: %w", err)
	}
	if err := e.Repo.MarkRawPublished(ctx, idx.TenantID, idx.MessageID, idx.ReceivedAt, e.Clock.Now().UnixMilli(), ""); err != nil {
		return fmt.Errorf("mark raw published: %w", err)
	}
	return nil
}

// retryPendingRawOnce 重新发布队列投递失败的已归档原始报文，以集群单例任务运行。
func (e *Engine) retryPendingRawOnce(ctx context.Context) error {
	indexes, err := e.Repo.ListPendingRawIndexes(ctx, 200)
	if err != nil {
		return fmt.Errorf("list pending raw: %w", err)
	}
	if e.Metrics != nil {
		if stalled, countErr := e.Repo.CountStalledRawIndexes(ctx); countErr == nil {
			if gauges, ok := e.Metrics.(interface{ Set(string, float64) }); ok {
				gauges.Set("raw_publish_stalled", float64(stalled))
			}
		}
	}
	for _, idx := range indexes {
		raw, readErr := e.GetRaw(ctx, idx)
		if readErr != nil {
			_ = e.Repo.MarkRawPublished(ctx, idx.TenantID, idx.MessageID, idx.ReceivedAt, 0, readErr.Error())
			continue
		}
		if publishErr := e.publishArchivedRaw(ctx, idx, raw); publishErr != nil && e.Log != nil {
			e.Log.Warn("retry pending raw", "messageId", idx.MessageID, "error", publishErr)
		}
	}
	return nil
}

func (e *Engine) ensureGatewayChild(ctx context.Context, raw model.RawMessage) error {
	if raw.GatewayID == "" || raw.DeviceID == raw.GatewayID {
		return nil
	}
	// 注册信息不匹配无法通过重试同一条报文修复，因此标记为永久性错误：
	// MQTT 收件箱会将其隔离，PG Bus 会转入死信队列，避免阻塞后续报文；
	// 仓储访问故障仍保持瞬态错误并按策略重试。
	gateway, err := e.Repo.GetManagedDevice(ctx, raw.TenantID, raw.GatewayID)
	if errors.Is(err, model.ErrNotFound) {
		return model.Permanent(fmt.Errorf("gateway %s is not registered", raw.GatewayID))
	}
	if err != nil {
		return fmt.Errorf("load gateway %s: %w", raw.GatewayID, err)
	}
	if !gateway.IsGateway() {
		return model.Permanent(fmt.Errorf("device %s is not configured as a gateway", gateway.ID))
	}
	if gateway.Status == "DISABLED" {
		return model.Permanent(fmt.Errorf("gateway %s is disabled", gateway.ID))
	}
	if raw.ProductID == "" {
		return model.Permanent(fmt.Errorf("child productId is required"))
	}
	childProduct, err := e.Repo.GetProduct(ctx, raw.TenantID, raw.ProductID)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return fmt.Errorf("load child product %s: %w", raw.ProductID, err)
	}
	if err != nil || childProduct.Status != "ENABLED" {
		return model.Permanent(fmt.Errorf("child product is not enabled"))
	}
	child, childErr := e.Repo.GetManagedDevice(ctx, raw.TenantID, raw.DeviceID)
	if childErr == nil {
		if child.DeviceRole != "CHILD" || child.GatewayID != gateway.ID {
			return model.Permanent(fmt.Errorf("device %s is already registered outside gateway %s", child.ID, gateway.ID))
		}
		if child.ProductID != raw.ProductID {
			return model.Permanent(fmt.Errorf("child device product does not match its registration"))
		}
		return nil
	}
	if !errors.Is(childErr, model.ErrNotFound) {
		return fmt.Errorf("load child device %s: %w", raw.DeviceID, childErr)
	}
	now := e.Clock.Now().UnixMilli()
	secret := idgen.Prefixed("child_secret")
	hash := sha256.Sum256([]byte(secret))
	child = model.ManagedDevice{
		ID:                 raw.DeviceID,
		TenantID:           raw.TenantID,
		ProductID:          raw.ProductID,
		Name:               raw.DeviceName,
		Status:             "ENABLED",
		DeviceRole:         "CHILD",
		GatewayID:          gateway.ID,
		RegistrationSource: "GATEWAY_AUTO",
		AutoRegistered:     true,
		AccessKey:          idgen.Prefixed("dk"),
		SecretHash:         hex.EncodeToString(hash[:]),
		SecretHint:         "网关托管",
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if child.Name == "" {
		child.Name = "子设备 " + raw.DeviceID
	}
	if err = e.Repo.SaveManagedDevice(ctx, child); err != nil {
		return fmt.Errorf("auto-register child device: %w", err)
	}
	e.RecordAudit(ctx, model.AuditLog{TenantID: raw.TenantID, Actor: "gateway:" + gateway.ID, Action: "device.child.auto-register", TargetType: "device", TargetID: child.ID, Details: map[string]any{"gatewayId": gateway.ID, "productId": child.ProductID}, CreatedAt: now})
	return nil
}

// parseDurationBuckets 定义协议解析耗时（含外部 Go worker）的统计分桶，单位为秒。
var parseDurationBuckets = []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10}

func (e *Engine) handleRaw(ctx context.Context, b []byte) error {
	var raw model.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return model.Permanent(err)
	}
	msg, parseError, err := e.decodeRaw(ctx, raw)
	if err != nil {
		return err
	}
	if storeErr := e.Repo.MarkRawParseResult(ctx, raw.TenantID, raw.MessageID, raw.ReceivedAt, e.Clock.Now().UnixMilli(), parseError); storeErr != nil {
		return storeErr
	}
	if parseError != "" {
		if e.Metrics != nil {
			e.Metrics.Inc("parse_failed_total")
		}
		if e.Log != nil {
			e.Log.Warn("raw message was not forwarded because parsing failed", "messageId", raw.MessageID, logkey.Device, raw.DeviceID, "error", parseError)
		}
		return nil
	}
	if e.Metrics != nil {
		e.Metrics.Inc("parse_success_total")
	}
	out, _ := json.Marshal(msg)
	key := model.DeviceKey(msg.TenantID, msg.DeviceID)
	if err := e.Bus.Publish(ctx, model.TopicDeviceBusiness, key, out); err != nil {
		return fmt.Errorf("publish parsed message to device business stream: %w", err)
	}
	return nil
}

func (e *Engine) handleStandard(ctx context.Context, b []byte) error {
	var msg model.StandardMessage
	if err := json.Unmarshal(b, &msg); err != nil {
		return model.Permanent(err)
	}
	digest := sha256.Sum256([]byte(msg.TenantID + "\x00" + msg.DeviceID))
	serial := &e.standardLocks[digest[0]]
	serial.Lock()
	defer serial.Unlock()
	components, err := model.MessageComponents(msg)
	if err != nil {
		return model.Permanent(err)
	}
	claim, err := e.claimStandard(ctx, msg)
	if err != nil {
		return err
	}
	if !claim.ShouldProcess {
		return nil
	}
	if err := e.applyStandard(ctx, msg, components); err != nil {
		return err
	}
	return e.completeStandard(ctx, msg, claim.Token)
}

// completeStandard 将消息最终设备状态更新与已处理标记合并提交：
// 先读取一次状态与活动告警，再执行单次带版本校验的写入。状态写入冲突时重试；
// 若期间消息认领已被其他 worker 接管，则由新持有者记录完成状态。
func (e *Engine) completeStandard(ctx context.Context, msg model.StandardMessage, token int64) error {
	unlock := e.lockDeviceState(msg.TenantID, msg.DeviceID)
	locked := true
	release := func() {
		if locked {
			locked = false
			unlock()
		}
	}
	defer release()
	disabled := e.DeviceOrGatewayDisabled(ctx, msg.TenantID, msg.DeviceID)
	recoveredOffline := false
	for attempt := 0; attempt < casAttempts; attempt++ {
		current, open, err := e.Repo.LoadDeviceStateWithAlarms(ctx, msg.TenantID, msg.DeviceID)
		found := err == nil
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			return err
		}
		staleOffline := current.DataStatus == "SILENT" && msg.Timestamp <= current.OfflineDetectedAt
		if !disabled && open && !recoveredOffline && msg.DeviceID != "" && msg.Timestamp > current.LastSeenAt && !staleOffline {
			if err := e.recoverOfflineTimeoutAlarms(ctx, msg.TenantID, msg.DeviceID); err != nil {
				return err
			}
			recoveredOffline = true
			open, err = e.Repo.HasOpenAlarm(ctx, msg.TenantID, msg.DeviceID)
			if err != nil {
				return err
			}
		}
		if !found {
			current = model.DeviceState{}
		}
		next := current
		if !found {
			next.ReportIntervalSec, next.OfflineToleranceSec = e.deviceTiming(ctx, msg.TenantID, msg.ProductID, msg.DeviceID)
		}
		var write *model.DeviceState
		if !disabled && !staleOffline && nextMessageState(&next, found, msg, true, open) {
			next.TenantID, next.DeviceID, next.Version = msg.TenantID, msg.DeviceID, current.Version
			write = &next
		}
		var ok bool
		if e.SubmitRaw != nil && token == 0 {
			ok = true
			if write != nil {
				ok, err = e.Repo.UpsertDeviceStateIf(ctx, *write)
			}
		} else {
			ok, err = e.Repo.CompleteStandardMessage(ctx, write, msg.TenantID, msg.MessageID, token)
		}
		if ok && err == nil && write != nil {
			after := next
			after.Version++
			release()
			e.publishStateChange(ctx, current, after)
		}
		switch {
		case errors.Is(err, model.ErrStaleClaim):
			// 当前租约已过期并被另一 worker 接管，由新持有者负责记录完成；
			// 副作用按触发标识幂等且状态写入带版本校验。
			e.count("standard_claim_fenced_total")
			if e.Log != nil {
				e.Log.Warn("standard message claim was taken over; completion left to the new owner", "messageId", msg.MessageID)
			}
			return nil
		case err != nil:
			return err
		case ok:
			return nil
		}
		e.count("device_state_conflict_total")
		backoff(ctx, attempt)
	}
	return fmt.Errorf("device %s state: %w", msg.DeviceID, model.ErrConcurrentUpdate)
}

func tag(m model.StandardMessage, k, fallback string) string {
	if v := m.Tags[k]; v != "" {
		return v
	}
	return fallback
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func (e *Engine) decodeRaw(ctx context.Context, raw model.RawMessage) (*model.StandardMessage, string, error) {
	var msg *model.StandardMessage
	var err error
	parseStarted := time.Now()
	protocolID, protocolVersion := raw.ProtocolID, raw.ProtocolVersion
	// 仓储故障返回错误以触发重新投递；仅当绑定、协议版本或产品缺失时，
	// 才作为解析结果记录在原始报文索引上。
	if protocolID == "" || protocolVersion == "" {
		binding, bindingErr := e.productBinding(ctx, raw.TenantID, raw.ProductID)
		if bindingErr == nil {
			protocolID, protocolVersion = binding.ProtocolID, binding.Version
		} else if !errors.Is(bindingErr, model.ErrNotFound) {
			return nil, "", fmt.Errorf("load protocol binding of %s: %w", raw.ProductID, bindingErr)
		}
	}
	if protocolID != "" && protocolVersion != "" {
		release, releaseErr := e.protocolRelease(ctx, raw.TenantID, protocolID, protocolVersion)
		if releaseErr != nil && !errors.Is(releaseErr, model.ErrNotFound) {
			return nil, "", fmt.Errorf("load protocol release %s@%s: %w", protocolID, protocolVersion, releaseErr)
		}
		if releaseErr != nil {
			err = fmt.Errorf("protocol release %s@%s not found: %w", protocolID, protocolVersion, releaseErr)
		} else if release.Status == "REVOKED" {
			err = fmt.Errorf("protocol release %s@%s is revoked", protocolID, protocolVersion)
		} else {
			raw.ProtocolID, raw.ProtocolVersion = protocolID, protocolVersion
			if raw.PointTableVersion == "" {
				raw.PointTableVersion = release.PointTableVersion
			}
			msg, err = e.Parsers.ParseVersionWithConfigContext(ctx, release.ParserType, "", release.Config, raw)
		}
	}
	product, productErr := e.cachedProduct(ctx, raw.TenantID, raw.ProductID)
	if productErr != nil && !errors.Is(productErr, model.ErrNotFound) {
		return nil, "", fmt.Errorf("load product %s: %w", raw.ProductID, productErr)
	}
	if msg == nil && err == nil && productErr == nil && product.ProtocolPackageID != "" {
		pkg, pkgErr := e.cachedProtocolPackage(ctx, raw.TenantID, product.ProtocolPackageID)
		if pkgErr != nil && !errors.Is(pkgErr, model.ErrNotFound) {
			return nil, "", fmt.Errorf("load protocol package %s: %w", product.ProtocolPackageID, pkgErr)
		}
		if pkgErr == nil && pkg.Status == "PUBLISHED" {
			msg, err = e.Parsers.ParseVersionWithConfigContext(ctx, pkg.ParserType, raw.ParserVersion, pkg.Config, raw)
		}
	}
	if msg == nil && err == nil {
		msg, err = e.Parsers.Parse(raw)
	}
	if e.SubmitRaw == nil {
		if h, ok := e.Metrics.(interface {
			ObserveIn(string, []float64, float64)
		}); ok {
			h.ObserveIn("parse_duration_seconds", parseDurationBuckets, time.Since(parseStarted).Seconds())
		}
	}
	if err == nil && msg != nil {
		_, err = model.MessageComponents(*msg)
		if productErr == nil {
			e.markThingQuality(product, msg)
		}
	}
	parseError := ""
	if err != nil {
		parseError = model.TruncateRunes(model.SanitizePGText(err.Error()), 512)
	}
	return msg, parseError, nil
}

func (e *Engine) applyStandard(ctx context.Context, msg model.StandardMessage, components []model.ComponentStatus) error {
	if msg.MessageType == model.CommandReply {
		if id, ok := msg.Event["commandId"].(string); ok && id != "" {
			if err := e.Repo.CompleteDeviceCommand(ctx, msg.TenantID, msg.DeviceID, id, msg.Event, e.Clock.Now().UnixMilli()); err != nil {
				return err
			}
		}
	}
	rules, err := e.tenantRules(ctx, msg.TenantID) /* 短时缓存，避免每条消息读取全部规则。 */
	if err != nil {
		return err
	}
	ruleAlarmHandled := false
	checkedOpenAlarm := false
	hasOpenAlarm := false
	nowMs := e.Clock.Now().UnixMilli()
	managedDev, deviceDisabled, loadErr := e.pipelineDevice(ctx, msg)
	if loadErr != nil && !errors.Is(loadErr, model.ErrNotFound) {
		return loadErr
	}
	inMaintenance := managedDev.MaintenanceUntil > nowMs
	suppressNewAlarms := deviceDisabled || inMaintenance
	for _, rule := range rules {
		// 其他产品的规则既不会触发也不会恢复该设备的告警，跳过逐条查询。
		if !ruleCovers(rule, msg) {
			continue
		}
		if MatchRule(rule, msg) {
			if !InActiveWindow(e.Clock.Now().In(model.ReportZone), rule.ActiveStart, rule.ActiveEnd) {
				if err := e.clearDuration(ctx, rule, msg); err != nil {
					return err
				}
				continue
			}
			if suppressNewAlarms {
				if err := e.clearDuration(ctx, rule, msg); err != nil {
					return err
				}
				continue
			}
			if rule.DurationSeconds > 0 {
				satisfied, durationErr := e.durationSatisfied(ctx, rule, msg)
				if durationErr != nil {
					return durationErr
				}
				if !satisfied {
					continue
				}
			}
			if e.ruleInCooldown(ctx, rule, msg.DeviceID, nowMs) {
				continue
			}
			ruleAlarmHandled = true
			if _, _, err := e.raiseRuleAlarm(ctx, rule, msg); err != nil {
				return err
			}
			if err := e.clearDuration(ctx, rule, msg); err != nil {
				return err
			}
			checkedOpenAlarm = true
			hasOpenAlarm = true
		} else if MatchConditions(rule.Recovery, msg) {
			if err := e.clearDuration(ctx, rule, msg); err != nil {
				return err
			}
			if !checkedOpenAlarm {
				if open, openErr := e.Repo.HasOpenAlarm(ctx, msg.TenantID, msg.DeviceID); openErr == nil {
					checkedOpenAlarm = true
					hasOpenAlarm = open
				}
			}
			if !checkedOpenAlarm || hasOpenAlarm {
				if err := e.recoverRuleAlarm(ctx, rule, msg); err != nil {
					return err
				}
			}
		} else {
			if err := e.clearDuration(ctx, rule, msg); err != nil {
				return err
			}
		}
	}
	// ALARM_REPORT 本身就是设备主动上报的告警断言。规则命中时可对其进行分类并触发联动，
	// 但未命中任何规则时绝不能丢弃设备来源告警（设备停用或处于维护静默期除外）。
	if len(components) > 0 {
		if err := e.applyComponentAlarms(ctx, msg, components, suppressNewAlarms); err != nil {
			return err
		}
	}
	if len(components) == 0 && msg.MessageType == model.AlarmReport && !ruleAlarmHandled && !suppressNewAlarms {
		if err := e.raiseDirectAlarm(ctx, msg); err != nil {
			return err
		}
	}
	if len(components) == 0 && msg.MessageType != model.AlarmReport {
		if err := e.recoverDirectAlarms(ctx, msg); err != nil {
			return err
		}
	}
	if !suppressNewAlarms && e.OnTelemetry != nil {
		return e.OnTelemetry(ctx, msg)
	}
	return nil
}
