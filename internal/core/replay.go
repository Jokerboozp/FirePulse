package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// MaxReplayRatePerSecond 限制允许请求的回放速率上限，并非保证吞吐量。
const MaxReplayRatePerSecond = 10000

// 活跃回放任务通过共享仓储在所有 API 副本间统一限额：
// 每租户同时 1 个、全平台同时少量运行，防止回放流量挤占实时设备的原始报文队列。
const (
	maxReplaysPerTenant = 1
	maxReplaysTotal     = 4
)

// ErrReplayBusy 在租户或平台活跃回放数已达上限时拒绝新的回放请求。
var ErrReplayBusy = model.ErrReplayBusy

// ErrReplayNotRunning 拒绝取消一个未处于运行状态的回放任务。
var ErrReplayNotRunning = model.ErrReplayNotRunning

// replayRegistry 保存本进程正在运行回放的本地取消句柄，使落到持有者实例的取消请求立即生效；
// 并发配额与跨副本取消意图则维护在共享仓储中。
type replayRegistry struct {
	mu      sync.Mutex
	running map[string]runningReplay
}

type runningReplay struct {
	tenant string
	cancel context.CancelFunc
}

func (r *replayRegistry) register(tenant, id string, cancel context.CancelFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running == nil {
		r.running = map[string]runningReplay{}
	}
	r.running[id] = runningReplay{tenant: tenant, cancel: cancel}
}

func (r *replayRegistry) unregister(id string) {
	r.mu.Lock()
	delete(r.running, id)
	r.mu.Unlock()
}

func (r *replayRegistry) cancel(tenant, id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.running[id]
	if !ok || v.tenant != tenant {
		return false
	}
	v.cancel()
	return true
}

// CancelReplay 在共享仓储中记录取消意图，并在本实例持有该回放时立即通知本地协程停止；
// 任务会保留截至取消时已完成的计数并保存为 CANCELLED。
func (e *Engine) CancelReplay(ctx context.Context, tenant, id string) error {
	now := e.Clock.Now().UnixMilli()
	staleBefore := now - replayStale.Milliseconds()
	if err := e.Repo.RequestReplayCancel(ctx, tenant, id, now, staleBefore); err != nil {
		return err
	}
	e.replays.cancel(tenant, id)
	return nil
}

func (e *Engine) StartReplay(ctx context.Context, req model.ReplayRequest) (model.ReplayRequest, error) {
	if req.TenantID == "" || (req.MessageIDs == nil && (req.Start <= 0 || req.End <= req.Start)) {
		return req, fmt.Errorf("tenantId and a valid start/end range are required")
	}
	switch req.Mode {
	case "DRY_RUN", "REINGEST", "DIFF":
	default:
		return req, fmt.Errorf("mode must be DRY_RUN, REINGEST or DIFF")
	}
	if req.RatePerSecond <= 0 {
		req.RatePerSecond = 100
	}
	if req.RatePerSecond > MaxReplayRatePerSecond {
		return req, fmt.Errorf("ratePerSecond must not exceed %d", MaxReplayRatePerSecond)
	}
	// 在任务入队前先按调用方设备范围权限解析全部待回放报文。
	var selected []model.RawArchiveIndex
	if req.MessageIDs != nil {
		if len(req.MessageIDs) == 0 || len(req.MessageIDs) > 500 || req.Start != 0 || req.End != 0 || req.DeviceID != "" || req.ProductID != "" {
			return req, errors.New("指定回放须提供 1 至 500 个原始报文 ID，不能同时指定时间、设备或产品")
		}
		ids := make(map[string]bool, len(req.MessageIDs))
		for _, id := range req.MessageIDs {
			if strings.TrimSpace(id) == "" || ids[id] {
				return req, errors.New("原始报文 ID 不能为空或重复")
			}
			ids[id] = true
		}
		var err error
		selected, err = e.Repo.ListRawIndexes(ctx, ports.RawFilter{TenantID: req.TenantID, MessageIDs: req.MessageIDs, Limit: len(req.MessageIDs)})
		if err != nil {
			return req, err
		}
		for _, index := range selected {
			delete(ids, index.MessageID)
		}
		if len(ids) != 0 || len(selected) != len(req.MessageIDs) {
			return req, errors.New("所选原始报文不存在或已过期，请刷新后重试")
		}
		slices.Reverse(selected)
		req.Start, req.End = selected[0].ReceivedAt, selected[len(selected)-1].ReceivedAt
	}
	req.ID = idgen.Prefixed("replay")
	req.Status = "PENDING"
	req.Owner = e.Identity()
	req.CreatedAt = e.Clock.Now().UnixMilli()
	req.HeartbeatAt = req.CreatedAt
	staleBefore := req.CreatedAt - replayStale.Milliseconds()
	// 回放任务生命周期归属于引擎而非单次 HTTP 请求，并随引擎停止而终止。
	base := e.runCtx
	if base == nil {
		base = context.Background()
	}
	runCtx, cancel := context.WithCancel(base)
	e.replays.register(req.TenantID, req.ID, cancel)
	if err := e.Repo.ReserveReplay(ctx, req, maxReplaysPerTenant, maxReplaysTotal, req.CreatedAt, staleBefore); err != nil {
		e.replays.unregister(req.ID)
		cancel()
		return req, err
	}
	details := map[string]any{"mode": req.Mode, "start": req.Start, "end": req.End}
	if selected != nil {
		details["messageIds"] = req.MessageIDs
	}
	e.RecordAudit(ctx, model.AuditLog{TenantID: req.TenantID, Actor: req.CreatedBy, Action: "replay.create", TargetType: "replay", TargetID: req.ID, Details: details, CreatedAt: req.CreatedAt})
	go func() {
		defer cancel()
		defer e.replays.unregister(req.ID)
		e.runReplay(runCtx, req, selected)
	}()
	return req, nil
}

// replayHeartbeat 控制运行中回放上报心跳的周期；
// replayCancelPoll 控制运行中回放轮询远程取消意图的周期；
// replayStale 定义静默的 RUNNING/PENDING 任务被判定过期的超时阈值。
const (
	replayHeartbeat  = 5 * time.Second
	replayCancelPoll = 250 * time.Millisecond
	replayStale      = 60 * time.Second
)

// RefreshReplay 将持有者已停止心跳（进程退出、节点失联）的 RUNNING 或 PENDING 回放
// 标记为 INTERRUPTED（若已请求取消则标记为 CANCELLED）并持久化。
func (e *Engine) RefreshReplay(ctx context.Context, req model.ReplayRequest) model.ReplayRequest {
	if req.Status != "RUNNING" && req.Status != "PENDING" {
		return req
	}
	last := max(req.HeartbeatAt, req.CreatedAt)
	now := e.Clock.Now().UnixMilli()
	if now-last <= replayStale.Milliseconds() {
		return req
	}
	staleBefore := now - replayStale.Milliseconds()
	_ = e.Repo.ExpireStaleReplay(ctx, req.ID, now, staleBefore)
	if updated, err := e.Repo.GetReplay(ctx, req.ID); err == nil {
		return updated
	}
	if req.CancelRequested {
		req.Status = "CANCELLED"
	} else {
		req.Status = "INTERRUPTED"
	}
	req.CompletedAt = now
	return req
}

func (e *Engine) runReplay(ctx context.Context, req model.ReplayRequest, selected []model.RawArchiveIndex) {
	// 状态写回脱离取消上下文，确保被取消的回放仍能落库保存最终状态。
	store := context.WithoutCancel(ctx)
	req.Status = "RUNNING"
	req.Owner = e.Identity()
	req.HeartbeatAt = e.Clock.Now().UnixMilli()
	req.DiffSummary = map[string]int{"unchanged": 0, "changed": 0, "missing": 0, "errors": 0}
	if cancelRequested, err := e.Repo.UpdateReplayProgress(store, req); (err == nil && cancelRequested) || ctx.Err() != nil {
		req.Status = "CANCELLED"
		req.CompletedAt = e.Clock.Now().UnixMilli()
		_, _ = e.Repo.UpdateReplayProgress(store, req)
		return
	}
	syncReplay := func(forceWrite bool) bool {
		if ctx.Err() != nil {
			return true
		}
		now := e.Clock.Now().UnixMilli()
		if forceWrite || now-req.HeartbeatAt >= replayHeartbeat.Milliseconds() {
			req.HeartbeatAt = now
			cancelRequested, err := e.Repo.UpdateReplayProgress(store, req)
			if err == nil && cancelRequested {
				return true
			}
			return ctx.Err() != nil
		}
		stored, err := e.Repo.GetReplay(store, req.ID)
		if err == nil && (stored.CancelRequested || stored.Status == "CANCELLED" || stored.Status == "INTERRUPTED") {
			return true
		}
		return ctx.Err() != nil
	}
	ticker := time.NewTicker(time.Second / time.Duration(req.RatePerSecond))
	defer ticker.Stop()
	cancelTicker := time.NewTicker(replayCancelPoll)
	defer cancelTicker.Stop()
	ascLister, hasAsc := e.Repo.(interface {
		ListRawIndexesAsc(context.Context, ports.RawFilter) ([]model.RawArchiveIndex, error)
	})
	rawResetter, hasReset := e.Repo.(interface {
		ResetStandardMessagesByRaw(context.Context, string, string) error
	})
	var after *ports.RawCursor
	offset := 0
	for {
		filter := ports.RawFilter{TenantID: req.TenantID, ProductID: req.ProductID, DeviceID: req.DeviceID, Start: req.Start, End: req.End, Limit: 500}
		var indexes []model.RawArchiveIndex
		var err error
		if selected != nil {
			indexes = selected
		} else if hasAsc {
			filter.After = after
			indexes, err = ascLister.ListRawIndexesAsc(ctx, filter)
		} else {
			filter.Offset = offset
			indexes, err = e.Repo.ListRawIndexes(ctx, filter)
		}
		if err != nil {
			if ctx.Err() != nil {
				req.Status = "CANCELLED"
				break
			}
			if e.Log != nil {
				e.Log.Error("list replay archive indexes", "replayId", req.ID, "error", err)
			}
			req.Status = "FAILED"
			req.Failed++
			break
		}
		if len(indexes) == 0 {
			req.Status = "COMPLETED"
			break
		}
		var prevByRaw map[string]model.StandardMessage
		var prevBatchErr error
		if req.Mode == "DIFF" {
			rawIDs := make([]string, len(indexes))
			for i, item := range indexes {
				rawIDs[i] = item.MessageID
			}
			prevByRaw, prevBatchErr = e.Repo.GetStandardMessagesByRawIDs(ctx, req.TenantID, rawIDs)
			if prevBatchErr != nil && ctx.Err() != nil {
				req.Status = "CANCELLED"
				break
			}
		}
		cancelled := false
		for _, idx := range indexes {
		waitNext:
			for {
				select {
				case <-ticker.C:
					break waitNext
				case <-ctx.Done():
					cancelled = true
					break waitNext
				case <-cancelTicker.C:
					if syncReplay(false) {
						cancelled = true
						break waitNext
					}
				}
			}
			if cancelled || ctx.Err() != nil {
				cancelled = true
				break
			}
			select {
			case <-cancelTicker.C:
				if syncReplay(false) {
					cancelled = true
				}
			default:
				if e.Clock.Now().UnixMilli()-req.HeartbeatAt >= replayHeartbeat.Milliseconds() && syncReplay(true) {
					cancelled = true
				}
			}
			if cancelled {
				break
			}
			raw, err := e.GetRaw(ctx, idx)
			if err != nil {
				if ctx.Err() != nil {
					cancelled = true
					break
				}
				if e.Log != nil {
					e.Log.Error("read replay archive", "replayId", req.ID, "messageId", idx.MessageID, "bucket", idx.ObjectBucket, "key", idx.ObjectKey, "error", err)
				}
				req.Failed++
				continue
			}
			switch req.Mode {
			case "REINGEST":
				// 重新接入的报文会进入实时原始队列；背压暂停期间回放等待恢复，避免继续增加负载。
				if err = e.waitIngestResumed(ctx, func() bool { return syncReplay(false) }); err != nil {
					cancelled = true
					break
				}
				raw, _, _, err = e.prepareReplayRaw(ctx, raw, req.ParserVersion)
				if err == nil && e.SubmitReplay != nil {
					err = e.SubmitReplay(ctx, req.ID, raw)
					break
				}
				if err == nil && hasReset {
					err = rawResetter.ResetStandardMessagesByRaw(ctx, raw.TenantID, raw.MessageID)
				}
				if err == nil {
					var b []byte
					b, err = json.Marshal(raw)
					if err == nil {
						err = e.Bus.Publish(ctx, model.TopicRaw, model.DeviceKey(raw.TenantID, raw.DeviceID), b)
					}
				}
			case "DRY_RUN":
				_, err = e.parseReplay(ctx, raw, req.ParserVersion)
			case "DIFF":
				var current *model.StandardMessage
				current, err = e.parseReplay(ctx, raw, req.ParserVersion)
				if err != nil && ctx.Err() != nil {
					cancelled = true
					break
				}
				diff := model.ReplayDiff{RawMessageID: raw.MessageID, Current: current}
				if err == nil {
					var previous model.StandardMessage
					var previousErr error
					if prevBatchErr != nil {
						previous, previousErr = e.Repo.GetStandardMessageByRaw(ctx, req.TenantID, raw.MessageID)
						if previousErr != nil && ctx.Err() != nil {
							cancelled = true
							break
						}
					} else if prev, ok := prevByRaw[raw.MessageID]; ok {
						previous = prev
					} else {
						previousErr = model.ErrNotFound
					}
					if previousErr != nil {
						diff.Status = "MISSING"
						req.DiffSummary["missing"]++
					} else {
						diff.Previous = &previous
						if equivalentMessage(previous, *current) {
							diff.Status = "UNCHANGED"
							req.DiffSummary["unchanged"]++
						} else {
							diff.Status = "CHANGED"
							req.DiffSummary["changed"]++
						}
					}
				}
				if err != nil {
					diff.Status = "ERROR"
					diff.Error = err.Error()
					req.DiffSummary["errors"]++
				}
				if len(req.Diffs) < 1000 && diff.Status != "UNCHANGED" {
					req.Diffs = append(req.Diffs, diff)
				}
			}
			if cancelled || (err != nil && ctx.Err() != nil) {
				cancelled = true
				break
			}
			if err != nil {
				if e.Log != nil {
					e.Log.Error("process replay message", "replayId", req.ID, "messageId", idx.MessageID, "mode", req.Mode, "error", err)
				}
				req.Failed++
			} else {
				req.Processed++
			}
		}
		if cancelled {
			req.Status = "CANCELLED"
			break
		}
		if hasAsc {
			last := indexes[len(indexes)-1]
			after = &ports.RawCursor{ReceivedAt: last.ReceivedAt, MessageID: last.MessageID}
		} else {
			offset += len(indexes)
		}
		if syncReplay(true) {
			req.Status = "CANCELLED"
			break
		}
		if selected != nil || len(indexes) < filter.Limit {
			req.Status = "COMPLETED"
			break
		}
	}
	req.CompletedAt = e.Clock.Now().UnixMilli()
	_, _ = e.Repo.UpdateReplayProgress(store, req)
}

// waitIngestResumed 在原始报文接入因背压暂停期间阻塞等待。
func (e *Engine) waitIngestResumed(ctx context.Context, checkCancel func() bool) error {
	for e.ingestPaused.Load() {
		if checkCancel != nil && checkCancel() {
			return context.Canceled
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(replayCancelPoll):
		}
	}
	if checkCancel != nil && checkCancel() {
		return context.Canceled
	}
	return ctx.Err()
}

func (e *Engine) parseReplay(ctx context.Context, raw model.RawMessage, version string) (*model.StandardMessage, error) {
	raw, release, product, err := e.prepareReplayRaw(ctx, raw, version)
	if err != nil {
		return nil, err
	}
	if release != nil {
		return e.Parsers.ParseVersionWithConfigContext(ctx, release.ParserType, "", release.Config, raw)
	}
	if product == nil {
		p, prodErr := e.Repo.GetProduct(ctx, raw.TenantID, raw.ProductID)
		if prodErr != nil && !errors.Is(prodErr, model.ErrNotFound) {
			return nil, prodErr
		}
		if prodErr == nil {
			product = &p
		}
	}
	if product != nil && product.ProtocolPackageID != "" {
		pkg, pkgErr := e.Repo.GetProtocolPackage(ctx, raw.TenantID, product.ProtocolPackageID)
		if pkgErr != nil && !errors.Is(pkgErr, model.ErrNotFound) {
			return nil, pkgErr
		}
		if pkgErr == nil && pkg.Status == "PUBLISHED" {
			return e.Parsers.ParseVersionWithConfigContext(ctx, pkg.ParserType, raw.ParserVersion, pkg.Config, raw)
		}
	}
	if version != "" {
		return nil, fmt.Errorf("cannot select parser version %s without a published product protocol package", version)
	}
	return e.Parsers.Parse(raw)
}

// 预览与重接入选择相同的不可变协议版本，仅修改内存副本，
// 归档原始字节与报文帧的 protocolState 均保持原样；未指定覆盖版本时保留归档时的点表快照。
func (e *Engine) prepareReplayRaw(ctx context.Context, raw model.RawMessage, version string) (model.RawMessage, *model.ProtocolRelease, *model.Product, error) {
	if raw.ProtocolID == "" || raw.ProtocolVersion == "" {
		binding, err := e.Repo.GetProductProtocolBinding(ctx, raw.TenantID, raw.ProductID)
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			return raw, nil, nil, err
		}
		if err == nil {
			if raw.ProtocolID == "" {
				raw.ProtocolID = binding.ProtocolID
			}
			if raw.ProtocolVersion == "" {
				raw.ProtocolVersion = binding.Version
			}
		}
	}
	if version != "" {
		raw.ParserVersion = version
		if raw.ProtocolID != "" {
			raw.ProtocolVersion = version
		}
	}
	if raw.ProtocolID != "" && raw.ProtocolVersion != "" {
		release, err := e.Repo.GetProtocolRelease(ctx, raw.TenantID, raw.ProtocolID, raw.ProtocolVersion)
		if err != nil {
			return raw, nil, nil, err
		}
		if release.Status == "REVOKED" {
			return raw, nil, nil, fmt.Errorf("protocol release %s@%s is revoked", raw.ProtocolID, raw.ProtocolVersion)
		}
		if version != "" || raw.PointTableVersion == "" {
			raw.PointTableVersion = release.PointTableVersion
		}
		return raw, &release, nil, nil
	}
	if version != "" {
		product, err := e.Repo.GetProduct(ctx, raw.TenantID, raw.ProductID)
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			return raw, nil, nil, err
		}
		if err != nil || product.ProtocolPackageID == "" {
			return raw, nil, nil, fmt.Errorf("cannot select parser version %s without a product protocol package", version)
		}
		return raw, nil, &product, nil
	}
	return raw, nil, nil, nil
}
func equivalentMessage(a, b model.StandardMessage) bool {
	return a.MessageType == b.MessageType && equivalentMap(a.Properties, b.Properties) && equivalentMap(a.Event, b.Event) && equivalentTags(a.Tags, b.Tags)
}
func equivalentMap(a, b map[string]any) bool {
	return len(a) == 0 && len(b) == 0 || reflect.DeepEqual(a, b)
}
func equivalentTags(a, b map[string]string) bool {
	return len(a) == 0 && len(b) == 0 || reflect.DeepEqual(a, b)
}
