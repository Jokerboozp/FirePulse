package core

import (
	"context"
	"errors"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"time"
)

type managedStatus struct {
	device   model.ManagedDevice
	disabled bool
}

func (e *Engine) pipelineDevice(ctx context.Context, m model.StandardMessage) (model.ManagedDevice, bool, error) {
	if e.SubmitRaw == nil {
		return e.loadManagedDeviceDisabled(ctx, m.TenantID, m.DeviceID)
	}
	d, err := e.managed.get(ctx, m.TenantID, m.DeviceID, time.Second, true, func(ctx context.Context) (managedStatus, error) {
		v, b, err := e.loadManagedDeviceDisabled(ctx, m.TenantID, m.DeviceID)
		return managedStatus{v, b}, err
	})
	return d.device, d.disabled, err
}
func (e *Engine) IngestBatch(ctx context.Context, raws []model.RawMessage) error {
	if e.ingestPaused.Load() {
		return model.ErrBackpressure
	}
	for i := range raws {
		r := &raws[i]
		r.Normalize(e.Clock.Now())
		if r.ProtocolID == "" || r.ProtocolVersion == "" {
			b, err := e.productBinding(ctx, r.TenantID, r.ProductID)
			if err == nil {
				r.ProtocolID, r.ProtocolVersion = b.ProtocolID, b.Version
				if v, err := e.protocolRelease(ctx, r.TenantID, b.ProtocolID, b.Version); err == nil {
					r.PointTableVersion = v.PointTableVersion
				}
			} else if !errors.Is(err, model.ErrNotFound) {
				return err
			}
		}
		if err := r.Validate(); err != nil {
			return err
		}
		if err := e.ensureGatewayChild(ctx, *r); err != nil {
			return err
		}
	}
	if e.SubmitRaw != nil {
		return e.SubmitRaw(ctx, raws)
	}
	for _, r := range raws {
		if _, _, err := e.IngestRaw(ctx, r); err != nil {
			return err
		}
	}
	return nil
}
func rawIndex(r model.RawMessage) model.RawArchiveIndex {
	return model.RawArchiveIndex{TenantID: r.TenantID, ProductID: r.ProductID, DeviceID: r.DeviceID, MessageID: r.MessageID, Protocol: r.Protocol, PayloadFormat: r.PayloadFormat, ReceivedAt: r.ReceivedAt, PublishedAt: r.ReceivedAt, ObjectBucket: "clickhouse", ObjectKey: r.MessageID, PayloadHash: r.PayloadHash(), PayloadSize: len(r.Payload)}
}

type Decoded struct {
	Recovered bool
	Replay    bool // 主动 REINGEST，允许刷新已有解析结果。
	Raw       model.RawMessage
	RawJSON   string
	Index     model.RawArchiveIndex
	IdxJSON   string
	Message   *model.StandardMessage
	MsgJSON   string
}

func (e *Engine) ProcessBatch(ctx context.Context, raws []model.RawMessage, states *StateCoalescer) ([]Decoded, error) {
	return e.ProcessBatchSkip(ctx, raws, states, nil)
}

// ProcessBatchSkip 批量解析并执行业务规则；已归档的报文跳过规则副作用。
// ClickHouse 先于状态批次落盘，恢复时仍需合并设备状态。
func (e *Engine) ProcessBatchSkip(ctx context.Context, raws []model.RawMessage, states *StateCoalescer, skip map[[3]string]bool) ([]Decoded, error) {
	out := make([]Decoded, 0, len(raws))
	decoded := e.decodeGroups(ctx, raws)
	for i, r := range raws {
		var m *model.StandardMessage
		var reason string
		var err error
		if v, ok := decoded[i]; ok {
			m = v.Message
			if v.Err != nil {
				reason = model.TruncateRunes(model.SanitizePGText(v.Err.Error()), 512)
			} else if product, e2 := e.cachedProduct(ctx, r.TenantID, r.ProductID); e2 == nil {
				e.markThingQuality(product, m)
			} else if !errors.Is(e2, model.ErrNotFound) {
				return nil, e2
			}
		} else {
			m, reason, err = e.decodeRaw(ctx, r)
		}
		if err != nil {
			return nil, err
		}
		idx := rawIndex(r)
		idx.ParseError = reason
		idx.ArchivedAt = e.Clock.Now().UnixMilli()
		idx.ParseAttemptedAt = idx.ArchivedAt
		if reason != "" {
			m = nil
		}
		if m != nil {
			if m.TenantID != r.TenantID || m.DeviceID != r.DeviceID || m.ProductID != r.ProductID {
				idx.ParseError = "protocol identity mismatch"
				m = nil
			} else {
				components, parseErr := model.MessageComponents(*m)
				if parseErr != nil {
					idx.ParseError = parseErr.Error()
					out = append(out, Decoded{Raw: r, Index: idx})
					continue
				}
				m.RawMessageID = r.MessageID
				idx.Parsed = true
				idx.ParsedMessageType = string(m.MessageType)
				idx.Parser = m.Parser
				if !skip[[3]string{r.TenantID, r.DeviceID, r.MessageID}] {
					if err = e.applyStandard(ctx, *m, components); err != nil {
						return nil, err
					}
				}
				if err = states.Update(ctx, e, *m); err != nil {
					return nil, err
				}
			}
		}
		out = append(out, Decoded{Raw: r, Index: idx, Message: m})
	}
	return out, nil
}

// Decode batches by immutable tenant/protocol version and restore original
// partition order before state transitions or rule execution.
func (e *Engine) decodeGroups(ctx context.Context, raws []model.RawMessage) map[int]parser.BatchResult {
	type group struct {
		indices []int
		config  map[string]any
	}
	groups := map[[3]string]*group{}
	results := map[int]parser.BatchResult{}
	for i, m := range raws {
		if m.ProtocolID == "" || m.ProtocolVersion == "" || m.ProtocolID == parser.StandardProtocolID {
			continue
		}
		rel, err := e.protocolRelease(ctx, m.TenantID, m.ProtocolID, m.ProtocolVersion)
		if err != nil || rel.Status == "REVOKED" || rel.ParserType != parser.GoProtocolParserName || rel.Artifact["batchDecode"] != true || rel.Artifact["workerMode"] != parser.WorkerModeServe {
			continue
		}
		key := [3]string{m.TenantID, m.ProtocolID, m.ProtocolVersion}
		g := groups[key]
		if g == nil {
			g = &group{config: rel.Config}
			groups[key] = g
		}
		g.indices = append(g.indices, i)
	}
	for _, g := range groups {
		for len(g.indices) > 0 {
			items := []model.RawMessage{}
			size := 0
			for _, i := range g.indices {
				m := raws[i]
				size += len(m.Payload) + 1024
				if size > 2<<20 || len(items) >= 256 || e.DecodeBatch > 0 && len(items) >= e.DecodeBatch {
					break
				}
				items = append(items, m)
			}
			n := max(1, len(items))
			if n > 1 {
				if decoded, err := e.Parsers.ParseBatch(ctx, g.config, items); err == nil {
					for i, v := range decoded {
						results[g.indices[i]] = v
					}
				}
			}
			g.indices = g.indices[n:]
		}
	}
	return results
}
