package core

import (
	"context"
	"errors"
	"iot-platform/internal/model"
)

// StateCoalescer belongs to a single polling loop. Only ordinary online updates
// are deferred. A version conflict is reconciled with the latest alarm state.
type StateCoalescer struct {
	pending map[string]model.DeviceState
	last    map[string]model.StandardMessage
	Write   func(context.Context, []model.DeviceState) ([]model.DeviceState, error)
	Limit   int
}

func (s *StateCoalescer) Update(ctx context.Context, e *Engine, m model.StandardMessage) error {
	if s.pending == nil {
		s.pending = map[string]model.DeviceState{}
		s.last = map[string]model.StandardMessage{}
	}
	_, disabled, err := e.pipelineDevice(ctx, m)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return err
	}
	if disabled {
		return nil
	}
	k := model.DeviceKey(m.TenantID, m.DeviceID)
	v, ok := s.pending[k]
	if !ok {
		current, loadErr := e.Repo.GetDeviceState(ctx, m.TenantID, m.DeviceID)
		if loadErr != nil && !errors.Is(loadErr, model.ErrNotFound) {
			return loadErr
		}
		if loadErr == nil && current.DataStatus == "ACTIVE" && current.BusinessStatus == "ONLINE" {
			v = current
			ok = true
			s.pending[k] = v
		}
	}
	// 部件告警还可通过 EVENT_REPORT 上报，必须一并核对未解除告警。
	_, components := m.Event["components"]
	if !ok || v.BusinessStatus != "ONLINE" || v.DataStatus != "ACTIVE" ||
		m.MessageType == model.AlarmReport || m.MessageType == model.StateChange || components {
		// 特殊消息将从持久层重新读取状态，不能丢弃尚未提交的更新。
		if last, dirty := s.last[k]; dirty && last.Timestamp > m.Timestamp {
			if err := e.completeStandard(ctx, last, 0); err != nil {
				return err
			}
		}
		delete(s.pending, k)
		delete(s.last, k)
		if err := e.completeStandard(ctx, m, 0); err != nil {
			return err
		}
		v, err = e.Repo.GetDeviceState(ctx, m.TenantID, m.DeviceID)
		if err != nil {
			return err
		}
		s.pending[k] = v
		return nil
	}
	if nextMessageState(&v, true, m, false, false) {
		s.pending[k] = v
		s.last[k] = m
	}
	if len(s.last) >= s.Limit {
		return s.Flush(ctx, e)
	}
	return nil
}
func (s *StateCoalescer) Flush(ctx context.Context, e *Engine) error {
	if len(s.pending) == 0 {
		return nil
	}
	rows := make([]model.DeviceState, 0, len(s.last))
	for k := range s.last {
		rows = append(rows, s.pending[k])
	}
	if len(rows) > 0 {
		conflicts, err := s.Write(ctx, rows)
		if err != nil {
			return err
		}
		for _, v := range conflicts {
			k := model.DeviceKey(v.TenantID, v.DeviceID)
			msg := s.last[k]
			delete(s.pending, k)
			delete(s.last, k)
			if err := e.completeStandard(ctx, msg, 0); err != nil {
				return err
			}
		}
	}
	// Keep clean versions for active devices. CAS fences concurrent changes.
	for k := range s.last {
		v := s.pending[k]
		v.Version++
		s.pending[k] = v
	}
	if len(s.pending) > 100000 {
		clear(s.pending)
	}
	clear(s.last)
	return nil
}
