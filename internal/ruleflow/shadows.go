package ruleflow

import (
	"context"
	"encoding/json"
	"github.com/redis/go-redis/v9"
	"iot-platform/internal/model"
	"time"
)

// SyncShadows runs outside the evaluation loop. Only active spatial plans
// publish data and only locally observed buildings are read back.
func (s *Service) SyncShadows(ctx context.Context) error {
	s.state.Lock()
	pending := s.dirty
	s.dirty = nil
	keys := make([]string, 0, len(s.shadows))
	now := time.Now().UnixMilli()
	for k, devices := range s.shadows {
		for id, v := range devices {
			if now-v.At > 86400000 {
				delete(devices, id)
			}
		}
		if len(devices) == 0 {
			delete(s.shadows, k)
		} else {
			keys = append(keys, k)
		}
	}
	for key, w := range s.windows {
		if now-max(w.Sent, w.Since, w.PreviousAt) > 172800000 {
			delete(s.windows, key)
		}
	}
	s.state.Unlock()
	if s.Cache == nil || len(keys) == 0 {
		return nil
	}
	pipe := s.Cache.Pipeline()
	reads := map[string]*redis.MapStringStringCmd{}
	for _, f := range pending {
		k := "fp:floor:" + model.DeviceKey(f.Message.TenantID, f.Location.BuildingID)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		pipe.HSet(ctx, k, f.Message.DeviceID, b)
		pipe.Expire(ctx, k, 25*time.Hour)
	}
	for _, key := range keys {
		reads[key] = pipe.HGetAll(ctx, "fp:floor:"+key)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		s.state.Lock()
		if s.dirty == nil {
			s.dirty = pending
		} else {
			for key, v := range pending {
				if _, ok := s.dirty[key]; !ok {
					s.dirty[key] = v
				}
			}
		}
		s.state.Unlock()
		return err
	}
	for k, result := range reads {
		for id, b := range result.Val() {
			var f Frame
			if json.Unmarshal([]byte(b), &f) != nil || model.DeviceKey(f.Message.TenantID, f.Location.BuildingID) != k || id != f.Message.DeviceID || now-f.At > 86400000 {
				continue
			}
			s.state.Lock()
			if m := s.shadows[k]; m != nil && m[id].At < f.At {
				m[id] = f
			}
			s.state.Unlock()
		}
	}
	return nil
}
