package aiworkflow

import (
	"context"

	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

type manualReviewKey struct{}

// WithManualReview is set only when the HTTP worker owns a manual job.
func WithManualReview(ctx context.Context) context.Context {
	return context.WithValue(ctx, manualReviewKey{}, true)
}

func (e *Service) accessCheck(tenant, workflow string) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := e.authorize(ctx, tenant, workflow)
		return err
	}
}

func reviewVersion(version, mode string) string {
	if mode == "" {
		return version
	}
	return version + "-adk-" + mode
}

// Partition the final, budgeted blocks. A list of nearby devices without
// alarms, an empty history or product metadata alone must not trigger fan-out.
func (c alarmContext) review() *ports.AIReview {
	alarm, ok := c.blocks["alarm"]
	if !ok {
		return nil
	}
	device := map[string]any{"alarm": alarm}
	related := map[string]any{"alarm": alarm}
	for _, k := range []string{"deviceSignals", "propertyHistory"} {
		if rows, _ := c.blocks[k].([]map[string]any); len(rows) > 0 {
			device[k] = rows
		}
	}
	if v, ok := c.blocks["siteAlarms"].(map[string]any); ok {
		if rows, _ := v["items"].([]map[string]any); len(rows) > 0 {
			related["siteAlarms"] = v
		}
	}
	if v, ok := c.blocks["dispositionHistory"].(map[string]any); ok {
		if n, _ := v["verified"].(int); n > 0 {
			related["dispositionHistory"] = v
		}
	}
	blocks, _ := c.blocks["domainEvidence"].([]plugin.EvidenceBlock)
	allowed := map[string]bool{}
	for _, b := range blocks {
		allowed[b.Key] = true
		switch b.Key {
		case "protocolSemantics":
			if data, _ := b.Data.(map[string]any); data["faultCodes"] != nil {
				device[b.Key] = b.Data
			}
		case "electricalFireTrend":
			device[b.Key] = b.Data
		case "waterSystemCorrelation":
			data, _ := b.Data.(map[string]any)
			if count, _ := data["concurrentPeerAlarms"].(int); count > 0 {
				related[b.Key] = b.Data
			}
		case "spatialStormCorrelation", "verifiedRootCauseMemory", "smokeFalseAlarmPattern":
			related[b.Key] = b.Data
		case "visualAttachments":
			// Multimodal snapshots are inspected by the main agent only.
		default:
			if b.Data != nil {
				device[b.Key] = b.Data
			}
		}
	}
	if len(device) < 2 || len(related) < 2 {
		return nil
	}
	for k, v := range c.blocks {
		if k == "domainEvidence" {
			continue
		}
		allowed[k] = true
		switch k {
		case "device", "rule":
			device[k] = v
		case "location", "similarAlarms":
			related[k] = v
		}
	}
	return &ports.AIReview{Evidence: [2]map[string]any{device, related}, AllowedKeys: allowed}
}

func inspectionReview(snapshot map[string]any) *ports.AIReview {
	items, _ := snapshot["devicesNeedingAttention"].([]model.DeviceHealthItem)
	groups := map[string]bool{}
	for _, item := range items {
		for _, key := range item.Findings {
			groups[normalizeFindingKey(key)] = true
		}
	}
	if len(items) < 2 || len(groups) < 2 {
		return nil
	}
	// Fleet distributions and device samples are different scopes. Never
	// extrapolate a sample count or query beyond the checkpoint's scope.
	common := map[string]any{"scope": snapshot["scope"]}
	for _, k := range []string{"counts", "attentionByBuilding", "attentionByCategory", "attentionByProduct", "attentionByChecker"} {
		common[k] = snapshot[k]
	}
	detail := map[string]any{"scope": snapshot["scope"], "devicesNeedingAttention": items}
	if n, ok := snapshot["omittedAttentionDevices"]; ok {
		detail["omittedAttentionDevices"] = n
	}
	return &ports.AIReview{Evidence: [2]map[string]any{common, detail}}
}
