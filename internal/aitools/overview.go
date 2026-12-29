package aitools

import (
	"context"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func BuildSystemOverview(ctx context.Context, engine *core.Engine, tenant string) (map[string]any, error) {
	claims, _ := auth.ClaimsFromContext(ctx)
	can := func(menu string) bool {
		if !claims.ManagedUser {
			return true
		}
		for _, permission := range claims.Permissions {
			if permission == "menu:"+menu {
				return true
			}
		}
		return false
	}
	var (
		products         []model.Product
		protocols        []model.ProtocolPackage
		devices          = model.NewDeviceOverview()
		alarms           = model.NewAlarmOverview()
		rules            []model.AlarmRule
		knowledgeSummary model.KnowledgeSummary
		errMu            sync.Mutex
		firstErr         error
		wg               sync.WaitGroup
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}
	run := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recordErr(fn())
		}()
	}
	if can("products") {
		run(func() error {
			var err error
			products, err = engine.Repo.ListProducts(ctx, tenant)
			return err
		})
	}
	if can("protocols") {
		run(func() error {
			var err error
			protocols, err = engine.Repo.ListProtocolPackages(ctx, tenant)
			return err
		})
	}
	if can("devices") {
		run(func() error {
			var err error
			devices, err = engine.Repo.DeviceOverviewCounts(ctx, tenant, false, nil)
			return err
		})
	}
	if can("alarms") {
		since24h := time.Now().Add(-24 * time.Hour).UnixMilli()
		run(func() error {
			var err error
			alarms, err = engine.Repo.AlarmOverviewCounts(ctx, ports.AlarmFilter{TenantID: tenant}, since24h)
			return err
		})
	}
	if can("rules") {
		run(func() error {
			var err error
			rules, err = engine.Repo.ListRules(ctx, tenant)
			return err
		})
	}
	if can("knowledge") {
		run(func() error {
			var err error
			knowledgeSummary, err = engine.Repo.KnowledgeDocSummary(ctx, tenant)
			return err
		})
	}

	componentTargets := []struct {
		name   string
		target healthChecker
	}{
		{"repository", engine.Repo},
		{"archive", engine.Archive},
		{"eventBus", engine.Bus},
		{"realtime", engine.Realtime},
		{"knowledge", engine.KB},
		{"aiWorkflow", engine.AIWorkflows},
	}
	componentResults := make([]string, len(componentTargets))
	for i, target := range componentTargets {
		wg.Add(1)
		go func(idx int, t healthChecker) {
			defer wg.Done()
			componentResults[idx] = componentHealth(ctx, t)
		}(i, target.target)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	productStatus, productCategory := map[string]int{}, map[string]int{}
	for _, item := range products {
		increment(productStatus, item.Status)
		increment(productCategory, item.Category)
	}
	protocolStatus := map[string]int{}
	for _, item := range protocols {
		increment(protocolStatus, item.Status)
	}
	ruleEnabled := 0
	for _, item := range rules {
		if item.Enabled {
			ruleEnabled++
		}
	}

	components := make(map[string]string, len(componentTargets))
	for i, target := range componentTargets {
		components[target.name] = componentResults[i]
	}
	status := "RUNNING"
	for name, value := range components {
		if name != "knowledge" && name != "aiWorkflow" && value != "HEALTHY" {
			status = "DEGRADED"
		}
	}
	result := map[string]any{
		"tenantId": tenant, "generatedAt": time.Now().UnixMilli(), "systemStatus": status, "components": components,
		"products":         map[string]any{"total": len(products), "byStatus": productStatus, "byCategory": productCategory},
		"protocolPackages": map[string]any{"total": len(protocols), "byStatus": protocolStatus},
		"devices":          map[string]any{"total": devices.Total, "byStatus": devices.ByStatus, "byRole": devices.ByRole, "autoRegistered": devices.AutoRegistered, "reported": devices.Reported, "neverReported": max(0, devices.Total-devices.Reported), "discoveredUnregistered": devices.DiscoveredUnregistered, "connectionStatus": devices.ConnectionStatus, "dataStatus": devices.DataStatus, "businessStatus": devices.BusinessStatus, "latestSeenAt": devices.LatestSeenAt},
		"alarms":           map[string]any{"total": alarms.Total, "active": alarms.Active, "highRiskActive": alarms.HighRiskActive, "triggeredLast24h": alarms.Recent, "byStatus": alarms.ByStatus, "byLevel": alarms.ByLevel, "bySource": alarms.BySource},
		"rules":            map[string]any{"total": len(rules), "enabled": ruleEnabled, "disabled": len(rules) - ruleEnabled},
		"knowledge":        map[string]any{"documents": knowledgeSummary.Documents, "indexed": knowledgeSummary.Indexed, "chunks": knowledgeSummary.Chunks},
	}
	for field, menu := range map[string]string{"products": "products", "protocolPackages": "protocols", "devices": "devices", "alarms": "alarms", "rules": "rules", "knowledge": "knowledge"} {
		if !can(menu) {
			delete(result, field)
		}
	}
	return result, nil
}

type healthChecker interface{ Health(context.Context) error }

func componentHealth(ctx context.Context, component healthChecker) string {
	if component == nil {
		return "DISABLED"
	}
	healthCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := component.Health(healthCtx); err != nil {
		return "UNAVAILABLE"
	}
	return "HEALTHY"
}

func increment(counts map[string]int, value string) {
	value = strings.TrimSpace(value)
	if value == "" {
		value = "UNKNOWN"
	}
	counts[value]++
}
