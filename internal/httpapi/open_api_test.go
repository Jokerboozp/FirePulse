package httpapi

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/ports"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"iot-platform/internal/adapters/local"
	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/metrics"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
)

func TestOpenAPIKeyScopesReportsAndAlarms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	root := t.TempDir()
	repo := memory.NewRepository()
	archive, err := local.NewArchive(root)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := core.New(devicescope.Wrap(repo), archive, local.NewBus(), local.NewRealtime(), parser.NewPlatformRegistry(root), log)
	if err = engine.Start(ctx); err != nil {
		t.Fatal(err)
	}
	const tenant = "tenant_a"
	if err = repo.SaveProduct(ctx, model.Product{TenantID: tenant, ID: "detector", Name: "烟感", Status: "ENABLED"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"dev_a", "dev_b"} {
		if err = repo.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: tenant, ProductID: "detector", ID: id, Name: "烟感 " + id, Status: "ENABLED", AccessKey: "key_" + id}); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.Load()
	cfg.AdminUser, cfg.AdminPassword, cfg.AdminTenants = "root", "root-password-test", []string{tenant}
	cfg.JWTSecret = "test-only-secret-for-open-api-at-least-32"
	cfg.DataDir = root
	server := httptest.NewServer(New(cfg, engine, metrics.New(), log).Handler())
	defer server.Close()
	req := func(method, path, token string, body any, status int) map[string]any {
		t.Helper()
		return requestJSON(t, server.Client(), method, server.URL+path, token, body, status)
	}
	admin := req("POST", "/api/v1/auth/login", "", map[string]any{"username": "root", "password": cfg.AdminPassword, "tenantId": tenant}, 200)["accessToken"].(string)
	req("POST", "/api/v1/access/roles", admin, map[string]any{"id": "external", "name": "外部系统", "permissions": []string{"menu:devices", "menu:alarms", "POST /api/v1/alarms/:id/actions"}, "deviceScope": "selected", "deviceIds": []string{"dev_a"}}, 200)
	req("POST", "/api/v1/access/users", admin, map[string]any{"username": "ext_system", "password": "initial-password-test", "enabled": true, "roleIds": []string{"external"}, "permissions": []string{}, "deviceScope": "inherit"}, 200)

	req("POST", "/api/v1/access/api-keys", admin, map[string]any{"name": "外部平台", "username": "missing", "capabilities": []string{"alarms:read"}}, 422)
	req("POST", "/api/v1/access/api-keys", admin, map[string]any{"name": "外部平台", "username": "ext_system", "capabilities": []string{"everything"}}, 422)
	created := req("POST", "/api/v1/access/api-keys", admin, map[string]any{"name": "外部平台", "username": "ext_system", "capabilities": []string{"alarms:read", "messages:report", "ai:chat"}}, 201)
	key := created["apiKey"].(string)
	keyID := created["item"].(map[string]any)["id"].(string)
	if !strings.HasPrefix(key, "tlk.") || strings.Contains(key, keyID) == false {
		t.Fatal("unexpected API key format", key)
	}
	listed := req("GET", "/api/v1/access/api-keys", admin, nil, 200)
	for _, item := range listed["items"].([]any) {
		if _, ok := item.(map[string]any)["secretHash"]; ok {
			t.Fatal("secret hash exposed")
		}
	}

	req("GET", "/api/open/v1/me", "", nil, 401)
	req("GET", "/api/open/v1/me", key[:len(key)-2]+"00", nil, 401)
	req("GET", "/api/open/v1/me", admin, nil, 401) // 控制台会话令牌不可作为 API 密钥使用。
	me := req("GET", "/api/open/v1/me", key, nil, 200)
	if me["username"] != "ext_system" || me["deviceScope"] != "selected" || me["tenantId"] != tenant {
		t.Fatal("unexpected open identity", me)
	}

	now := time.Now().UnixMilli()
	batch := req("POST", "/api/open/v1/device-messages", key, map[string]any{"messages": []map[string]any{
		{"deviceId": "dev_a", "kind": "property", "id": "p-1", "timestamp": now, "data": map[string]any{"temperature": 26.5}},
		{"deviceId": "dev_b", "kind": "property", "id": "p-1", "timestamp": now, "data": map[string]any{"temperature": 30}},
		{"deviceId": "dev_a", "kind": "command-reply", "id": "c-1", "timestamp": now, "data": map[string]any{"commandId": "x", "success": true}},
	}}, 207)
	results := batch["results"].([]any)
	if batch["accepted"].(float64) != 1 || results[0].(map[string]any)["status"] != "ACCEPTED" || results[1].(map[string]any)["errorCode"] != "DEVICE_NOT_FOUND" || results[2].(map[string]any)["errorCode"] != "INVALID_MESSAGE" {
		t.Fatal("unexpected batch results", batch)
	}
	// 相同内容重试具备幂等性；复用同一 ID 上报不同内容会冲突。
	req("POST", "/api/open/v1/device-messages", key, map[string]any{"messages": []map[string]any{{"deviceId": "dev_a", "kind": "property", "id": "p-1", "timestamp": now, "data": map[string]any{"temperature": 26.5}}}}, 202)
	req("POST", "/api/open/v1/device-messages", key, map[string]any{"messages": []map[string]any{{"deviceId": "dev_a", "kind": "property", "id": "p-1", "timestamp": now, "data": map[string]any{"temperature": 99}}}}, 422)

	// 告警通过 kind 为 alarm 的设备消息上报。
	reportAlarm := func(device, id string, timestamp int64, data map[string]any, status int) string {
		t.Helper()
		result := req("POST", "/api/open/v1/device-messages", key, map[string]any{"messages": []map[string]any{{"deviceId": device, "kind": "alarm", "id": id, "timestamp": timestamp, "data": data}}}, status)
		messageID, _ := result["results"].([]any)[0].(map[string]any)["messageId"].(string)
		return "msg_" + messageID
	}
	reportAlarm("dev_b", "a-1", now, map[string]any{"alarmType": "FIRE"}, 422)
	report := map[string]any{"triggerId": reportAlarm("dev_a", "a-1", now, map[string]any{"alarmType": "FIRE", "alarmLevel": "CRITICAL", "content": "3 层烟感报警"}, 202)}
	var alarm map[string]any
	for deadline := time.Now().Add(10 * time.Second); alarm == nil && time.Now().Before(deadline); time.Sleep(150 * time.Millisecond) {
		for _, item := range req("GET", "/api/open/v1/alarms?deviceId=dev_a", key, nil, 200)["items"].([]any) {
			if item.(map[string]any)["triggerId"] == report["triggerId"] {
				alarm = item.(map[string]any)
			}
		}
	}
	if alarm == nil || alarm["alarmType"] != "FIRE" || alarm["alarmLevel"] != "CRITICAL" || alarm["source"] != "device" || alarm["status"] != "ACTIVE" {
		t.Fatal("reported alarm was not raised", alarm)
	}
	alarmID := alarm["alarmId"].(string)
	req("GET", "/api/open/v1/alarms/"+alarmID, key, nil, 200)

	// 即使绑定用户具备权限，密钥能力集合仍会进一步收窄可访问接口。
	req("GET", "/api/open/v1/devices/dev_a/latest", key, nil, 403)
	req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "ACKED"}, 403)
	// 绑定用户的权限约束依然生效：该用户没有智能助手菜单权限。
	req("POST", "/api/open/v1/ai/chat", key, map[string]string{"question": "hi"}, 403)
	req("PUT", "/api/v1/access/api-keys/"+keyID, admin, map[string]any{"name": "外部平台", "capabilities": []string{"alarms:read", "alarms:handle", "messages:read", "messages:report"}}, 200)
	req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "SUPPRESSED"}, 422)
	acked := req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "ACKED"}, 200)
	if acked["status"] != "ACKED" {
		t.Fatal("alarm was not acknowledged", acked)
	}
	// 上报已知告警类型对应的消警属性后，设备来源告警会自动恢复。
	req("POST", "/api/open/v1/device-messages", key, map[string]any{"messages": []map[string]any{{"deviceId": "dev_a", "kind": "property", "id": "p-2", "timestamp": now + 1, "data": map[string]any{"fireAlarm": false}}}}, 202)
	alarm = acked
	for deadline := time.Now().Add(10 * time.Second); alarm["status"] != "RECOVERED" && time.Now().Before(deadline); time.Sleep(150 * time.Millisecond) {
		alarm = req("GET", "/api/open/v1/alarms/"+alarmID, key, nil, 200)
	}
	if alarm["status"] != "RECOVERED" {
		t.Fatal("alarm was not recovered by a clearing report", alarm["status"])
	}
	req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "RECOVERED"}, 422)
	// 紧急火警关闭前须先完成核实；绑定用户缺少核实权限时开放接口同样拒绝，授权后可核实并闭环关单。
	req("POST", "/api/open/v1/alarms/"+alarmID+"/disposition", key, map[string]any{"result": "FALSE_ALARM", "notes": "施工烟尘误报"}, 403)
	req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "CLOSED"}, 422)
	req("PUT", "/api/v1/access/roles/external", admin, map[string]any{
		"name":        "外部系统",
		"permissions": []string{"menu:devices", "menu:alarms", "POST /api/v1/alarms/:id/actions", "POST /api/v1/alarms/:id/disposition"},
		"deviceScope": "selected",
		"deviceIds":   []string{"dev_a"},
	}, 200)
	verified := req("POST", "/api/open/v1/alarms/"+alarmID+"/disposition", key, map[string]any{"result": "FALSE_ALARM", "rootCauseCategory": "DUST_STEAM", "notes": "施工烟尘误报"}, 200)
	if verified["disposition"].(map[string]any)["result"] != "FALSE_ALARM" {
		t.Fatal("open api disposition was not saved", verified)
	}
	if closed := req("POST", "/api/open/v1/alarms/"+alarmID+"/actions", key, map[string]string{"action": "CLOSED"}, 200); closed["status"] != "CLOSED" {
		t.Fatal("verified fire alarm was not closed via open api", closed)
	}
	// 自定义告警类型没有对应消警属性，需由上报方显式恢复。
	custom := map[string]any{"triggerId": reportAlarm("dev_a", "a-2", now+2, map[string]any{"alarmType": "GAS_LEAK", "content": "燃气泄漏"}, 202)}
	var customID string
	for deadline := time.Now().Add(10 * time.Second); customID == "" && time.Now().Before(deadline); time.Sleep(150 * time.Millisecond) {
		for _, item := range req("GET", "/api/open/v1/alarms?deviceId=dev_a&status=ACTIVE", key, nil, 200)["items"].([]any) {
			if item.(map[string]any)["triggerId"] == custom["triggerId"] {
				customID = item.(map[string]any)["alarmId"].(string)
			}
		}
	}
	if recovered := req("POST", "/api/open/v1/alarms/"+customID+"/actions", key, map[string]string{"action": "RECOVERED"}, 200); recovered["status"] != "RECOVERED" || recovered["alarmType"] != "GAS_LEAK" {
		t.Fatal("custom alarm was not recovered", recovered)
	}
	req("GET", "/api/open/v1/devices/dev_a/latest", key, nil, 200)
	req("GET", "/api/open/v1/devices/dev_b/latest", key, nil, 404)
	devices := req("GET", "/api/open/v1/devices", key, nil, 200)
	if devices["total"].(float64) != 1 {
		t.Fatal("device list exceeded the bound user's scope", devices)
	}

	req("PUT", "/api/v1/access/api-keys/"+keyID, admin, map[string]any{"name": "外部平台", "capabilities": []string{"alarms:read"}, "enabled": false}, 200)
	req("GET", "/api/open/v1/me", key, nil, 401)
	req("PUT", "/api/v1/access/api-keys/"+keyID, admin, map[string]any{"name": "外部平台", "capabilities": []string{"alarms:read"}, "enabled": true}, 200)
	req("GET", "/api/open/v1/me", key, nil, 200)
	req("DELETE", "/api/v1/access/users/ext_system", admin, nil, 200)
	req("GET", "/api/open/v1/me", key, nil, 401)
	if state, _ := repo.LoadAccessState(ctx, tenant); len(state.APIKeys) != 0 {
		t.Fatal("deleting a user kept its API keys")
	}
}

// 未认证的 API 密钥携带租户名称；伪造的租户名与密钥 ID
// 既不能通过格式校验，也不得在权限缓存中累积。
func TestForgedAPIKeysDoNotGrowAccessCaches(t *testing.T) {
	repo := memory.NewRepository()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := core.New(devicescope.Wrap(repo), nil, local.NewBus(), local.NewRealtime(), nil, log)
	api := New(config.Config{DevMode: true, JWTSecret: "forged-key-test-secret-at-least-32-bytes"}, engine, metrics.New(), log)
	call := func(key string) int {
		r := httptest.NewRequest("GET", "/api/open/v1/alarms", nil)
		r.Header.Set("X-API-Key", key)
		return serve(api, r).Code
	}
	for i := range 50 {
		tenant := base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, "forged-%d", i))
		if code := call("tlk." + tenant + ".ak0123456789abcdef.secret"); code != 401 {
			t.Fatalf("forged key answered %d", code)
		}
	}
	if code := call("tlk." + base64.RawURLEncoding.EncodeToString([]byte("tenant")) + ".not-a-key-id.secret"); code != 401 {
		t.Fatalf("malformed key ID answered %d", code)
	}
	if code := call("tlk." + base64.RawURLEncoding.EncodeToString([]byte("bad\ntenant")) + ".ak0123456789abcdef.secret"); code != 401 {
		t.Fatalf("control characters in the tenant answered %d", code)
	}
	api.access.mu.Lock()
	cached := len(api.access.entries)
	api.access.mu.Unlock()
	if cached != 0 {
		t.Fatalf("forged tenants were cached: %d entries", cached)
	}
}

type failingCatalogRepo struct {
	*memory.Repository
	failDevices  error
	failProducts error
}

func (r *failingCatalogRepo) ListManagedDevicesFiltered(ctx context.Context, f ports.DeviceFilter, limit, offset int) ([]model.ManagedDevice, int, error) {
	if r.failDevices != nil {
		return nil, 0, r.failDevices
	}
	return r.Repository.ListManagedDevicesFiltered(ctx, f, limit, offset)
}

func (r *failingCatalogRepo) GetProductsByIDs(ctx context.Context, tenant string, ids []string) (map[string]model.Product, error) {
	if r.failProducts != nil {
		return nil, r.failProducts
	}
	return r.Repository.GetProductsByIDs(ctx, tenant, ids)
}

func TestOpenReportMessagesFailsOnCatalogStorageError(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	base := memory.NewRepository()
	repo := &failingCatalogRepo{Repository: base}
	archive, err := local.NewArchive(root)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := core.New(devicescope.Wrap(repo), archive, local.NewBus(), local.NewRealtime(), parser.NewPlatformRegistry(root), log)
	const tenant = "tenant_a"
	_ = base.SaveProduct(ctx, model.Product{TenantID: tenant, ID: "detector", Name: "烟感", Status: "ENABLED"})
	_ = base.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: tenant, ProductID: "detector", ID: "dev_a", Name: "烟感", Status: "ENABLED", AccessKey: "k"})
	cfg := config.Load()
	cfg.AdminUser, cfg.AdminPassword, cfg.AdminTenants = "root", "root-password-test", []string{tenant}
	cfg.JWTSecret = "test-only-secret-for-open-api-at-least-32"
	cfg.DataDir = root
	server := httptest.NewServer(New(cfg, engine, metrics.New(), log).Handler())
	defer server.Close()
	req := func(method, path, token string, body any, status int) map[string]any {
		t.Helper()
		return requestJSON(t, server.Client(), method, server.URL+path, token, body, status)
	}
	admin := req("POST", "/api/v1/auth/login", "", map[string]any{"username": "root", "password": cfg.AdminPassword, "tenantId": tenant}, 200)["accessToken"].(string)
	req("POST", "/api/v1/access/users", admin, map[string]any{"username": "reporter", "password": "reporter-password-test", "enabled": true, "permissions": []string{"menu:devices"}, "deviceScope": "all"}, 200)
	key := req("POST", "/api/v1/access/api-keys", admin, map[string]any{"name": "上报", "username": "reporter", "capabilities": []string{model.APICapabilityMessagesReport}}, 201)["apiKey"].(string)

	payload := map[string]any{"messages": []map[string]any{{"deviceId": "dev_a", "kind": "property", "id": "m1", "timestamp": time.Now().UnixMilli(), "data": map[string]any{"temp": 25}}}}

	repo.failDevices = errors.New("db devices unavailable")
	req("POST", "/api/open/v1/device-messages", key, payload, 500)

	repo.failDevices = nil
	repo.failProducts = errors.New("db products unavailable")
	req("POST", "/api/open/v1/device-messages", key, payload, 500)
}
