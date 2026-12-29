package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func dsnWithSearchPath(t *testing.T, dsn, schema string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func testDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("IOT_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("IOT_TEST_POSTGRES_DSN is not set")
	}
	ctx := context.Background()
	db, err := openGormDB(dsn, PoolOptions{MaxConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WithContext(ctx).Exec(`DROP SCHEMA public CASCADE; CREATE SCHEMA public;`).Error; err != nil {
		closeGormDB(db)
		t.Fatal(err)
	}
	t.Cleanup(func() { closeGormDB(db) })
	return db
}

func testRepository(t *testing.T) *Repository {
	t.Helper()
	_ = testDB(t)
	dsn := strings.TrimSpace(os.Getenv("IOT_TEST_POSTGRES_DSN"))
	ctx := context.Background()
	r, err := NewWithOptions(ctx, dsn, PoolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestRelationalAccessStateRoundTrip(t *testing.T) {
	ctx := context.Background()
	r := testRepository(t)
	if rev, err := r.AccessRevision(ctx, "t"); err != nil || rev != 0 {
		t.Fatalf("empty revision %d %v", rev, err)
	}
	state := model.AccessState{
		Users: []model.PlatformUser{
			{Username: "zhang", DisplayName: "张三", PasswordHash: "h1", Enabled: true, RoleIDs: []string{"duty"}, Permissions: []string{"menu:alarms"}, DeviceScope: "selected", DeviceIDs: []string{"d3", "d1", "d2"}, SessionVersion: 7, Email: "z@x.cn"},
			{Username: "li", Enabled: false, RoleIDs: []string{}, Permissions: []string{}, DeviceScope: "inherit", DeviceIDs: []string{}},
		},
		Roles:   []model.PlatformRole{{ID: "duty", Name: "值班", Permissions: []string{"menu:devices"}, DeviceScope: "selected", DeviceIDs: []string{"d9"}}},
		APIKeys: []model.APIKey{{ID: "k1", Name: "外部系统", Username: "zhang", Capabilities: []string{"alarms:read"}, SecretHash: "sh", Enabled: true, CreatedAt: 1}},
	}
	if ok, err := r.SaveAccessState(ctx, "t", state); err != nil || !ok {
		t.Fatalf("first save %v %v", ok, err)
	}
	loaded, err := r.LoadAccessState(ctx, "t")
	if err != nil || loaded.Revision != 1 {
		t.Fatalf("load %+v %v", loaded, err)
	}
	state.Revision = 1
	if !reflect.DeepEqual(loaded, state) {
		t.Fatalf("round trip\n got %+v\nwant %+v", loaded, state)
	}
	// 基于旧版本号的保存应被拒绝。
	stale := state
	stale.Revision = 0
	if ok, err := r.SaveAccessState(ctx, "t", stale); err != nil || ok {
		t.Fatalf("stale save accepted %v %v", ok, err)
	}
	// 修改设备授权列表，并移除一个用户、角色和 API 密钥。
	next := loaded
	next.Users = []model.PlatformUser{loaded.Users[0]}
	next.Users[0].DeviceIDs = []string{"d1"}
	next.Roles, next.APIKeys = nil, nil
	if ok, err := r.SaveAccessState(ctx, "t", next); err != nil || !ok {
		t.Fatalf("second save %v %v", ok, err)
	}
	loaded, _ = r.LoadAccessState(ctx, "t")
	if loaded.Revision != 2 || len(loaded.Users) != 1 || !reflect.DeepEqual(loaded.Users[0].DeviceIDs, []string{"d1"}) || len(loaded.Roles) != 0 || len(loaded.APIKeys) != 0 {
		t.Fatalf("after update %+v", loaded)
	}
	var grants int64
	if err = r.db.WithContext(ctx).Model(&accessDeviceGrantRow{}).Where("tenant_id = ?", "t").Count(&grants).Error; err != nil || grants != 1 {
		t.Fatalf("orphan grants %d %v", grants, err)
	}
	if rev, _ := r.AccessRevision(ctx, "t"); rev != 2 {
		t.Fatalf("revision %d", rev)
	}
	if other, _ := r.LoadAccessState(ctx, "other"); len(other.Users) != 0 || other.Revision != 0 {
		t.Fatal("access state leaked to another tenant")
	}
}

func TestLegacyAccessDocumentMigration(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	if err := db.WithContext(ctx).Exec(`CREATE TABLE platform_access (tenant_id text PRIMARY KEY, revision bigint NOT NULL DEFAULT 1, body jsonb NOT NULL);
INSERT INTO platform_access VALUES ('t', 42, '{"revision":42,"users":[{"username":"u1","passwordHash":"h","enabled":true,"roleIds":["r1"],"permissions":["menu:devices"],"deviceScope":"selected","deviceIds":["d1","d2"],"sessionVersion":3}],"roles":[{"id":"r1","name":"角色","permissions":[],"deviceScope":"all","deviceIds":[]}],"apiKeys":[{"id":"k","name":"n","username":"u1","capabilities":[],"secretHash":"s","enabled":true,"createdAt":5}]}')`).Error; err != nil {
		t.Fatal(err)
	}
	r := &Repository{db: db}
	if err := r.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := r.LoadAccessState(ctx, "t")
	if err != nil || state.Revision != 42 || len(state.Users) != 1 || !reflect.DeepEqual(state.Users[0].DeviceIDs, []string{"d1", "d2"}) || state.Users[0].SessionVersion != 3 || len(state.Roles) != 1 || len(state.APIKeys) != 1 {
		t.Fatalf("migrated %+v %v", state, err)
	}
	var legacy bool
	if err = db.WithContext(ctx).Raw(`SELECT to_regclass('platform_access_legacy') IS NOT NULL AND to_regclass('platform_access') IS NULL`).Row().Scan(&legacy); err != nil || !legacy {
		t.Fatalf("legacy table kept=%v %v", legacy, err)
	}
	// 重启后不应重复执行迁移。
	if err = r.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMarshalErrorsAreNotSwallowed(t *testing.T) {
	ctx := context.Background()
	r := &Repository{}
	bad := math.NaN()

	if err := r.SaveAIToolCall(ctx, model.AIToolCallLog{Input: map[string]any{"x": bad}}); err == nil {
		t.Fatal("SaveAIToolCall accepted unmarshalable input")
	}
	if err := r.SaveAIToolCall(ctx, model.AIToolCallLog{Output: bad}); err == nil {
		t.Fatal("SaveAIToolCall accepted unmarshalable output")
	}
	if err := r.SaveAIToolCall(ctx, model.AIToolCallLog{Output: bad, Error: "boom"}); err == nil {
		t.Fatal("SaveAIToolCall accepted unmarshalable output with error")
	}
	if err := r.SaveAudit(ctx, model.AuditLog{Details: map[string]any{"x": bad}}); err == nil {
		t.Fatal("SaveAudit accepted unmarshalable details")
	}
	badMsg := model.StandardMessage{Properties: map[string]any{"temp": bad}}
	if _, _, _, _, err := r.standardColumns(badMsg); err == nil {
		t.Fatal("standardColumns accepted non-finite float")
	}
	if _, err := r.SaveStandardMessageIfAbsent(ctx, badMsg); err == nil {
		t.Fatal("SaveStandardMessageIfAbsent accepted non-finite float")
	}
	if _, err := r.ClaimStandardMessage(ctx, badMsg, "owner", time.Second); err == nil {
		t.Fatal("ClaimStandardMessage accepted non-finite float")
	}
}

func TestRepositoryCoreEdgeCases(t *testing.T) {
	ctx := context.Background()
	r := testRepository(t)

	// #53：ChangeDeviceCredential 查无记录时应映射为 model.ErrNotFound。
	if _, _, err := r.ChangeDeviceCredential(ctx, "t1", "missing-dev", "ak", "hash", 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("ChangeDeviceCredential err=%v want model.ErrNotFound", err)
	}

	// #40：当 details 为非对象 JSON 时，ListAudits 应暴露反序列化错误。
	if err := r.db.WithContext(ctx).Exec(`INSERT INTO audit_log(id,tenant_id,actor,action,target_type,target_id,details,created_at) VALUES('a1','t1','u','act','dev','d1','[1,2]'::jsonb,100)`).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.ListAudits(ctx, ports.AuditFilter{TenantID: "t1"}); err == nil {
		t.Fatal("ListAudits swallowed non-object jsonb details error")
	}

	// #360：RecentUIActions 应在 SQL 层按租户过滤，避免其他租户挤出查询窗口。
	now := time.Now().UnixMilli()
	evA, _ := json.Marshal(model.UIActionEvent{ID: "ui-a", TenantID: "t-a", TriggeredAt: now})
	if err := r.db.WithContext(ctx).Exec(`INSERT INTO event_bus_message(topic,message_key,payload) VALUES($1,'ui-a',$2)`, model.TopicUIAction, evA).Error; err != nil {
		t.Fatal(err)
	}
	// 插入一条损坏的非 JSON 载荷以及超过 200 条租户 B 的记录。
	if err := r.db.WithContext(ctx).Exec(`INSERT INTO event_bus_message(topic,message_key,payload) VALUES($1,'bad',$2)`, model.TopicUIAction, []byte("not-json")).Error; err != nil {
		t.Fatal(err)
	}
	evB, _ := json.Marshal(model.UIActionEvent{ID: "ui-b", TenantID: "t-b", TriggeredAt: now})
	if err := r.db.WithContext(ctx).Exec(`INSERT INTO event_bus_message(topic,message_key,payload) SELECT $1, 'ui-b-' || g, $2 FROM generate_series(1, 220) g`, model.TopicUIAction, evB).Error; err != nil {
		t.Fatal(err)
	}
	got, err := r.RecentUIActions(ctx, "t-a", now-60000, 20)
	if err != nil || len(got) != 1 || got[0].ID != "ui-a" {
		t.Fatalf("RecentUIActions got=%+v err=%v", got, err)
	}

	// #56 & #32：SaveOnboarding 应校验 iot_product 监听器端口冲突，并允许 Product!=nil 且 Release==nil。
	if err := r.SaveProduct(ctx, model.Product{
		TenantID: "t1", ID: "prod-listener", Name: "P", Status: "ENABLED", Transport: "TCP",
		Listener: &model.ProductListenerConfig{Enabled: true, Network: "tcp", Host: "0.0.0.0", Port: 19001},
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.SaveProduct(ctx, model.Product{TenantID: "t1", ID: "prod-target", Name: "P2", Status: "ENABLED", Transport: "TCP"}); err != nil {
		t.Fatal(err)
	}
	if err := r.SaveProductProtocolBinding(ctx, model.ProductProtocolBinding{TenantID: "t1", ProductID: "prod-target", ProtocolID: "proto1", Version: "1.0.0"}); err != nil {
		t.Fatal(err)
	}
	conflictErr := r.SaveOnboarding(ctx, model.OnboardingBundle{
		Profile: &model.DeviceAccessProfile{
			ID: "prof-1", TenantID: "t1", ProductID: "prod-target", ProtocolID: "proto1", ProtocolVersion: "1.0.0",
			Mode: "listener", Network: "TCP", ConnectionMode: "listen", Host: "0.0.0.0", Port: 19001, Enabled: true,
		},
		Device: model.ManagedDevice{ID: "dev-1", TenantID: "t1", ProductID: "prod-target", Status: "ENABLED", AccessKey: "ak-1"},
	})
	if conflictErr == nil || !strings.Contains(conflictErr.Error(), "listener port is already reserved") {
		t.Fatalf("expected iot_product listener conflict, got %v", conflictErr)
	}
	if err := r.SaveOnboarding(ctx, model.OnboardingBundle{
		Product: &model.Product{TenantID: "t1", ID: "prod-no-release", Name: "NoRel", Status: "ENABLED", ProtocolPackageID: "pkg-1"},
		Device:  model.ManagedDevice{ID: "dev-no-release", TenantID: "t1", ProductID: "prod-no-release", Status: "ENABLED", AccessKey: fmt.Sprintf("ak-%d", now)},
	}); err != nil {
		t.Fatalf("SaveOnboarding with Product!=nil and Release==nil failed: %v", err)
	}
}
