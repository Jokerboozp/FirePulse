package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"iot-platform/internal/model"
)

// 设置 IOT_TEST_POSTGRES_DSN 后，针对可销毁的 PostgreSQL 测试库运行迁移测试。
func TestMigrateLegacyAIAnalysisTenantOwnership(t *testing.T) {
	dsn := os.Getenv("IOT_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("IOT_TEST_POSTGRES_DSN is not configured")
	}
	ctx := context.Background()
	admin, err := openGormDB(dsn, PoolOptions{MaxConns: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer closeGormDB(admin)

	schemaName := fmt.Sprintf("migration_test_%d", time.Now().UnixNano())
	identifier := quoteIdent(schemaName)
	if err = admin.WithContext(ctx).Exec("CREATE SCHEMA " + identifier).Error; err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = admin.WithContext(context.Background()).Exec("DROP SCHEMA " + identifier + " CASCADE").Error
	}()

	db, err := openGormDB(dsnWithSearchPath(t, dsn, schemaName), PoolOptions{MaxConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer closeGormDB(db)

	legacy := `
CREATE TABLE alarm_record (
  tenant_id text NOT NULL, id text NOT NULL, rule_id text NOT NULL, device_id text NOT NULL,
  status text NOT NULL, level text NOT NULL, source text NOT NULL,
  last_triggered_at bigint NOT NULL, body jsonb NOT NULL,
  PRIMARY KEY (tenant_id, id)
);
CREATE TABLE alarm_ai_analysis (
  alarm_id text PRIMARY KEY, body jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO alarm_record(tenant_id,id,rule_id,device_id,status,level,source,last_triggered_at,body) VALUES
  ('tenant_a','alarm_a','rule','device_a','ACTIVE','HIGH','iot',1,'{}'),
  ('tenant_b','alarm_b','rule','device_b','ACTIVE','HIGH','iot',1,'{}'),
  ('tenant_a','alarm_ambiguous','rule','device_c','ACTIVE','HIGH','iot',1,'{}'),
  ('tenant_b','alarm_ambiguous','rule','device_d','ACTIVE','HIGH','iot',1,'{}');
INSERT INTO alarm_ai_analysis(alarm_id,body) VALUES
  ('alarm_a','{"alarmId":"alarm_a"}'),
  ('alarm_b','{"alarmId":"alarm_b"}'),
  ('alarm_ambiguous','{"alarmId":"alarm_ambiguous"}'),
  ('alarm_orphan','{"alarmId":"alarm_orphan"}');`
	if err = db.WithContext(ctx).Exec(legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err = (&Repository{db: db}).Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// 未匹配到归属的历史分析记录会被单独移出隔离，使剩余记录均满足告警外键约束。
	for alarmID, wantTenant := range map[string]string{
		"alarm_a":         "tenant_a",
		"alarm_b":         "tenant_b",
		"alarm_ambiguous": "__legacy_orphaned__",
		"alarm_orphan":    "__legacy_orphaned__",
	} {
		table := "alarm_ai_analysis"
		if wantTenant == "__legacy_orphaned__" {
			table = "alarm_ai_analysis_orphaned"
		}
		var got string
		if err = db.WithContext(ctx).Raw(`SELECT tenant_id FROM `+table+` WHERE alarm_id=$1`, alarmID).Row().Scan(&got); err != nil {
			t.Fatal(table, alarmID, err)
		}
		if got != wantTenant {
			t.Fatalf("alarm %s migrated to tenant %q, want %q", alarmID, got, wantTenant)
		}
	}
	var validated bool
	if err = db.WithContext(ctx).Raw(`SELECT count(*) = 2 AND bool_and(convalidated) FROM pg_constraint WHERE conname IN ('alarm_ai_analysis_alarm_fk','alarm_analysis_job_alarm_fk') AND conrelid IN ('alarm_ai_analysis'::regclass,'alarm_analysis_job'::regclass)`).Row().Scan(&validated); err != nil || !validated {
		t.Fatalf("alarm foreign keys must be validated: %v %v", validated, err)
	}
	if err = db.WithContext(ctx).Exec(`INSERT INTO alarm_ai_analysis(tenant_id,alarm_id,body) VALUES('tenant_a','alarm_ambiguous','{}'),('tenant_b','alarm_ambiguous','{}')`).Error; err != nil {
		t.Fatalf("composite tenant/alarm primary key was not installed: %v", err)
	}
	// 新增分析必须引用已存在的告警，并随告警删除而级联清除。
	if err = db.WithContext(ctx).Exec(`INSERT INTO alarm_ai_analysis(tenant_id,alarm_id,body) VALUES('tenant_b','alarm_a','{}')`).Error; err == nil {
		t.Fatal("analysis of another tenant's alarm was accepted")
	}
	if err = db.WithContext(ctx).Exec(`DELETE FROM alarm_record WHERE tenant_id='tenant_b' AND id='alarm_ambiguous'`).Error; err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err = db.WithContext(ctx).Raw(`SELECT count(*) FROM alarm_ai_analysis WHERE tenant_id='tenant_b' AND alarm_id='alarm_ambiguous'`).Row().Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("analysis outlived its alarm: %d %v", remaining, err)
	}
	var legacyScope string
	if err = db.WithContext(ctx).Raw(`SELECT knowledge_scope FROM alarm_ai_analysis WHERE tenant_id='tenant_a' AND alarm_id='alarm_a'`).Row().Scan(&legacyScope); err != nil {
		t.Fatal(err)
	}
	if legacyScope != "legacy-tenant-knowledge" {
		t.Fatalf("pre-scope analysis must stay restricted as tenant knowledge, got scope %q", legacyScope)
	}
	// 同一告警的无知识库版本可与受限知识库版本并存存储。
	if err = db.WithContext(ctx).Exec(`INSERT INTO alarm_ai_analysis(tenant_id,alarm_id,knowledge_scope,body) VALUES('tenant_a','alarm_a','','{}')`).Error; err != nil {
		t.Fatalf("knowledge scope was not added to the analysis primary key: %v", err)
	}
	repo := &Repository{db: db}
	if err = repo.Migrate(ctx); err != nil {
		t.Fatalf("analysis scope migration must be repeatable: %v", err)
	}
	legacyRow, err := repo.GetAIAnalysis(ctx, "tenant_a", "alarm_a", "legacy-tenant-knowledge")
	if err != nil || legacyRow.KnowledgeScope != "legacy-tenant-knowledge" {
		t.Fatalf("legacy analysis must report its column scope: %#v err=%v", legacyRow, err)
	}
	for _, v := range []model.AIAnalysis{
		{TenantID: "tenant_b", AlarmID: "alarm_b", Summary: "base"},
		{TenantID: "tenant_b", AlarmID: "alarm_b", Summary: "scoped", KnowledgeScope: "alarm-handler", KnowledgeDocuments: []string{"doc-1"}},
	} {
		if err = repo.SaveAIAnalysis(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	base, err := repo.GetAIAnalysis(ctx, "tenant_b", "alarm_b", "")
	if err != nil || base.Summary != "base" {
		t.Fatalf("knowledge-free analysis overwritten or missing: %#v err=%v", base, err)
	}
	scoped, err := repo.GetAIAnalysis(ctx, "tenant_b", "alarm_b", "alarm-handler")
	if err != nil || scoped.Summary != "scoped" || len(scoped.KnowledgeDocuments) != 1 {
		t.Fatalf("knowledge analysis not stored separately: %#v err=%v", scoped, err)
	}
}

func TestMigrateDeviceSystemTagsToFields(t *testing.T) {
	dsn := os.Getenv("IOT_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("IOT_TEST_POSTGRES_DSN is not configured")
	}
	ctx := context.Background()
	admin, err := openGormDB(dsn, PoolOptions{MaxConns: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer closeGormDB(admin)
	schemaName := fmt.Sprintf("device_fields_test_%d", time.Now().UnixNano())
	identifier := quoteIdent(schemaName)
	if err = admin.WithContext(ctx).Exec("CREATE SCHEMA " + identifier).Error; err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = admin.WithContext(context.Background()).Exec("DROP SCHEMA " + identifier + " CASCADE").Error
	}()

	db, err := openGormDB(dsnWithSearchPath(t, dsn, schemaName), PoolOptions{MaxConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer closeGormDB(db)
	r := &Repository{db: db}
	if err = r.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	legacy := `{"id":"child","tenantId":"t","productId":"p","name":"子设备","status":"ENABLED","deviceRole":"CHILD","gatewayId":"gw","tags":{"floor":"1","connector":"TCP_CHILD","connectorProfileId":"gw-tcp","childAddress":"3","childType":"smoke","onboardingRequestHash":"h"}}`
	if err = db.WithContext(ctx).Exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES('t','child','p','ENABLED','k','',$1)`, legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.WithContext(ctx).Exec(`INSERT INTO iot_product(tenant_id,id,status,protocol_package_id,body) VALUES('t','gw','ENABLED','','{"id":"gw","tenantId":"t","category":"gateway"}')`).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.WithContext(ctx).Exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES('t','legacy-gw','gw','ENABLED','k2','','{"id":"legacy-gw","tenantId":"t","productId":"gw","status":"ENABLED"}')`).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.WithContext(ctx).Exec(`INSERT INTO protocol_release(tenant_id,protocol_id,version,status,parser_type,body) VALUES('t','meter','1','PUBLISHED','modbus_tcp_parser_v2','{"protocolId":"meter","version":"1","status":"PUBLISHED"}')`).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.WithContext(ctx).Exec(`INSERT INTO iot_product(tenant_id,id,status,protocol_package_id,body) VALUES('t','meter-product','ENABLED','meter@1','{"id":"meter-product","tenantId":"t","protocolPackageId":"meter@1"}')`).Error; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = r.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var tagsRaw []byte
	var connector string
	if err = db.WithContext(ctx).Raw(`SELECT body->>'connector', body->'tags' FROM device_registry WHERE id='child'`).Row().Scan(&connector, &tagsRaw); err != nil {
		t.Fatal(err)
	}
	var tags map[string]string
	if err = json.Unmarshal(tagsRaw, &tags); err != nil {
		t.Fatal(err)
	}
	if connector != "TCP_CHILD" || len(tags) != 1 || tags["floor"] != "1" {
		t.Fatalf("stored body not migrated: connector=%q tags=%v", connector, tags)
	}
	d, err := r.GetManagedDevice(ctx, "t", "child")
	if err != nil || d.ConnectorProfileID != "gw-tcp" || d.ChildAddress != "3" || d.ChildType != "smoke" || d.OnboardingRequestHash != "h" {
		t.Fatalf("migrated device %+v %v", d, err)
	}
	if gw, err := r.GetManagedDevice(ctx, "t", "legacy-gw"); err != nil || gw.DeviceRole != "GATEWAY" || d.DeviceRole != "CHILD" {
		t.Fatalf("stored roles: gateway %+v child %q %v", gw, d.DeviceRole, err)
	}
	if binding, err := r.GetProductProtocolBinding(ctx, "t", "meter-product"); err != nil || binding.ProtocolID != "meter" || binding.Version != "1" {
		t.Fatalf("missing binding was not created: %+v %v", binding, err)
	}
}
