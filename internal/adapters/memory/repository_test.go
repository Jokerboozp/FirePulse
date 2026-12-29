package memory

import (
	"context"
	"fmt"
	"math"
	"testing"

	"iot-platform/internal/model"
)

func TestPaginationAndBatchBounds(t *testing.T) {
	ctx := context.Background()
	repo := NewRepository()

	// #18 InspectionHistory 处理非正 limit、负 offset 及超大 offset 且不发生 panic。
	for i := 1; i <= 3; i++ {
		ok, err := repo.CreateHealthInspectionJob(ctx, model.HealthInspectionJob{
			ID:        fmt.Sprintf("job-%d", i),
			TenantID:  "t1",
			Status:    "succeeded",
			StartedAt: int64(i * 100),
			UpdatedAt: int64(i * 100),
			Report:    model.DeviceHealthReport{TenantID: "t1", TotalItems: i},
		})
		if err != nil || !ok {
			t.Fatalf("create job %d: ok=%v err=%v", i, ok, err)
		}
	}
	for _, tc := range [][2]int{{-5, 0}, {0, 0}, {10, math.MaxInt}} {
		got, err := repo.InspectionHistory(ctx, "t1", tc[0], tc[1])
		if err != nil || len(got) != 0 {
			t.Fatalf("InspectionHistory(%d,%d) = (%d, %v), want empty", tc[0], tc[1], len(got), err)
		}
	}
	gotHistory, err := repo.InspectionHistory(ctx, "t1", math.MaxInt, -3)
	if err != nil || len(gotHistory) != 3 || gotHistory[0].ReportID != "job-3" {
		t.Fatalf("InspectionHistory(MaxInt,-3) = %+v, %v", gotHistory, err)
	}

	// #19 ListDeviceStatesForDevicesPage 保持确定性排序（last_seen_at DESC, device_id ASC）并规范化分页大小。
	for i := 0; i < 25; i++ {
		if err := repo.UpsertDeviceState(ctx, model.DeviceState{
			TenantID:   "t1",
			DeviceID:   fmt.Sprintf("dev-%02d", i),
			LastSeenAt: int64(1000 + (i / 5)),
		}); err != nil {
			t.Fatal(err)
		}
	}
	defaultPage, total, err := repo.ListDeviceStatesForDevicesPage(ctx, "t1", nil, 0, -5)
	if err != nil || total != 25 || len(defaultPage) != 20 {
		t.Fatalf("default page = (%d, %d, %v), want (20, 25, nil)", len(defaultPage), total, err)
	}
	if defaultPage[0].DeviceID != "dev-20" || defaultPage[1].DeviceID != "dev-21" {
		t.Fatalf("unexpected order: %s, %s", defaultPage[0].DeviceID, defaultPage[1].DeviceID)
	}
	scopedPage, scopedTotal, err := repo.ListDeviceStatesForDevicesPage(ctx, "t1", []string{"dev-22", "dev-20", "dev-01"}, 2, 1)
	if err != nil || scopedTotal != 3 || len(scopedPage) != 2 || scopedPage[0].DeviceID != "dev-22" || scopedPage[1].DeviceID != "dev-01" {
		t.Fatalf("scoped page = (%+v, %d, %v)", scopedPage, scopedTotal, err)
	}

	// #21 PendingObjectCleanups 与 #22 DrainOutbox 保护 limit <= 0，避免 panic 或锁泄漏。
	if err := repo.EnqueueObjectCleanup(ctx, "b", "k1"); err != nil {
		t.Fatal(err)
	}
	if refs, err := repo.PendingObjectCleanups(ctx, -1); err != nil || len(refs) != 0 {
		t.Fatalf("PendingObjectCleanups(-1) = (%v, %v)", refs, err)
	}
	if refs, err := repo.PendingObjectCleanups(ctx, 0); err != nil || len(refs) != 0 {
		t.Fatalf("PendingObjectCleanups(0) = (%v, %v)", refs, err)
	}
	if _, _, err := repo.UpsertAlarm(ctx, model.Alarm{ID: "a1", TenantID: "t1", DeviceID: "dev-01", RuleID: "r1", Status: "ACTIVE"}); err != nil {
		t.Fatal(err)
	}
	if n, err := repo.DrainOutbox(ctx, -1, func(model.OutboxEvent) error { return nil }); err != nil || n != 0 {
		t.Fatalf("DrainOutbox(-1) = (%d, %v)", n, err)
	}
	if n, err := repo.DrainOutbox(ctx, 10, func(model.OutboxEvent) error { return nil }); err != nil || n != 1 {
		t.Fatalf("DrainOutbox(10) = (%d, %v), want 1 (and lock must not be leaked)", n, err)
	}

	// #29 接入记录（默认 20，最大 100）与协议子设备（最小 1，最大 100）分页边界。
	for i := 0; i < 25; i++ {
		if _, err := repo.SaveOnboardingRecord(ctx, model.OnboardingRecord{
			TenantID: "t1", ID: fmt.Sprintf("rec-%02d", i), OwnerID: "u1", Kind: "batch", Status: "QUEUED", Body: []byte(`{}`),
		}, 0); err != nil {
			t.Fatal(err)
		}
		if err := repo.SaveManagedDevice(ctx, model.ManagedDevice{
			TenantID: "t1", ID: fmt.Sprintf("child-%02d", i), GatewayID: "gw-1", AccessKey: fmt.Sprintf("ak-%02d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	recs, recTotal, err := repo.ListOnboardingRecords(ctx, "t1", "u1", "batch", 0, -1)
	if err != nil || recTotal != 25 || len(recs) != 20 {
		t.Fatalf("ListOnboardingRecords default = (%d, %d, %v)", len(recs), recTotal, err)
	}
	pending, err := repo.ListPendingOnboardingRecords(ctx, "batch", 0)
	if err != nil || len(pending) != 20 {
		t.Fatalf("ListPendingOnboardingRecords default = (%d, %v)", len(pending), err)
	}
	children, childTotal, err := repo.ListManagedDeviceChildren(ctx, "t1", "gw-1", 0, -1)
	if err != nil || childTotal != 25 || len(children) != 1 || children[0].ID != "child-00" {
		t.Fatalf("ListManagedDeviceChildren(0,-1) = (%+v, %d, %v)", children, childTotal, err)
	}
}

func TestSaveOnboardingValidationAndClone(t *testing.T) {
	ctx := context.Background()
	repo := NewRepository()

	// #32 新建产品缺少协议版本时必须返回错误，且不发生 panic 或部分写入。
	err := repo.SaveOnboarding(ctx, model.OnboardingBundle{
		Product: &model.Product{TenantID: "t1", ID: "p-no-rel", Status: "ENABLED", ProtocolPackageID: "pkg-1"},
		Device:  model.ManagedDevice{TenantID: "t1", ID: "d-no-rel", ProductID: "p-no-rel", AccessKey: "ak-1"},
	})
	if err == nil {
		t.Fatal("expected error when b.Product != nil and b.Release == nil")
	}
	if _, err := repo.GetProduct(ctx, "t1", "p-no-rel"); err != ErrNotFound {
		t.Fatalf("failed SaveOnboarding mutated product store: %v", err)
	}

	// #32 处于禁用状态的新建产品必须在修改任何状态前被拒绝。
	rel := &model.ProtocolRelease{TenantID: "t1", ProtocolID: "proto-1", Version: "1.0.0", Status: "PUBLISHED"}
	err = repo.SaveOnboarding(ctx, model.OnboardingBundle{
		Product: &model.Product{TenantID: "t1", ID: "p-disabled", Status: "DISABLED", ProtocolPackageID: "pkg-1"},
		Release: rel,
		Device:  model.ManagedDevice{TenantID: "t1", ID: "d-disabled", ProductID: "p-disabled", AccessKey: "ak-2"},
	})
	if err == nil {
		t.Fatal("expected error for disabled new product")
	}
	if _, err := repo.GetProduct(ctx, "t1", "p-disabled"); err != ErrNotFound {
		t.Fatalf("disabled product should not be persisted: %v", err)
	}

	// #30 SaveOnboarding 保留 SecretHash，并通过 cloneManaged 隔离 Tags。
	tags := map[string]string{"zone": "A"}
	err = repo.SaveOnboarding(ctx, model.OnboardingBundle{
		Product: &model.Product{TenantID: "t1", ID: "p-ok", Status: "ENABLED", ProtocolPackageID: "pkg-ok"},
		Release: rel,
		Device:  model.ManagedDevice{TenantID: "t1", ID: "d-ok", ProductID: "p-ok", AccessKey: "ak-ok", SecretHash: "hash-123", Tags: tags},
	})
	if err != nil {
		t.Fatalf("valid SaveOnboarding failed: %v", err)
	}
	tags["zone"] = "mutated"
	saved, err := repo.GetManagedDevice(ctx, "t1", "d-ok")
	if err != nil {
		t.Fatal(err)
	}
	if saved.SecretHash != "hash-123" || saved.Tags["zone"] != "A" {
		t.Fatalf("unexpected saved device: SecretHash=%q Tags=%v", saved.SecretHash, saved.Tags)
	}
}

func TestChangeDeviceCredentialSelfAndConflict(t *testing.T) {
	ctx := context.Background()
	repo := NewRepository()
	if err := repo.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: "t1", ID: "d1", AccessKey: "ak-1", SecretHash: "old"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: "t1", ID: "d2", AccessKey: "ak-2", SecretHash: "old"}); err != nil {
		t.Fatal(err)
	}
	// #20 使用同一设备自身的 AccessKey 更新凭据应成功（与 PG 行为一致）。
	updated, _, err := repo.ChangeDeviceCredential(ctx, "t1", "d1", "ak-1", "new-hash", 100)
	if err != nil || updated.SecretHash != "new-hash" || updated.AccessKey != "ak-1" {
		t.Fatalf("same-device AccessKey update failed: %+v %v", updated, err)
	}
	// 与其他设备的 AccessKey 冲突时必须失败。
	if _, _, err := repo.ChangeDeviceCredential(ctx, "t1", "d1", "ak-2", "new-hash-2", 200); err == nil {
		t.Fatal("expected duplicate access key error against other device")
	}
}
