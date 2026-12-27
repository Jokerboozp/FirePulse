package devicescope

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func TestScopeCoversGrantedDevicesAndUnits(t *testing.T) {
	state := model.SiteState{
		Units: []model.SiteUnit{
			{SiteRecord: model.SiteRecord{ID: "unit"}},
			{SiteRecord: model.SiteRecord{ID: "denied-unit"}},
		},
		Points: []model.SitePoint{
			{SiteRecord: model.SiteRecord{ID: "point"}, UnitID: "unit", DeviceID: "placed"},
			{SiteRecord: model.SiteRecord{ID: "point-denied"}, UnitID: "denied-unit", DeviceID: "denied-placed"},
		},
	}
	scope := Scope{
		Tenant: "t",
		IDs:    map[string]bool{"granted": true, "denied-id": false},
		Units:  map[string]bool{"unit": true, "denied-unit": false},
		Sites:  NewUnitIndex(state),
	}
	ctx := With(context.Background(), scope)
	for id, want := range map[string]bool{"granted": true, "placed": true, "denied-id": false, "denied-placed": false, "other": false} {
		if got := Allowed(ctx, "t", id); got != want {
			t.Errorf("Allowed(%s) = %v, want %v", id, got, want)
		}
	}
	if Allowed(ctx, "other-tenant", "granted") {
		t.Fatal("a scope never covers another tenant")
	}
	if got := GrantedIDs(ctx, "t"); len(got) != 2 || got[0] != "granted" || got[1] != "placed" {
		t.Fatalf("GrantedIDs = %v", got)
	}
	if !Limited(ctx) || Limited(context.Background()) || Limited(With(context.Background(), Scope{Tenant: "t", All: true})) {
		t.Fatal("only a scope without All limits a request")
	}
	if !Allowed(context.Background(), "t", "anything") {
		t.Fatal("requests without a scope are not limited")
	}
}

func TestWrapIsIdempotentAndHidesOtherDevices(t *testing.T) {
	base := memory.NewRepository()
	ctx := context.Background()
	for _, id := range []string{"mine", "theirs"} {
		if err := base.SaveManagedDevice(ctx, model.ManagedDevice{ID: id, TenantID: "t", Name: id, AccessKey: "key-" + id}); err != nil {
			t.Fatal(err)
		}
	}
	repo := Wrap(base)
	if Wrap(repo) != repo || Unscoped(repo) != base || Unscoped(base) != base {
		t.Fatal("Wrap must wrap once and Unscoped must return the inner repository")
	}
	limited := With(ctx, Scope{Tenant: "t", IDs: map[string]bool{"mine": true}})
	if _, err := repo.GetManagedDevice(limited, "t", "theirs"); !errors.Is(err, ErrDenied) {
		t.Fatalf("GetManagedDevice outside the scope = %v, want ErrDenied", err)
	}
	rows, total, err := repo.ListManagedDevicesFiltered(limited, ports.DeviceFilter{TenantID: "t"}, 20, 0)
	if err != nil || total != 1 || rows[0].ID != "mine" {
		t.Fatalf("ListManagedDevicesFiltered = %v %d %v", rows, total, err)
	}
}

func TestListManagedDevicesBeyond100AndGatewayAndDashboardIsolation(t *testing.T) {
	base := memory.NewRepository()
	ctx := context.Background()
	ids := map[string]bool{}
	if err := base.SaveManagedDevice(ctx, model.ManagedDevice{ID: "gw-hidden", TenantID: "t", Name: "gw", AccessKey: "ak-gw", DeviceRole: "GATEWAY"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 150; i++ {
		id := fmt.Sprintf("dev-%03d", i)
		ids[id] = true
		dev := model.ManagedDevice{ID: id, TenantID: "t", Name: id, AccessKey: "ak-" + id}
		if i == 0 {
			dev.GatewayID = "gw-hidden"
		}
		if err := base.SaveManagedDevice(ctx, dev); err != nil {
			t.Fatal(err)
		}
	}
	repo := Wrap(base)
	limited := With(ctx, Scope{Tenant: "t", IDs: ids})
	all, err := repo.ListManagedDevices(limited, "t")
	if err != nil || len(all) != 150 {
		t.Fatalf("ListManagedDevices returned %d devices (err=%v), want 150", len(all), err)
	}
	dev, err := repo.GetManagedDevice(limited, "t", "dev-000")
	if err != nil || dev.GatewayID != "" {
		t.Fatalf("GetManagedDevice leaked out-of-scope gatewayId: %+v err=%v", dev, err)
	}
	counts, err := repo.DashboardCounts(limited, "other-tenant", 0, 1000)
	if err != nil || len(counts) != 0 {
		t.Fatalf("DashboardCounts leaked cross-tenant data: %+v err=%v", counts, err)
	}
}

func TestInspectionWholeTenantAndFilterScoping(t *testing.T) {
	base := memory.NewRepository()
	ctx := context.Background()
	repo := Wrap(base)

	limited := With(ctx, Scope{Tenant: "t", IDs: map[string]bool{"mine": true}})
	otherAll := With(ctx, Scope{Tenant: "other", All: true})
	sameAll := With(ctx, Scope{Tenant: "t", All: true})

	for name, tc := range map[string]context.Context{"limited": limited, "other-tenant-all": otherAll} {
		if _, err := repo.InspectionHistory(tc, "t", 10, 0); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s InspectionHistory = %v, want ErrDenied", name, err)
		}
		if err := repo.DeleteHealthInspectionReport(tc, "t", "r1"); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s DeleteHealthInspectionReport = %v, want ErrDenied", name, err)
		}
		if _, err := repo.AppendInspectionAction(tc, "t", "r1", 0, "mine", 1, model.InspectionAction{}); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s AppendInspectionAction = %v, want ErrDenied", name, err)
		}
		if _, _, err := repo.TransitionHealthInspectionJob(tc, model.HealthInspectionJob{TenantID: "t"}, "RUNNING", 1); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s TransitionHealthInspectionJob = %v, want ErrDenied", name, err)
		}
	}
	if _, err := repo.InspectionHistory(sameAll, "t", 10, 0); err != nil {
		t.Fatalf("same-tenant All InspectionHistory = %v", err)
	}
	if _, err := repo.InspectionHistory(ctx, "t", 10, 0); err != nil {
		t.Fatalf("unscoped InspectionHistory = %v", err)
	}

	if alarms, err := repo.ListAlarms(limited, ports.AlarmFilter{TenantID: "t", DeviceID: "theirs"}); err != nil || len(alarms) != 0 {
		t.Fatalf("out-of-scope ListAlarms = %v %v", alarms, err)
	}
	if n, err := repo.CountRawIndexes(limited, ports.RawFilter{TenantID: "t", DeviceID: "theirs"}); err != nil || n != 0 {
		t.Fatalf("out-of-scope CountRawIndexes = %d %v", n, err)
	}
}
