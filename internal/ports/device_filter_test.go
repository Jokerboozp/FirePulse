package ports

import (
	"testing"

	"iot-platform/internal/model"
)

func TestDeviceFilterRestrictDevices(t *testing.T) {
	d := model.ManagedDevice{TenantID: "t", ID: "granted"}
	if !(DeviceFilter{TenantID: "t", RestrictDevices: true, DeviceIDs: []string{"granted"}}).Matches(d, nil) {
		t.Fatal("a granted device must match")
	}
	if (DeviceFilter{TenantID: "t", RestrictDevices: true, DeviceIDs: []string{"other"}}).Matches(d, nil) {
		t.Fatal("a device outside the grant must not match")
	}
	if (DeviceFilter{TenantID: "t", RestrictDevices: true}).Matches(d, nil) {
		t.Fatal("an empty grant matches nothing")
	}
}

func TestDeviceFilterTagEmptyValueRequiresKeyPresent(t *testing.T) {
	noTags := model.ManagedDevice{TenantID: "t", ID: "d1"}
	otherTag := model.ManagedDevice{TenantID: "t", ID: "d2", Tags: map[string]string{"other": "1"}}
	emptyVal := model.ManagedDevice{TenantID: "t", ID: "d3", Tags: map[string]string{"zone": ""}}
	nonEmpty := model.ManagedDevice{TenantID: "t", ID: "d4", Tags: map[string]string{"zone": "a"}}

	emptyFilter := DeviceFilter{TenantID: "t", Tag: "zone="}
	if emptyFilter.Matches(noTags, nil) {
		t.Fatal("missing tags map must not match key=")
	}
	if emptyFilter.Matches(otherTag, nil) {
		t.Fatal("missing tag key must not match key=")
	}
	if !emptyFilter.Matches(emptyVal, nil) {
		t.Fatal("present tag key with empty value must match key=")
	}
	if emptyFilter.Matches(nonEmpty, nil) {
		t.Fatal("present tag key with non-empty value must not match key=")
	}
	if !(DeviceFilter{TenantID: "t", Tag: "zone=a"}).Matches(nonEmpty, nil) {
		t.Fatal("exact key=value must match")
	}
}
