package main

import (
	"encoding/hex"
	"testing"

	"iot-platform/pkg/protocolsdk"
)

func TestGB26875ComponentSamplesAndStandardPayload(t *testing.T) {
	p := gb26875ComponentProtocol{}
	if meta := p.Meta(); meta.ID != "fire-gb26875-component-hex" || meta.PayloadFormat != "hex" || len(meta.FaultCodes) == 0 {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	for _, s := range p.Samples() {
		payloadHex, _ := s.Payload.(string)
		raw, err := hex.DecodeString(payloadHex)
		if err != nil {
			t.Fatalf("sample %s invalid hex: %v", s.Name, err)
		}
		msg, err := p.Decode(raw, protocolsdk.Context{DeviceID: s.DeviceID})
		if err != nil {
			t.Fatalf("sample %s decode failed: %v", s.Name, err)
		}
		if msg.MessageType != s.ExpectedType {
			t.Fatalf("sample %s type=%s want %s", s.Name, msg.MessageType, s.ExpectedType)
		}
		for k, want := range s.ExpectedProperties {
			if got := msg.Properties[k]; got != want {
				t.Fatalf("sample %s prop %s=%v want %v", s.Name, k, got, want)
			}
		}
	}

	// Verify 46-byte standard payload decodes UTF-8 description and main power fault.
	obj46 := make([]byte, 46)
	obj46[0], obj46[1], obj46[2] = 1, 2, 30
	copy(obj46[3:7], []byte{0x03, 0x09, 0x00, 0x00})
	obj46[7], obj46[8] = 0x00, 0x01 // main power fault
	copy(obj46[9:40], []byte("B栋2F感温探头"))
	msg, err := p.Decode(obj46, protocolsdk.Context{DeviceID: "child-dev-1"})
	if err != nil {
		t.Fatalf("46-byte decode err: %v", err)
	}
	if msg.MessageType != "ALARM_REPORT" || msg.Properties["fault_code"] != "GB_MAIN_POWER" || msg.Properties["component_desc"] != "B栋2F感温探头" {
		t.Fatalf("unexpected 46-byte decoded message: %+v", msg)
	}
}
