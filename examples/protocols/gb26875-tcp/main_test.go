package main

import (
	"bytes"
	"encoding/hex"
	"testing"

	"iot-platform/pkg/protocolsdk"
)

func TestGB26875SamplesAndFraming(t *testing.T) {
	p := gb26875Protocol{}
	if meta := p.Meta(); meta.ID == "" || len(meta.FaultCodes) == 0 || len(meta.Properties) == 0 {
		t.Fatalf("incomplete metadata: %+v", meta)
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

	// Verify checksum mismatch replies 0x06 (deny) and skips corrupted frame.
	hbHex, fireHex, _, _ := sampleFrames()
	corrupt, _ := hex.DecodeString(hbHex)
	corrupt[len(corrupt)-3] ^= 0xFF
	frame, err := p.Ingress(corrupt, protocolsdk.Context{})
	if err != nil {
		t.Fatalf("corrupt frame ingress err: %v", err)
	}
	if !frame.Skip || frame.Consumed != len(corrupt) || len(frame.Reply) < 27 || frame.Reply[26] != 0x06 {
		t.Fatalf("expected 0x06 deny reply on bad checksum, got %+v", frame)
	}

	// Before session registration (ctx.DeviceID == ""), Ingress must not emit Children.
	fireBytes, _ := hex.DecodeString(fireHex)
	firstFrame, err := p.Ingress(fireBytes, protocolsdk.Context{})
	if err != nil {
		t.Fatalf("first component frame ingress err: %v", err)
	}
	if firstFrame.DeviceID != "gb26875-010203040506" || len(firstFrame.Children) != 0 {
		t.Fatalf("expected host identification without children before registration, got %+v", firstFrame)
	}

	// After host registration (ctx.DeviceID != ""), single component frame emits one Child.
	childFrame, err := p.Ingress(fireBytes, protocolsdk.Context{DeviceID: "gb26875-010203040506"})
	if err != nil {
		t.Fatalf("registered child frame ingress err: %v", err)
	}
	if len(childFrame.Children) != 1 {
		t.Fatalf("expected 1 child, got %+v", childFrame.Children)
	}
	ch := childFrame.Children[0]
	wantRaw := []byte{1, 1, 43, 0x01, 0x02, 0x00, 0x00, 0x02, 0x00}
	if ch.Address != "sys1-01020000" || ch.Type != childTypeGB26875Component || ch.Name != "点型光电感烟探测器 sys1-01020000" || !bytes.Equal(ch.Payload, wantRaw) {
		t.Fatalf("unexpected child observation: %+v", ch)
	}

	// Standard 46-byte component object with UTF-8 description preserves custom name.
	obj46 := make([]byte, 46)
	obj46[0], obj46[1], obj46[2] = 1, 1, 23
	copy(obj46[3:7], []byte{0x02, 0x05, 0x00, 0x00})
	obj46[7], obj46[8] = 0x04, 0x00 // fault
	copy(obj46[9:40], []byte("A栋1F走廊手报"))
	src := [6]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	dst := [6]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x01}
	stdFrame := buildGBFrame(4, src, dst, 0x02, append([]byte{2, 1}, obj46...))
	out, err := p.Ingress(stdFrame, protocolsdk.Context{DeviceID: "gb26875-010203040506"})
	if err != nil {
		t.Fatalf("46-byte component ingress err: %v", err)
	}
	if len(out.Children) != 1 || out.Children[0].Address != "sys1-02050000" || out.Children[0].Name != "A栋1F走廊手报" || len(out.Children[0].Payload) != 46 {
		t.Fatalf("unexpected 46-byte child: %+v", out.Children)
	}
}
