package protocolsdk

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
)

type demoProto struct{}

func (demoProto) Meta() Metadata {
	return Metadata{
		ID:             "demo-smoke",
		Name:           "演示烟感",
		Version:        "1.0.0",
		Transport:      "TCP",
		PayloadFormat:  "hex",
		DeviceCategory: "smoke_detector",
		Properties: []PropertyDef{
			{Code: "smoke_ppm", Name: "烟雾浓度", Type: "number", Unit: "ppm"},
		},
		Events: []EventDef{
			{Code: "smoke_alarm", Name: "烟雾报警"},
		},
		Commands: []CommandDef{
			{Code: "mute", Name: "消音"},
		},
		DefaultListener: &ListenerDefaults{Network: "tcp", DefaultPort: 18830, IdleTimeoutSec: 120},
		FaultCodes:      map[string]string{"E01": "烟室污染"},
	}
}

func (demoProto) Ingress(buf []byte, _ Context) (Frame, error) {
	if len(buf) < 4 {
		return Frame{NeedMore: true}, nil
	}
	if buf[0] == 0xff {
		return Frame{Consumed: 2, Reply: []byte{0x15}, Skip: true}, nil
	}
	return Frame{Consumed: 4, DeviceID: "dev-1", Reply: []byte{0x06}}, nil
}

func (demoProto) Decode(raw []byte, _ Context) (Message, error) {
	if len(raw) < 2 {
		return Message{}, errors.New("frame too short")
	}
	return Message{
		MessageType: "PROPERTY_REPORT",
		Properties:  map[string]any{"smoke_ppm": int(raw[1])},
	}, nil
}

func (demoProto) Samples() []Sample {
	return []Sample{{Name: "normal", Payload: "010a", PayloadFormat: "hex", ExpectedType: "PROPERTY_REPORT"}}
}

func TestDescribeAndServeStream(t *testing.T) {
	m := Describe(demoProto{})
	if m.ID != "demo-smoke" || m.Runtime != "go-protocol-v2" || m.DeviceCategory != "smoke_detector" || len(m.Capabilities) != 2 {
		t.Fatalf("unexpected manifest: %+v", m)
	}
	if len(m.Events) != 1 || len(m.Commands) != 1 || m.DefaultListener == nil || m.DefaultListener.DefaultPort != 18830 {
		t.Fatalf("expected events/commands/defaultListener in manifest: %+v", m)
	}
	in := strings.Join([]string{
		`{"version":2,"operation":"ingress","data":"` + hex.EncodeToString([]byte{0xaa, 0x55, 0x01, 0x02}) + `"}`,
		`{"version":2,"operation":"ingress","data":"` + hex.EncodeToString([]byte{0xff, 0x00, 0x01, 0x02}) + `"}`,
		`{"version":2,"operation":"decode","raw":{"messageId":"m1","tenantId":"t1","productId":"p1","deviceId":"dev-1","payloadFormat":"hex","receivedAt":1000,"payload":"010a"}}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := serveStream(demoProto{}, strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines: %s", len(lines), out.String())
	}
	var batch workerResponse
	decode := strings.Split(in, "\n")[2]
	batchInput := `{"operation":"decodeBatch","batch":[` + decode + `,{"operation":"encode"},` + decode + `]}`
	var mixed bytes.Buffer
	if err := serveStream(demoProto{}, strings.NewReader(batchInput+"\n"), &mixed); err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(mixed.Bytes(), &batch) != nil || len(batch.Batch) != 3 {
		t.Fatal(mixed.String())
	}
	for i, b := range batch.Batch {
		var item workerResponse
		if json.Unmarshal(b, &item) != nil || (item.Error != "") != (i == 1) || (item.StandardMessage != nil) != (i != 1) {
			t.Fatalf("batch item %d: %s", i, b)
		}
	}
	var ingressResp, skipResp, decodeResp workerResponse
	if err := json.Unmarshal([]byte(lines[0]), &ingressResp); err != nil || ingressResp.Consumed != 4 || ingressResp.DeviceID != "dev-1" || ingressResp.Reply != "06" || ingressResp.Skip {
		t.Fatalf("unexpected ingress response: %+v err=%v", ingressResp, err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &skipResp); err != nil || !skipResp.Skip || skipResp.Consumed != 2 || skipResp.Reply != "15" {
		t.Fatalf("unexpected skip ingress response: %+v err=%v", skipResp, err)
	}
	if err := json.Unmarshal([]byte(lines[2]), &decodeResp); err != nil || decodeResp.StandardMessage == nil || decodeResp.StandardMessage.Properties["smoke_ppm"] != float64(10) {
		t.Fatalf("unexpected decode response: %+v err=%v", decodeResp, err)
	}
}

type nanProto struct{ demoProto }

func (nanProto) Decode([]byte, Context) (Message, error) {
	return Message{
		MessageType: "PROPERTY_REPORT",
		Properties:  map[string]any{"bad": math.NaN()},
	}, nil
}

func TestServeMarshalFailureEmitsErrorJSON(t *testing.T) {
	req := `{"requestId":"req-nan","version":2,"operation":"decode","raw":{"messageId":"m1","tenantId":"t1","productId":"p1","deviceId":"dev-1","payloadFormat":"hex","receivedAt":1000,"payload":"010a"}}`

	var oneShotOut bytes.Buffer
	hasErr, err := serveOneShot(nanProto{}, strings.NewReader(req), &oneShotOut)
	if err != nil {
		t.Fatalf("serveOneShot unexpected io error: %v", err)
	}
	if !hasErr {
		t.Fatal("expected serveOneShot to report error for NaN property")
	}
	var resp workerResponse
	if err := json.Unmarshal(bytes.TrimSpace(oneShotOut.Bytes()), &resp); err != nil {
		t.Fatalf("serveOneShot did not emit valid json: %q err=%v", oneShotOut.String(), err)
	}
	if resp.Error == "" || resp.RequestID != "req-nan" {
		t.Fatalf("unexpected one-shot error response: %+v", resp)
	}

	var streamOut bytes.Buffer
	if err := serveStream(nanProto{}, strings.NewReader(req+"\n"), &streamOut); err != nil {
		t.Fatalf("serveStream unexpected error: %v", err)
	}
	var streamResp workerResponse
	if err := json.Unmarshal(bytes.TrimSpace(streamOut.Bytes()), &streamResp); err != nil {
		t.Fatalf("serveStream did not emit valid json: %q err=%v", streamOut.String(), err)
	}
	if streamResp.Error == "" || streamResp.RequestID != "req-nan" {
		t.Fatalf("unexpected stream error response: %+v", streamResp)
	}
}
