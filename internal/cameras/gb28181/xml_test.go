package gb28181

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/emiago/sipgo/sip"
)

func TestEncodePTZCommandAndChecksum(t *testing.T) {
	cases := []struct {
		cmd     string
		speed   int
		wantCmd byte
	}{
		{"up", 128, 0x08},
		{"down", 64, 0x04},
		{"left", 96, 0x02},
		{"right", 255, 0x01},
		{"zoom_in", 160, 0x10},
		{"zoom_out", 80, 0x20},
		{"stop", 128, 0x00},
	}
	for _, tc := range cases {
		got, err := EncodePTZCommand(tc.cmd, tc.speed)
		if err != nil {
			t.Fatalf("cmd=%s failed: %v", tc.cmd, err)
		}
		if len(got) != 16 {
			t.Fatalf("cmd=%s expected 16 hex chars, got %q", tc.cmd, got)
		}
		raw, err := hex.DecodeString(got)
		if err != nil || len(raw) != 8 {
			t.Fatalf("invalid hex %q: %v", got, err)
		}
		if raw[0] != 0xA5 || raw[1] != 0x0F || raw[2] != 0x01 || raw[3] != tc.wantCmd {
			t.Fatalf("cmd=%s unexpected bytes %X", tc.cmd, raw)
		}
		var sum byte
		for i := 0; i < 7; i++ {
			sum += raw[i]
		}
		if raw[7] != sum {
			t.Fatalf("cmd=%s bad checksum: got %02X want %02X", tc.cmd, raw[7], sum)
		}
	}
	if _, err := EncodePTZCommand("invalid", 100); err == nil {
		t.Fatal("expected error for invalid PTZ command")
	}
}

func TestPlaybackSDPAndRecordInfoDecode(t *testing.T) {
	sdp := string(BuildPlaybackSDP("34020000001320000001", "192.168.1.10", 30002, true, "1200000001", 1700000000, 1700003600))
	for _, want := range []string{"s=Playback", "u=34020000001320000001:0", "t=1700000000 1700003600", "y=1200000001"} {
		if !strings.Contains(sdp, want) {
			t.Fatalf("playback SDP missing %q:\n%s", want, sdp)
		}
	}
	xmlBody := []byte(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <CmdType>RecordInfo</CmdType>
  <SN>
    42
  </SN>
  <DeviceID>34020000001320000001</DeviceID>
  <SumNum>1</SumNum>
  <RecordList Num="1">
    <Item>
      <DeviceID>34020000001320000001</DeviceID>
      <Name>ch1</Name>
      <StartTime>2026-12-26T08:00:00</StartTime>
      <EndTime>2026-12-26T09:00:00</EndTime>
      <Type>time</Type>
    </Item>
  </RecordList>
</Response>`)
	env, err := DecodeMANSCDP(xmlBody)
	if err != nil {
		t.Fatal(err)
	}
	if env.CmdType != "RecordInfo" || env.SN != "42" || env.SumNum != 1 || len(env.RecordList) != 1 || env.RecordList[0].StartTime != "2026-12-26T08:00:00" {
		t.Fatalf("unexpected decoded RecordInfo: %+v", env)
	}
}

func TestFormatSSRCWraparoundNoCollision(t *testing.T) {
	domain := "3402000000"
	cases := []struct {
		seq  uint32
		want string
	}{
		{0, "0200000001"},
		{1, "0200000001"},
		{7, "0200000007"},
		{9998, "0200009998"},
		{9999, "0200009999"},
		{10000, "0200000001"},
		{10001, "0200000002"},
	}
	for _, tc := range cases {
		if got := FormatSSRC(domain, tc.seq); got != tc.want {
			t.Fatalf("FormatSSRC(%q, %d) = %q, want %q", domain, tc.seq, got, tc.want)
		}
	}
	if FormatSSRC(domain, 9999) == FormatSSRC(domain, 10000) {
		t.Fatal("consecutive seq 9999 and 10000 collided")
	}
}

func TestHandleByeRemovesDialog(t *testing.T) {
	s := &Server{
		dialogs: map[string]*playDialog{
			"stream-1": {StreamID: "stream-1", CallID: "call-1@host", FromTag: "local-1", ToTag: "remote-1"},
			"stream-2": {StreamID: "stream-2", CallID: "call-2@host", FromTag: "local-2", ToTag: "remote-2"},
		},
	}
	// Mismatched tags must not remove the dialog.
	badBye := sip.NewRequest(sip.BYE, sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"})
	badCall := sip.CallIDHeader("call-1@host")
	badBye.AppendHeader(&badCall)
	badBye.AppendHeader(&sip.FromHeader{Address: sip.Uri{Scheme: "sip", User: "dev", Host: "127.0.0.1"}, Params: tagParams("wrong-remote")})
	badBye.AppendHeader(&sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"}, Params: tagParams("local-1")})
	s.handleBye(badBye, nil)
	if len(s.dialogs) != 2 {
		t.Fatalf("mismatched BYE removed dialog: %+v", s.dialogs)
	}

	// Matching remote BYE removes only stream-1.
	bye := sip.NewRequest(sip.BYE, sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"})
	callID := sip.CallIDHeader("call-1@host")
	bye.AppendHeader(&callID)
	bye.AppendHeader(&sip.FromHeader{Address: sip.Uri{Scheme: "sip", User: "dev", Host: "127.0.0.1"}, Params: tagParams("remote-1")})
	bye.AppendHeader(&sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"}, Params: tagParams("local-1")})
	s.handleBye(bye, nil)
	if _, exists := s.dialogs["stream-1"]; exists {
		t.Fatal("stream-1 dialog was not cleaned up on remote BYE")
	}
	if _, exists := s.dialogs["stream-2"]; !exists {
		t.Fatal("unrelated stream-2 dialog was removed")
	}
}

func TestHandleMessageRecordInfoChecksSourceIP(t *testing.T) {
	ch := make(chan recordBatch, 2)
	s := &Server{
		recordWaiters: map[string]recordWaiter{
			"42": {remoteIP: "192.168.1.20", ch: ch},
		},
	}
	xmlBody := []byte(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <CmdType>RecordInfo</CmdType>
  <SN>42</SN>
  <DeviceID>34020000001320000001</DeviceID>
  <SumNum>1</SumNum>
  <RecordList Num="1"><Item><DeviceID>34020000001320000001</DeviceID><Name>rec1</Name></Item></RecordList>
</Response>`)
	spoofed := sip.NewRequest(sip.MESSAGE, sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"})
	spoofed.SetSource("10.0.0.99:5060")
	spoofed.SetBody(xmlBody)
	s.handleMessage(spoofed, nil)
	if len(ch) != 0 {
		t.Fatal("spoofed RecordInfo from mismatched IP should have been ignored")
	}

	valid := sip.NewRequest(sip.MESSAGE, sip.Uri{Scheme: "sip", User: "srv", Host: "127.0.0.1"})
	valid.SetSource("192.168.1.20:5060")
	valid.SetBody(xmlBody)
	s.handleMessage(valid, nil)
	if len(ch) != 1 {
		t.Fatalf("expected 1 RecordInfo batch from matching IP, got %d", len(ch))
	}
}
