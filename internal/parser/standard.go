package parser

import (
	"bytes"
	"encoding/json"
	"errors"
	"iot-platform/internal/model"
	"time"
)

const StandardProtocolID = "iot-standard"
const StandardParserName = "iot_standard_parser"

// StandardParser 在 Raw 中保留原始信封；传输身份与消息类型仅来自已鉴权的接入路由或主题。
type StandardParser struct{}

func (StandardParser) Name() string      { return StandardParserName }
func (StandardParser) Version() string   { return "1.0.0" }
func (StandardParser) Match(m Meta) bool { return m.Protocol == StandardProtocolID }
func (StandardParser) Parse(raw model.RawMessage) (*model.StandardMessage, error) {
	if len(raw.Payload) > 64<<10 {
		return nil, errors.New("payload exceeds 64 KiB")
	}
	if err := validateStandardJSON(raw.Payload); err != nil {
		return nil, err
	}
	var body struct {
		Version   string         `json:"version"`
		Event     string         `json:"event"`
		Online    *bool          `json:"online"`
		CommandID string         `json:"commandId"`
		Success   *bool          `json:"success"`
		ID        string         `json:"id"`
		Timestamp int64          `json:"timestamp"`
		Data      map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw.Payload, &body); err != nil {
		return nil, err
	}
	if body.Version != "" && body.Version != "1.0" {
		return nil, errors.New("unsupported standard message version")
	}
	if body.ID == "" || len(body.ID) > 128 || body.Timestamp <= 0 || body.Timestamp > 253402300799999 {
		return nil, errors.New("id and valid positive millisecond timestamp are required")
	}
	if raw.ReceivedAt > 0 && body.Timestamp > raw.ReceivedAt+int64(5*time.Minute/time.Millisecond) {
		return nil, errors.New("device timestamp is more than 5 minutes in the future")
	}
	if body.Data == nil {
		body.Data = map[string]any{}
	}
	kind := raw.Headers["messageKind"]
	switch kind {
	case "state":
		if body.Online != nil {
			status := "DISCONNECTED"
			if *body.Online {
				status = "CONNECTED"
			}
			if old, ok := body.Data["connectionStatus"]; ok && old != status {
				return nil, errors.New("online conflicts with connectionStatus")
			}
			body.Data["connectionStatus"] = status
		}
	case "event":
		if body.Version == "1.0" && body.Event == "" {
			return nil, errors.New("event identifier is required")
		}
		if body.Event != "" {
			body.Data["event"] = body.Event
		}
	case "command-reply":
		if body.CommandID != "" {
			if old, ok := body.Data["commandId"]; ok && old != body.CommandID {
				return nil, errors.New("conflicting commandId")
			}
			body.Data["commandId"] = body.CommandID
		}
		if body.Success != nil {
			if old, ok := body.Data["success"]; ok && old != *body.Success {
				return nil, errors.New("conflicting success")
			}
			body.Data["success"] = *body.Success
		}
	}
	if len(body.Data) == 0 {
		return nil, errors.New("non-empty data object is required")
	}
	m := &model.StandardMessage{MessageID: "msg_" + raw.MessageID, RawMessageID: raw.MessageID, TenantID: raw.TenantID, ProductID: raw.ProductID, DeviceID: raw.DeviceID, Timestamp: body.Timestamp, Parser: StandardParserName, ParserVersion: "1.0.0"}
	switch kind {
	case "property":
		m.MessageType = model.PropertyReport
		m.Properties = body.Data
	case "command-reply":
		cid, ok := body.Data["commandId"].(string)
		if !ok || cid == "" || len(cid) > 128 {
			return nil, errors.New("commandId is required")
		}
		if _, ok := body.Data["success"].(bool); !ok {
			return nil, errors.New("success must be boolean")
		}
		m.MessageType = model.CommandReply
		m.Event = body.Data
	case "event":
		m.MessageType = model.EventReport
		m.Event = body.Data
	case "alarm":
		m.MessageType = model.AlarmReport
		m.Event = body.Data
		if err := json.Unmarshal(raw.Payload, &m.Raw); err != nil {
			return nil, err
		}
	case "state":
		m.MessageType = model.StateChange
		m.Properties = body.Data
		if status, ok := body.Data["connectionStatus"]; ok && status != "CONNECTED" && status != "DISCONNECTED" && status != "UNKNOWN" {
			return nil, errors.New("connectionStatus must be CONNECTED, DISCONNECTED or UNKNOWN")
		}
	default:
		return nil, errors.New("message kind must be property, event, alarm, state or command-reply")
	}
	if m.Raw == nil {
		m.Raw = map[string]any{"id": body.ID, "timestamp": body.Timestamp}
	}
	m.Tags = map[string]string{"protocolId": raw.ProtocolID, "protocolVersion": raw.ProtocolVersion}
	if _, err := model.MessageComponents(*m); err != nil {
		return nil, err
	}
	return m, nil
}

// validateStandardJSON 在零反射单遍字节扫描中拒绝重复键、超深嵌套（>16）与尾随脏数据。
func validateStandardJSON(data []byte) error {
	s := jsonScanner{b: data}
	if err := s.value(0); err != nil {
		return err
	}
	s.skipWS()
	if s.i != len(s.b) {
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

type jsonScanner struct {
	b []byte
	i int
}

func (s *jsonScanner) skipWS() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\r', '\n':
			s.i++
		default:
			return
		}
	}
}

func (s *jsonScanner) scanString() ([]byte, bool, error) {
	if s.i >= len(s.b) || s.b[s.i] != '"' {
		return nil, false, errors.New("expected JSON string")
	}
	s.i++
	start := s.i
	escaped := false
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c == '\\' {
			escaped = true
			s.i += 2
			continue
		}
		if c == '"' {
			raw := s.b[start:s.i]
			s.i++
			return raw, escaped, nil
		}
		if c < 0x20 {
			return nil, false, errors.New("invalid control character in JSON string")
		}
		s.i++
	}
	return nil, false, errors.New("unterminated JSON string")
}

func (s *jsonScanner) value(depth int) error {
	if depth > 16 {
		return errors.New("JSON nesting exceeds 16 levels")
	}
	s.skipWS()
	if s.i >= len(s.b) {
		return errors.New("unexpected end of JSON")
	}
	switch s.b[s.i] {
	case '{':
		s.i++
		s.skipWS()
		if s.i < len(s.b) && s.b[s.i] == '}' {
			s.i++
			return nil
		}
		var small [8][]byte
		smallN := 0
		var big map[string]struct{}
		for {
			s.skipWS()
			rawKey, escaped, err := s.scanString()
			if err != nil {
				return errors.New("duplicate or invalid JSON key")
			}
			keyBytes := rawKey
			if escaped {
				var unescaped string
				if err := json.Unmarshal(s.b[s.i-len(rawKey)-2:s.i], &unescaped); err != nil {
					return errors.New("duplicate or invalid JSON key")
				}
				keyBytes = []byte(unescaped)
			}
			if big != nil {
				k := string(keyBytes)
				if _, dup := big[k]; dup {
					return errors.New("duplicate or invalid JSON key")
				}
				big[k] = struct{}{}
			} else {
				for j := 0; j < smallN; j++ {
					if bytes.Equal(small[j], keyBytes) {
						return errors.New("duplicate or invalid JSON key")
					}
				}
				if smallN < len(small) {
					small[smallN] = keyBytes
					smallN++
				} else {
					big = make(map[string]struct{}, 16)
					for j := 0; j < smallN; j++ {
						big[string(small[j])] = struct{}{}
					}
					big[string(keyBytes)] = struct{}{}
				}
			}
			s.skipWS()
			if s.i >= len(s.b) || s.b[s.i] != ':' {
				return errors.New("expected ':' in JSON object")
			}
			s.i++
			if err := s.value(depth + 1); err != nil {
				return err
			}
			s.skipWS()
			if s.i >= len(s.b) {
				return errors.New("unterminated JSON object")
			}
			if s.b[s.i] == ',' {
				s.i++
				continue
			}
			if s.b[s.i] == '}' {
				s.i++
				return nil
			}
			return errors.New("invalid JSON object delimiter")
		}
	case '[':
		s.i++
		s.skipWS()
		if s.i < len(s.b) && s.b[s.i] == ']' {
			s.i++
			return nil
		}
		for {
			if err := s.value(depth + 1); err != nil {
				return err
			}
			s.skipWS()
			if s.i >= len(s.b) {
				return errors.New("unterminated JSON array")
			}
			if s.b[s.i] == ',' {
				s.i++
				continue
			}
			if s.b[s.i] == ']' {
				s.i++
				return nil
			}
			return errors.New("invalid JSON array delimiter")
		}
	case '"':
		_, _, err := s.scanString()
		return err
	default:
		start := s.i
		for s.i < len(s.b) {
			switch s.b[s.i] {
			case ' ', '\t', '\r', '\n', ',', '}', ']':
				goto done
			}
			s.i++
		}
	done:
		if s.i == start {
			return errors.New("invalid JSON value")
		}
		return nil
	}
}
