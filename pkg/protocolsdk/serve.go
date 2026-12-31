package protocolsdk

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

// workerRequest 与 internal/protocolworker.Request 保持一致（go-protocol-v2 通信格式）。
type workerRequest struct {
	Batch     []json.RawMessage `json:"batch,omitempty"`
	Payload   []byte            `json:"payload,omitempty"`
	RequestID string            `json:"requestId,omitempty"`
	DeviceID  string            `json:"deviceId,omitempty"`
	Version   int               `json:"version"`
	Operation string            `json:"operation"`
	Raw       *rawMessageWire   `json:"raw,omitempty"`
	Data      string            `json:"data,omitempty"`
	State     json.RawMessage   `json:"state,omitempty"`
	Command   map[string]any    `json:"command,omitempty"`
	Now       int64             `json:"now,omitempty"`
}

type rawMessageWire struct {
	MessageID     string            `json:"messageId"`
	TenantID      string            `json:"tenantId"`
	ProductID     string            `json:"productId"`
	DeviceID      string            `json:"deviceId"`
	Protocol      string            `json:"protocol"`
	PayloadFormat string            `json:"payloadFormat"`
	Topic         string            `json:"topic,omitempty"`
	ReceivedAt    int64             `json:"receivedAt"`
	Payload       json.RawMessage   `json:"payload"`
	Headers       map[string]string `json:"headers,omitempty"`
}

type childWire struct {
	Address string `json:"address"`
	Type    string `json:"type,omitempty"`
	Name    string `json:"name,omitempty"`
	Payload string `json:"payload,omitempty"`
}

type standardMessageWire struct {
	MessageID     string            `json:"messageId"`
	RawMessageID  string            `json:"rawMessageId"`
	TenantID      string            `json:"tenantId"`
	ProductID     string            `json:"productId"`
	DeviceID      string            `json:"deviceId"`
	MessageType   string            `json:"messageType"`
	Timestamp     int64             `json:"timestamp"`
	Properties    map[string]any    `json:"properties,omitempty"`
	Event         map[string]any    `json:"event,omitempty"`
	Alarm         map[string]any    `json:"alarm,omitempty"`
	Tags          map[string]string `json:"tags,omitempty"`
	Parser        string            `json:"parser,omitempty"`
	ParserVersion string            `json:"parserVersion,omitempty"`
}

type workerResponse struct {
	Batch           []json.RawMessage    `json:"batch,omitempty"`
	RequestID       string               `json:"requestId,omitempty"`
	Children        []childWire          `json:"children,omitempty"`
	Error           string               `json:"error,omitempty"`
	Consumed        int                  `json:"consumed,omitempty"`
	NeedMore        bool                 `json:"needMore,omitempty"`
	Skip            bool                 `json:"skip,omitempty"`
	DeviceID        string               `json:"deviceId,omitempty"`
	DeviceName      string               `json:"deviceName,omitempty"`
	Reply           string               `json:"reply,omitempty"`
	State           json.RawMessage      `json:"state,omitempty"`
	CorrelationID   string               `json:"correlationId,omitempty"`
	StandardMessage *standardMessageWire `json:"standardMessage,omitempty"`
}

// Manifest 由 `describe` 命令输出，并由 proto-pack 打包为 manifest.json。
type Manifest struct {
	BatchDecode      bool              `json:"batchDecode,omitempty"`
	ID               string            `json:"id"`
	Name             string            `json:"name"`
	Version          string            `json:"version"`
	Description      string            `json:"description,omitempty"`
	Runtime          string            `json:"runtime"`
	Transport        string            `json:"transport"`
	PayloadFormat    string            `json:"payloadFormat"`
	DeviceCategory   string            `json:"deviceCategory,omitempty"`
	Capabilities     []string          `json:"capabilities"`
	Properties       []PropertyDef     `json:"properties,omitempty"`
	Events           []EventDef        `json:"events,omitempty"`
	Commands         []CommandDef      `json:"commands,omitempty"`
	DefaultListener  *ListenerDefaults `json:"defaultListener,omitempty"`
	FaultCodes       map[string]string `json:"faultCodes,omitempty"`
	Samples          []Sample          `json:"samples,omitempty"`
	OperationSamples []OperationSample `json:"operationSamples,omitempty"`
	Entrypoints      map[string]string `json:"entrypoints,omitempty"`
	Checksums        map[string]string `json:"checksums,omitempty"`
}

// Describe 为协议实现 p 构建自描述清单。
func Describe(p Protocol) Manifest {
	meta := p.Meta()
	caps := []string{"decode"}
	if _, ok := p.(IngressHandler); ok {
		caps = append(caps, "ingress")
	}
	if _, ok := p.(CommandEncoder); ok {
		caps = append(caps, "encode")
	}
	var opSamples []OperationSample
	if s, ok := p.(OperationSampler); ok {
		opSamples = s.OperationSamples()
	}
	transport := strings.ToUpper(strings.TrimSpace(meta.Transport))
	if transport == "" {
		transport = "MQTT"
	}
	format := strings.ToLower(strings.TrimSpace(meta.PayloadFormat))
	if format == "" {
		format = "json"
	}
	return Manifest{BatchDecode: true,
		ID:               meta.ID,
		Name:             meta.Name,
		Version:          meta.Version,
		Description:      meta.Description,
		Runtime:          "go-protocol-v2",
		Transport:        transport,
		PayloadFormat:    format,
		DeviceCategory:   meta.DeviceCategory,
		Capabilities:     caps,
		Properties:       meta.Properties,
		Events:           meta.Events,
		Commands:         meta.Commands,
		DefaultListener:  meta.DefaultListener,
		FaultCodes:       meta.FaultCodes,
		Samples:          p.Samples(),
		OperationSamples: opSamples,
	}
}

// Serve 运行协议包入口，在 main() 中直接调用。
func Serve(p Protocol) {
	if (len(os.Args) > 1 && os.Args[1] == "describe") || strings.EqualFold(os.Getenv("IOT_PROTOCOL_WORKER_MODE"), "describe") {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(Describe(p)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if strings.EqualFold(os.Getenv("IOT_PROTOCOL_WORKER_MODE"), "serve") {
		if err := serveStream(p, os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	// 单次标准输入/输出调用模式。
	hasError, err := serveOneShot(p, os.Stdin, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if hasError {
		os.Exit(1)
	}
}

func marshalResponse(resp workerResponse) ([]byte, bool) {
	encoded, err := json.Marshal(resp)
	if err != nil {
		resp = workerResponse{RequestID: resp.RequestID, Error: err.Error()}
		encoded, _ = json.Marshal(resp)
	}
	return encoded, resp.Error != ""
}

func serveOneShot(p Protocol, in io.Reader, out io.Writer) (bool, error) {
	data, err := io.ReadAll(in)
	if err != nil {
		return true, err
	}
	resp := handleLine(p, bytes.TrimSpace(data))
	encoded, hasError := marshalResponse(resp)
	if _, err := out.Write(append(encoded, '\n')); err != nil {
		return true, err
	}
	return hasError, nil
}

func serveStream(p Protocol, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := handleLine(p, line)
		encoded, _ := marshalResponse(resp)
		if _, err := out.Write(append(encoded, '\n')); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func handleLine(p Protocol, line []byte) workerResponse {
	var req workerRequest
	if err := json.Unmarshal(line, &req); err != nil {
		return workerResponse{Error: "invalid request json: " + err.Error()}
	}
	op := strings.TrimSpace(req.Operation)
	if op == "" && req.Raw != nil {
		op = "decode"
	}
	var resp workerResponse
	switch op {
	case "decodeBatch":
		if len(req.Batch) < 1 || len(req.Batch) > 500 {
			return workerResponse{RequestID: req.RequestID, Error: "invalid batch count"}
		}
		for _, b := range req.Batch {
			var item workerRequest
			result := workerResponse{Error: "invalid batch input"}
			if json.Unmarshal(b, &item) == nil && item.Operation == "decode" && item.Raw != nil {
				result = handleDecode(p, item)
			}
			encoded, _ := marshalResponse(result)
			resp.Batch = append(resp.Batch, encoded)
		}
	case "decode":
		resp = handleDecode(p, req)
	case "ingress":
		resp = handleIngress(p, req)
	case "encode":
		resp = handleEncode(p, req)
	default:
		resp = workerResponse{Error: "unsupported operation: " + op}
	}
	resp.RequestID = req.RequestID
	return resp
}

func handleDecode(p Protocol, req workerRequest) workerResponse {
	if req.Raw == nil {
		return workerResponse{Error: "decode requires raw message"}
	}
	rawBytes, err := extractPayloadBytes(req.Raw.Payload, req.Raw.PayloadFormat)
	if err != nil {
		return workerResponse{Error: err.Error()}
	}
	ctx := Context{
		TenantID:   req.Raw.TenantID,
		ProductID:  req.Raw.ProductID,
		DeviceID:   req.Raw.DeviceID,
		MessageID:  req.Raw.MessageID,
		Topic:      req.Raw.Topic,
		ReceivedAt: req.Raw.ReceivedAt,
		Now:        req.Now,
		State:      req.State,
		Headers:    req.Raw.Headers,
	}
	msg, err := p.Decode(rawBytes, ctx)
	if err != nil {
		return workerResponse{Error: err.Error()}
	}
	meta := p.Meta()
	msgType := strings.TrimSpace(msg.MessageType)
	if msgType == "" {
		if len(msg.Alarm) > 0 {
			msgType = "ALARM_REPORT"
		} else if len(msg.Event) > 0 {
			msgType = "EVENT_REPORT"
		} else {
			msgType = "PROPERTY_REPORT"
		}
	}
	deviceID := strings.TrimSpace(msg.DeviceID)
	if deviceID == "" {
		deviceID = req.Raw.DeviceID
	}
	ts := msg.Timestamp
	if ts == 0 {
		ts = req.Raw.ReceivedAt
	}
	event := msg.Event
	if len(msg.Alarm) > 0 {
		if event == nil {
			event = map[string]any{}
		}
		for k, v := range msg.Alarm {
			event[k] = v
		}
		if at, ok := msg.Alarm["alarmType"]; ok && event["type"] == nil {
			event["type"] = at
		}
	}
	return workerResponse{
		StandardMessage: &standardMessageWire{
			MessageID:     "msg_" + strings.TrimPrefix(req.Raw.MessageID, "raw_"),
			RawMessageID:  req.Raw.MessageID,
			TenantID:      req.Raw.TenantID,
			ProductID:     req.Raw.ProductID,
			DeviceID:      deviceID,
			MessageType:   msgType,
			Timestamp:     ts,
			Properties:    msg.Properties,
			Event:         event,
			Alarm:         msg.Alarm,
			Tags:          stringifyTags(msg.Tags),
			Parser:        meta.ID,
			ParserVersion: meta.Version,
		},
	}
}

func stringifyTags(tags map[string]any) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		if v == nil {
			continue
		}
		if s, ok := v.(string); ok {
			out[k] = s
		} else {
			out[k] = fmt.Sprint(v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func handleIngress(p Protocol, req workerRequest) workerResponse {
	h, ok := p.(IngressHandler)
	if !ok {
		return workerResponse{Error: "protocol does not implement IngressHandler"}
	}
	var err error
	buf := req.Payload
	if len(buf) == 0 {
		buf, err = hex.DecodeString(strings.TrimSpace(req.Data))
	}
	if err != nil {
		return workerResponse{Error: "invalid hex data: " + err.Error()}
	}
	frame, err := h.Ingress(buf, Context{DeviceID: req.DeviceID, Now: req.Now, State: req.State})
	if err != nil {
		return workerResponse{Error: err.Error()}
	}
	var children []childWire
	for _, ch := range frame.Children {
		children = append(children, childWire{
			Address: ch.Address,
			Type:    ch.Type,
			Name:    ch.Name,
			Payload: hex.EncodeToString(ch.Payload),
		})
	}
	return workerResponse{
		Consumed:      frame.Consumed,
		NeedMore:      frame.NeedMore,
		Skip:          frame.Skip,
		DeviceID:      frame.DeviceID,
		DeviceName:    frame.DeviceName,
		Reply:         hex.EncodeToString(frame.Reply),
		State:         frame.State,
		CorrelationID: frame.CorrelationID,
		Children:      children,
	}
}

func handleEncode(p Protocol, req workerRequest) workerResponse {
	enc, ok := p.(CommandEncoder)
	if !ok {
		return workerResponse{Error: "protocol does not implement CommandEncoder"}
	}
	name, _ := req.Command["name"].(string)
	if name == "" {
		name, _ = req.Command["command"].(string)
	}
	if name == "" {
		name, _ = req.Command["type"].(string)
	}
	frame, err := enc.Encode(Command{
		DeviceID: req.DeviceID,
		Name:     name,
		Params:   req.Command,
	}, Context{DeviceID: req.DeviceID, Now: req.Now, State: req.State})
	if err != nil {
		return workerResponse{Error: err.Error()}
	}
	return workerResponse{
		Reply:         hex.EncodeToString(frame.Reply),
		State:         frame.State,
		CorrelationID: frame.CorrelationID,
	}
}

func extractPayloadBytes(payload json.RawMessage, format string) ([]byte, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if strings.EqualFold(format, "hex") {
		var hexStr string
		if err := json.Unmarshal(trimmed, &hexStr); err == nil {
			hexStr = strings.ReplaceAll(strings.TrimSpace(hexStr), " ", "")
			return hex.DecodeString(hexStr)
		}
		return hex.DecodeString(strings.ReplaceAll(string(trimmed), " ", ""))
	}
	if strings.EqualFold(format, "text") {
		var str string
		if err := json.Unmarshal(trimmed, &str); err == nil {
			return []byte(str), nil
		}
	}
	return trimmed, nil
}
