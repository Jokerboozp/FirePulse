// 国标 GB/T 26875.3 消防设施部件（子设备）HEX 协议包。
//
// 配合 fire-gb26875-tcp@1.1.0+ 消防主机协议包使用：
// 主机在 TCP 注册建链后，逐条或批量上报建筑消防设施部件状态帧（typeFlag=2），
// 平台自动按部件地址创建子设备并关联到主机下，将单条部件原始字节（9 字节精简格式或
// 46 字节 GB/T 26875.3 标准格式）投递给本协议包独立解码遥测状态、火警与故障告警。
//
// 打包命令：
//
//	go run ./cmd/proto-pack -dir ./examples/protocols/gb26875-component-hex -out ./gb26875-component-hex.zip
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"iot-platform/pkg/protocolsdk"
)

// 单条 GB/T 26875.3 消防部件对象布局（最小 9 字节；标准 46 字节）：
//
//	[0]      系统类型标志
//	[1]      系统地址
//	[2]      部件类型（如 43=点型光电感烟探测器, 23=手动火灾报警按钮, 30=感温火灾探测器）
//	[3..6]   部件地址 (4 字节)
//	[7..8]   部件状态 (uint16 LE: bit1=火警, bit2=故障, bit3=屏蔽, bit8=主电故障)
//	[9..39]  部件说明 (可选, 31 字节)
//	[40..45] 状态发生时间标签 (可选, 6 字节)
type gb26875ComponentProtocol struct{}

func (gb26875ComponentProtocol) Meta() protocolsdk.Metadata {
	return protocolsdk.Metadata{
		ID:             "fire-gb26875-component-hex",
		Name:           "国标消防部件 GB/T 26875 子设备 HEX 协议包",
		Version:        "1.0.0",
		Description:    "接收消防主机 GB/T 26875 协议分流的单条部件 HEX 报文（9 字节精简或 46 字节标准格式），解码子设备状态、火警、故障与屏蔽信号，支持正常上报自动恢复直报火警/故障。",
		Transport:      "TCP",
		PayloadFormat:  "hex",
		DeviceCategory: "smoke_detector",
		Properties: []protocolsdk.PropertyDef{
			{Code: "fire_alarm", Name: "火警状态", Type: "boolean"},
			{Code: "fault", Name: "故障状态", Type: "boolean"},
			{Code: "shielded", Name: "屏蔽状态", Type: "boolean"},
			{Code: "main_power_fault", Name: "主电故障", Type: "boolean"},
			{Code: "system_type", Name: "系统类型码", Type: "integer"},
			{Code: "system_address", Name: "系统地址", Type: "integer"},
			{Code: "component_type", Name: "部件类型码", Type: "integer"},
			{Code: "component_type_name", Name: "部件类型", Type: "string"},
			{Code: "component_address", Name: "部件地址", Type: "string"},
			{Code: "component_desc", Name: "部件说明", Type: "string"},
			{Code: "fault_code", Name: "故障码", Type: "string"},
		},
		FaultCodes: map[string]string{
			"GB_FIRE":       "消防部件报火警，请立即核查对应回路点位与现场视频",
			"GB_COMP_FAULT": "消防部件故障（探头掉线、污染或回路短路/断路）",
			"GB_MAIN_POWER": "消防部件供电/主电故障，请核查回路电源与模块接线",
			"GB_SHIELDED":   "消防部件处于屏蔽/隔离状态，存在监控盲区风险",
		},
	}
}

func componentTypeName(compType byte) string {
	switch compType {
	case 1:
		return "通用报警控制器"
	case 23:
		return "手动火灾报警按钮"
	case 30:
		return "感温火灾探测器"
	case 40:
		return "感烟火灾探测器"
	case 43:
		return "点型光电感烟探测器"
	case 44:
		return "点型离子感烟探测器"
	case 50:
		return "复合式火灾探测器"
	case 69:
		return "声光警报器"
	case 82:
		return "消防广播"
	case 84:
		return "消防电话"
	case 85:
		return "消火栓按钮"
	case 101:
		return "水流指示器"
	case 102:
		return "信号阀"
	case 103:
		return "压力开关"
	case 114:
		return "防火阀"
	case 121:
		return "排烟阀"
	case 128:
		return "电气火灾监控探测器"
	case 129:
		return "剩余电流式探测器"
	case 130:
		return "测温式电气火灾探测器"
	case 131:
		return "可燃气体探测器"
	default:
		return "消防部件"
	}
}

func parseComponentDesc(raw []byte) string {
	if len(raw) < 40 {
		return ""
	}
	trimmed := bytes.TrimRight(raw[9:40], "\x00 ")
	if len(trimmed) == 0 || !utf8.Valid(trimmed) {
		return ""
	}
	text := strings.TrimSpace(string(trimmed))
	for _, r := range text {
		if unicode.IsControl(r) {
			return ""
		}
	}
	return text
}

func (gb26875ComponentProtocol) Decode(raw []byte, ctx protocolsdk.Context) (protocolsdk.Message, error) {
	if len(raw) < 9 {
		return protocolsdk.Message{}, errors.New("gb26875-component: payload shorter than 9 bytes")
	}
	sysType, sysAddr, compType := raw[0], raw[1], raw[2]
	compAddr := fmt.Sprintf("sys%d-%s", sysAddr, hex.EncodeToString(raw[3:7]))
	status := binary.LittleEndian.Uint16(raw[7:9])
	fireAlarm := (status & 0x0002) != 0
	fault := (status & 0x0004) != 0
	shielded := (status & 0x0008) != 0
	powerFault := (status & 0x0100) != 0
	typeName := componentTypeName(compType)
	desc := parseComponentDesc(raw)

	label := fmt.Sprintf("%s %s", typeName, compAddr)
	if desc != "" {
		label = fmt.Sprintf("%s（%s）", desc, compAddr)
	}

	props := map[string]any{
		"system_type":         int(sysType),
		"system_address":      int(sysAddr),
		"component_type":      int(compType),
		"component_type_name": typeName,
		"component_address":   compAddr,
		"fire_alarm":          fireAlarm,
		"fault":               fault || powerFault,
		"shielded":            shielded,
		"main_power_fault":    powerFault,
	}
	if desc != "" {
		props["component_desc"] = desc
	}

	devID := strings.TrimSpace(ctx.DeviceID)
	if devID == "" {
		devID = compAddr
	}
	msg := protocolsdk.Message{
		DeviceID:    devID,
		MessageType: "PROPERTY_REPORT",
		Properties:  props,
	}
	switch {
	case fireAlarm:
		props["fault_code"] = "GB_FIRE"
		msg.MessageType = "ALARM_REPORT"
		msg.Alarm = map[string]any{
			"alarmType": "FIRE",
			"level":     "CRITICAL",
			"content":   fmt.Sprintf("GB/T 26875 %s 报火警", label),
		}
	case fault || powerFault:
		code := "GB_COMP_FAULT"
		if powerFault {
			code = "GB_MAIN_POWER"
		}
		props["fault_code"] = code
		msg.MessageType = "ALARM_REPORT"
		msg.Alarm = map[string]any{
			"alarmType": "DEVICE_FAULT",
			"level":     "HIGH",
			"content":   fmt.Sprintf("GB/T 26875 %s 报故障（%s）", label, code),
		}
	case shielded:
		props["fault_code"] = "GB_SHIELDED"
	}
	return msg, nil
}

func (gb26875ComponentProtocol) Samples() []protocolsdk.Sample {
	normal := hex.EncodeToString([]byte{1, 1, 43, 0x01, 0x02, 0x00, 0x00, 0x01, 0x00})
	fire := hex.EncodeToString([]byte{1, 1, 43, 0x01, 0x02, 0x00, 0x00, 0x02, 0x00})
	fault := hex.EncodeToString([]byte{1, 1, 23, 0x02, 0x05, 0x00, 0x00, 0x04, 0x00})
	return []protocolsdk.Sample{
		{
			Name:          "光电感烟部件正常状态",
			DeviceID:      "gb26875-child-sys1-01020000",
			PayloadFormat: "hex",
			Payload:       normal,
			ExpectedType:  "PROPERTY_REPORT",
			ExpectedProperties: map[string]any{
				"fire_alarm":        false,
				"fault":             false,
				"component_address": "sys1-01020000",
				"component_type":    43,
			},
		},
		{
			Name:          "光电感烟部件火警上报",
			DeviceID:      "gb26875-child-sys1-01020000",
			PayloadFormat: "hex",
			Payload:       fire,
			ExpectedType:  "ALARM_REPORT",
			ExpectedProperties: map[string]any{
				"fire_alarm":        true,
				"component_address": "sys1-01020000",
				"fault_code":        "GB_FIRE",
			},
		},
		{
			Name:          "手动报警按钮故障上报",
			DeviceID:      "gb26875-child-sys1-02050000",
			PayloadFormat: "hex",
			Payload:       fault,
			ExpectedType:  "ALARM_REPORT",
			ExpectedProperties: map[string]any{
				"fault":             true,
				"component_type":    23,
				"component_address": "sys1-02050000",
				"fault_code":        "GB_COMP_FAULT",
			},
		},
	}
}

func main() {
	protocolsdk.Serve(gb26875ComponentProtocol{})
}
