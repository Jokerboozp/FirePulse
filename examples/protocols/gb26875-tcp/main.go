// 国标 GB/T 26875.3 城市消防远程监控系统用户信息传输装置 TCP 协议包。
//
// 支持两种使用方式（均使用同一份 1.1.0+ 协议包）：
//  1. 单设备模式（接入配置未设置 childProducts）：忽略子设备分流，在主机上通过 event.components 呈现部件状态。
//  2. 主子设备自动发现模式（在接入配置中绑定 childProducts[type="gb26875_component"] 指向
//     fire-gb26875-component-hex）：主机注册建链后，后续每条部件上报帧（单条或多条）均由 Ingress
//     拆分为 Frame.Children，平台自动创建子设备并关联到主机下，再由子协议包独立解码遥测与告警。
//
// 打包命令：
//
//	go run ./cmd/proto-pack -dir ./examples/protocols/gb26875-tcp -out ./gb26875-tcp.zip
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

const childTypeGB26875Component = "gb26875_component"

// GB/T 26875.3 帧结构：
//
//	[0..1]   启动符 0x40 0x40
//	[2..3]   业务流水号 (uint16 LE)
//	[4..5]   协议版本号 (主版本, 用户版本)
//	[6..11]  时间标签 (秒, 分, 时, 日, 月, 年)
//	[12..17] 源地址 (6 字节, 作为传输装置设备标识)
//	[18..23] 目的地址 (6 字节)
//	[24..25] 应用数据单元长度 (uint16 LE)
//	[26]     命令字节 (0x02=发送数据, 0x03=确认, 0x06=否认)
//	[27..27+N-1] 应用数据单元 (类型标志 1B + 信息对象数目 1B + 信息对象...)
//	[27+N]   校验和 (字节 [2..27+N) 累加和低 8 位)
//	[28+N..29+N] 结束符 0x23 0x23
type gb26875Protocol struct{}

func (gb26875Protocol) Meta() protocolsdk.Metadata {
	return protocolsdk.Metadata{
		ID:             "fire-gb26875-tcp",
		Name:           "国标消防主机 GB/T 26875 TCP 协议包",
		Version:        "1.1.0",
		Description:    "支持 GB/T 26875.3 TCP 粘包分帧、0x03 自动确认应答、传输装置状态心跳、部件火警/故障解析，以及主机注册后逐条或批量自动发现子部件（childType=gb26875_component）。",
		Transport:      "TCP",
		PayloadFormat:  "hex",
		DeviceCategory: "fire_host",
		Properties: []protocolsdk.PropertyDef{
			{Code: "fire_alarm", Name: "火警状态", Type: "boolean"},
			{Code: "fault", Name: "故障状态", Type: "boolean"},
			{Code: "shielded", Name: "屏蔽状态", Type: "boolean"},
			{Code: "main_power_fault", Name: "主电故障", Type: "boolean"},
			{Code: "backup_power_fault", Name: "备电故障", Type: "boolean"},
			{Code: "component_address", Name: "部件地址", Type: "string"},
			{Code: "fault_code", Name: "故障码", Type: "string"},
		},
		FaultCodes: map[string]string{
			"GB_FIRE":         "建筑消防设施部件报火警，请立即按应急预案核查对应回路点位",
			"GB_MANUAL_ALARM": "用户信息传输装置手动报警触发",
			"GB_COMP_FAULT":   "消防设施部件故障（探头掉线、污染或回路短路/断路）",
			"GB_MAIN_POWER":   "传输装置或消防主机主电源故障，请核查配电空开与市电",
			"GB_BACKUP_POWER": "传输装置或消防主机备电（蓄电池）欠压或故障",
			"GB_COMM_FAULT":   "传输装置与监控中心或消防主机通信链路异常",
			"GB_SHIELDED":     "消防部件处于屏蔽/隔离状态，存在监控盲区风险",
		},
	}
}

type gbComponent struct {
	SysType    byte
	SysAddr    byte
	CompType   byte
	Address    string
	Desc       string
	FireAlarm  bool
	Fault      bool
	Shielded   bool
	PowerFault bool
	Raw        []byte
}

func gbComponentTypeName(compType byte) string {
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

func parseComponentDesc(obj []byte) string {
	if len(obj) < 40 {
		return ""
	}
	raw := bytes.TrimRight(obj[9:40], "\x00 ")
	if len(raw) == 0 || !utf8.Valid(raw) {
		return ""
	}
	text := strings.TrimSpace(string(raw))
	for _, r := range text {
		if unicode.IsControl(r) {
			return ""
		}
	}
	return text
}

func (c gbComponent) DisplayName() string {
	if c.Desc != "" {
		return c.Desc
	}
	return gbComponentTypeName(c.CompType) + " " + c.Address
}

// parseGBComponents parses GB/T 26875.3 typeFlag=2 application data.
// Supports both 1 component per frame (incremental reporting after registration)
// and N components per frame, in either compact 9-byte or standard 46-byte format.
func parseGBComponents(app []byte) []gbComponent {
	if len(app) < 11 || app[0] != 2 {
		return nil
	}
	data := app[2:]
	count := int(app[1])
	if count <= 0 {
		count = 1
	}
	objLen := len(data)
	if count > 1 {
		switch {
		case len(data) >= count*46:
			objLen = 46
		case len(data)%count == 0 && len(data)/count >= 9:
			objLen = len(data) / count
		case len(data) >= count*9:
			objLen = 9
		default:
			count = len(data) / 9
			objLen = 9
		}
	} else if len(data) < 9 {
		return nil
	}
	if count <= 0 || objLen < 9 {
		return nil
	}
	items := make([]gbComponent, 0, count)
	for i := 0; i < count && (i+1)*objLen <= len(data); i++ {
		obj := data[i*objLen : (i+1)*objLen]
		rawCopy := append([]byte(nil), obj...)
		sysType, sysAddr, compType := obj[0], obj[1], obj[2]
		compAddr := fmt.Sprintf("sys%d-%s", sysAddr, hex.EncodeToString(obj[3:7]))
		status := binary.LittleEndian.Uint16(obj[7:9])
		items = append(items, gbComponent{
			SysType:    sysType,
			SysAddr:    sysAddr,
			CompType:   compType,
			Address:    compAddr,
			Desc:       parseComponentDesc(obj),
			FireAlarm:  (status & 0x0002) != 0,
			Fault:      (status & 0x0004) != 0,
			Shielded:   (status & 0x0008) != 0,
			PowerFault: (status & 0x0100) != 0,
			Raw:        rawCopy,
		})
	}
	return items
}

func checksum(data []byte) byte {
	var sum byte
	for _, b := range data {
		sum += b
	}
	return sum
}

func buildGBFrame(seq uint16, src, dst [6]byte, cmd byte, appData []byte) []byte {
	frame := make([]byte, 30+len(appData))
	frame[0], frame[1] = 0x40, 0x40
	binary.LittleEndian.PutUint16(frame[2:4], seq)
	frame[4], frame[5] = 0x01, 0x00
	copy(frame[12:18], src[:])
	copy(frame[18:24], dst[:])
	binary.LittleEndian.PutUint16(frame[24:26], uint16(len(appData)))
	frame[26] = cmd
	copy(frame[27:27+len(appData)], appData)
	frame[27+len(appData)] = checksum(frame[2 : 27+len(appData)])
	frame[28+len(appData)], frame[29+len(appData)] = 0x23, 0x23
	return frame
}

func buildReply(req []byte, cmd byte) []byte {
	var src, dst [6]byte
	copy(src[:], req[18:24])
	copy(dst[:], req[12:18])
	seq := binary.LittleEndian.Uint16(req[2:4])
	return buildGBFrame(seq, src, dst, cmd, nil)
}

func (gb26875Protocol) Ingress(buf []byte, ctx protocolsdk.Context) (protocolsdk.Frame, error) {
	if len(buf) < 2 {
		return protocolsdk.Frame{NeedMore: true}, nil
	}
	// Resync to 0x40 0x40 start marker if stream has leading noise.
	start := -1
	for i := 0; i+1 < len(buf); i++ {
		if buf[i] == 0x40 && buf[i+1] == 0x40 {
			start = i
			break
		}
	}
	if start < 0 {
		return protocolsdk.Frame{}, errors.New("gb26875: missing 0x40 0x40 frame header")
	}
	if start > 0 {
		return protocolsdk.Frame{Consumed: start, Skip: true}, nil
	}
	if len(buf) < 30 {
		return protocolsdk.Frame{NeedMore: true}, nil
	}
	appLen := int(binary.LittleEndian.Uint16(buf[24:26]))
	if appLen > 1024 {
		return protocolsdk.Frame{}, fmt.Errorf("gb26875: invalid app data length %d", appLen)
	}
	totalLen := 30 + appLen
	if len(buf) < totalLen {
		return protocolsdk.Frame{NeedMore: true}, nil
	}
	if buf[totalLen-2] != 0x23 || buf[totalLen-1] != 0x23 {
		return protocolsdk.Frame{}, errors.New("gb26875: invalid 0x23 0x23 frame tail")
	}
	frameBytes := buf[:totalLen]
	devID := "gb26875-" + hex.EncodeToString(frameBytes[12:18])
	expectedSum := checksum(frameBytes[2 : 27+appLen])
	if frameBytes[27+appLen] != expectedSum {
		return protocolsdk.Frame{
			Consumed: totalLen,
			Reply:    buildReply(frameBytes, 0x06),
			Skip:     true,
		}, nil
	}
	cmd := frameBytes[26]
	var reply []byte
	var children []protocolsdk.Child
	if cmd == 0x02 {
		reply = buildReply(frameBytes, 0x03)
		// 主机完成注册建链（ctx.DeviceID != ""）后，对后续逐条或批量部件状态帧产出子设备观察记录。
		if strings.TrimSpace(ctx.DeviceID) != "" && appLen >= 11 {
			app := frameBytes[27 : 27+appLen]
			if app[0] == 2 {
				parsed := parseGBComponents(app)
				limit := len(parsed)
				if limit > 256 {
					limit = 256
				}
				if limit > 0 {
					children = make([]protocolsdk.Child, 0, limit)
					for _, comp := range parsed[:limit] {
						children = append(children, protocolsdk.Child{
							Address: comp.Address,
							Type:    childTypeGB26875Component,
							Name:    comp.DisplayName(),
							Payload: comp.Raw,
						})
					}
				}
			}
		}
	}
	return protocolsdk.Frame{
		Consumed: totalLen,
		DeviceID: devID,
		Reply:    reply,
		Children: children,
	}, nil
}

func (gb26875Protocol) Decode(raw []byte, ctx protocolsdk.Context) (protocolsdk.Message, error) {
	if len(raw) < 30 || raw[0] != 0x40 || raw[1] != 0x40 || raw[len(raw)-2] != 0x23 || raw[len(raw)-1] != 0x23 {
		return protocolsdk.Message{}, errors.New("gb26875: invalid frame")
	}
	appLen := int(binary.LittleEndian.Uint16(raw[24:26]))
	if len(raw) < 30+appLen {
		return protocolsdk.Message{}, errors.New("gb26875: truncated frame")
	}
	if raw[27+appLen] != checksum(raw[2:27+appLen]) {
		return protocolsdk.Message{}, errors.New("gb26875: checksum mismatch")
	}
	devID := ctx.DeviceID
	if devID == "" {
		devID = "gb26875-" + hex.EncodeToString(raw[12:18])
	}
	cmd := raw[26]
	if cmd != 0x02 || appLen < 2 {
		return protocolsdk.Message{
			DeviceID:    devID,
			MessageType: "EVENT_REPORT",
			Properties:  map[string]any{"command": int(cmd)},
		}, nil
	}
	app := raw[27 : 27+appLen]
	typeFlag := app[0]
	switch typeFlag {
	case 2: // 建筑消防设施部件状态
		parsed := parseGBComponents(app)
		if len(parsed) == 0 {
			return protocolsdk.Message{}, errors.New("gb26875: short component status payload")
		}
		components := make([]any, 0, len(parsed))
		var (
			anyFire       bool
			anyFault      bool
			anyShielded   bool
			anyPowerFault bool
			primary       = parsed[0]
			alarmComp     string
		)
		for _, comp := range parsed {
			components = append(components, map[string]any{
				"id":   comp.Address,
				"name": comp.DisplayName(),
				"alarms": map[string]bool{
					"FIRE":         comp.FireAlarm,
					"DEVICE_FAULT": comp.Fault || comp.PowerFault,
				},
			})
			if comp.FireAlarm {
				if !anyFire {
					alarmComp = comp.Address
					primary = comp
				}
				anyFire = true
			}
			if comp.Fault || comp.PowerFault {
				if !anyFire && !anyFault {
					alarmComp = comp.Address
					primary = comp
				}
				anyFault = true
			}
			if comp.PowerFault {
				anyPowerFault = true
			}
			if comp.Shielded {
				anyShielded = true
			}
		}
		if alarmComp == "" {
			alarmComp = primary.Address
		}
		props := map[string]any{
			"system_type":       int(primary.SysType),
			"system_address":    int(primary.SysAddr),
			"component_type":    int(primary.CompType),
			"component_address": primary.Address,
			"fire_alarm":        anyFire,
			"fault":             anyFault,
			"shielded":          anyShielded,
			"main_power_fault":  anyPowerFault,
		}
		msg := protocolsdk.Message{
			DeviceID:    devID,
			MessageType: "STATE_CHANGE",
			Event:       map[string]any{"components": components},
			Properties:  props,
		}
		switch {
		case anyFire:
			props["fault_code"] = "GB_FIRE"
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "FIRE",
				"level":     "CRITICAL",
				"content":   fmt.Sprintf("GB/T 26875 消防部件 %s 报火警", alarmComp),
			}
		case anyFault:
			code := "GB_COMP_FAULT"
			if anyPowerFault {
				code = "GB_MAIN_POWER"
			}
			props["fault_code"] = code
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "DEVICE_FAULT",
				"level":     "HIGH",
				"content":   fmt.Sprintf("GB/T 26875 消防部件 %s 报故障（%s）", alarmComp, code),
			}
		case anyShielded:
			props["fault_code"] = "GB_SHIELDED"
		}
		return msg, nil

	case 21, 24: // 用户信息传输装置状态 / 心跳
		var st byte
		if len(app) >= 3 {
			st = app[2]
		}
		manualAlarm := (st & 0x02) != 0
		fault := (st & 0x04) != 0
		mainPower := (st & 0x08) != 0
		backupPower := (st & 0x10) != 0
		commFault := (st & 0x20) != 0
		props := map[string]any{
			"alarm":              manualAlarm,
			"fire_alarm":         manualAlarm,
			"fault":              fault || mainPower || backupPower || commFault,
			"main_power_fault":   mainPower,
			"backup_power_fault": backupPower,
			"comm_fault":         commFault,
		}
		msg := protocolsdk.Message{
			DeviceID:    devID,
			MessageType: "PROPERTY_REPORT",
			Properties:  props,
		}
		switch {
		case manualAlarm:
			props["fault_code"] = "GB_MANUAL_ALARM"
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "MANUAL_ALARM",
				"level":     "CRITICAL",
				"content":   "GB/T 26875 传输装置触发手动报警",
			}
		case mainPower:
			props["fault_code"] = "GB_MAIN_POWER"
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "DEVICE_FAULT",
				"level":     "HIGH",
				"content":   "GB/T 26875 传输装置主电故障",
			}
		case backupPower:
			props["fault_code"] = "GB_BACKUP_POWER"
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "DEVICE_FAULT",
				"level":     "MEDIUM",
				"content":   "GB/T 26875 传输装置备电故障",
			}
		case fault || commFault:
			props["fault_code"] = "GB_COMM_FAULT"
			msg.MessageType = "ALARM_REPORT"
			msg.Alarm = map[string]any{
				"alarmType": "DEVICE_FAULT",
				"level":     "HIGH",
				"content":   "GB/T 26875 传输装置通信或运行故障",
			}
		}
		return msg, nil
	default:
		return protocolsdk.Message{
			DeviceID:    devID,
			MessageType: "PROPERTY_REPORT",
			Properties:  map[string]any{"type_flag": int(typeFlag)},
		}, nil
	}
}

func sampleFrames() (heartbeatHex, fireHex, mainPowerHex, ackHex string) {
	src := [6]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	dst := [6]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x01}
	hb := buildGBFrame(1, src, dst, 0x02, []byte{21, 1, 0x01})
	fire := buildGBFrame(2, src, dst, 0x02, []byte{2, 1, 1, 1, 43, 0x01, 0x02, 0x00, 0x00, 0x02, 0x00})
	power := buildGBFrame(3, src, dst, 0x02, []byte{21, 1, 0x08})
	ack := buildReply(hb, 0x03)
	return hex.EncodeToString(hb), hex.EncodeToString(fire), hex.EncodeToString(power), hex.EncodeToString(ack)
}

func (gb26875Protocol) Samples() []protocolsdk.Sample {
	hbHex, fireHex, powerHex, _ := sampleFrames()
	return []protocolsdk.Sample{
		{
			Name:          "传输装置正常心跳",
			DeviceID:      "gb26875-010203040506",
			PayloadFormat: "hex",
			Payload:       hbHex,
			ExpectedType:  "PROPERTY_REPORT",
			ExpectedProperties: map[string]any{
				"fire_alarm": false,
				"fault":      false,
			},
		},
		{
			Name:          "消防部件火警上报",
			DeviceID:      "gb26875-010203040506",
			PayloadFormat: "hex",
			Payload:       fireHex,
			ExpectedType:  "ALARM_REPORT",
			ExpectedProperties: map[string]any{
				"fire_alarm":        true,
				"component_address": "sys1-01020000",
				"fault_code":        "GB_FIRE",
			},
		},
		{
			Name:          "传输装置主电故障告警",
			DeviceID:      "gb26875-010203040506",
			PayloadFormat: "hex",
			Payload:       powerHex,
			ExpectedType:  "ALARM_REPORT",
			ExpectedProperties: map[string]any{
				"main_power_fault": true,
				"fault_code":       "GB_MAIN_POWER",
			},
		},
	}
}

func (gb26875Protocol) OperationSamples() []protocolsdk.OperationSample {
	hbHex, _, _, ackHex := sampleFrames()
	return []protocolsdk.OperationSample{
		{
			Name:            "TCP 流分帧与 0x03 确认应答",
			Operation:       "ingress",
			Data:            hbHex,
			ExpectedDevice:  "gb26875-010203040506",
			ExpectedConsume: len(hbHex) / 2,
			ExpectedReply:   ackHex,
		},
	}
}

func main() {
	protocolsdk.Serve(gb26875Protocol{})
}
