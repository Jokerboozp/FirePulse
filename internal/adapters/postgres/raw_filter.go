package postgres

import (
	"fmt"
	"strings"

	"iot-platform/internal/ports"
)

// 列表查询与总数统计共用筛选条件，确保在分页前先应用过滤。
func rawFilterSQL(f ports.RawFilter) (string, []any) {
	from := "raw_archive_index r"
	var args []any
	conditions := []string{"TRUE"}
	add := func(column string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf(column, len(args)))
	}
	for _, field := range []struct{ column, value string }{
		{"r.tenant_id", f.TenantID}, {"r.product_id", f.ProductID}, {"r.device_id", f.DeviceID}, {"r.message_id", f.MessageID},
	} {
		if field.value != "" {
			add(field.column+"=$%d", field.value)
		}
	}
	if f.DeviceIDs != nil {
		add("r.device_id=ANY($%d::text[])", pgTextArray(f.DeviceIDs))
	}
	if f.MessageIDs != nil {
		add("r.message_id=ANY($%d::text[])", pgTextArray(f.MessageIDs))
	}
	if f.Protocol != "" {
		add("lower(r.protocol)=lower($%d)", f.Protocol)
	}
	if f.PayloadFormat != "" {
		add("lower(r.payload_format)=lower($%d)", f.PayloadFormat)
	}
	if f.Start > 0 {
		add("r.received_at >= $%d", f.Start)
	}
	if f.End > 0 {
		add("r.received_at <= $%d", f.End)
	}
	if f.ParseStatus != "" || f.MessageType != "" || f.Parser != "" {
		// 与 GetStandardMessagesByRawIDs 保持一致的最新消息排序；
		// 通过 LATERAL 单行关联避免单条原始报文解析出多条结果时产生重复行。
		from += ` LEFT JOIN LATERAL (SELECT message_id,message_type,body->>'parser' AS parser FROM standard_message WHERE tenant_id=r.tenant_id AND raw_message_id=r.message_id ORDER BY ts DESC,message_id DESC LIMIT 1) s ON TRUE`
		switch f.ParseStatus {
		case "PARSED":
			conditions = append(conditions, "s.message_id IS NOT NULL")
		case "FAILED":
			conditions = append(conditions, "s.message_id IS NULL AND r.parse_error<>''")
		case "UNPARSED":
			conditions = append(conditions, "s.message_id IS NULL AND r.parse_error=''")
		}
		if f.MessageType != "" {
			add("s.message_type=$%d", f.MessageType)
		}
		if f.Parser != "" {
			add("s.parser=$%d", f.Parser)
		}
	}
	return from + " WHERE " + strings.Join(conditions, " AND "), args
}
