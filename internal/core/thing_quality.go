package core

import (
	"math"
	"sort"
	"strings"

	"iot-platform/internal/metrics"
	"iot-platform/internal/model"
)

// QualityTag 是标准消息中记录物模型不匹配项的标签，
// 例如 "range:temperature,unknown:foo"，规则可像普通标签一样读取。
const QualityTag = "quality"

// 记录到 QualityTag 与 parse_quality_total 指标中的物模型不匹配原因。
const (
	QualityUnknown = "unknown"
	QualityType    = "type"
	QualityRange   = "range"
)

const maxQualityTag = 256

// thingModelIssues 将上报属性与产品声明的属性逐一比对；未声明属性的产品不检查。
func thingModelIssues(tm *model.ThingModel, msg *model.StandardMessage) []string {
	if tm == nil || len(tm.Properties) == 0 || len(msg.Properties) == 0 {
		return nil
	}
	declared := make(map[string]model.ThingField, len(tm.Properties))
	for _, field := range tm.Properties {
		declared[field.Identifier] = field
	}
	issues := []string{}
	for name, value := range msg.Properties {
		field, ok := declared[name]
		switch {
		case !ok:
			issues = append(issues, QualityUnknown+":"+name)
		case !thingValueMatches(field.DataType, value):
			issues = append(issues, QualityType+":"+name)
		case field.Numeric():
			if number, _ := exprNumber(value); field.Min != nil && number < *field.Min || field.Max != nil && number > *field.Max {
				issues = append(issues, QualityRange+":"+name)
			}
		}
	}
	sort.Strings(issues)
	return issues
}

// markThingQuality 将物模型不匹配情况写入消息标签并计入指标，消息本身仍继续转发。
func (e *Engine) markThingQuality(product model.Product, msg *model.StandardMessage) {
	issues := thingModelIssues(product.ThingModel, msg)
	if len(issues) == 0 {
		return
	}
	if msg.Tags == nil {
		msg.Tags = map[string]string{}
	}
	tag := strings.Join(issues, ",")
	if len(tag) > maxQualityTag {
		if cut := strings.LastIndexByte(tag[:maxQualityTag], ','); cut > 0 {
			tag = tag[:cut]
		} else {
			tag = tag[:maxQualityTag]
		}
	}
	msg.Tags[QualityTag] = tag
	if e.Metrics == nil {
		return
	}
	for _, issue := range issues {
		reason, _, _ := strings.Cut(issue, ":")
		e.Metrics.Inc(metrics.Series("parse_quality_total", "reason", reason))
	}
}

func thingValueMatches(dataType string, value any) bool {
	switch dataType {
	case "number":
		_, ok := exprNumber(value)
		return ok
	case "integer":
		n, ok := exprNumber(value)
		return ok && n == math.Trunc(n)
	case "string":
		_, ok := value.(string)
		return ok
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "object":
		_, ok := value.(map[string]any)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	}
	return true
}
