package model

import (
	"slices"
	"strings"
)

var rootCauseCategoryAliases = map[string]string{
	"施工扬尘":  "CONSTRUCTION_DUST",
	"传感器污染": "SENSOR_POLLUTION",
	"管网微漏":  "PIPE_MICRO_LEAK",
	"电源故障":  "POWER_FAULT",
	"设备老化":  "EQUIPMENT_AGING",
	"真实火情":  "REAL_FIRE",
	"真实火警":  "REAL_FIRE",
	"其他":    "OTHER",
}

// NormalizeRootCauseCategory 将常见中文根因标签映射为规范的大写枚举键，同时保留规范键与自定义值。
func NormalizeRootCauseCategory(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if canonical, ok := rootCauseCategoryAliases[trimmed]; ok {
		return canonical
	}
	upper := strings.ToUpper(trimmed)
	for _, canonical := range rootCauseCategoryAliases {
		if upper == canonical {
			return canonical
		}
	}
	return trimmed
}

// AIAnalysisOutcome 统计在某一 AI 风险等级、核实结果与提示词版本组合下的已核实告警数。
type AIAnalysisOutcome struct {
	TopCategory      string `json:"topCategory,omitempty"`
	VerifiedCategory string `json:"verifiedCategory,omitempty"`
	FalsePrediction  string `json:"falsePrediction,omitempty"`
	RiskLevel        string `json:"riskLevel"`
	Result           string `json:"result"`
	PromptVersion    string `json:"promptVersion"`
	Count            int    `json:"count"`
}

// AIAnalysisStats 对比 AI 风险等级与现场核实结果。
//
// 当 CRITICAL 或 HIGH 风险对应真实火警，或 LOW、INFO 风险对应非火警时，视为研判与核实一致。
// MEDIUM 属于刻意保留的中间判断，不计入一致率。MissedFires 表示被评为 LOW 或 INFO 的真实火警，是代价最高的漏判。
type AIAnalysisStats struct {
	TopComparable   int                       `json:"topComparable"`
	TopHits         int                       `json:"topHits"`
	FalseComparable int                       `json:"falseComparable"`
	FalseCorrect    int                       `json:"falseCorrect"`
	Verified        int                       `json:"verified"`
	Analyzed        int                       `json:"analyzed"`
	Matrix          map[string]map[string]int `json:"matrix"`
	ByPromptVersion map[string]int            `json:"byPromptVersion"`
	Agreement       int                       `json:"agreement"`
	Comparable      int                       `json:"comparable"`
	AgreementRate   float64                   `json:"agreementRate"`
	MissedFires     int                       `json:"missedFires"`
}

var (
	aiHighRisk = []string{"CRITICAL", "HIGH"}
	aiLowRisk  = []string{"LOW", "INFO"}
)

// SummarizeAIAnalysis 根据各组合计数汇总统计指标；未经 AI 研判的已核实告警其 RiskLevel 为空。
func SummarizeAIAnalysis(outcomes []AIAnalysisOutcome) AIAnalysisStats {
	out := AIAnalysisStats{Matrix: map[string]map[string]int{}, ByPromptVersion: map[string]int{}}
	for _, o := range outcomes {
		out.Verified += o.Count
		if o.RiskLevel == "" {
			continue
		}
		out.Analyzed += o.Count
		topCat := NormalizeRootCauseCategory(o.TopCategory)
		verifiedCat := NormalizeRootCauseCategory(o.VerifiedCategory)
		if topCat != "" && verifiedCat != "" {
			out.TopComparable += o.Count
			if topCat == verifiedCat {
				out.TopHits += o.Count
			}
		}
		if (o.FalsePrediction == "yes" || o.FalsePrediction == "no") && o.Result != DispositionTest && o.Result != DispositionMaintenance {
			out.FalseComparable += o.Count
			if (o.FalsePrediction == "yes") == (o.Result == DispositionFalseAlarm) {
				out.FalseCorrect += o.Count
			}
		}
		if out.Matrix[o.RiskLevel] == nil {
			out.Matrix[o.RiskLevel] = map[string]int{}
		}
		out.Matrix[o.RiskLevel][o.Result] += o.Count
		out.ByPromptVersion[o.PromptVersion] += o.Count
		high, low := slices.Contains(aiHighRisk, o.RiskLevel), slices.Contains(aiLowRisk, o.RiskLevel)
		if !high && !low {
			continue
		}
		out.Comparable += o.Count
		fire := o.Result == DispositionRealFire
		if high == fire {
			out.Agreement += o.Count
		}
		if low && fire {
			out.MissedFires += o.Count
		}
	}
	if out.Comparable > 0 {
		out.AgreementRate = float64(out.Agreement) / float64(out.Comparable)
	}
	return out
}
