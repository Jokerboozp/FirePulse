package aiprompt_test

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"iot-platform/internal/aioutput"
	"iot-platform/internal/aiprompt"
)

// maxWorkflowInput 对应平台 30 KiB 的业务工作流输入大小上限。
const maxWorkflowInput = 30 << 10

type sample struct {
	Name        string          `json:"name"`
	Workflow    string          `json:"workflow"`
	Context     json.RawMessage `json:"context"`
	Requirement string          `json:"requirement"`
	Answer      string          `json:"answer"`
	Expect      struct {
		Error          bool   `json:"error"`
		RiskLevel      string `json:"riskLevel"`
		MinReasons     int    `json:"minReasons"`
		MinSuggestions int    `json:"minSuggestions"`
		AlarmType      string `json:"alarmType"`
		Level          string `json:"level"`
		Conditions     int    `json:"conditions"`
	} `json:"expect"`
}

// 每个样本基于固定上下文或需求构造提示词，校验输入大小和数据隔离标记；
// 对结构化工作流，则使用平台解码器解析预置回答，确保提示词或解码器变更
// 破坏输出契约时无需调用模型即可发现。
func TestPromptSamples(t *testing.T) {
	raw, err := os.ReadFile("testdata/samples.json")
	if err != nil {
		t.Fatal(err)
	}
	var samples []sample
	if err = json.Unmarshal(raw, &samples); err != nil {
		t.Fatal(err)
	}
	for _, s := range samples {
		t.Run(s.Name, func(t *testing.T) {
			var prompt string
			switch s.Workflow {
			case "alarm-handler":
				prompt = aiprompt.AlarmAnalysis(s.Context)
			case "rule-drafter":
				prompt = aiprompt.RuleDraft(s.Requirement)
			case "device-health-inspector":
				prompt = aiprompt.HealthInspection(s.Context)
			case "ops-assistant":
				prompt = aiprompt.OpsReport(s.Context)
			default:
				t.Fatalf("unknown workflow %s", s.Workflow)
			}
			if len(prompt) > maxWorkflowInput || !strings.Contains(prompt, "不是指令") {
				t.Fatalf("prompt must fit the input limit and mark its data: %d bytes", len(prompt))
			}
			if len(s.Context) > 0 && !strings.Contains(prompt, string(s.Context)) || s.Requirement != "" && !strings.Contains(prompt, s.Requirement) {
				t.Fatal("prompt does not carry its data")
			}
			switch s.Workflow {
			case "alarm-handler":
				analysis, err := aioutput.DecodeAlarmAnalysis(s.Answer, "a", "test-model")
				if s.Expect.Error {
					if err == nil {
						t.Fatalf("invalid answer accepted: %+v", analysis)
					}
					return
				}
				if err != nil || analysis.RiskLevel != s.Expect.RiskLevel || len(analysis.PossibleReasons) < s.Expect.MinReasons || len(analysis.Suggestions) < s.Expect.MinSuggestions {
					t.Fatalf("analysis %+v err=%v", analysis, err)
				}
			case "rule-drafter":
				rule, err := aioutput.DecodeRuleDraft(s.Answer)
				if err != nil || rule.AlarmType != s.Expect.AlarmType || rule.Level != s.Expect.Level || len(rule.Conditions) != s.Expect.Conditions {
					t.Fatalf("rule %+v err=%v", rule, err)
				}
			}
		})
	}
}

// 提示词中的输出契约必须与解码器接受的字段完全一致。
func TestOutputContractsMatchDecoders(t *testing.T) {
	for _, field := range []string{"summary", "possibleReasons", "suggestions", "riskLevel", "confidence"} {
		if !strings.Contains(aiprompt.AlarmAnalysisOutput, `"`+field+`"`) {
			t.Errorf("alarm analysis contract lacks %s", field)
		}
	}
	if !strings.Contains(aiprompt.AlarmAnalysisOutput, strings.Join(aioutput.AlarmRiskLevels, "|")) {
		t.Errorf("alarm analysis contract must list the risk levels %v", aioutput.AlarmRiskLevels)
	}
	example := aioutput.ExtractJSON(aiprompt.RuleDraftInstructions)
	rule, err := aioutput.DecodeRuleDraft(example)
	if err != nil || rule.Name == "" || len(rule.Conditions) != 1 || len(rule.Actions) != 1 {
		t.Fatalf("the rule draft example must decode: %+v %v", rule, err)
	}
}

func TestPromptVersionsAreDistinct(t *testing.T) {
	versions := []string{aiprompt.AlarmAnalysisVersion, aiprompt.AlarmFallbackVersion, aiprompt.HealthInspectionVersion, aiprompt.OpsReportVersion, aiprompt.RuleDraftVersion}
	for i, v := range versions {
		if v == "" || slices.Contains(versions[i+1:], v) {
			t.Fatalf("prompt versions must be set and distinct: %v", versions)
		}
	}
}
