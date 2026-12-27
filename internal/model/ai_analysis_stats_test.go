package model

import "testing"

func TestSummarizeAIAnalysis(t *testing.T) {
	stats := SummarizeAIAnalysis([]AIAnalysisOutcome{
		{RiskLevel: "", Result: DispositionFalseAlarm, Count: 4},
		{RiskLevel: "HIGH", Result: DispositionRealFire, PromptVersion: "v2", Count: 3, TopCategory: "REAL_FIRE", VerifiedCategory: "REAL_FIRE", FalsePrediction: "no"},
		{RiskLevel: "HIGH", Result: DispositionFalseAlarm, PromptVersion: "v2", Count: 1},
		{RiskLevel: "MEDIUM", Result: DispositionTest, PromptVersion: "v1", Count: 2},
		{RiskLevel: "LOW", Result: DispositionFalseAlarm, PromptVersion: "v1", Count: 5, TopCategory: "POWER_FAULT", VerifiedCategory: "SENSOR_POLLUTION", FalsePrediction: "no"},
		{RiskLevel: "INFO", Result: DispositionRealFire, PromptVersion: "v1", Count: 1},
	})
	if stats.TopComparable != 8 || stats.TopHits != 3 || stats.FalseComparable != 8 || stats.FalseCorrect != 3 {
		t.Fatalf("feedback: %+v", stats)
	}
	if stats.Verified != 16 || stats.Analyzed != 12 || stats.Comparable != 10 || stats.Agreement != 8 || stats.MissedFires != 1 || stats.AgreementRate != 0.8 {
		t.Fatalf("stats %+v", stats)
	}
	if stats.Matrix["HIGH"][DispositionFalseAlarm] != 1 || stats.ByPromptVersion["v1"] != 8 {
		t.Fatalf("matrix %+v versions %+v", stats.Matrix, stats.ByPromptVersion)
	}
	if empty := SummarizeAIAnalysis(nil); empty.AgreementRate != 0 || empty.Matrix == nil {
		t.Fatalf("empty %+v", empty)
	}
}

func TestSummarizeAlarmsIgnoresZeroVerifiedAt(t *testing.T) {
	stats := SummarizeAlarms([]Alarm{
		{ID: "a1", DeviceID: "d1", FirstTriggeredAt: 0, Disposition: &AlarmDisposition{Result: DispositionFalseAlarm, VerifiedAt: 0}},
		{ID: "a2", DeviceID: "d1", FirstTriggeredAt: 1000, Disposition: &AlarmDisposition{Result: DispositionRealFire, VerifiedAt: 6000}},
	})
	if stats.Verified != 2 {
		t.Fatalf("verified=%d, want 2", stats.Verified)
	}
	if stats.Verify.Count != 1 || stats.Verify.AvgMs != 5000 || stats.Verify.P90Ms != 5000 {
		t.Fatalf("zero verifiedAt polluted duration stats: %+v", stats.Verify)
	}
}
