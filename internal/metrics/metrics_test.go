package metrics

import (
	"strings"
	"testing"
)

func TestLabeledSeriesAndHistogramExposition(t *testing.T) {
	r := New()
	r.Inc(Series("ai_run_total", "workflow", "alarm-handler", "status", "SUCCEEDED"))
	r.Add(Series("ai_run_total", "workflow", `odd"name`, "status", "FAILED"), 2)
	r.Observe(Series("ai_run_duration_seconds", "workflow", "alarm-handler"), 3)
	r.Observe(Series("ai_run_duration_seconds", "workflow", "alarm-handler"), 700)
	out := r.Prometheus()
	if strings.Count(out, "# TYPE ai_run_total counter\n") != 1 || strings.Count(out, "# TYPE ai_run_duration_seconds histogram\n") != 1 {
		t.Fatalf("each metric needs exactly one TYPE line:\n%s", out)
	}
	for _, line := range []string{
		`ai_run_total{workflow="alarm-handler",status="SUCCEEDED"} 1`,
		`ai_run_total{workflow="odd\"name",status="FAILED"} 2`,
		`ai_run_duration_seconds_bucket{workflow="alarm-handler",le="2"} 0`,
		`ai_run_duration_seconds_bucket{workflow="alarm-handler",le="5"} 1`,
		`ai_run_duration_seconds_bucket{workflow="alarm-handler",le="600"} 1`,
		`ai_run_duration_seconds_bucket{workflow="alarm-handler",le="+Inf"} 2`,
		`ai_run_duration_seconds_sum{workflow="alarm-handler"} 703`,
		`ai_run_duration_seconds_count{workflow="alarm-handler"} 2`,
		"parse_success_total 0",
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("missing %q in\n%s", line, out)
		}
	}
}

func TestPrometheusGroupsMetricFamiliesWithoutInterleaving(t *testing.T) {
	r := New()
	r.Inc("foo")
	r.Inc("foo_bar")
	r.Inc(Series("foo", "k", "v"))
	r.Observe("lat", 1)
	r.Observe("lat_bar", 2)
	r.Observe(Series("lat", "k", "v"), 3)
	out := r.Prometheus()

	assertContiguous := func(first, second, third string) {
		t.Helper()
		i1, i2, i3 := strings.Index(out, first), strings.Index(out, second), strings.Index(out, third)
		if i1 < 0 || i2 < 0 || i3 < 0 || !(i1 < i2 && i2 < i3) {
			t.Fatalf("interleaved metric families (%d, %d, %d):\n%s", i1, i2, i3, out)
		}
	}
	assertContiguous("# TYPE foo counter\nfoo 1\n", `foo{k="v"} 1`+"\n", "# TYPE foo_bar counter\nfoo_bar 1\n")
	assertContiguous("# TYPE lat histogram\nlat_bucket{le=\"1\"}", `lat_count{k="v"} 1`+"\n", "# TYPE lat_bar histogram\n")
}
