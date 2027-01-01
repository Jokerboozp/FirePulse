package metrics

import (
	"fmt"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Registry struct {
	info       string
	mu         sync.RWMutex
	counters   map[string]uint64
	gauges     map[string]float64
	rates      map[string]*rate
	histograms map[string]*histogram
}

// histogramBuckets 是默认直方图分桶上界（秒），适用于耗时秒级至分钟级的 AI 运行。
var histogramBuckets = []float64{1, 2, 5, 10, 20, 30, 60, 120, 300, 600}

// RequestBuckets 适用于毫秒级响应的 HTTP 请求耗时统计。
var RequestBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type histogram struct {
	bounds []float64
	counts []uint64
	sum    float64
	count  uint64
}

// Series 构造带标签的指标序列名（例如 ai_run_total{workflow="x",status="y"}），
// 可直接传入 Inc 和 Add。
func Series(name string, labels ...string) string {
	if len(labels) < 2 {
		return name
	}
	q := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", "")
	parts := make([]string, 0, len(labels)/2)
	for i := 0; i+1 < len(labels); i += 2 {
		parts = append(parts, labels[i]+`="`+q.Replace(labels[i+1])+`"`)
	}
	return name + "{" + strings.Join(parts, ",") + "}"
}

// Observe 将耗时观测值（秒）记录到直方图序列 name 中，name 可带 Series 生成的标签。
func (r *Registry) Observe(name string, value float64) {
	r.ObserveIn(name, histogramBuckets, value)
}

// ObserveIn 按指定分桶边界记录直方图观测值；同一指标名应始终使用一致的分桶边界。
func (r *Registry) ObserveIn(name string, bounds []float64, value float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.histograms == nil {
		r.histograms = map[string]*histogram{}
	}
	h := r.histograms[name]
	if h == nil {
		h = &histogram{bounds: bounds, counts: make([]uint64, len(bounds))}
		r.histograms[name] = h
	}
	for i, bound := range h.bounds {
		if value <= bound {
			h.counts[i]++
		}
	}
	h.sum += value
	h.count++
}

// splitSeries 将指标序列拆分为基础指标名和标签列表。
func splitSeries(series string) (string, string) {
	if i := strings.IndexByte(series, '{'); i > 0 && strings.HasSuffix(series, "}") {
		return series[:i], series[i+1 : len(series)-1]
	}
	return series, ""
}

func sortSeries(names []string) {
	sort.Slice(names, func(i, j int) bool {
		bi, li := splitSeries(names[i])
		bj, lj := splitSeries(names[j])
		if bi != bj {
			return bi < bj
		}
		return li < lj
	})
}

// writeSamples 按指标名分组输出样本，每个指标名仅输出一行 TYPE 声明。
func writeSamples[T any](b *strings.Builder, kind string, values map[string]T, format func(T) string) {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sortSeries(names)
	typed := map[string]bool{}
	for _, series := range names {
		base, _ := splitSeries(series)
		if !typed[base] {
			typed[base] = true
			fmt.Fprintf(b, "# TYPE %s %s\n", base, kind)
		}
		fmt.Fprintf(b, "%s %s\n", series, format(values[series]))
	}
}

type rate struct {
	count, last uint64
	at          time.Time
	value       float64
}

// New 返回指标注册表，并将告警规则关注的计数器预初始化为 0：
// 若序列在首次事件发生时才出现，increase() 会漏掉首次增量从而导致首条失败不触发告警。
func New() *Registry {
	counters := map[string]uint64{}
	for _, name := range []string{"raw_archive_success_total", "raw_archive_failed_total", "raw_publish_failed_total", "parse_failed_total", "parse_success_total", "alarm_trigger_total", "ai_analysis_success_total", "ai_analysis_failed_total", "ai_analysis_timeout_total", "mqtt_archive_receipt_total", "mqtt_queue_receipt_total", "dlq_published_total", "retention_failed_total", "retention_deleted_total", "notification_sent_total", "notification_failed_total", "event_publish_failed_total", "audit_write_failed_total", "partition_maintenance_failed_total", "parsed_mqtt_publish_failed_total", "consumer_retry_total", "retention_partitions_dropped_total"} {
		counters[name] = 0
	}
	gauges := map[string]float64{"raw_publish_stalled": 0, "mqtt_subscription_count": 0}
	return &Registry{counters: counters, gauges: gauges, rates: map[string]*rate{"mqtt_ingest_qps": {at: time.Now()}}}
}
func (r *Registry) Inc(name string) {
	r.mu.Lock()
	if v, ok := r.rates[name]; ok {
		v.count++
	} else {
		r.counters[name]++
	}
	r.mu.Unlock()
}

// SetProcessInfo 暴露 process_info{role,instance,version} 1，
// 便于在不引入设备级标签的前提下按实例归属抓取指标。
func (r *Registry) SetProcessInfo(role, instance, version string) {
	q := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", "")
	r.mu.Lock()
	r.info = fmt.Sprintf("# TYPE process_info gauge\nprocess_info{role=\"%s\",instance=\"%s\",version=\"%s\"} 1\n", q.Replace(role), q.Replace(instance), q.Replace(version))
	r.mu.Unlock()
}
func (r *Registry) Add(name string, v uint64)  { r.mu.Lock(); r.counters[name] += v; r.mu.Unlock() }
func (r *Registry) Set(name string, v float64) { r.mu.Lock(); r.gauges[name] = v; r.mu.Unlock() }
func (r *Registry) Prometheus() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	b.WriteString(r.info)
	writeSamples(&b, "counter", r.counters, func(v uint64) string { return strconv.FormatUint(v, 10) })
	writeSamples(&b, "gauge", r.gauges, func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) })
	r.writeHistograms(&b)
	now := time.Now()
	for name, value := range r.rates {
		if elapsed := now.Sub(value.at).Seconds(); elapsed > 0 {
			value.value = float64(value.count-value.last) / elapsed
			value.last = value.count
			value.at = now
		}
		fmt.Fprintf(&b, "# TYPE %s gauge\n%s %g\n", name, name, value.value)
	}
	// 进程运行时指标便于观测单实例资源占用。
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	fmt.Fprintf(&b, "# TYPE go_goroutines gauge\ngo_goroutines %d\n", runtime.NumGoroutine())
	fmt.Fprintf(&b, "# TYPE go_memstats_heap_inuse_bytes gauge\ngo_memstats_heap_inuse_bytes %d\n", mem.HeapInuse)
	fmt.Fprintf(&b, "# TYPE go_memstats_sys_bytes gauge\ngo_memstats_sys_bytes %d\n", mem.Sys)
	return b.String()
}

func (r *Registry) writeHistograms(b *strings.Builder) {
	names := make([]string, 0, len(r.histograms))
	for name := range r.histograms {
		names = append(names, name)
	}
	sortSeries(names)
	typed := map[string]bool{}
	for _, series := range names {
		base, labels := splitSeries(series)
		if !typed[base] {
			typed[base] = true
			fmt.Fprintf(b, "# TYPE %s histogram\n", base)
		}
		prefix := ""
		if labels != "" {
			prefix = labels + ","
		}
		h := r.histograms[series]
		for i, bound := range h.bounds {
			fmt.Fprintf(b, "%s_bucket{%sle=\"%g\"} %d\n", base, prefix, bound, h.counts[i])
		}
		fmt.Fprintf(b, "%s_bucket{%sle=\"+Inf\"} %d\n", base, prefix, h.count)
		suffix := ""
		if labels != "" {
			suffix = "{" + labels + "}"
		}
		fmt.Fprintf(b, "%s_sum%s %g\n%s_count%s %d\n", base, suffix, h.sum, base, suffix, h.count)
	}
}
