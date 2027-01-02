package httpapi

import (
	"encoding/csv"
	"errors"
	"fmt"
	"iot-platform/internal/devicescope"
	"net/http"
	"strconv"
	"strings"
	"time"

	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

const (
	alarmStatisticsPath = "/api/v1/alarms/statistics/disposition"
	alarmAIQualityPath  = "/api/v1/alarms/statistics/ai-analysis"
	alarmExportPath     = "/api/v1/alarms/export"
	alarmMonthlyPath    = "/api/v1/alarms/reports/monthly"
	// alarmExportFlushRows 控制导出时每隔多少行向客户端刷写一次缓冲。
	alarmExportFlushRows = 500
)

func (s *Server) alarmDispositionRoutes() {
	s.router.POST("/api/v1/alarms/:id/disposition", s.authorize("operator"), s.endpoint(s.verifyAlarm, "id"))
	s.router.GET(alarmStatisticsPath, s.authorize("viewer"), s.endpoint(s.alarmStatistics))
	if s.plugins.Enabled("ai-diagnosis") {
		s.router.GET(alarmAIQualityPath, s.authorize("viewer"), s.endpoint(s.alarmAIQuality))
	}
	s.router.GET(alarmExportPath, s.authorize("viewer"), s.endpoint(s.exportAlarms))
	s.router.GET(alarmMonthlyPath, s.authorize("viewer"), s.endpoint(s.alarmMonthlyReport))
}

func normalizeAlarmDisposition(d model.AlarmDisposition) (model.AlarmDisposition, string) {
	d.Result = strings.ToUpper(strings.TrimSpace(d.Result))
	d.Notes = strings.TrimSpace(d.Notes)
	d.RootCauseCategory = model.NormalizeRootCauseCategory(d.RootCauseCategory)
	d.RootCauseDetail = strings.TrimSpace(d.RootCauseDetail)
	switch {
	case !model.ValidDispositionResult(d.Result):
		return d, "请选择核实结论：真实火警、误报、测试、检修或设备故障"
	case len([]rune(d.Notes)) > 2000:
		return d, "处置说明不超过 2000 字"
	case len([]rune(d.RootCauseCategory)) > 64:
		return d, "真实根因分类不超过 64 字"
	case len([]rune(d.RootCauseDetail)) > 1000:
		return d, "真实根因详情不超过 1000 字"
	}
	return d, ""
}

func (s *Server) verifyAlarm(w http.ResponseWriter, r *http.Request) {
	var in struct {
		model.AlarmDisposition
		DispatchID *string `json:"dispatchId"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	disp, msg := normalizeAlarmDisposition(in.AlarmDisposition)
	if msg != "" {
		problem(w, 422, msg)
		return
	}
	a, err := s.engine.VerifyAlarm(r.Context(), claims(r).TenantID, r.PathValue("id"), disp, in.DispatchID, claims(r).Username)
	switch {
	case errors.Is(err, devicescope.ErrDenied):
		scopeDenied(w, r, "无权处置该设备的告警")
	case errors.Is(err, model.ErrNotFound):
		problem(w, 404, "告警不存在")
	case err != nil:
		problem(w, 422, err.Error())
	default:
		if key, ok := requestAPIKeyRecord(r.Context()); ok {
			s.audit(r, "openapi.alarm.disposition", "alarm", a.ID, map[string]any{"result": disp.Result, "apiKeyId": key.ID})
		}
		write(w, 200, a)
	}
}

// reportFilter 筛选在 [start, end) 内触发的告警，设备范围由仓储按请求上下文自动过滤。
func reportFilter(r *http.Request) ports.AlarmFilter {
	q := r.URL.Query()
	end := time.Now().UnixMilli()
	if v, err := strconv.ParseInt(q.Get("end"), 10, 64); err == nil && v > 0 {
		end = v
	}
	start := end - 30*24*time.Hour.Milliseconds()
	if v, err := strconv.ParseInt(q.Get("start"), 10, 64); err == nil && v > 0 {
		start = v
	}
	return ports.AlarmFilter{
		TenantID:          claims(r).TenantID,
		Status:            q.Get("status"),
		Level:             q.Get("level"),
		AlarmType:         strings.TrimSpace(q.Get("alarmType")),
		RootCauseCategory: strings.TrimSpace(q.Get("rootCauseCategory")),
		DeviceID:          q.Get("deviceId"),
		Start:             start,
		End:               end,
	}
}

// alarmStatistics 统计核实结论、误报率、高频误报设备以及确认/核实耗时，
// 由存储层对全部匹配告警聚合计算。
func (s *Server) alarmStatistics(w http.ResponseWriter, r *http.Request) {
	stats, err := s.engine.Repo.AlarmDispositionStats(r.Context(), reportFilter(r))
	if err != nil {
		s.fail(w, r, err, "读取告警失败")
		return
	}
	write(w, 200, stats)
}

// alarmAIQuality 在请求方设备范围内对比已核实告警的 AI 风险等级与人工核实结论。
func (s *Server) alarmAIQuality(w http.ResponseWriter, r *http.Request) {
	outcomes, err := s.engine.Repo.AIAnalysisOutcomes(r.Context(), reportFilter(r), strings.TrimSpace(r.URL.Query().Get("promptVersion")))
	if err != nil {
		s.fail(w, r, err, "读取研判统计失败")
		return
	}
	write(w, 200, map[string]any{"stats": model.SummarizeAIAnalysis(outcomes), "outcomes": outcomes})
}

// exportAlarms 将时段内告警流式导出为带 BOM 的 UTF-8 CSV，确保表格软件正确识别中文。
// 写出首行后若发生错误则主动中止响应，让客户端明确感知失败而非拿到被静默截断的文件。
func (s *Server) exportAlarms(w http.ResponseWriter, r *http.Request) {
	filter := reportFilter(r)
	filter.Summary = true
	at := func(ms int64) string {
		if ms <= 0 {
			return ""
		}
		return time.UnixMilli(ms).In(time.FixedZone("CST", 8*3600)).Format("2006-01-02 15:04:05")
	}
	var out *csv.Writer
	rows := 0
	start := func() {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="alarms-%s.csv"`, time.Now().Format("20060102-150405")))
		_, _ = w.Write([]byte("\ufeff"))
		out = csv.NewWriter(w)
		_ = out.Write([]string{"告警编号", "设备编号", "设备名称", "告警类型", "等级", "状态", "内容", "部件位置", "首次发生", "最后发生", "触发次数", "确认时间", "恢复时间", "关闭时间", "核实结论", "真实根因分类", "真实根因详情", "核实人", "核实时间", "到场时间", "处置说明"})
	}
	err := s.engine.Repo.EachAlarm(r.Context(), filter, func(a model.Alarm) error {
		if out == nil {
			start()
		}
		result, rcCat, rcDetail, handler, verifiedAt, arrived, notes := "", "", "", "", "", "", ""
		if d := a.Disposition; d != nil {
			result, rcCat, rcDetail, handler, verifiedAt, arrived, notes = model.DispositionName(d.Result), d.RootCauseCategory, d.RootCauseDetail, d.Handler, at(d.VerifiedAt), at(d.ArrivedAt), d.Notes
		}
		status := model.AlarmStatusName(a.Status)
		rows++
		if err := out.Write([]string{a.ID, a.DeviceID, a.DeviceName, a.AlarmType, a.AlarmLevel, status, a.Content, a.ComponentLocation, at(a.FirstTriggeredAt), at(a.LastTriggeredAt), strconv.Itoa(a.TriggerCount), at(a.AckedAt), at(a.RecoveredAt), at(a.ClosedAt), result, rcCat, rcDetail, handler, verifiedAt, arrived, notes}); err != nil {
			return err
		}
		if rows%alarmExportFlushRows == 0 {
			out.Flush()
			return out.Error()
		}
		return nil
	})
	if err != nil {
		s.log.ErrorContext(r.Context(), "alarm export failed", "rows", rows, "error", err)
		if out == nil {
			s.fail(w, r, err, "读取告警失败")
			return
		}
		panic(http.ErrAbortHandler)
	}
	if out == nil {
		start()
	}
	out.Flush()
	s.audit(r, "alarm.export", "alarm", "", map[string]any{"rows": rows})
}

// alarmMonthlyReport 在请求方设备范围内生成 ?month=YYYY-MM（默认北京时间上月）的 PDF 月报。
func (s *Server) alarmMonthlyReport(w http.ResponseWriter, r *http.Request) {
	now := time.Now().In(model.ReportZone)
	month := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, model.ReportZone).AddDate(0, -1, 0)
	if v := r.URL.Query().Get("month"); v != "" {
		parsed, err := time.ParseInLocation("2006-01", v, model.ReportZone)
		if err != nil || parsed.After(now) || parsed.Year() < 2000 {
			problem(w, http.StatusUnprocessableEntity, "月份格式为 YYYY-MM，且不能晚于本月")
			return
		}
		month = parsed
	}
	report, err := s.engine.AlarmMonthlyReport(r.Context(), claims(r).TenantID, month)
	if err != nil {
		s.log.ErrorContext(r.Context(), "alarm monthly report failed", "error", err)
		s.fail(w, r, err, "读取告警失败")
		return
	}
	pdf, err := core.RenderAlarmMonthlyPDF(report)
	if err != nil {
		s.fail(w, r, err, "生成月报失败")
		return
	}
	w.Header().Set("Content-Type", "application/pdf")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="alarm-report-%s.pdf"`, report.Month))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(pdf)
	s.audit(r, "alarm.monthly-report", "alarm", "", map[string]any{"month": report.Month, "alarms": report.Stats.Total})
}
