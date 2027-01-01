package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/redis/go-redis/v9"
	"iot-platform/internal/aiworkflow"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/logkey"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

const (
	aiAnalysisEstimateDefault = 45 * time.Second
	// 运行中任务按此间隔持久化进度；超过 aiAnalysisStaleAfter 未刷新即视为执行进程已停止。
	aiAnalysisHeartbeat  = 2 * time.Second
	aiAnalysisStaleAfter = 30 * time.Second
)

// 手动研判任务的进度与结果保存在仓储中：服务重启后仍可读取，多个 API 副本看到同一任务；
// 执行仍在发起任务的进程内进行，心跳停止的任务标记为中断。

// startAIAnalysisJob 启动或复用告警当前运行中的研判任务。
// 知识范围在离开请求前按调用方角色确定，不同知识范围各自独立运行与轮询。
func (s *Server) startAIAnalysisJob(ctx context.Context, tenantID, alarmID, actor, knowledgeScope string, identity ports.AIRunIdentity) (model.AlarmAnalysisJob, error) {
	if existing, found, err := s.loadAIAnalysisJob(ctx, tenantID, alarmID, knowledgeScope); err != nil || found && existing.Status == "running" {
		return existing, err
	}
	if reason := s.modelUnavailableReason(); reason != "" {
		return model.AlarmAnalysisJob{}, errors.New(reason)
	}
	now := time.Now().UnixMilli()
	job := model.AlarmAnalysisJob{DeviceAudience: devicescope.Audience(ctx),
		ID:                   "ai_job_" + randomHex(10),
		TenantID:             tenantID,
		AlarmID:              alarmID,
		KnowledgeScope:       knowledgeScope,
		Actor:                actor,
		Status:               "running",
		Stage:                "preparing",
		Message:              "正在准备告警上下文",
		Progress:             8,
		EstimatedRemainingMs: s.analysisRuns.get(),
		StartedAt:            now,
		UpdatedAt:            now,
	}
	key, _ := ctx.Value(autoDiagnosisKey{}).(string)
	var release func()
	if key != "" {
		sem := s.autoDiagSemaphore()
		select {
		case sem <- struct{}{}:
			release = func() { <-sem }
		default:
			return model.AlarmAnalysisJob{}, errAutoDiagnosisBusy
		}
	}
	created, err := s.engine.Repo.CreateAlarmAnalysisJob(ctx, job)
	if err != nil {
		if release != nil {
			release()
		}
		return job, err
	}
	if !created {
		if release != nil {
			release()
		}
		// 另一个请求或副本已抢先启动同一研判任务。
		existing, found, loadErr := s.loadAIAnalysisJob(ctx, tenantID, alarmID, knowledgeScope)
		if loadErr == nil && !found {
			loadErr = errors.New("AI 研判任务创建冲突，请稍后重试")
		}
		return existing, loadErr
	}
	go s.runAIAnalysisJob(job, identity, key, release)
	return job, nil
}

// loadAIAnalysisJob 返回指定告警与知识范围的最新任务；心跳已停止的运行中任务会标记为中断，避免永久卡在运行态。
func (s *Server) loadAIAnalysisJob(ctx context.Context, tenantID, alarmID, knowledgeScope string) (model.AlarmAnalysisJob, bool, error) {
	return loadProgressJob(
		func() (model.AlarmAnalysisJob, error) {
			return s.engine.Repo.LatestAlarmAnalysisJob(ctx, tenantID, alarmID, knowledgeScope)
		},
		func(job model.AlarmAnalysisJob) bool {
			return job.Status == "running" && time.Since(time.UnixMilli(job.UpdatedAt)) > aiAnalysisStaleAfter
		},
		func(job model.AlarmAnalysisJob, now int64) error {
			job.Status, job.Stage, job.Progress, job.EstimatedRemainingMs = "failed", "failed", 100, 0
			job.Message, job.Error = "AI 研判已中断", "执行任务的服务已重启或失联，请重新发起研判"
			job.UpdatedAt, job.FinishedAt = now, now
			_, err := s.engine.Repo.UpdateRunningAlarmAnalysisJob(ctx, job)
			return err
		},
	)
}

func (s *Server) runAIAnalysisJob(job model.AlarmAnalysisJob, identity ports.AIRunIdentity, key string, release func()) {
	if release != nil {
		defer release()
	}
	runTrackedAIJob(
		s,
		job.StartedAt,
		identity,
		aiAnalysisHeartbeat,
		s.analysisRuns,
		"正在准备告警上下文",
		"正在调用 AI 模型",
		func(ctx context.Context) (model.AIAnalysis, error) {
			if key == "" {
				ctx = aiworkflow.WithManualReview(ctx)
			}
			return s.ai.AnalyzeAlarm(ctx, job.TenantID, job.AlarmID, job.KnowledgeScope != model.AIAnalysisScopeNone)
		},
		func(stage, message string, progress int, remainingMs, updatedAt int64) bool {
			job.Stage, job.Message, job.Progress, job.EstimatedRemainingMs, job.UpdatedAt = stage, message, progress, remainingMs, updatedAt
			return s.storeRunningAIAnalysisJob(job)
		},
		func(analysis model.AIAnalysis, err error) {
			if key != "" && (err != nil || analysis.Status == "failed") {
				if s.DiagnosisCache != nil {
					s.undoSharedDiagnosis(key, "", job.AlarmID)
				} else {
					s.autoDiagMu.Lock()
					if s.autoDiagStorm[key].alarmID == job.AlarmID {
						delete(s.autoDiagStorm, key)
					}
					s.autoDiagMu.Unlock()
				}
			}
			s.finishAIAnalysisJob(job, analysis, err, key != "")
		},
	)
}

// storeRunningAIAnalysisJob 保存进度心跳；短暂存储异常不中断任务，仅在任务已被标记中断时停止上报。
func (s *Server) storeRunningAIAnalysisJob(job model.AlarmAnalysisJob) bool {
	return storeProgressHeartbeat(s.log, "save alarm analysis progress failed", job.TenantID, job.ID, "alarm", job.AlarmID, func(ctx context.Context) (bool, error) {
		return s.engine.Repo.UpdateRunningAlarmAnalysisJob(ctx, job)
	})
}

func loadProgressJob[J any](
	load func() (J, error),
	isStale func(J) bool,
	markInterrupted func(J, int64) error,
) (J, bool, error) {
	job, err := load()
	if errors.Is(err, model.ErrNotFound) {
		return job, false, nil
	}
	if err != nil {
		return job, false, err
	}
	if isStale(job) {
		if err = markInterrupted(job, time.Now().UnixMilli()); err != nil {
			return job, true, err
		}
		// 并发写入方可能已先完成任务，重新读取已持久化的状态。
		if job, err = load(); err != nil {
			return job, true, err
		}
	}
	return job, true, nil
}

func storeProgressHeartbeat(log *slog.Logger, label, tenantID, jobID, extraKey, extraVal string, update func(context.Context) (bool, error)) bool {
	ctx, cancel := context.WithTimeout(context.Background(), healthInspectionStoreTimeout)
	defer cancel()
	updated, err := update(ctx)
	if err != nil {
		if log != nil {
			attrs := []any{logkey.Tenant, tenantID}
			if extraKey != "" {
				attrs = append(attrs, extraKey, extraVal)
			}
			attrs = append(attrs, "job", jobID, "error", err)
			log.Warn(label, attrs...)
		}
		return true
	}
	return updated
}

func runTrackedAIJob[R any](
	s *Server,
	startedAt int64,
	identity ports.AIRunIdentity,
	heartbeat time.Duration,
	estimate *runEstimate,
	prepMsg string,
	callMsg string,
	work func(context.Context) (R, error),
	onTick func(stage, message string, progress int, remainingMs, updatedAt int64) bool,
	onFinish func(R, error),
) {
	started := time.UnixMilli(startedAt)
	ctx, cancel := context.WithTimeout(ports.WithAIRunIdentity(context.Background(), identity), s.ai.BusinessRunBudget()+30*time.Second)
	defer cancel()
	var calling atomic.Bool
	ctx = aiworkflow.WithModelStage(ctx, func(active bool) { calling.Store(active) })
	type workResult struct {
		value R
		err   error
	}
	resultCh := make(chan workResult, 1)
	go func() {
		value, err := work(ctx)
		resultCh <- workResult{value: value, err: err}
	}()
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case result := <-resultCh:
			estimate.observe(time.Since(started).Milliseconds())
			onFinish(result.value, result.err)
			return
		case now := <-ticker.C:
			elapsed := now.Sub(started).Milliseconds()
			est := estimate.get()
			progress := 8
			stage, msg := "preparing", prepMsg
			if calling.Load() {
				progress = 50
				stage, msg = "calling_model", callMsg
			}
			if !onTick(stage, msg, progress, max(int64(0), est-elapsed), now.UnixMilli()) {
				// 持久化任务已被标记中断，停止继续上报进度。
				return
			}
		}
	}
}

func (s *Server) finishAIAnalysisJob(job model.AlarmAnalysisJob, analysis model.AIAnalysis, err error, automatic bool) {
	finished := time.Now().UnixMilli()
	job.UpdatedAt, job.FinishedAt, job.EstimatedRemainingMs, job.Progress = finished, finished, 0, 100
	job.Analysis = analysis
	if err != nil || analysis.Status == "failed" {
		job.Status, job.Stage, job.Message = "failed", "failed", "AI 研判失败"
		job.Error = analysis.Error
		if err != nil {
			job.Error = ports.PublicAIError(err)
		}
	} else {
		job.Status, job.Stage, job.Message = "succeeded", "completed", "AI 研判已完成"
	}
	s.storeRunningAIAnalysisJob(job)
	if job.Status == "succeeded" {
		s.engine.RecordAudit(context.Background(), model.AuditLog{
			TenantID:   job.TenantID,
			Actor:      job.Actor,
			Action:     "ai.alarm-analysis.run",
			TargetType: "alarm",
			TargetID:   job.AlarmID,
			Details:    map[string]any{"manual": !automatic, "jobId": job.ID, "knowledgeScope": job.KnowledgeScope},
			CreatedAt:  job.FinishedAt,
		})
	}
}

func (s *Server) aiAlarmAnalysisProgress(w http.ResponseWriter, r *http.Request) {
	// 只能查看与本人角色相同知识范围的任务。
	job, found, err := s.loadAIAnalysisJob(r.Context(), claims(r).TenantID, r.PathValue("alarmId"), alarmAnalysisRunScope(r.Context()))
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "读取 AI 研判任务失败")
		return
	}
	requestedJobID := strings.TrimSpace(r.PathValue("jobId"))
	if !found || !devicescope.CanViewEvidence(r.Context(), job.DeviceAudience) || requestedJobID != "" && job.ID != requestedJobID {
		problem(w, http.StatusNotFound, "AI 研判任务不存在或已过期")
		return
	}
	write(w, http.StatusOK, aiAnalysisJobView(job))
}

type autoDiagnosis struct {
	at      int64
	alarmID string
}
type autoDiagnosisKey struct{}

func (s *Server) releaseDiagnosis(key string, at int64) {
	s.autoDiagMu.Lock()
	defer s.autoDiagMu.Unlock()
	if s.autoDiagStorm[key].at == at {
		delete(s.autoDiagStorm, key)
	}
}

const (
	autoDiagnosisStormWindowMs = int64(120 * time.Second / time.Millisecond)
	autoDiagnosisMaxConcurrent = 4
	autoDiagnosisAreaStormCap  = 3
)

var errAutoDiagnosisBusy = errors.New("自动告警研判并发数已达上限，已跳过")

func (s *Server) autoDiagSemaphore() chan struct{} {
	s.autoDiagMu.Lock()
	defer s.autoDiagMu.Unlock()
	if s.autoDiagSem == nil {
		s.autoDiagSem = make(chan struct{}, autoDiagnosisMaxConcurrent)
	}
	return s.autoDiagSem
}

func (s *Server) releaseAreaStormSlot(areaKey string, at int64) {
	s.autoDiagMu.Lock()
	defer s.autoDiagMu.Unlock()
	times := s.autoDiagArea[areaKey]
	for i := len(times) - 1; i >= 0; i-- {
		if times[i] == at {
			s.autoDiagArea[areaKey] = append(times[:i], times[i+1:]...)
			break
		}
	}
	if len(s.autoDiagArea[areaKey]) == 0 {
		delete(s.autoDiagArea, areaKey)
	}
}

// StartAutoAlarmAnalysis 在配置了 IOT_AI_AUTO_DIAGNOSIS_LEVELS 时响应 TopicAlarmRaised。
// 受租户 AI 配额、自动研判并发上限及楼栋/租户级告警风暴上限约束，并在 2 分钟风暴窗口内
// 对同设备、部件、规则、告警类型与等级的并发告警去重。
func (s *Server) StartAutoAlarmAnalysis(ctx context.Context, payload []byte) error {
	if len(s.cfg.AIAutoDiagnosisLevels) == 0 || !s.plugins.Enabled("ai-diagnosis") || s.ai == nil {
		return nil
	}
	var alarm model.Alarm
	if err := json.Unmarshal(payload, &alarm); err != nil || alarm.ID == "" || alarm.TenantID == "" {
		return nil
	}
	matchedLevel := false
	alarmLevel := strings.ToUpper(strings.TrimSpace(alarm.AlarmLevel))
	for _, lv := range s.cfg.AIAutoDiagnosisLevels {
		if strings.EqualFold(strings.TrimSpace(lv), alarmLevel) {
			matchedLevel = true
			break
		}
	}
	if !matchedLevel {
		return nil
	}
	return s.runGuardedAutoDiagnosis(ctx, alarm)
}

// HandleRuleDiagnosisAction 处理 TRIGGER_AI_DIAGNOSIS 联动动作的 TopicUIAction，
// 复用相同的风暴窗口与配额保护机制。
func (s *Server) HandleRuleDiagnosisAction(ctx context.Context, payload []byte) error {
	if !s.plugins.Enabled("ai-diagnosis") || s.ai == nil {
		return nil
	}
	var ev model.UIActionEvent
	if err := json.Unmarshal(payload, &ev); err != nil || ev.AlarmID == "" || ev.TenantID == "" {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(ev.Action.Type), "TRIGGER_AI_DIAGNOSIS") {
		return nil
	}
	alarm, err := s.engine.Repo.GetAlarm(ctx, ev.TenantID, ev.AlarmID)
	if err != nil {
		return nil
	}
	return s.runGuardedAutoDiagnosis(ctx, alarm)
}

func (s *Server) runGuardedAutoDiagnosis(ctx context.Context, alarm model.Alarm) error {
	alarmLevel := strings.ToUpper(strings.TrimSpace(alarm.AlarmLevel))
	stormKey := strings.Join([]string{alarm.TenantID, alarm.DeviceID, alarm.ComponentID, alarm.AlarmType, alarmLevel, alarm.RuleID}, "\x00")
	areaKey := alarm.TenantID
	if alarm.Location != nil && strings.TrimSpace(alarm.Location.BuildingID) != "" {
		areaKey = alarm.TenantID + "\x00" + strings.TrimSpace(alarm.Location.BuildingID)
	}
	now := time.Now().UnixMilli()
	primary, capped, err := s.reserveDiagnosis(ctx, stormKey, areaKey, alarm.ID, now)
	if err != nil {
		return err
	}
	if primary != "" || capped {
		if capped {
			s.engine.RecordAudit(ctx, model.AuditLog{TenantID: alarm.TenantID, Actor: "auto-diagnosis", Action: "ai.alarm-analysis.storm-capped", TargetType: "alarm", TargetID: alarm.ID, Details: map[string]any{"areaKey": areaKey, "windowMs": autoDiagnosisStormWindowMs}, CreatedAt: now})
		} else if primary != alarm.ID {
			s.engine.RecordAudit(ctx, model.AuditLog{TenantID: alarm.TenantID, Actor: "auto-diagnosis", Action: "ai.alarm-analysis.group", TargetType: "alarm", TargetID: alarm.ID, Details: map[string]any{"primaryAlarmId": primary}, CreatedAt: now})
		}
		return nil
	}
	identity := ports.AIRunIdentity{
		TenantID: alarm.TenantID,
		Username: "auto-diagnosis",
		Scopes:   workflowScopes(context.WithValue(ctx, pluginContextKey{}, s.plugins)),
	}
	ctx = context.WithValue(ctx, pluginContextKey{}, s.plugins)
	ctx = context.WithValue(ctx, autoDiagnosisKey{}, stormKey)
	scope := alarmAnalysisRunScope(ctx)
	if s.engine.KB == nil {
		scope = model.AIAnalysisScopeNone
	}
	job, err := s.startAIAnalysisJob(ctx, alarm.TenantID, alarm.ID, "auto-diagnosis", scope, identity)
	if err != nil || job.Actor != "auto-diagnosis" {
		if s.DiagnosisCache != nil {
			s.undoSharedDiagnosis(stormKey, areaKey, alarm.ID)
		} else {
			s.releaseDiagnosis(stormKey, now)
			s.releaseAreaStormSlot(areaKey, now)
		}
	}
	if err != nil && s.log != nil {
		s.log.Warn("auto alarm diagnosis skipped", logkey.Tenant, alarm.TenantID, "alarmId", alarm.ID, "error", err)
	}
	return nil
}

func aiAnalysisJobView(job model.AlarmAnalysisJob) map[string]any {
	view := map[string]any{
		"jobId":                job.ID,
		"alarmId":              job.AlarmID,
		"status":               job.Status,
		"stage":                job.Stage,
		"message":              job.Message,
		"progress":             job.Progress,
		"estimatedRemainingMs": job.EstimatedRemainingMs,
		"startedAt":            job.StartedAt,
		"updatedAt":            job.UpdatedAt,
		"finishedAt":           job.FinishedAt,
	}
	if job.Status == "succeeded" || job.Analysis.Status == "failed" {
		view["analysis"] = job.Analysis
	}
	if job.Error != "" {
		view["error"] = job.Error
	}
	return view
}

// runEstimate 维护本进程对单次运行耗时（告警研判、健康巡检）的滑动估计，
// 用于在任务执行期间展示预计剩余时间；任务状态本身保存在仓储中。
type runEstimate struct {
	mu       sync.RWMutex
	ms       int64
	fallback time.Duration
}

func newRunEstimate(fallback time.Duration) *runEstimate {
	return &runEstimate{ms: fallback.Milliseconds(), fallback: fallback}
}

func (e *runEstimate) get() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.ms <= 0 {
		return e.fallback.Milliseconds()
	}
	return e.ms
}

func (e *runEstimate) observe(elapsed int64) {
	if elapsed <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	current := e.ms
	if current <= 0 {
		current = e.fallback.Milliseconds()
	}
	e.ms = min(max((current*3+elapsed)/4, 5000), 180000)
}

// Redis 统一使用服务端时间，在一个原子操作内完成同源抑制和区域滑窗限额。
var reserveDiagnosisScript = redis.NewScript(`
local primary = redis.call('GET', KEYS[1])
if primary then return primary end
local t = redis.call('TIME')
local now = t[1]*1000+math.floor(t[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',now-ARGV[2])
if redis.call('ZCARD',KEYS[2]) >= tonumber(ARGV[3]) then return '' end
redis.call('ZADD',KEYS[2],now,ARGV[1])
redis.call('PEXPIRE',KEYS[2],ARGV[2])
redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[2])
return 1`)

var undoDiagnosis = redis.NewScript(`
if redis.call('GET',KEYS[1])==ARGV[1] then
 redis.call('DEL',KEYS[1])
 if #KEYS==2 then redis.call('ZREM',KEYS[2],ARGV[1]) end
end
return 1`)

func (s *Server) undoSharedDiagnosis(storm, area, id string) {
	keys := []string{"fp:diag:" + storm}
	if area != "" {
		keys = append(keys, "fp:area:"+area)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := undoDiagnosis.Run(ctx, s.DiagnosisCache, keys, id).Err(); err != nil && s.log != nil {
		s.log.Warn("release diagnosis reservation", "error", err)
	}
}

func (s *Server) reserveDiagnosis(ctx context.Context, stormKey, areaKey, id string, now int64) (primary string, capped bool, err error) {
	if s.DiagnosisCache != nil {
		v, e := reserveDiagnosisScript.Run(ctx, s.DiagnosisCache, []string{"fp:diag:" + stormKey, "fp:area:" + areaKey}, id, autoDiagnosisStormWindowMs, autoDiagnosisAreaStormCap).Result()
		if e != nil {
			return "", false, e
		}
		if prior, ok := v.(string); ok {
			return prior, prior == "", nil
		}
		return "", false, nil
	}
	s.autoDiagMu.Lock()
	defer s.autoDiagMu.Unlock()
	if s.autoDiagStorm == nil {
		s.autoDiagStorm = map[string]autoDiagnosis{}
		s.autoDiagArea = map[string][]int64{}
	}
	if last, ok := s.autoDiagStorm[stormKey]; ok && now-last.at < autoDiagnosisStormWindowMs {
		return last.alarmID, false, nil
	}
	recent := s.autoDiagArea[areaKey][:0]
	for _, at := range s.autoDiagArea[areaKey] {
		if now-at < autoDiagnosisStormWindowMs {
			recent = append(recent, at)
		}
	}
	if len(recent) >= autoDiagnosisAreaStormCap {
		return "", true, nil
	}
	if len(s.autoDiagStorm) > 2048 {
		for k, v := range s.autoDiagStorm {
			if now-v.at >= autoDiagnosisStormWindowMs {
				delete(s.autoDiagStorm, k)
			}
		}
	}
	s.autoDiagStorm[stormKey] = autoDiagnosis{now, id}
	s.autoDiagArea[areaKey] = append(recent, now)
	return "", false, nil
}
