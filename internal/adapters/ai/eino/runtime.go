package einoruntime

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

//go:embed builtins/*.json
var builtinManifestFS embed.FS

const (
	conversationHistoryN = 20
	defaultStreamTimeout = 90 * time.Second
)

// Options configures the embedded Eino AI workflow runtime.
type Options struct {
	MultiAgentScenes  string
	Engine            *core.Engine
	ManifestStore     ports.AIWorkflowManifestStore
	ConversationStore ports.AIConversationStore
	ActiveRuns        *PostgresActiveRunStore
	TokenVerifier     *auth.Manager
	ProviderConfig    ports.AIPluginConfig
	LocalAIHosts      string
	DefaultTimeout    time.Duration
	ModelFactory      ModelFactory
}

// Runtime implements ports.AIWorkflowRuntime, ports.AIWorkflowManager,
// ports.AIWorkflowAdminManager, ports.AIWorkflowProviderRuntime, and
// ports.AIWorkflowRunManager directly inside the Go process using CloudWeGo Eino.
type Runtime struct {
	scenes        map[string]bool
	engine        *core.Engine
	manifestStore ports.AIWorkflowManifestStore
	conversations ports.AIConversationStore
	activeRuns    *PostgresActiveRunStore
	tokenVerifier *auth.Manager
	localAIHosts  string
	defaultTO     time.Duration
	modelFactory  ModelFactory

	// providerConfig is swapped atomically so hot provider switches never block
	// or fail with 409 RUNS_ACTIVE while in-flight runs finish on their snapshot.
	providerConfig atomic.Pointer[ports.AIPluginConfig]

	builtins   map[string]ports.AIWorkflowManifest
	memMu      sync.RWMutex
	memDynamic map[string]ports.AIWorkflowManifest

	localRuns *localRunRegistry
}

var (
	_ ports.AIWorkflowRuntime         = (*Runtime)(nil)
	_ ports.AIWorkflowManager         = (*Runtime)(nil)
	_ ports.AIWorkflowAdminManager    = (*Runtime)(nil)
	_ ports.AIWorkflowProviderRuntime = (*Runtime)(nil)
	_ ports.AIWorkflowRunManager      = (*Runtime)(nil)
)

// New creates an in-process Eino AI workflow runtime with embedded built-in
// Agents and optional PostgreSQL-backed stores.
func New(opts Options) (*Runtime, error) {
	builtins, err := loadBuiltinManifests()
	if err != nil {
		return nil, fmt.Errorf("load builtin AI workflow manifests: %w", err)
	}
	if opts.DefaultTimeout <= 0 {
		opts.DefaultTimeout = defaultStreamTimeout
	}
	if opts.ModelFactory == nil {
		opts.ModelFactory = DefaultModelFactory
	}
	if opts.LocalAIHosts == "" {
		opts.LocalAIHosts = ports.DefaultLocalAIHosts
	}
	r := &Runtime{
		scenes:        map[string]bool{},
		engine:        opts.Engine,
		manifestStore: opts.ManifestStore,
		conversations: opts.ConversationStore,
		activeRuns:    opts.ActiveRuns,
		tokenVerifier: opts.TokenVerifier,
		localAIHosts:  opts.LocalAIHosts,
		defaultTO:     opts.DefaultTimeout,
		modelFactory:  opts.ModelFactory,
		builtins:      builtins,
		memDynamic:    map[string]ports.AIWorkflowManifest{},
		localRuns:     newLocalRunRegistry(),
	}
	for _, s := range strings.Split(opts.MultiAgentScenes, ",") {
		r.scenes[strings.TrimSpace(s)] = true
	}
	cfgCopy := opts.ProviderConfig
	r.providerConfig.Store(&cfgCopy)
	return r, nil
}

// StartStopListener subscribes to PostgreSQL NOTIFY stop signals when a
// PostgresActiveRunStore is configured.
func (r *Runtime) StartStopListener(ctx context.Context) {
	if r.activeRuns == nil {
		return
	}
	go r.activeRuns.ListenStops(ctx, func(tenantID, runID string) {
		r.localRuns.cancelRun(tenantID, runID)
	})
}

func loadBuiltinManifests() (map[string]ports.AIWorkflowManifest, error) {
	entries, err := builtinManifestFS.ReadDir("builtins")
	if err != nil {
		return nil, err
	}
	out := make(map[string]ports.AIWorkflowManifest, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		raw, err := builtinManifestFS.ReadFile("builtins/" + entry.Name())
		if err != nil {
			return nil, err
		}
		var m ports.AIWorkflowManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("parse %s: %w", entry.Name(), err)
		}
		if m.ID == "" {
			return nil, fmt.Errorf("builtin manifest %s missing id", entry.Name())
		}
		out[m.ID] = m
	}
	return out, nil
}

// CurrentConfig returns the active provider configuration snapshot.
func (r *Runtime) CurrentConfig() ports.AIPluginConfig {
	if p := r.providerConfig.Load(); p != nil {
		return *p
	}
	return ports.AIPluginConfig{}
}

// ConfigureProvider validates and atomically swaps the provider configuration
// for subsequent runs without interrupting in-flight runs.
func (r *Runtime) ConfigureProvider(_ context.Context, cfg ports.AIPluginConfig) error {
	validated, err := ValidateProviderConfig(cfg, r.localAIHosts)
	if err != nil {
		return err
	}
	r.providerConfig.Store(&validated)
	return nil
}

// Health reports that the in-process Eino runtime is ready.
func (r *Runtime) Health(_ context.Context) error {
	return nil
}

func (r *Runtime) catalog(ctx context.Context) (map[string]ports.AIWorkflowManifest, error) {
	all := make(map[string]ports.AIWorkflowManifest, len(r.builtins)+4)
	for id, m := range r.builtins {
		all[id] = cloneManifest(m)
	}
	if r.manifestStore != nil {
		stored, err := r.manifestStore.ListAIWorkflowManifests(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range stored {
			if ports.IsBuiltinAIWorkflow(item.ID) {
				continue
			}
			if item.Deleted {
				delete(all, item.ID)
				continue
			}
			all[item.ID] = cloneManifest(item.Manifest)
		}
		return all, nil
	}
	r.memMu.RLock()
	for id, m := range r.memDynamic {
		if !ports.IsBuiltinAIWorkflow(id) {
			all[id] = cloneManifest(m)
		}
	}
	r.memMu.RUnlock()
	return all, nil
}

func (r *Runtime) ListWorkflows(ctx context.Context) ([]ports.AIWorkflowPlugin, error) {
	all, err := r.catalog(ctx)
	if err != nil {
		return nil, err
	}
	plugins := make([]ports.AIWorkflowPlugin, 0, len(all))
	for _, m := range all {
		if !m.Enabled {
			continue
		}
		plugins = append(plugins, manifestToPlugin(m))
	}
	sort.Slice(plugins, func(i, j int) bool { return plugins[i].ID < plugins[j].ID })
	return plugins, nil
}

func (r *Runtime) ListWorkflowManifests(ctx context.Context) ([]ports.AIWorkflowManifest, error) {
	all, err := r.catalog(ctx)
	if err != nil {
		return nil, err
	}
	items := make([]ports.AIWorkflowManifest, 0, len(all))
	for _, m := range all {
		items = append(items, m)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (r *Runtime) SaveWorkflow(ctx context.Context, m ports.AIWorkflowManifest) (ports.AIWorkflowPlugin, error) {
	if ports.IsBuiltinAIWorkflow(m.ID) {
		return ports.AIWorkflowPlugin{}, errors.New("built-in Agent ids cannot be overwritten")
	}
	if r.manifestStore != nil {
		if err := r.manifestStore.SaveAIWorkflowManifest(ctx, ports.StoredAIWorkflowManifest{ID: m.ID, Manifest: m}); err != nil {
			return ports.AIWorkflowPlugin{}, err
		}
	} else {
		r.memMu.Lock()
		r.memDynamic[m.ID] = cloneManifest(m)
		r.memMu.Unlock()
	}
	return manifestToPlugin(m), nil
}

func (r *Runtime) DeleteWorkflow(ctx context.Context, id string) error {
	if ports.IsBuiltinAIWorkflow(id) {
		return errors.New("built-in Agent ids cannot be deleted")
	}
	if r.manifestStore != nil {
		return r.manifestStore.SaveAIWorkflowManifest(ctx, ports.StoredAIWorkflowManifest{
			ID:       id,
			Manifest: ports.AIWorkflowManifest{ID: id},
			Deleted:  true,
		})
	}
	r.memMu.Lock()
	delete(r.memDynamic, id)
	r.memMu.Unlock()
	return nil
}

func (r *Runtime) ListWorkflowRuns(ctx context.Context, tenant string) ([]ports.AIWorkflowRun, error) {
	if strings.TrimSpace(tenant) == "" {
		return nil, errors.New("tenant is required")
	}
	if r.activeRuns != nil {
		return r.activeRuns.ListByTenant(ctx, tenant)
	}
	return r.localRuns.list(tenant), nil
}

func (r *Runtime) StopWorkflowRun(ctx context.Context, tenant, runID string) error {
	if strings.TrimSpace(tenant) == "" || strings.TrimSpace(runID) == "" {
		return errors.New("tenant and run ID are required")
	}
	localCancelled := r.localRuns.cancelRun(tenant, runID)
	if r.activeRuns != nil {
		err := r.activeRuns.RequestStop(ctx, tenant, runID)
		if errors.Is(err, ports.ErrAIWorkflowRunNotFound) && localCancelled {
			return nil
		}
		return err
	}
	if !localCancelled {
		return ports.ErrAIWorkflowRunNotFound
	}
	return nil
}

// StreamChat owns one ADK run, including all expert calls and any JSON correction.
func (r *Runtime) StreamChat(ctx context.Context, req ports.AIWorkflowRequest, emit func(ports.AIWorkflowEvent) error) (ports.AIWorkflowResult, error) {
	all, err := r.catalog(ctx)
	if err != nil {
		return ports.AIWorkflowResult{RunID: req.RunID, WorkflowID: req.WorkflowID}, err
	}
	manifest, ok := all[req.WorkflowID]
	if !ok || !manifest.Enabled {
		return ports.AIWorkflowResult{RunID: req.RunID, WorkflowID: req.WorkflowID}, fmt.Errorf("AI workflow %q is not found or disabled", req.WorkflowID)
	}

	cfg := r.CurrentConfig()
	if strings.TrimSpace(req.Model) != "" {
		cfg.Model = strings.TrimSpace(req.Model)
	}
	if cfg.Model == "" {
		cfg.Model = manifest.DefaultModel
	}
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = manifest.MaxTokens
	}
	if maxTokens <= 0 {
		maxTokens = cfg.MaxTokens
	}
	if maxTokens <= 0 {
		maxTokens = 4096
	}

	if cfg.MaxTokens > 0 {
		maxTokens = min(maxTokens, cfg.MaxTokens)
	}
	if manifest.MaxTokens > 0 {
		maxTokens = min(maxTokens, manifest.MaxTokens)
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = r.defaultTO
	}
	runCtx, cancelTimeout := context.WithTimeout(ctx, timeout)
	defer cancelTimeout()
	runCtx, cancelRun := context.WithCancelCause(runCtx)
	defer cancelRun(nil)

	// Bind scoped Claims from MCPToken into the tool execution context so
	// in-process tools obey the exact same scope and knowledge boundaries as /mcp.
	if r.tokenVerifier != nil && strings.TrimSpace(req.MCPToken) != "" {
		claims, verifyErr := r.tokenVerifier.Parse(req.MCPToken)
		if verifyErr != nil {
			return ports.AIWorkflowResult{RunID: req.RunID, WorkflowID: req.WorkflowID}, fmt.Errorf("invalid MCP token: %w", verifyErr)
		}
		runCtx = auth.ContextWithClaims(runCtx, claims)
	}

	runMeta := ports.AIWorkflowRun{
		RunID:        req.RunID,
		TenantID:     req.TenantID,
		Actor:        req.Actor,
		WorkflowID:   manifest.ID,
		WorkflowName: manifest.Name,
		Model:        cfg.Model,
		Status:       "running",
		StartedAt:    time.Now().UnixMilli(),
	}
	r.localRuns.add(runMeta, cancelRun)
	defer r.localRuns.remove(req.RunID)
	if r.activeRuns != nil {
		regCtx, regCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = r.activeRuns.Register(regCtx, runMeta)
		regCancel()
		defer func() {
			unregCtx, unregCancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = r.activeRuns.Unregister(unregCtx, req.RunID)
			unregCancel()
		}()
	}

	observer := &runObserver{runID: req.RunID, workflowID: manifest.ID, emit: emit, cancel: cancelRun, check: req.CheckAccess, maxCalls: 6}
	if manifest.ID == "rule-drafter" {
		observer.maxCalls = 2
	}
	req.MaxTokens = maxTokens
	observer.send(ports.AIWorkflowEvent{
		Type:            "run.started",
		Model:           cfg.Model,
		WorkflowVersion: manifest.Version,
	})

	r.review(runCtx, &req, cfg, observer)
	if observer.reviewMode != "" {
		defer func() {
			slog.InfoContext(runCtx, "AI review finished", "runId", req.RunID, "mode", observer.reviewMode, "workflow", manifest.ID)
		}()
	}
	if cause := context.Cause(runCtx); cause != nil {
		return r.finishFailure(runCtx, req, manifest, cfg.Model, observer, cause)
	}
	structured := isStructuredWorkflow(manifest.ID)
	cm, err := r.modelFactory(runCtx, cfg, maxTokens, structured)
	if err != nil {
		return r.finishFailure(runCtx, req, manifest, cfg.Model, observer, err)
	}

	var answer string
	if structured {
		answer, err = runStructuredWorkflow(runCtx, r.engine, req.TenantID, manifest.ID, manifest.Persona, req.Question, cm, observer)
		if err == nil && answer != "" {
			observer.sendTextDelta(answer)
		}
	} else {
		answer, err = r.runChatAgent(runCtx, req, manifest, cm, observer, cfg)
		if err == nil && manifest.ID == model.AlarmAnalysisWorkflowID {
			valErr := validateStructuredOutput(runCtx, r.engine, req.TenantID, manifest.ID, answer)
			if valErr == nil && observer.reviewMode != "" {
				valErr = checkReferences(answer, req.Review.AllowedKeys)
			}
			if valErr != nil {
				repairCM := cm
				if jsonCM, mErr := r.modelFactory(runCtx, cfg, maxTokens, true); mErr == nil {
					repairCM = jsonCM
				}
				answer, err = repairStructuredAnswer(runCtx, r.engine, req.TenantID, manifest.ID, manifest.Persona, req.Question, answer, valErr, repairCM, observer)
				if err == nil && observer.reviewMode != "" {
					err = checkReferences(answer, req.Review.AllowedKeys)
				}
			}
			if err == nil {
				observer.sendTextDelta(answer)
			}
		}
	}

	if observer.reviewMode == "" && manifest.ID == model.AlarmAnalysisWorkflowID {
		observer.reviewMode = "single"
	}
	if cause := context.Cause(runCtx); cause != nil {
		err = cause
	}
	if err != nil {
		return r.finishFailure(runCtx, req, manifest, cfg.Model, observer, err)
	}
	usage, usageReported, hasAnyUsage, toolCalls := observer.snapshot()
	res := ports.AIWorkflowResult{
		ReviewMode:      observer.reviewMode,
		RunID:           req.RunID,
		WorkflowID:      manifest.ID,
		Model:           cfg.Model,
		Answer:          answer,
		Usage:           usage,
		UsageReported:   usageReported,
		ToolCalls:       toolCalls,
		WorkflowVersion: manifest.Version,
	}
	var usagePtr *model.AIUsage
	if hasAnyUsage {
		u := usage
		usagePtr = &u
	}
	observer.send(ports.AIWorkflowEvent{
		Type:            "run.completed",
		Model:           cfg.Model,
		Answer:          answer,
		Usage:           usagePtr,
		ToolCalls:       toolCalls,
		WorkflowVersion: manifest.Version,
	})
	return res, observer.writeErr()
}

func (r *Runtime) finishFailure(
	runCtx context.Context,
	req ports.AIWorkflowRequest,
	manifest ports.AIWorkflowManifest,
	modelName string,
	observer *runObserver,
	err error,
) (ports.AIWorkflowResult, error) {
	if errors.Is(context.Cause(runCtx), ports.ErrAIWorkflowStopped) {
		err = ports.ErrAIWorkflowStopped
	}
	usage, usageReported, hasAnyUsage, toolCalls := observer.snapshot()
	var usagePtr *model.AIUsage
	if hasAnyUsage {
		u := usage
		usagePtr = &u
	}
	code := "RUN_FAILED"
	if errors.Is(err, ports.ErrAIWorkflowStopped) {
		code = "RUN_STOPPED"
	} else if errors.Is(err, context.DeadlineExceeded) {
		code = "TIMEOUT"
	}
	observer.send(ports.AIWorkflowEvent{
		Type:      "run.failed",
		Model:     modelName,
		Code:      code,
		Message:   ports.PublicAIError(err),
		Usage:     usagePtr,
		ToolCalls: toolCalls,
	})
	return ports.AIWorkflowResult{
		ReviewMode:      observer.reviewMode,
		RunID:           req.RunID,
		WorkflowID:      manifest.ID,
		Model:           modelName,
		Usage:           usage,
		UsageReported:   usageReported,
		ToolCalls:       toolCalls,
		WorkflowVersion: manifest.Version,
	}, err
}

func manifestToPlugin(m ports.AIWorkflowManifest) ports.AIWorkflowPlugin {
	knowledgeEnabled := false
	for _, t := range m.AllowedTools {
		if strings.HasSuffix(strings.TrimSpace(t), "query_knowledge_base") {
			knowledgeEnabled = true
			break
		}
	}
	return ports.AIWorkflowPlugin{
		SchemaVersion:    m.SchemaVersion,
		ID:               m.ID,
		Name:             m.Name,
		Description:      m.Description,
		Version:          m.Version,
		DefaultModel:     m.DefaultModel,
		MaxTokens:        m.MaxTokens,
		Enabled:          m.Enabled,
		Capabilities:     append([]string(nil), m.Capabilities...),
		KnowledgeEnabled: knowledgeEnabled,
	}
}

func cloneManifest(m ports.AIWorkflowManifest) ports.AIWorkflowManifest {
	m.Capabilities = append([]string(nil), m.Capabilities...)
	m.AllowedTools = append([]string(nil), m.AllowedTools...)
	return m
}
