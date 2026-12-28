package einoruntime_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	einomodel "github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	einoruntime "iot-platform/internal/adapters/ai/eino"
	"iot-platform/internal/adapters/local"
	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/ports"
)

type stubChatModel struct {
	mu          sync.Mutex
	calls       int
	seenHistory [][]*schema.Message
	generateFn  func(ctx context.Context, call int, in []*schema.Message) (*schema.Message, error)
	streamFn    func(ctx context.Context, call int, in []*schema.Message) (*schema.StreamReader[*schema.Message], error)
}

func (m *stubChatModel) Generate(ctx context.Context, in []*schema.Message, _ ...einomodel.Option) (*schema.Message, error) {
	m.mu.Lock()
	m.calls++
	call := m.calls
	m.seenHistory = append(m.seenHistory, append([]*schema.Message(nil), in...))
	m.mu.Unlock()
	if m.generateFn != nil {
		return m.generateFn(ctx, call, in)
	}
	return schema.AssistantMessage("ok", nil), nil
}

func (m *stubChatModel) Stream(ctx context.Context, in []*schema.Message, _ ...einomodel.Option) (*schema.StreamReader[*schema.Message], error) {
	m.mu.Lock()
	m.calls++
	call := m.calls
	m.seenHistory = append(m.seenHistory, append([]*schema.Message(nil), in...))
	m.mu.Unlock()
	if m.streamFn != nil {
		return m.streamFn(ctx, call, in)
	}
	sr, sw := schema.Pipe[*schema.Message](2)
	go func() {
		defer sw.Close()
		sw.Send(&schema.Message{Role: schema.Assistant, Content: "hello "}, nil)
		sw.Send(&schema.Message{
			Role:    schema.Assistant,
			Content: "world",
			ResponseMeta: &schema.ResponseMeta{
				Usage: &schema.TokenUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
			},
		}, nil)
	}()
	return sr, nil
}

func (m *stubChatModel) WithTools(_ []*schema.ToolInfo) (einomodel.ToolCallingChatModel, error) {
	return m, nil
}

func newTestSetup(t *testing.T, cm *stubChatModel, scenes ...string) (*einoruntime.Runtime, *core.Engine, *memory.Repository, *auth.Manager) {
	t.Helper()
	repo := memory.NewRepository()
	archive, err := local.NewArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	engine := core.New(devicescope.Wrap(repo), archive, local.NewBus(), local.NewDiscardRealtime(), parser.NewRegistry(), nil)
	tokens := auth.New("test-secret-for-eino-runtime-unit-tests-123456")
	rt, err := einoruntime.New(einoruntime.Options{MultiAgentScenes: strings.Join(scenes, ","),
		Engine:            engine,
		ManifestStore:     repo,
		ConversationStore: repo,
		TokenVerifier:     tokens,
		ProviderConfig: ports.AIPluginConfig{
			Provider: "deepseek",
			BaseURL:  "https://api.deepseek.com",
			Model:    "deepseek-chat",
			APIKey:   "sk-test",
		},
		ModelFactory: func(_ context.Context, _ ports.AIPluginConfig, _ int, _ bool) (einomodel.ToolCallingChatModel, error) {
			return cm, nil
		},
	})
	if err != nil {
		t.Fatalf("einoruntime.New: %v", err)
	}
	return rt, engine, repo, tokens
}

func TestBuiltinCatalogAndDynamicAgentCRUD(t *testing.T) {
	rt, _, _, _ := newTestSetup(t, &stubChatModel{})
	ctx := context.Background()

	plugins, err := rt.ListWorkflows(ctx)
	if err != nil {
		t.Fatalf("ListWorkflows: %v", err)
	}
	if len(plugins) != 5 {
		t.Fatalf("got %d builtin workflows, want 5", len(plugins))
	}

	custom := ports.AIWorkflowManifest{
		SchemaVersion: 1,
		ID:            "custom-fire-helper",
		Name:          "消防助手",
		Description:   "自定义助手",
		Version:       "1.0.0",
		Enabled:       true,
		Persona:       "你是自定义消防助手。",
		DefaultModel:  "deepseek-chat",
		MaxTokens:     2048,
		Capabilities:  []string{"问答"},
		AllowedTools:  []string{"mcp__iot__query_system_overview"},
	}
	if _, err := rt.SaveWorkflow(ctx, custom); err != nil {
		t.Fatalf("SaveWorkflow: %v", err)
	}
	all, err := rt.ListWorkflowManifests(ctx)
	if err != nil || len(all) != 6 {
		t.Fatalf("ListWorkflowManifests = %d, err = %v", len(all), err)
	}
	if err := rt.DeleteWorkflow(ctx, custom.ID); err != nil {
		t.Fatalf("DeleteWorkflow: %v", err)
	}
	all, _ = rt.ListWorkflowManifests(ctx)
	if len(all) != 5 {
		t.Fatalf("after delete got %d manifests, want 5", len(all))
	}
	if err := rt.DeleteWorkflow(ctx, "ops-assistant"); err == nil {
		t.Fatal("expected error deleting builtin workflow")
	}
}

func TestStructuredGraphRetriesValidationOnce(t *testing.T) {
	validRule := `{"name":"高温告警","alarmType":"HIGH_TEMPERATURE","level":"HIGH","match":"all","conditions":[{"field":"temp","operator":">","value":60}]}`
	cm := &stubChatModel{
		generateFn: func(_ context.Context, call int, in []*schema.Message) (*schema.Message, error) {
			if call == 1 {
				// First attempt returns invalid JSON so validate node routes back once.
				return &schema.Message{
					Role:    schema.Assistant,
					Content: `{"name":"bad"}`,
				}, nil
			}
			// Second attempt must receive the validation feedback message.
			if len(in) < 4 {
				t.Errorf("expected correction turn in messages, got %d messages", len(in))
			}
			return &schema.Message{
				Role:    schema.Assistant,
				Content: validRule,
				ResponseMeta: &schema.ResponseMeta{
					Usage: &schema.TokenUsage{PromptTokens: 20, CompletionTokens: 15, TotalTokens: 35},
				},
			}, nil
		},
	}
	rt, _, _, _ := newTestSetup(t, cm)
	ctx := context.Background()

	res, err := rt.StreamChat(ctx, ports.AIWorkflowRequest{
		TenantID:   "t1",
		Actor:      "admin",
		RunID:      "run-rule-1",
		WorkflowID: "rule-drafter",
		Question:   "温度大于 60 度告警",
		OneShot:    true,
	}, nil)
	if err != nil {
		t.Fatalf("StreamChat rule-drafter failed: %v", err)
	}
	if cm.calls != 2 {
		t.Fatalf("expected 2 model calls (1 initial + 1 self-correction), got %d", cm.calls)
	}
	if res.Answer != validRule {
		t.Fatalf("unexpected answer: %s", res.Answer)
	}
}

func TestADKConversationHistoryAndStopRun(t *testing.T) {
	started := make(chan struct{}, 1)
	cm := &stubChatModel{
		streamFn: func(ctx context.Context, _ int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	rt, _, repo, _ := newTestSetup(t, cm)
	ctx := context.Background()

	// Seed prior conversation history.
	_ = repo.AppendAIConversationTurn(ctx, model.AIConversation{
		ID: "conv-1", TenantID: "t1", Actor: "alice", WorkflowID: "ops-assistant", AccessVersion: "v1", UpdatedAt: time.Now().UnixMilli(),
	}, []model.AIConversationMessage{
		{Role: "user", Text: "之前的问题", CreatedAt: 1},
		{Role: "assistant", Text: "之前的回答", CreatedAt: 2},
	})

	var terminal ports.AIWorkflowEvent
	done := make(chan error, 1)
	go func() {
		_, err := rt.StreamChat(ctx, ports.AIWorkflowRequest{
			TenantID:          "t1",
			Actor:             "alice",
			RunID:             "run-stop-1",
			WorkflowID:        "ops-assistant",
			RawConversationID: "conv-1",
			AccessVersion:     "v1",
			Question:          "继续排查",
		}, func(event ports.AIWorkflowEvent) error {
			if event.Type == "run.failed" {
				terminal = event
			}
			return nil
		})
		done <- err
	}()

	<-started
	runs, err := rt.ListWorkflowRuns(ctx, "t1")
	if err != nil || len(runs) != 1 || runs[0].RunID != "run-stop-1" {
		t.Fatalf("ListWorkflowRuns = %+v, err = %v", runs, err)
	}
	// Hot provider swap must succeed even while a run is active (no 409 RUNS_ACTIVE).
	if err := rt.ConfigureProvider(ctx, ports.AIPluginConfig{
		Provider: "deepseek",
		BaseURL:  "https://api.deepseek.com",
		Model:    "deepseek-reasoner",
		APIKey:   "sk-next",
	}); err != nil {
		t.Fatalf("hot ConfigureProvider failed while run active: %v", err)
	}

	if err := rt.StopWorkflowRun(ctx, "t1", "run-stop-1"); err != nil {
		t.Fatalf("StopWorkflowRun: %v", err)
	}
	runErr := <-done
	if !errors.Is(runErr, ports.ErrAIWorkflowStopped) {
		t.Fatalf("expected ErrAIWorkflowStopped, got %v", runErr)
	}
	if terminal.Code != "RUN_STOPPED" || terminal.Message != ports.ErrAIWorkflowStopped.Error() {
		t.Fatalf("incorrect stop event code %q", terminal.Code)
	}
	if len(cm.seenHistory) == 0 || len(cm.seenHistory[0]) != 4 {
		t.Fatalf("expected 4 messages (system + 2 history + 1 user), got %d", len(cm.seenHistory[0]))
	}
}

func TestStructuredGraphReturnsErrorWhenRetryStillInvalidAndInjectsOverview(t *testing.T) {
	cm := &stubChatModel{
		generateFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.Message, error) {
			return &schema.Message{Role: schema.Assistant, Content: `{"name":"still-bad"}`}, nil
		},
	}
	rt, _, repo, tokens := newTestSetup(t, cm)
	ctx := context.Background()
	_ = repo.SaveProduct(ctx, model.Product{ID: "p-smoke", TenantID: "t1", Name: "烟感", Category: "smoke_detector", Status: "PUBLISHED"})

	token, err := tokens.IssueBusinessRunToken("t1", ports.AIRunIdentity{
		TenantID: "t1",
		Username: "admin",
		Scopes:   []string{auth.ScopeQuerySystemOverview},
	}, "run-rule-err", "rule-drafter", []string{auth.ScopeQuerySystemOverview}, nil, time.Minute)
	if err != nil {
		t.Fatalf("IssueBusinessRunToken: %v", err)
	}

	_, err = rt.StreamChat(ctx, ports.AIWorkflowRequest{
		TenantID:   "t1",
		Actor:      "admin",
		RunID:      "run-rule-err",
		WorkflowID: "rule-drafter",
		Question:   "温度超限告警",
		MCPToken:   token,
		OneShot:    true,
	}, nil)
	if err == nil {
		t.Fatal("expected validation error when rule-drafter retry still fails")
	}
	if cm.calls != 2 {
		t.Fatalf("expected 2 attempts (initial + 1 retry), got %d", cm.calls)
	}
	if len(cm.seenHistory) == 0 || len(cm.seenHistory[0]) < 2 || !strings.Contains(cm.seenHistory[0][1].Content, "smoke_detector") {
		t.Fatalf("expected system overview injected into rule-drafter prompt, got: %+v", cm.seenHistory)
	}
}

func TestBuildMessagesMultimodalSwitch(t *testing.T) {
	cm := &stubChatModel{}
	rt, _, _, _ := newTestSetup(t, cm)
	ctx := context.Background()
	req := ports.AIWorkflowRequest{
		TenantID:   "t1",
		Actor:      "admin",
		RunID:      "run-mm-1",
		WorkflowID: "ops-assistant",
		Question:   "请结合抓拍图核实烟感告警",
		OneShot:    true,
		Images: []ports.AIImageInput{
			{AttachmentID: "att1", ContentType: "image/jpeg", Base64Data: "AAAA"},
			{AttachmentID: "att2", ContentType: "image/png", Base64Data: "BBBB"},
			{AttachmentID: "att3", ContentType: "image/jpeg", Base64Data: "CCCC"},
		},
	}

	// Default supportsVision=false must send plain text only.
	if _, err := rt.StreamChat(ctx, req, nil); err != nil {
		t.Fatalf("StreamChat plain failed: %v", err)
	}
	if len(cm.seenHistory) == 0 {
		t.Fatal("expected model call for plain run")
	}
	plainUser := cm.seenHistory[0][len(cm.seenHistory[0])-1]
	if len(plainUser.UserInputMultiContent) != 0 || plainUser.Content != req.Question {
		t.Fatalf("expected plain text message when supportsVision=false, got %+v", plainUser)
	}

	// Enabling supportsVision sends text + at most 2 image parts.
	if err := rt.ConfigureProvider(ctx, ports.AIPluginConfig{
		Provider:       "openai-compatible",
		BaseURL:        "https://api.example.com/v1",
		Model:          "qwen-vl-max",
		APIKey:         "sk-test",
		SupportsVision: true,
	}); err != nil {
		t.Fatal(err)
	}
	cm.seenHistory = nil
	req.RunID = "run-mm-2"
	if _, err := rt.StreamChat(ctx, req, nil); err != nil {
		t.Fatalf("StreamChat multimodal failed: %v", err)
	}
	if len(cm.seenHistory) == 0 {
		t.Fatal("expected model call for multimodal run")
	}
	mmUser := cm.seenHistory[0][len(cm.seenHistory[0])-1]
	if len(mmUser.UserInputMultiContent) != 3 {
		t.Fatalf("expected 1 text + 2 image parts (capped at 2), got %+v", mmUser.UserInputMultiContent)
	}
	if mmUser.UserInputMultiContent[1].Image == nil || *mmUser.UserInputMultiContent[1].Image.Base64Data != "AAAA" {
		t.Fatalf("unexpected first image part: %+v", mmUser.UserInputMultiContent[1])
	}
}

func TestAlarmHandlerRetriesStructuredJSONValidation(t *testing.T) {
	validJSON := `{"summary":"疑似粉尘误报","riskLevel":"LOW","confidence":0.85,"possibleReasons":["施工扬尘"],"suggestions":["现场核查"]}`
	cm := &stubChatModel{
		streamFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			sr, sw := schema.Pipe[*schema.Message](1)
			go func() {
				defer sw.Close()
				sw.Send(&schema.Message{Role: schema.Assistant, Content: "这是一段非 JSON 文本研判"}, nil)
			}()
			return sr, nil
		},
		generateFn: func(_ context.Context, _ int, in []*schema.Message) (*schema.Message, error) {
			if len(in) < 4 || !strings.Contains(in[3].Content, "未通过平台业务校验") {
				t.Errorf("expected repair correction message, got %+v", in)
			}
			return &schema.Message{Role: schema.Assistant, Content: validJSON}, nil
		},
	}
	rt, _, _, _ := newTestSetup(t, cm)
	ctx := context.Background()

	res, err := rt.StreamChat(ctx, ports.AIWorkflowRequest{
		TenantID:   "t1",
		Actor:      "admin",
		RunID:      "run-alarm-1",
		WorkflowID: model.AlarmAnalysisWorkflowID,
		Question:   "分析烟感告警",
		OneShot:    true,
	}, nil)
	if err != nil {
		t.Fatalf("alarm-handler repair retry failed: %v", err)
	}
	if res.Answer != validJSON {
		t.Fatalf("expected repaired JSON answer, got %q", res.Answer)
	}
	if cm.calls != 2 {
		t.Fatalf("expected 2 model calls (1 stream + 1 JSON repair), got %d", cm.calls)
	}
}

func TestADKReviewIsolationAndReferenceRepair(t *testing.T) {
	for _, workflow := range []string{model.AlarmAnalysisWorkflowID, "device-health-inspector"} {
		t.Run(workflow, func(t *testing.T) {
			started := make(chan struct{}, 2)
			ready := make(chan struct{})
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			go func() {
				for range 2 {
					select {
					case <-started:
					case <-ctx.Done():
						return
					}
				}
				close(ready)
			}()
			valid := `{"summary":"复核","riskLevel":"HIGH","causes":[{"reason":"变化","evidenceKeys":["signal"]}]}`
			response := func(text string) *schema.Message {
				return &schema.Message{Role: schema.Assistant, Content: text, ResponseMeta: &schema.ResponseMeta{Usage: &schema.TokenUsage{PromptTokens: 5, CompletionTokens: 2}}}
			}
			cm := &stubChatModel{
				generateFn: func(ctx context.Context, call int, in []*schema.Message) (*schema.Message, error) {
					if call == 4 {
						return response(valid), nil
					}
					started <- struct{}{}
					select {
					case <-ready:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					if len(in) != 2 || strings.Contains(in[1].Content, "root-only") {
						t.Errorf("unfiltered expert input: %v", in)
					}
					if strings.Contains(in[1].Content, "signal") {
						if strings.Contains(in[1].Content, "nearby") {
							t.Error("sibling data leaked")
						}
						return response(`{"reason":"observed","support":["signal"]}`), nil
					}
					return response(`{"reason":"forged","support":["not-visible"]}`), nil
				},
				streamFn: func(_ context.Context, call int, in []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
					prompt := in[len(in)-1].Content
					if call != 3 || !strings.Contains(prompt, "observed") || strings.Contains(prompt, "forged") {
						t.Errorf("invalid aggregation %d %s", call, prompt)
					}
					m := response(strings.Replace(valid, "signal", "unknown", 1))
					return schema.StreamReaderFromArray([]*schema.Message{m, response("")}), nil
				},
			}
			rt, _, _, _ := newTestSetup(t, cm, "alarm-manual,inspection")
			req := ports.AIWorkflowRequest{RunID: "review", WorkflowID: workflow, TenantID: "t1", Question: "root-only", OneShot: true, Review: &ports.AIReview{Evidence: [2]map[string]any{{"signal": 1}, {"nearby": 2}}, AllowedKeys: map[string]bool{"signal": true}}}
			var text strings.Builder
			res, err := rt.StreamChat(ctx, req, func(e ports.AIWorkflowEvent) error { text.WriteString(e.Delta); return nil })
			want := 3
			if workflow == model.AlarmAnalysisWorkflowID {
				want = 4
				if text.String() != valid {
					t.Errorf("unvalidated answer emitted %q", text.String())
				}
			}
			if err != nil || res.ReviewMode != "partial" || cm.calls != want || !res.UsageReported || res.Usage.InputTokens != int64(5*want) {
				t.Fatalf("review calls %d result %+v err %v", cm.calls, res, err)
			}
		})
	}
}

func TestADKDelegationFiltersHistoryAndToolEvents(t *testing.T) {
	cm := &stubChatModel{}
	reply := func(call int, in []*schema.Message) *schema.Message {
		switch call {
		case 1, 2:
			name, args := "query_system_overview", "{}"
			if call == 2 {
				name, args = "trend_expert", `{"request":"call_1"}`
			}
			return schema.AssistantMessage("", []schema.ToolCall{{ID: name, Type: "function", Function: schema.FunctionCall{Name: name, Arguments: args}}})
		case 3:
			if len(in) != 2 || strings.Contains(in[1].Content, "root-only") || !strings.Contains(in[1].Content, "device") {
				t.Errorf("expert scope %v", in)
			}
			return schema.AssistantMessage("private-hypothesis", nil)
		case 4:
			if !strings.Contains(in[len(in)-1].Content, "private-hypothesis") {
				t.Errorf("missing expert result %v", in)
			}
		}
		return schema.AssistantMessage("final", nil)
	}
	cm.generateFn = func(_ context.Context, n int, in []*schema.Message) (*schema.Message, error) {
		return reply(n, in), nil
	}
	cm.streamFn = func(_ context.Context, n int, in []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		return schema.StreamReaderFromArray([]*schema.Message{reply(n, in)}), nil
	}
	rt, _, _, tokens := newTestSetup(t, cm, "ops-chat")
	scopes := []string{auth.ScopeQuerySystemOverview}
	token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{Username: "admin", TenantID: "t1", Scopes: scopes}, "ops", scopes, nil, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	req := ports.AIWorkflowRequest{TenantID: "t1", Actor: "admin", RunID: "ops", WorkflowID: "ops-assistant", Question: "root-only", MCPToken: token}
	var events []ports.AIWorkflowEvent
	res, err := rt.StreamChat(context.Background(), req, func(e ports.AIWorkflowEvent) error { events = append(events, e); return nil })
	b, _ := json.Marshal(events)
	if err != nil || cm.calls != 4 || res.Answer != "final" || res.ToolCalls != 2 || strings.Contains(string(b), "private-hypothesis") {
		t.Fatalf("unexpected delegation %v %+v %s", err, res, b)
	}
}

func TestADKStopsOnRevocationOrBrokenStream(t *testing.T) {
	for _, broken := range []bool{false, true} {
		cm := &stubChatModel{}
		rt, _, _, _ := newTestSetup(t, cm)
		denied := errors.New("revoked")
		req := ports.AIWorkflowRequest{TenantID: "t1", RunID: "cancel", WorkflowID: "ops-assistant", Question: "test", CheckAccess: func(context.Context) error {
			if broken {
				return nil
			}
			return denied
		}}
		terminals := 0
		_, err := rt.StreamChat(context.Background(), req, func(e ports.AIWorkflowEvent) error {
			if e.Type == "run.completed" || e.Type == "run.failed" {
				terminals++
			}
			if broken && e.Type == "text.delta" {
				return denied
			}
			return nil
		})
		if !errors.Is(err, denied) || (!broken && (cm.calls != 0 || terminals != 1)) || (broken && (cm.calls != 1 || terminals != 0)) {
			t.Fatalf("broken=%v calls=%d terminals=%d err=%v", broken, cm.calls, terminals, err)
		}
	}
}

func TestADKRepeatedDraftToolCannotSaveTwice(t *testing.T) {
	args, _ := json.Marshal(map[string]string{"inputText": "高温告警", "ruleJson": `{"name":"高温","alarmType":"HIGH_TEMPERATURE","level":"HIGH","match":"all","conditions":[{"field":"temperature","operator":"gt","value":80}]}`})
	cm := &stubChatModel{streamFn: func(ctx context.Context, n int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage("", []schema.ToolCall{{ID: "draft", Type: "function", Function: schema.FunctionCall{Name: "create_rule_draft", Arguments: string(args)}}})}), nil
	}}
	rt, _, repo, tokens := newTestSetup(t, cm, "ops-chat")
	scopes := []string{auth.ScopeCreateRuleDraft}
	token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{TenantID: "t1", Username: "admin", Scopes: scopes}, "draft", scopes, nil, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actions := 0
	_, err = rt.StreamChat(ctx, ports.AIWorkflowRequest{TenantID: "t1", Actor: "admin", WorkflowID: "ops-assistant", RunID: "draft", MCPToken: token, Question: "高温告警"}, func(e ports.AIWorkflowEvent) error {
		if a, ok := e.Data["clientAction"].(map[string]any); ok && a["type"] == "RULE_DRAFT_READY" && a["persisted"] == true {
			actions++
		}
		return nil
	})
	rules, readErr := repo.ListRules(ctx, "t1")
	if err == nil || actions != 1 || readErr != nil || len(rules) != 1 || rules[0].Enabled {
		t.Fatalf("actions=%d rules=%v read=%v repeat=%v", actions, rules, readErr, err)
	}
}

func TestADKReviewFallbackAndSceneToggle(t *testing.T) {
	valid := `{"summary":"复核","riskLevel":"HIGH","causes":[{"reason":"变化","evidenceKeys":["signal"]}]}`
	t.Run("both-experts-fail-fallback", func(t *testing.T) {
		cm := &stubChatModel{
			generateFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.Message, error) {
				return nil, errors.New("expert upstream error")
			},
			streamFn: func(_ context.Context, _ int, in []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				if strings.Contains(in[len(in)-1].Content, "专家意见") {
					t.Error("fallback prompt should not include expert opinions")
				}
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage(valid, nil)}), nil
			},
		}
		rt, _, _, _ := newTestSetup(t, cm, "alarm-manual")
		res, err := rt.StreamChat(context.Background(), ports.AIWorkflowRequest{
			RunID: "fb", WorkflowID: model.AlarmAnalysisWorkflowID, TenantID: "t1", Question: "root", OneShot: true,
			Review: &ports.AIReview{Evidence: [2]map[string]any{{"signal": 1}, {"nearby": 2}}, AllowedKeys: map[string]bool{"signal": true}},
		}, nil)
		if err != nil || res.ReviewMode != "fallback" || cm.calls != 3 {
			t.Fatalf("fallback calls=%d mode=%q err=%v", cm.calls, res.ReviewMode, err)
		}
	})

	t.Run("scene-toggle-off-runs-single-agent", func(t *testing.T) {
		cm := &stubChatModel{
			streamFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage(valid, nil)}), nil
			},
		}
		rt, _, _, _ := newTestSetup(t, cm) // empty scenes = rollback to single-agent ADK
		res, err := rt.StreamChat(context.Background(), ports.AIWorkflowRequest{
			RunID: "single", WorkflowID: model.AlarmAnalysisWorkflowID, TenantID: "t1", Question: "root", OneShot: true,
			Review: &ports.AIReview{Evidence: [2]map[string]any{{"signal": 1}, {"nearby": 2}}, AllowedKeys: map[string]bool{"signal": true}},
		}, nil)
		if err != nil || res.ReviewMode != "single" || cm.calls != 1 {
			t.Fatalf("single rollback calls=%d mode=%q err=%v", cm.calls, res.ReviewMode, err)
		}
	})

	t.Run("ops-chat-expert-failure-degrades-without-raw-error", func(t *testing.T) {
		cm := &stubChatModel{
			streamFn: func(_ context.Context, call int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				if call == 1 {
					return schema.StreamReaderFromArray([]*schema.Message{
						schema.AssistantMessage("", []schema.ToolCall{{ID: "exp", Type: "function", Function: schema.FunctionCall{Name: "history_expert", Arguments: `{"request":"forged_ref"}`}}}),
					}), nil
				}
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage("仅基于已有数据说明局限", nil)}), nil
			},
		}
		rt, _, _, tokens := newTestSetup(t, cm, "ops-chat")
		scopes := []string{auth.ScopeQuerySystemOverview}
		token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{Username: "admin", TenantID: "t1", Scopes: scopes}, "ops-fail", scopes, nil, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var failedExpert bool
		res, err := rt.StreamChat(context.Background(), ports.AIWorkflowRequest{
			TenantID: "t1", Actor: "admin", RunID: "ops-fail", WorkflowID: "ops-assistant", Question: "核查历史", MCPToken: token,
		}, func(e ports.AIWorkflowEvent) error {
			if e.Type == "tool.completed" && e.Tool == "history_expert" && e.Success != nil && !*e.Success && e.Data["agentName"] == "history_expert" {
				if strings.Contains(e.Data["error"].(string), "forged") {
					t.Errorf("raw error leaked: %v", e.Data)
				}
				failedExpert = true
			}
			return nil
		})
		if err != nil || !failedExpert || !strings.Contains(res.Answer, "局限") {
			t.Fatalf("ops expert degrade failedExpert=%v res=%+v err=%v", failedExpert, res, err)
		}
	})

	t.Run("multi-chunk-stream-usage-and-partial-expert-usage", func(t *testing.T) {
		cm := &stubChatModel{
			generateFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.Message, error) {
				return nil, errors.New("expert timeout without usage")
			},
			streamFn: func(_ context.Context, _ int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				return schema.StreamReaderFromArray([]*schema.Message{
					{Role: schema.Assistant, Content: valid[:10], ResponseMeta: &schema.ResponseMeta{Usage: &schema.TokenUsage{PromptTokens: 120, CompletionTokens: 0}}},
					{Role: schema.Assistant, Content: valid[10:], ResponseMeta: &schema.ResponseMeta{Usage: &schema.TokenUsage{PromptTokens: 120, CompletionTokens: 45}}},
				}), nil
			},
		}
		rt, _, _, _ := newTestSetup(t, cm, "alarm-manual")
		var completedUsage *model.AIUsage
		res, err := rt.StreamChat(context.Background(), ports.AIWorkflowRequest{
			RunID: "partial-usage", WorkflowID: model.AlarmAnalysisWorkflowID, TenantID: "t1", Question: "root", OneShot: true,
			Review: &ports.AIReview{Evidence: [2]map[string]any{{"signal": 1}, {"nearby": 2}}, AllowedKeys: map[string]bool{"signal": true}},
		}, func(e ports.AIWorkflowEvent) error {
			if e.Type == "run.completed" {
				completedUsage = e.Usage
			}
			return nil
		})
		if err != nil || res.UsageReported || res.Usage.InputTokens != 120 || res.Usage.OutputTokens != 45 || completedUsage == nil || completedUsage.OutputTokens != 45 {
			t.Fatalf("partial/multi-chunk usage res=%+v eventUsage=%+v err=%v", res, completedUsage, err)
		}
	})

	t.Run("multi-turn-preamble-separation-and-structured-isolation", func(t *testing.T) {
		cm := &stubChatModel{
			streamFn: func(_ context.Context, call int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				if call == 1 {
					return schema.StreamReaderFromArray([]*schema.Message{
						schema.AssistantMessage("我先查询系统概况。", []schema.ToolCall{{ID: "t1", Type: "function", Function: schema.FunctionCall{Name: "query_system_overview", Arguments: "{}"}}}),
					}), nil
				}
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage("设备运行正常。", nil)}), nil
			},
		}
		rt, _, _, tokens := newTestSetup(t, cm)
		scopes := []string{auth.ScopeQuerySystemOverview}
		token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{Username: "admin", TenantID: "t1", Scopes: scopes}, "sep", scopes, nil, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		res, err := rt.StreamChat(context.Background(), ports.AIWorkflowRequest{
			TenantID: "t1", Actor: "admin", RunID: "sep", WorkflowID: "ops-assistant", Question: "系统概况", MCPToken: token,
		}, nil)
		if err != nil || res.Answer != "我先查询系统概况。\n\n设备运行正常。" {
			t.Fatalf("expected newline-separated multi-turn answer, got %q err=%v", res.Answer, err)
		}
	})

	t.Run("property-history-emits-chart-and-empty-expert-fails-cleanly", func(t *testing.T) {
		cm := &stubChatModel{}
		reply := func(call int, _ []*schema.Message) *schema.Message {
			switch call {
			case 1:
				return schema.AssistantMessage("", []schema.ToolCall{{ID: "h1", Type: "function", Function: schema.FunctionCall{Name: "query_property_history", Arguments: `{"deviceId":"sim-1432","propertyCode":"battery"}`}}})
			case 2:
				return schema.AssistantMessage("", []schema.ToolCall{{ID: "e1", Type: "function", Function: schema.FunctionCall{Name: "trend_expert", Arguments: `{"request":"call_1"}`}}})
			case 3:
				return schema.AssistantMessage("", nil) // empty expert content must fail cleanly
			default:
				return schema.AssistantMessage("已展示趋势并说明局限", nil)
			}
		}
		cm.generateFn = func(_ context.Context, n int, in []*schema.Message) (*schema.Message, error) {
			return reply(n, in), nil
		}
		cm.streamFn = func(_ context.Context, n int, in []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			return schema.StreamReaderFromArray([]*schema.Message{reply(n, in)}), nil
		}
		rt, _, repo, tokens := newTestSetup(t, cm, "ops-chat")
		ctx := context.Background()
		_ = repo.SaveStandardMessage(ctx, model.StandardMessage{MessageID: "m1", TenantID: "t1", DeviceID: "sim-1432", Timestamp: 1700000000000, Properties: map[string]any{"battery": 81.5}})
		_ = repo.SaveStandardMessage(ctx, model.StandardMessage{MessageID: "m2", TenantID: "t1", DeviceID: "sim-1432", Timestamp: 1700003600000, Properties: map[string]any{"battery": 92.0}})
		scopes := []string{auth.ScopeQueryPropertyHistory}
		token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{Username: "admin", TenantID: "t1", Scopes: scopes}, "chart-run", scopes, nil, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var hasChart, expertFailed bool
		res, err := rt.StreamChat(ctx, ports.AIWorkflowRequest{
			TenantID: "t1", Actor: "admin", RunID: "chart-run", WorkflowID: "ops-assistant", Question: "查电量曲线", MCPToken: token,
		}, func(e ports.AIWorkflowEvent) error {
			if e.Type == "tool.completed" && e.Tool == "query_property_history" {
				if chart, ok := e.Data["chart"].(map[string]any); ok && chart["property"] == "battery" && chart["min"] == 81.5 && chart["max"] == 92.0 {
					hasChart = true
				}
			}
			if e.Type == "tool.completed" && e.Tool == "trend_expert" && e.Success != nil && !*e.Success {
				expertFailed = true
			}
			return nil
		})
		if err != nil || !hasChart || !expertFailed || res.Answer == "" {
			t.Fatalf("hasChart=%v expertFailed=%v res=%+v err=%v", hasChart, expertFailed, res, err)
		}
	})

	t.Run("trend-expert-resolves-wrapped-ref-uses-compact-history-and-non-streaming", func(t *testing.T) {
		var expertPrompt string
		var expertStreamed bool
		cm := &stubChatModel{}
		cm.generateFn = func(_ context.Context, call int, in []*schema.Message) (*schema.Message, error) {
			if len(in) >= 2 {
				expertPrompt = in[len(in)-1].Content
			}
			return schema.AssistantMessage("电量从 92 降至 81.5，呈持续下降趋势，建议核查电池健康状态。", nil), nil
		}
		cm.streamFn = func(_ context.Context, call int, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			switch call {
			case 1:
				return schema.StreamReaderFromArray([]*schema.Message{
					schema.AssistantMessage("", []schema.ToolCall{{ID: "h1", Type: "function", Function: schema.FunctionCall{Name: "query_property_history", Arguments: `{"deviceId":"sim-1432","propertyCode":"battery"}`}}}),
				}), nil
			case 2:
				return schema.StreamReaderFromArray([]*schema.Message{
					schema.AssistantMessage("", []schema.ToolCall{{ID: "e1", Type: "function", Function: schema.FunctionCall{Name: "trend_expert", Arguments: `{"request":"证据编号 call_1（sim-1432 battery）"}`}}}),
				}), nil
			case 3:
				// If trend_expert used streaming instead of Generate, this branch is hit.
				expertStreamed = true
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage("streamed", nil)}), nil
			default:
				return schema.StreamReaderFromArray([]*schema.Message{schema.AssistantMessage("已结合设备趋势分析完成复核。", nil)}), nil
			}
		}
		rt, _, repo, tokens := newTestSetup(t, cm, "ops-chat")
		ctx := context.Background()
		for i := 0; i < 6; i++ {
			_ = repo.SaveStandardMessage(ctx, model.StandardMessage{
				MessageID:  "bat-" + string(rune('a'+i)),
				TenantID:   "t1",
				DeviceID:   "sim-1432",
				Timestamp:  1700000000000 + int64(i)*3600000,
				Properties: map[string]any{"battery": 92.0 - float64(i)*2.1},
			})
		}
		scopes := []string{auth.ScopeQueryPropertyHistory}
		token, err := tokens.IssueChatRunToken("t1", ports.AIRunIdentity{Username: "admin", TenantID: "t1", Scopes: scopes}, "trend-ok", scopes, nil, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var expertSucceeded bool
		res, err := rt.StreamChat(ctx, ports.AIWorkflowRequest{
			TenantID: "t1", Actor: "admin", RunID: "trend-ok", WorkflowID: "ops-assistant", Question: "用 trend_expert 复核 sim-1432 的 battery 电量曲线", MCPToken: token,
		}, func(e ports.AIWorkflowEvent) error {
			if e.Type == "tool.completed" && e.Tool == "trend_expert" && e.Success != nil && *e.Success {
				expertSucceeded = true
			}
			return nil
		})
		if err != nil || !expertSucceeded || expertStreamed {
			t.Fatalf("expertSucceeded=%v expertStreamed=%v res=%+v err=%v", expertSucceeded, expertStreamed, res, err)
		}
		if !strings.Contains(expertPrompt, `"property":"battery"`) || !strings.Contains(expertPrompt, `"samples"`) || strings.Contains(expertPrompt, "证据编号") {
			t.Fatalf("expected compact structured history evidence without model text, got: %s", expertPrompt)
		}
	})
}
