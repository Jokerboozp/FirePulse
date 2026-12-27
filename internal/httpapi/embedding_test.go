package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"

	"iot-platform/internal/adapters/knowledge"
	"iot-platform/internal/adapters/local"
	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/metrics"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/ports"
)

type embeddingConfigTestRuntime struct {
	config  ports.EmbeddingConfig
	updates int
}

func (e *embeddingConfigTestRuntime) CurrentConfig() ports.EmbeddingConfig { return e.config }
func (e *embeddingConfigTestRuntime) Configure(_ context.Context, cfg ports.EmbeddingConfig) error {
	e.config = cfg
	e.updates++
	return nil
}

func TestEmbeddingConfigurationPermissionsSecretsAndIndependentTest(t *testing.T) {
	repo := memory.NewRepository()
	archive, err := local.NewArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := core.New(devicescope.Wrap(repo), archive, local.NewBus(), local.NewRealtime(), parser.NewRegistry(parser.JSONParser{}), log)
	engine.KB = knowledge.NewLocal()
	api := New(config.Config{DevMode: true, RerankURL: "http://reranker:8080", LocalAIHosts: ports.DefaultLocalAIHosts}, engine, metrics.New(), log)
	runtime := &embeddingConfigTestRuntime{config: ports.EmbeddingConfig{BaseURL: "https://embedding.example/v1", Model: "text-embedding-v4", APIKey: "private-embedding-credential", Dimensions: 1024, BatchSize: 10, TimeoutSeconds: 60}}
	api.SetEmbeddingRuntime(runtime)
	server := newTestHTTPServer(api)
	defer server.Close()
	admin, err := api.auth.IssueWithVersion("admin", "tenant-a", "admin", api.adminSessionVersion(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	viewer, err := api.auth.IssueWithACL("viewer", "tenant-a", "viewer", nil, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	requestJSON(t, server.Client(), "GET", server.URL+"/api/v1/ai/embedding-config", viewer, nil, 403)
	view := requestJSON(t, server.Client(), "GET", server.URL+"/api/v1/ai/embedding-config", admin, nil, 200)
	raw, _ := json.Marshal(view)
	if strings.Contains(string(raw), runtime.config.APIKey) || view["apiKeyConfigured"] != true {
		t.Fatalf("credential view invalid: %s", raw)
	}
	if rerank, _ := view["rerank"].(map[string]any); rerank["enabled"] != true || rerank["local"] != true || rerank["model"] != bundledRerankModel {
		t.Fatalf("bundled reranker not shown: %s", raw)
	}
	// Updating settings for the same base URL with a blank key preserves the stored secret.
	sameHost := map[string]any{"baseUrl": "https://embedding.example/v1/", "model": "other-model", "dimensions": 768, "batchSize": 8, "timeoutSeconds": 30, "apiKey": ""}
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", viewer, sameHost, 403)
	if runtime.updates != 0 {
		t.Fatal("unauthorized configuration changed runtime")
	}
	saved := requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, sameHost, 200)
	if runtime.config.APIKey != "private-embedding-credential" || saved["dimensions"] != float64(768) {
		t.Fatal("blank key on same base URL did not preserve server credential")
	}
	// Changing baseUrl with a blank key must never forward or copy the previous host's secret.
	otherHost := map[string]any{"baseUrl": "https://other-embedding.example/v1", "model": "other-model", "dimensions": 768, "batchSize": 8, "timeoutSeconds": 30, "apiKey": ""}
	before := runtime.updates
	tested := requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/ai/embedding-test", admin, otherHost, 200)
	if tested["success"] != false || runtime.updates != before {
		t.Fatalf("cross-host test must require explicit key without changing config: %v", tested)
	}
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, otherHost, 200)
	if runtime.config.APIKey != "" {
		t.Fatal("switching baseUrl leaked previous server credential into new config")
	}
	// Restore a key and verify explicit clear still removes it on the same host.
	otherHost["apiKey"] = "new-host-secret"
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, otherHost, 200)
	if runtime.config.APIKey != "new-host-secret" {
		t.Fatal("explicit key was not saved")
	}
	otherHost["apiKey"] = ""
	otherHost["clearAPIKey"] = true
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, otherHost, 200)
	if runtime.config.APIKey != "" {
		t.Fatal("explicit credential clear ignored")
	}
	before = runtime.updates
	candidate := otherHost
	candidate["dimensions"] = 4096
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, candidate, 422)
	candidate["dimensions"] = 768
	// Plain HTTP is only for the bundled service (IOT_LOCAL_AI_HOSTS).
	candidate["baseUrl"] = "http://intranet-vectors:80/v1"
	requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, candidate, 422)
	if runtime.updates != before {
		t.Fatal("invalid vector configuration became active")
	}
	candidate["baseUrl"] = "http://embedding:8080/v1"
	if saved := requestJSON(t, server.Client(), "PUT", server.URL+"/api/v1/ai/embedding-config", admin, candidate, 200); saved["local"] != true {
		t.Fatalf("bundled vector service without a key rejected: %v", saved)
	}
	if routeMenu("/api/v1/ai/embedding-config") != "aiProviders" || routeMenu("/api/v1/ai/embedding-test") != "aiProviders" {
		t.Fatal("embedding settings escaped model-management permission scope")
	}
}

type toggleFailKB struct {
	*knowledge.Local
	indexErr  error
	searchErr error
}

func (k *toggleFailKB) IndexKnowledge(ctx context.Context, input ports.KnowledgeIndexInput) error {
	if k.indexErr != nil {
		return k.indexErr
	}
	return k.Local.IndexKnowledge(ctx, input)
}

func (k *toggleFailKB) SearchKnowledge(ctx context.Context, query ports.KnowledgeSearchRequest) ([]ports.KnowledgeHit, error) {
	if k.searchErr != nil {
		return nil, k.searchErr
	}
	return k.Local.SearchKnowledge(ctx, query)
}

type toggleFailArchive struct {
	ports.Archive
	putErr error
}

func (a *toggleFailArchive) PutObject(ctx context.Context, bucket, key string, r io.Reader, size int64, contentType string) (string, error) {
	if a.putErr != nil {
		return "", a.putErr
	}
	return a.Archive.PutObject(ctx, bucket, key, r, size, contentType)
}

func TestKnowledgeNilLoggerAndSeedIndexFailureRecovery(t *testing.T) {
	repo := memory.NewRepository()
	baseArchive, err := local.NewArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	archive := &toggleFailArchive{Archive: baseArchive}
	kb := &toggleFailKB{Local: knowledge.NewLocal()}
	engine := &core.Engine{Repo: devicescope.Wrap(repo), Archive: archive, KB: kb, Clock: ports.RealClock{}, Bus: local.NewBus(), Realtime: local.NewRealtime()}
	// Explicitly pass nil logger to verify error paths never panic.
	api := New(config.Config{DevMode: true, AdminUser: "admin", AdminTenants: []string{"tenant-a"}, JWTSecret: "knowledge-nil-logger-test-secret-012345"}, engine, metrics.New(), nil)
	server := newTestHTTPServer(api)
	defer server.Close()
	admin, err := api.auth.IssueWithVersion("admin", "tenant-a", "admin", api.adminSessionVersion(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Search failure with nil logger returns 502 instead of panicking.
	kb.searchErr = errors.New("vector backend down")
	requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/ai/workflows/alarm-handler/knowledge-binding/test", admin, map[string]any{"question": "烟感报警怎么排查", "topK": 3, "minScore": 0.1}, 502)
	kb.searchErr = nil

	// 2. Upload & seed archive PutObject failures with nil logger return 502 instead of panicking.
	archive.putErr = errors.New("disk full")
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, _ := mw.CreateFormFile("file", "sop.md")
	_, _ = fw.Write([]byte("# SOP\n检查烟感"))
	_ = mw.WriteField("workflowId", model.AlarmAnalysisWorkflowID)
	_ = mw.Close()
	req, _ := http.NewRequest("POST", server.URL+"/api/v1/knowledge/documents", &body)
	req.Header.Set("Authorization", "Bearer "+admin)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 502 {
		t.Fatalf("upload archive error status=%d, want 502", resp.StatusCode)
	}
	requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/knowledge/seeds/fire-safety", admin, map[string]any{"workflowId": model.AlarmAnalysisWorkflowID}, 502)
	archive.putErr = nil

	// 3. Seed sync indexing failure marks docs INDEX_FAILED (not UPLOADED), returns 502, and retries cleanly.
	kb.indexErr = errors.New("index write failed")
	requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/knowledge/seeds/fire-safety", admin, map[string]any{"workflowId": model.AlarmAnalysisWorkflowID}, 502)
	docs, err := repo.ListKnowledgeDocs(context.Background(), "tenant-a")
	if err != nil || len(docs) == 0 {
		t.Fatalf("expected failed seed docs to be recorded: len=%d err=%v", len(docs), err)
	}
	for _, doc := range docs {
		if doc.Status != "INDEX_FAILED" || doc.Metadata["indexError"] != kb.indexErr.Error() {
			t.Fatalf("seed doc stuck in status=%q metadata=%v", doc.Status, doc.Metadata)
		}
	}
	// Older versions left these seeds in UPLOADED on synchronous indexing failure.
	docs[0].Status = "UPLOADED"
	if err := repo.SaveKnowledgeDoc(context.Background(), docs[0]); err != nil {
		t.Fatal(err)
	}
	// Once indexing recovers, re-seeding re-indexes the failed docs without creating duplicates.
	kb.indexErr = nil
	res := requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/knowledge/seeds/fire-safety", admin, map[string]any{"workflowId": model.AlarmAnalysisWorkflowID}, 200)
	if int(res["created"].(float64)) != len(docs) || int(res["skipped"].(float64)) != 0 {
		t.Fatalf("unexpected retry seed response: %+v", res)
	}
	docsAfter, err := repo.ListKnowledgeDocs(context.Background(), "tenant-a")
	if err != nil || len(docsAfter) != len(docs) {
		t.Fatalf("re-seed duplicated docs: before=%d after=%d err=%v", len(docs), len(docsAfter), err)
	}
	for _, doc := range docsAfter {
		if doc.Status != "INDEXED" {
			t.Fatalf("expected INDEXED after retry, got %q", doc.Status)
		}
	}
	// Subsequent call is idempotent and skips all indexed seeds.
	res2 := requestJSON(t, server.Client(), "POST", server.URL+"/api/v1/knowledge/seeds/fire-safety", admin, map[string]any{"workflowId": model.AlarmAnalysisWorkflowID}, 200)
	if int(res2["created"].(float64)) != 0 || int(res2["skipped"].(float64)) != len(docs) {
		t.Fatalf("unexpected idempotent seed response: %+v", res2)
	}
}
