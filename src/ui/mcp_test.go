package ui

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
)

type mcpFixture struct {
	server *Server
	token  string
}

func newMCPFixture(t *testing.T) *mcpFixture {
	t.Helper()
	now := time.Now().UTC()
	jobs := []api.RenovateJob{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "job-a", Namespace: "team-a"},
			Spec: api.RenovateJobSpec{
				Schedule:         "0 3 * * *",
				Image:            "renovate/renovate:latest",
				Parallelism:      2,
				DiscoveryFilters: []string{"org/*"},
				DiscoverTopics:   []string{"deps"},
				Provider: &api.RenovateProvider{
					Name:     "github",
					Endpoint: "https://api.github.com",
				},
				SecretRef: "super-secret-ref",
				RenovateConfig: &api.RenovateJobConfig{
					Inline: "module.exports = { token: 'RAW_SETTING_SECRET' };",
				},
				ExtraEnv: []corev1.EnvVar{{Name: "SECRET_ENV", Value: "TOP_SECRET_ENV_VALUE"}},
				Webhook: &api.RenovateWebhook{
					Enabled: true,
					Authentication: &api.RenovateWebhookAuth{
						Enabled:   true,
						SecretRef: &api.RenovateSecretKeyReference{Name: "WEBHOOK_TOKEN_SECRET", Key: "WEBHOOK_TOKEN_VALUE"},
					},
				},
			},
			Status: api.RenovateJobStatus{Conditions: []metav1.Condition{{Type: api.ConditionAccepted, Status: metav1.ConditionTrue}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "job-b", Namespace: "team-b"},
			Spec: api.RenovateJobSpec{
				Schedule: "0 4 * * *",
				Provider: &api.RenovateProvider{Name: "gitlab", PublicEndpoint: "https://gitlab.example.com"},
				Suspend:  boolPtr(true),
			},
			Status: api.RenovateJobStatus{Conditions: []metav1.Condition{{Type: api.ConditionAccepted, Status: metav1.ConditionFalse, Message: "refused by policy"}}},
		},
	}

	projects := map[string][]crdmanager.RenovateProjectStatus{
		"team-a/job-a": {
			{
				Name:      "org/repo-one",
				Namespace: "team-a",
				RenovateProjectState: api.RenovateProjectState{
					Status:               api.JobStatusRunning,
					Priority:             2,
					LastTransition:       metav1.Time{Time: now},
					Duration:             stringPtr("42s"),
					RenovateResultStatus: stringPtr("success"),
					LogIssues:            &api.LogIssues{WarnCount: 1, ErrorCount: 0},
					PRActivity:           &api.PRActivity{Created: 2, Updated: 1},
				},
			},
			{
				Name:      "org/repo-two",
				Namespace: "team-a",
				RenovateProjectState: api.RenovateProjectState{
					Status:         api.JobStatusFailed,
					LastTransition: metav1.Time{Time: now.Add(-time.Hour)},
				},
			},
		},
		"team-b/job-b": {
			{
				Name:      "group/repo-three",
				Namespace: "team-b",
				RenovateProjectState: api.RenovateProjectState{
					Status: api.JobStatusCompleted,
				},
			},
		},
	}

	manager := &mockRenovateJobManager{
		listEffectiveRenovateJobsFullFunc: func(context.Context) ([]api.RenovateJob, error) {
			return jobs, nil
		},
		getRenovateJobFunc: func(_ context.Context, name, namespace string) (*api.RenovateJob, error) {
			for i := range jobs {
				if jobs[i].Name == name && jobs[i].Namespace == namespace {
					return &jobs[i], nil
				}
			}
			return nil, apierrors.NewNotFound(schema.GroupResource{Group: "renovate-operator.mogenius.com", Resource: "renovatejobs"}, name)
		},
		getProjectsForRenovateJobFunc: func(_ context.Context, job crdmanager.RenovateJobIdentifier) ([]crdmanager.RenovateProjectStatus, error) {
			return projects[job.Namespace+"/"+job.Name], nil
		},
		streamLogsForProjectFunc: func(_ context.Context, _ crdmanager.RenovateJobIdentifier, _ string) (io.ReadCloser, error) {
			payload := `{"msg":"one"}` + "\n" +
				`{"msg":"two"}` + "\n" +
				`{"msg":"three"}` + "\n" +
				`{"msg":"four"}` + "\n" +
				`{"msg":"five"}` + "\n"
			return io.NopCloser(strings.NewReader(payload)), nil
		},
	}

	discovery := &mockDiscoveryAgent{
		getDiscoveryJobStatusFunc: func(_ context.Context, job *api.RenovateJob) (api.RenovateProjectStatus, error) {
			if job.Name == "job-b" {
				return api.JobStatusRunning, nil
			}
			return api.JobStatusCompleted, nil
		},
	}

	server := &Server{
		manager:   manager,
		discovery: discovery,
		scheduler: &mockScheduler{},
		logger:    logr.Discard(),
		version:   "test-version",
		mcpToken:  "test-mcp-token",
	}
	return &mcpFixture{server: server, token: "test-mcp-token"}
}

func boolPtr(v bool) *bool       { return &v }
func stringPtr(v string) *string { return &v }

func (f *mcpFixture) do(t *testing.T, method, body, auth string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/api/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	f.server.handleMCP(rec, req)
	return rec
}

type mcpTestEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

func decodeMCPEnvelope(t *testing.T, rec *httptest.ResponseRecorder) mcpTestEnvelope {
	t.Helper()
	var env mcpTestEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("invalid JSON-RPC envelope (%q): %v", rec.Body.String(), err)
	}
	return env
}

type mcpToolOutcome struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	StructuredContent map[string]any `json:"structuredContent"`
	IsError           bool           `json:"isError"`
}

func callTool(t *testing.T, f *mcpFixture, name string, args any) (mcpToolOutcome, *rpcError) {
	t.Helper()
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": name, "arguments": args},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	rec := f.do(t, http.MethodPost, string(b), "Bearer "+f.token)
	if rec.Code != http.StatusOK {
		t.Fatalf("tool %s: expected HTTP 200, got %d: %s", name, rec.Code, rec.Body.String())
	}
	env := decodeMCPEnvelope(t, rec)
	if env.Error != nil {
		return mcpToolOutcome{}, env.Error
	}
	var out mcpToolOutcome
	if err := json.Unmarshal(env.Result, &out); err != nil {
		t.Fatalf("tool %s: decode result: %v", name, err)
	}
	return out, nil
}

func TestMCP_InitializeToolsListAndPing(t *testing.T) {
	f := newMCPFixture(t)

	w := f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}`, "Bearer "+f.token)
	if w.Code != http.StatusOK {
		t.Fatalf("initialize: expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if got := w.Header().Get("MCP-Protocol-Version"); got != "2025-06-18" {
		t.Errorf("MCP-Protocol-Version = %q, want 2025-06-18", got)
	}
	if got := w.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	env := decodeMCPEnvelope(t, w)
	if env.Error != nil {
		t.Fatalf("initialize RPC error: %+v", env.Error)
	}
	var init struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools struct {
				ListChanged bool `json:"listChanged"`
			} `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
		Instructions string `json:"instructions"`
	}
	if err := json.Unmarshal(env.Result, &init); err != nil {
		t.Fatalf("decode initialize: %v", err)
	}
	if init.ProtocolVersion != "2025-06-18" {
		t.Errorf("negotiated protocol = %q, want 2025-06-18", init.ProtocolVersion)
	}
	if init.ServerInfo.Name != "renovate-operator" || init.ServerInfo.Version != "1.0.0" {
		t.Errorf("serverInfo = %+v", init.ServerInfo)
	}
	if init.Capabilities.Tools.ListChanged {
		t.Error("tools.listChanged must be false")
	}
	if init.Instructions == "" {
		t.Error("expected non-empty instructions")
	}

	// Unsupported protocol falls back to the newest supported revision.
	w = f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":8,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}`, "Bearer "+f.token)
	env = decodeMCPEnvelope(t, w)
	if err := json.Unmarshal(env.Result, &init); err != nil {
		t.Fatalf("decode fallback initialize: %v", err)
	}
	if init.ProtocolVersion != "2025-11-25" {
		t.Errorf("fallback protocol = %q, want 2025-11-25", init.ProtocolVersion)
	}

	// Notifications have no id and get 202 with an empty body.
	wn := f.do(t, http.MethodPost, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, "Bearer "+f.token)
	if wn.Code != http.StatusAccepted {
		t.Errorf("notification: expected 202, got %d", wn.Code)
	}
	if wn.Body.Len() != 0 {
		t.Errorf("notification: expected empty body, got %q", wn.Body.String())
	}

	wl := f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, "Bearer "+f.token)
	if wl.Code != http.StatusOK {
		t.Fatalf("tools/list: expected 200, got %d", wl.Code)
	}
	lenv := decodeMCPEnvelope(t, wl)
	if lenv.Error != nil {
		t.Fatalf("tools/list RPC error: %+v", lenv.Error)
	}
	var list struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(lenv.Result, &list); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if len(list.Tools) != 6 {
		t.Errorf("expected 6 tools, got %d", len(list.Tools))
	}
	names := map[string]bool{}
	for _, tool := range list.Tools {
		names[tool.Name] = true
		if tool.Description == "" {
			t.Errorf("tool %s has empty description", tool.Name)
		}
		if tool.InputSchema["type"] != "object" {
			t.Errorf("tool %s schema type = %v, want object", tool.Name, tool.InputSchema["type"])
		}
	}
	for _, want := range []string{
		"list_renovatejobs", "get_renovatejob", "get_job_status",
		"list_projects", "get_project_logs", "get_operator_status",
	} {
		if !names[want] {
			t.Errorf("tools/list missing %s", want)
		}
	}

	wp := f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":3,"method":"ping"}`, "Bearer "+f.token)
	penv := decodeMCPEnvelope(t, wp)
	if penv.Error != nil {
		t.Fatalf("ping RPC error: %+v", penv.Error)
	}
	if strings.TrimSpace(string(penv.Result)) != "{}" {
		t.Errorf("ping result = %s, want {}", penv.Result)
	}
}

func TestMCP_AuthMethodAndProtocolErrors(t *testing.T) {
	f := newMCPFixture(t)

	// Non-POST methods get 405 with Allow: POST.
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		w := f.do(t, method, "", "Bearer "+f.token)
		if w.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s: expected 405, got %d", method, w.Code)
		}
		if w.Header().Get("Allow") != "POST" {
			t.Errorf("%s: Allow = %q, want POST", method, w.Header().Get("Allow"))
		}
	}

	// Missing, wrong and non-bearer credentials get 401 JSON + WWW-Authenticate.
	body := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
	for _, auth := range []string{"", "Bearer wrong-token", "Basic dXNlcjpwYXNz", "test-mcp-token"} {
		w := f.do(t, http.MethodPost, body, auth)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("auth %q: expected 401, got %d", auth, w.Code)
		}
		if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
			t.Errorf("auth %q: WWW-Authenticate = %q, want Bearer", auth, got)
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("auth %q: Content-Type = %q, want JSON", auth, ct)
		}
		if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32001 {
			t.Errorf("auth %q: expected -32001, got %+v", auth, env.Error)
		}
	}

	// An unconfigured endpoint (empty token) stays closed.
	disabled := newMCPFixture(t)
	disabled.server.mcpToken = ""
	if w := disabled.do(t, http.MethodPost, body, "Bearer "); w.Code != http.StatusUnauthorized {
		t.Errorf("disabled endpoint: expected 401, got %d", w.Code)
	}
	if w := disabled.do(t, http.MethodPost, body, "Bearer test-mcp-token"); w.Code != http.StatusUnauthorized {
		t.Errorf("disabled endpoint with old token: expected 401, got %d", w.Code)
	}

	// Malformed JSON and invalid JSON-RPC requests.
	w := f.do(t, http.MethodPost, `{not-json`, "Bearer "+f.token)
	if w.Code != http.StatusBadRequest {
		t.Errorf("malformed JSON: expected 400, got %d", w.Code)
	}
	if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32700 {
		t.Errorf("malformed JSON: expected -32700, got %+v", env.Error)
	}
	w = f.do(t, http.MethodPost, `{"jsonrpc":"1.0","id":1,"method":"ping"}`, "Bearer "+f.token)
	if w.Code != http.StatusBadRequest {
		t.Errorf("invalid version: expected 400, got %d", w.Code)
	}
	if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32600 {
		t.Errorf("invalid version: expected -32600, got %+v", env.Error)
	}
	w = f.do(t, http.MethodPost, `[]`, "Bearer "+f.token)
	if w.Code != http.StatusBadRequest {
		t.Errorf("batch: expected 400, got %d", w.Code)
	}
	if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32600 {
		t.Errorf("batch: expected -32600, got %+v", env.Error)
	}

	// Unknown method and unknown tool are protocol errors.
	w = f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":4,"method":"does/not/exist"}`, "Bearer "+f.token)
	if w.Code != http.StatusOK {
		t.Errorf("unknown method: expected 200, got %d", w.Code)
	}
	if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32601 {
		t.Errorf("unknown method: expected -32601, got %+v", env.Error)
	}
	w = f.do(t, http.MethodPost, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope"}}`, "Bearer "+f.token)
	if env := decodeMCPEnvelope(t, w); env.Error == nil || env.Error.Code != -32602 {
		t.Errorf("unknown tool: expected -32602, got %+v", env.Error)
	}

	// Bad tool arguments become a tool error, not an RPC error.
	out, rpcErr := callTool(t, f, "list_projects", "not-an-object")
	if rpcErr != nil {
		t.Fatalf("invalid arguments should be a tool error, got RPC error %+v", rpcErr)
	}
	if !out.IsError || len(out.Content) == 0 || !strings.Contains(out.Content[0].Text, "invalid tool arguments") {
		t.Errorf("expected tool error for invalid arguments, got %+v", out)
	}

	// Oversized request bodies are rejected with 413.
	huge := make([]byte, mcpMaxRequestBody+1)
	for i := range huge {
		huge[i] = ' '
	}
	req := httptest.NewRequest(http.MethodPost, "/api/mcp", bytes.NewReader(huge))
	req.Header.Set("Authorization", "Bearer "+f.token)
	rec := httptest.NewRecorder()
	f.server.handleMCP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body: expected 413, got %d", rec.Code)
	}
	if env := decodeMCPEnvelope(t, rec); env.Error == nil || env.Error.Code != -32600 {
		t.Errorf("oversized body: expected -32600, got %+v", env.Error)
	}
}

func TestMCP_ReadOnlyToolsAndFilters(t *testing.T) {
	f := newMCPFixture(t)

	// list_renovatejobs returns summaries and filters.
	out, rpcErr := callTool(t, f, "list_renovatejobs", map[string]any{})
	if rpcErr != nil || out.IsError {
		t.Fatalf("list_renovatejobs failed: rpc=%+v isErr=%v text=%s", rpcErr, out.IsError, outcomeText(out))
	}
	if got := numFrom(out.StructuredContent["count"]); got != 2 {
		t.Errorf("count = %d, want 2", got)
	}
	jobs := sliceFrom(t, out.StructuredContent["jobs"])
	if len(jobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(jobs))
	}
	if jobs[0]["name"] != "job-a" || jobs[0]["platform"] != "github" || jobs[0]["suspended"] != false {
		t.Errorf("unexpected first job: %+v", jobs[0])
	}
	if jobs[0]["discovery_status"] != "completed" || numFrom(jobs[0]["project_count"]) != 2 {
		t.Errorf("unexpected first job status: %+v", jobs[0])
	}
	if jobs[1]["name"] != "job-b" || jobs[1]["suspended"] != true || jobs[1]["accepted"] != false || jobs[1]["accepted_message"] != "refused by policy" {
		t.Errorf("unexpected second job: %+v", jobs[1])
	}
	if jobs[1]["discovery_status"] != "running" || jobs[1]["next_schedule"] != nil {
		t.Errorf("unexpected suspended job scheduling: %+v", jobs[1])
	}

	// Sensitive raw settings and secret values must never appear.
	for _, forbidden := range []string{
		"RAW_SETTING_SECRET", "TOP_SECRET_ENV_VALUE", "WEBHOOK_TOKEN_VALUE",
		"super-secret-ref", "WEBHOOK_TOKEN_SECRET", "extraEnv", "renovateConfig", "webhook", "secretRef",
	} {
		if strings.Contains(outcomeText(out), forbidden) {
			t.Errorf("list_renovatejobs leaked forbidden content %q: %s", forbidden, outcomeText(out))
		}
	}
	out, rpcErr = callTool(t, f, "get_renovatejob", map[string]any{"name": "job-a", "namespace": "team-a"})
	if rpcErr != nil {
		t.Fatalf("get_renovatejob rpc error: %+v", rpcErr)
	}
	out, rpcErr = callTool(t, f, "get_renovatejob", map[string]any{"name": "job-a"})
	if rpcErr != nil || out.IsError {
		t.Fatalf("get_renovatejob failed: rpc=%+v isErr=%v text=%s", rpcErr, out.IsError, outcomeText(out))
	}
	raw := outcomeText(out)
	for _, forbidden := range []string{
		"RAW_SETTING_SECRET", "TOP_SECRET_ENV_VALUE", "WEBHOOK_TOKEN_VALUE",
		"super-secret-ref", "WEBHOOK_TOKEN_SECRET", "extraEnv", "renovateConfig", "webhook", "secretRef",
	} {
		if strings.Contains(raw, forbidden) {
			t.Errorf("response leaked forbidden content %q: %s", forbidden, raw)
		}
	}
	if jobMap, ok := out.StructuredContent["job"].(map[string]any); !ok || jobMap["name"] != "job-a" {
		t.Errorf("unexpected job in get_renovatejob: %+v", out.StructuredContent)
	}
	if numFrom(out.StructuredContent["projects_total"]) != 2 || len(sliceFrom(t, out.StructuredContent["projects"])) != 2 {
		t.Errorf("unexpected projects in get_renovatejob: %+v", out.StructuredContent)
	}

	// Filters: namespace, platform, suspended, accepted, query, and limit.
	for _, tc := range []struct {
		args map[string]any
		want int
	}{
		{map[string]any{"namespace": "team-b"}, 1},
		{map[string]any{"platform": "GITHUB"}, 1},
		{map[string]any{"suspended": true}, 1},
		{map[string]any{"accepted": false}, 1},
		{map[string]any{"query": "job-a"}, 1},
		{map[string]any{"limit": 1}, 1},
	} {
		res, rpcErr := callTool(t, f, "list_renovatejobs", tc.args)
		if rpcErr != nil || res.IsError {
			t.Fatalf("list_renovatejobs %v failed: rpc=%+v isErr=%v", tc.args, rpcErr, res.IsError)
		}
		if got := numFrom(res.StructuredContent["count"]); got != tc.want {
			t.Errorf("list_renovatejobs %v count = %d, want %d", tc.args, got, tc.want)
		}
	}
	res, _ := callTool(t, f, "list_renovatejobs", map[string]any{"limit": 1})
	if numFrom(res.StructuredContent["total_matched"]) != 2 {
		t.Errorf("limited list should still report total_matched=2: %+v", res.StructuredContent)
	}

	// get_job_status and get_renovatejob not-found errors.
	out, _ = callTool(t, f, "get_job_status", map[string]any{"name": "job-a", "namespace": "team-a"})
	if out.IsError {
		t.Fatalf("get_job_status failed: %s", outcomeText(out))
	}
	jobMap := out.StructuredContent["job"].(map[string]any)
	if numFrom(jobMap["projects_by_status"].(map[string]any)["running"]) != 1 ||
		numFrom(jobMap["projects_by_status"].(map[string]any)["failed"]) != 1 {
		t.Errorf("unexpected project counts: %+v", jobMap["projects_by_status"])
	}
	out, _ = callTool(t, f, "get_renovatejob", map[string]any{"name": "missing"})
	if !out.IsError || !strings.Contains(outcomeText(out), "not found") {
		t.Errorf("expected not found tool error, got isError=%v text=%s", out.IsError, outcomeText(out))
	}
	out, _ = callTool(t, f, "get_renovatejob", map[string]any{})
	if !out.IsError || !strings.Contains(outcomeText(out), "name is required") {
		t.Errorf("expected missing name tool error, got isError=%v text=%s", out.IsError, outcomeText(out))
	}

	// list_projects filters and project details.
	out, rpcErr = callTool(t, f, "list_projects", map[string]any{})
	if rpcErr != nil || out.IsError {
		t.Fatalf("list_projects failed: rpc=%+v isErr=%v text=%s", rpcErr, out.IsError, outcomeText(out))
	}
	if numFrom(out.StructuredContent["count"]) != 3 {
		t.Errorf("expected 3 projects, got %v", out.StructuredContent["count"])
	}
	projects := sliceFrom(t, out.StructuredContent["projects"])
	if projects[0]["project"] != "org/repo-one" || projects[0]["duration"] != "42s" {
		t.Errorf("unexpected first project: %+v", projects[0])
	}
	if _, ok := projects[0]["log_issues"]; !ok {
		t.Errorf("expected log_issues summary: %+v", projects[0])
	}
	out, _ = callTool(t, f, "list_projects", map[string]any{"status": "failed"})
	if numFrom(out.StructuredContent["count"]) != 1 || sliceFrom(t, out.StructuredContent["projects"])[0]["project"] != "org/repo-two" {
		t.Errorf("status filter failed: %+v", out.StructuredContent)
	}
	out, _ = callTool(t, f, "list_projects", map[string]any{"job": "job-b", "query": "three"})
	if numFrom(out.StructuredContent["count"]) != 1 || sliceFrom(t, out.StructuredContent["projects"])[0]["renovate_job"] != "job-b" {
		t.Errorf("job/query filter failed: %+v", out.StructuredContent)
	}
	out, _ = callTool(t, f, "list_projects", map[string]any{"status": "bogus"})
	if !out.IsError || !strings.Contains(outcomeText(out), "invalid status") {
		t.Errorf("expected invalid status tool error, got isError=%v text=%s", out.IsError, outcomeText(out))
	}

	// get_project_logs returns a bounded tail.
	out, rpcErr = callTool(t, f, "get_project_logs", map[string]any{
		"name": "job-a", "namespace": "team-a", "project": "org/repo-one", "lines": 2,
	})
	if rpcErr != nil || out.IsError {
		t.Fatalf("get_project_logs failed: rpc=%+v isErr=%v text=%s", rpcErr, out.IsError, outcomeText(out))
	}
	lines := stringSliceFrom(t, out.StructuredContent["lines"])
	if len(lines) != 2 || lines[0] != `{"msg":"four"}` || lines[1] != `{"msg":"five"}` {
		t.Errorf("expected last two log lines, got %+v", lines)
	}
	if out.StructuredContent["truncated"] != true {
		t.Errorf("expected truncated=true, got %v", out.StructuredContent["truncated"])
	}
	out, _ = callTool(t, f, "get_project_logs", map[string]any{
		"name": "job-a", "project": "org/does-not-exist",
	})
	if !out.IsError || !strings.Contains(outcomeText(out), "project not found") {
		t.Errorf("expected project not found tool error, got isError=%v text=%s", out.IsError, outcomeText(out))
	}

	// get_operator_status is read-only and exposes no raw settings.
	out, rpcErr = callTool(t, f, "get_operator_status", map[string]any{})
	if rpcErr != nil || out.IsError {
		t.Fatalf("get_operator_status failed: rpc=%+v isErr=%v text=%s", rpcErr, out.IsError, outcomeText(out))
	}
	if out.StructuredContent["version"] != "test-version" || out.StructuredContent["auth_enabled"] != false {
		t.Errorf("unexpected operator status: %+v", out.StructuredContent)
	}
	if numFrom(out.StructuredContent["total_jobs"]) != 2 {
		t.Errorf("expected total_jobs=2, got %v", out.StructuredContent["total_jobs"])
	}
	if strings.Contains(outcomeText(out), "RAW_SETTING_SECRET") {
		t.Errorf("operator status leaked raw settings")
	}
}

func TestMCP_ProjectLogsStreamingTimeoutIsBounded(t *testing.T) {
	f := newMCPFixture(t)
	f.server.manager.(*mockRenovateJobManager).streamLogsForProjectFunc = func(context.Context, crdmanager.RenovateJobIdentifier, string) (io.ReadCloser, error) {
		pr, pw := io.Pipe()
		// Never write: the reader must return bounded by the timeout.
		_ = pw
		return pr, nil
	}
	start := time.Now()
	out, rpcErr := callTool(t, f, "get_project_logs", map[string]any{
		"name": "job-a", "project": "org/repo-one", "lines": 5, "timeout_seconds": 1,
	})
	if rpcErr != nil || out.IsError {
		t.Fatalf("log timeout call failed: rpc=%+v isErr=%v", rpcErr, out.IsError)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("log call took too long: %s", elapsed)
	}
	if out.StructuredContent["timed_out"] != true {
		t.Errorf("expected timed_out=true, got %+v", out.StructuredContent)
	}
	if len(stringSliceFrom(t, out.StructuredContent["lines"])) != 0 {
		t.Errorf("expected no lines, got %+v", out.StructuredContent["lines"])
	}
}

func TestMCP_RouteMountedBeforeAuthMiddleware(t *testing.T) {
	setBasePath(t, "")
	f := newMCPFixture(t)
	// Browser auth is configured; the MCP route must still work with bearer only.
	server := NewServer(f.server.manager, f.server.discovery, f.server.scheduler, logr.Discard(), nil, "test-version", &OIDCAuth{}, AccessDefaults{}, SetupEnvironment{}).WithMCPToken(f.token)
	handler := server.buildHTTPHandler()

	req := httptest.NewRequest(http.MethodPost, "/api/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Header.Set("Authorization", "Bearer "+f.token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("MCP through auth-wrapped server: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	// Missing bearer must get the MCP 401 JSON, not an OAuth redirect or login loop.
	req = httptest.NewRequest(http.MethodPost, "/api/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized MCP with auth configured: expected 401, got %d", rec.Code)
	}
	if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
		t.Errorf("WWW-Authenticate = %q, want Bearer", got)
	}
}

func outcomeText(o mcpToolOutcome) string {
	if len(o.Content) > 0 {
		return o.Content[0].Text
	}
	return ""
}

func numFrom(v any) int {
	if f, ok := v.(float64); ok {
		return int(f)
	}
	return -1
}

func stringSliceFrom(t *testing.T, v any) []string {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("expected array, got %T", v)
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("expected string item, got %T", item)
		}
		out = append(out, s)
	}
	return out
}

func sliceFrom(t *testing.T, v any) []map[string]any {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("expected array, got %T", v)
	}
	out := make([]map[string]any, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("expected object item, got %T", item)
		}
		out = append(out, m)
	}
	return out
}
