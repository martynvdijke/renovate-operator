package ui

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	mcpServerName       = "renovate-operator"
	mcpServerVersion    = "1.0.0"
	mcpLatestProtocol   = "2025-11-25"
	mcpMaxRequestBody   = 4 << 20
	mcpDefaultListLimit = 100
	mcpMaxListLimit     = 500
	mcpDefaultLogLines  = 100
	mcpMaxLogLines      = 500
	mcpMaxLogLineBytes  = 64 << 10
	mcpMaxLogReadBytes  = 4 << 20
	mcpDefaultLogTime   = 5
	mcpMaxLogTime       = 30
)

// mcpSupportedProtocols lists the MCP revisions this server's initialize
// handshake supports.
var mcpSupportedProtocols = []string{
	"2024-11-05",
	"2025-03-26",
	"2025-06-18",
	"2025-11-25",
}

var mcpNullID = json.RawMessage("null")

// WithMCPToken configures the bearer token for the read-only MCP endpoint.
// The endpoint is active only when the token is non-empty.
func (s *Server) WithMCPToken(token string) *Server {
	s.mcpToken = strings.TrimSpace(token)
	return s
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// handleMCP is the HTTP entry point for the read-only MCP server at /api/mcp.
// It implements JSON-RPC 2.0 over HTTP (Streamable HTTP POST only) and is
// mounted outside the browser auth middleware so bearer tokens work without a
// login session.
func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("MCP-Protocol-Version", mcpLatestProtocol)

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		s.writeMCPError(w, http.StatusMethodNotAllowed, mcpNullID, &rpcError{Code: -32600, Message: "method not allowed; use POST"})
		return
	}

	if !s.mcpAuthorized(r) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		s.writeMCPError(w, http.StatusUnauthorized, mcpNullID, &rpcError{Code: -32001, Message: "unauthorized"})
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, mcpMaxRequestBody+1))
	if err != nil {
		s.writeMCPError(w, http.StatusBadRequest, mcpNullID, &rpcError{Code: -32700, Message: "failed to read request body"})
		return
	}
	if len(body) > mcpMaxRequestBody {
		s.writeMCPError(w, http.StatusRequestEntityTooLarge, mcpNullID, &rpcError{Code: -32600, Message: "request body too large"})
		return
	}

	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(trimmed, "[") {
		s.writeMCPError(w, http.StatusBadRequest, mcpNullID, &rpcError{Code: -32600, Message: "JSON-RPC batch requests are not supported"})
		return
	}

	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.writeMCPError(w, http.StatusBadRequest, mcpNullID, &rpcError{Code: -32700, Message: "parse error"})
		return
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		id := req.ID
		if len(id) == 0 {
			id = mcpNullID
		}
		s.writeMCPError(w, http.StatusBadRequest, id, &rpcError{Code: -32600, Message: "invalid JSON-RPC request"})
		return
	}

	// JSON-RPC notifications carry no id and expect no response body.
	if len(req.ID) == 0 {
		w.Header().Set("MCP-Protocol-Version", mcpNegotiateProtocol(req))
		w.WriteHeader(http.StatusAccepted)
		return
	}

	w.Header().Set("MCP-Protocol-Version", mcpNegotiateProtocol(req))
	result, rpcErr := s.dispatchMCP(r.Context(), req)
	if rpcErr != nil {
		s.writeMCPJSON(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: rpcErr})
		return
	}
	s.writeMCPJSON(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result})
}

func (s *Server) writeMCPJSON(w http.ResponseWriter, status int, resp rpcResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) writeMCPError(w http.ResponseWriter, status int, id json.RawMessage, rpcErr *rpcError) {
	s.writeMCPJSON(w, status, rpcResponse{JSONRPC: "2.0", ID: id, Error: rpcErr})
}

func mcpSupportedProtocol(version string) bool {
	for _, v := range mcpSupportedProtocols {
		if version == v {
			return true
		}
	}
	return false
}

func mcpNegotiateProtocol(req rpcRequest) string {
	if req.Method == "initialize" && len(req.Params) > 0 {
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if json.Unmarshal(req.Params, &params) == nil && mcpSupportedProtocol(params.ProtocolVersion) {
			return params.ProtocolVersion
		}
	}
	return mcpLatestProtocol
}

// mcpAuthorized accepts only `Authorization: Bearer <RENOVATE_OPERATOR_MCP_TOKEN>`.
func (s *Server) mcpAuthorized(r *http.Request) bool {
	if s.mcpToken == "" {
		return false
	}
	parts := strings.Fields(r.Header.Get("Authorization"))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(parts[1]), []byte(s.mcpToken)) == 1
}

func (s *Server) dispatchMCP(ctx context.Context, req rpcRequest) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		version := mcpLatestProtocol
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if len(req.Params) > 0 && json.Unmarshal(req.Params, &params) == nil && mcpSupportedProtocol(params.ProtocolVersion) {
			version = params.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": version,
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]any{
				"name":    mcpServerName,
				"version": mcpServerVersion,
			},
			"instructions": "Read-only access to the Renovate Operator: RenovateJobs, their projects, discovery/access/setup status and bounded project logs. Use list_renovatejobs to find jobs; get_renovatejob or get_job_status for one job; list_projects to inspect project states across jobs; get_project_logs for a bounded log tail; get_operator_status for operator-wide access and setup status. This server never exposes secrets, webhook tokens, raw Renovate settings or mutation endpoints.",
		}, nil

	case "ping":
		return map[string]any{}, nil

	case "tools/list":
		return map[string]any{"tools": mcpToolDefinitions()}, nil

	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
			return nil, &rpcError{Code: -32602, Message: "tools/call requires a tool name"}
		}
		if !mcpToolExists(params.Name) {
			return nil, &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", params.Name)}
		}
		result, err := s.callMCPTool(ctx, params.Name, params.Arguments)
		if err != nil {
			return mcpToolErrorResult(err.Error()), nil
		}
		return mcpToolResult(result), nil

	case "notifications/initialized", "notifications/cancelled":
		return map[string]any{}, nil

	default:
		if strings.HasPrefix(req.Method, "notifications/") {
			return map[string]any{}, nil
		}
		return nil, &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)}
	}
}

func mcpToolErrorResult(message string) map[string]any {
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": message}},
		"isError": true,
	}
}

func mcpToolResult(v any) map[string]any {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return mcpToolErrorResult("failed to encode tool result")
	}
	return map[string]any{
		"content":           []map[string]any{{"type": "text", "text": string(b)}},
		"structuredContent": v,
	}
}

func mcpInputSchema(props map[string]any, required ...string) map[string]any {
	if props == nil {
		props = map[string]any{}
	}
	schema := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

func mcpLimitSchema() map[string]any {
	return map[string]any{
		"type":        "integer",
		"minimum":     1,
		"maximum":     mcpMaxListLimit,
		"description": "Maximum number of items to return (default 100, max 500).",
	}
}

func mcpJobLocatorProps() map[string]any {
	return map[string]any{
		"name":      map[string]any{"type": "string", "description": "RenovateJob name (metadata.name)."},
		"namespace": map[string]any{"type": "string", "description": "Namespace of the RenovateJob. Optional when the name is unique across namespaces."},
	}
}

func mcpToolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "list_renovatejobs",
			"description": "List RenovateJobs across the cluster with schedule, suspend/accepted state, provider platform, discovery status and project counts. Read-only.",
			"inputSchema": mcpInputSchema(map[string]any{
				"namespace": map[string]any{"type": "string", "description": "Only jobs in this namespace."},
				"platform":  map[string]any{"type": "string", "description": "Only jobs whose provider platform matches (case-insensitive), e.g. github, gitlab."},
				"suspended": map[string]any{"type": "boolean", "description": "Filter by spec.suspend state."},
				"accepted":  map[string]any{"type": "boolean", "description": "Filter by the Accepted condition."},
				"query":     map[string]any{"type": "string", "description": "Case-insensitive substring match on job name or namespace."},
				"limit":     mcpLimitSchema(),
			}),
		},
		{
			"name":        "get_renovatejob",
			"description": "Get one RenovateJob's read-only summary, discovery status, project counts and a bounded list of its projects. Never returns env vars, secrets, webhook tokens or raw Renovate config.",
			"inputSchema": mcpInputSchema(map[string]any{
				"name":      map[string]any{"type": "string", "description": "RenovateJob name (metadata.name)."},
				"namespace": map[string]any{"type": "string", "description": "Namespace of the RenovateJob. Optional when the name is unique across namespaces."},
				"limit":     mcpLimitSchema(),
			}, "name"),
		},
		{
			"name":        "get_job_status",
			"description": "Get one RenovateJob's status summary: accepted/suspended state, discovery status, next schedule and project counts by status.",
			"inputSchema": mcpInputSchema(mcpJobLocatorProps(), "name"),
		},
		{
			"name":        "list_projects",
			"description": "List RenovateProject statuses across RenovateJobs with optional job, namespace, status and text filters. Includes duration, PR activity counts and log issue counts.",
			"inputSchema": mcpInputSchema(map[string]any{
				"namespace": map[string]any{"type": "string", "description": "Only jobs/projects in this namespace."},
				"job":       map[string]any{"type": "string", "description": "Only projects belonging to this RenovateJob name."},
				"status": map[string]any{
					"type":        "string",
					"enum":        []string{"scheduled", "running", "completed", "failed", "cancelled"},
					"description": "Only projects in this status.",
				},
				"query": map[string]any{"type": "string", "description": "Case-insensitive substring match on project or job name."},
				"limit": mcpLimitSchema(),
			}),
		},
		{
			"name":        "get_project_logs",
			"description": "Get a bounded tail of a project's Renovate logs (NDJSON lines). Reads at most the requested number of lines and a small byte cap, with a short timeout so running jobs do not block.",
			"inputSchema": mcpInputSchema(map[string]any{
				"name":            map[string]any{"type": "string", "description": "RenovateJob name (metadata.name)."},
				"namespace":       map[string]any{"type": "string", "description": "Namespace of the RenovateJob. Optional when the name is unique across namespaces."},
				"project":         map[string]any{"type": "string", "description": "Full project/repository name as tracked by the job (e.g. org/repo)."},
				"lines":           map[string]any{"type": "integer", "minimum": 1, "maximum": mcpMaxLogLines, "description": "Maximum tail lines to return (default 100, max 500)."},
				"timeout_seconds": map[string]any{"type": "integer", "minimum": 1, "maximum": mcpMaxLogTime, "description": "Maximum seconds to read the log stream (default 5, max 30)."},
			}, "name", "project"),
		},
		{
			"name":        "get_operator_status",
			"description": "Get operator-wide read-only status: version, auth/authorization mode, access enforcement warnings, setup guide status and total RenovateJob count. No secret values are exposed.",
			"inputSchema": mcpInputSchema(map[string]any{}),
		},
	}
}

func mcpToolExists(name string) bool {
	for _, t := range mcpToolDefinitions() {
		if t["name"] == name {
			return true
		}
	}
	return false
}

func decodeMCPArgs(raw json.RawMessage, dst any) error {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("invalid tool arguments: %v", err)
	}
	return nil
}

func clampMCPLimit(limit int) int {
	if limit <= 0 {
		return mcpDefaultListLimit
	}
	if limit > mcpMaxListLimit {
		return mcpMaxListLimit
	}
	return limit
}

func clampMCPLines(lines int) int {
	if lines <= 0 {
		return mcpDefaultLogLines
	}
	if lines > mcpMaxLogLines {
		return mcpMaxLogLines
	}
	return lines
}

func clampMCPTimeout(seconds int) int {
	if seconds <= 0 {
		return mcpDefaultLogTime
	}
	if seconds > mcpMaxLogTime {
		return mcpMaxLogTime
	}
	return seconds
}

func (s *Server) callMCPTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	switch name {
	case "list_renovatejobs":
		return s.toolListRenovateJobs(ctx, rawArgs)
	case "get_renovatejob":
		return s.toolGetRenovateJob(ctx, rawArgs)
	case "get_job_status":
		return s.toolGetJobStatus(ctx, rawArgs)
	case "list_projects":
		return s.toolListProjects(ctx, rawArgs)
	case "get_project_logs":
		return s.toolGetProjectLogs(ctx, rawArgs)
	case "get_operator_status":
		return s.toolGetOperatorStatus(ctx, rawArgs)
	default:
		return nil, fmt.Errorf("unknown tool: %s", name)
	}
}

type mcpJobSummary struct {
	Name             string                    `json:"name"`
	Namespace        string                    `json:"namespace"`
	Schedule         string                    `json:"schedule,omitempty"`
	Suspended        bool                      `json:"suspended"`
	Accepted         bool                      `json:"accepted"`
	AcceptedMessage  string                    `json:"accepted_message,omitempty"`
	Platform         string                    `json:"platform,omitempty"`
	PlatformEndpoint string                    `json:"platform_endpoint,omitempty"`
	DiscoveryStatus  api.RenovateProjectStatus `json:"discovery_status,omitempty"`
	DiscoveryFilters []string                  `json:"discovery_filters,omitempty"`
	DiscoverTopics   []string                  `json:"discover_topics,omitempty"`
	Parallelism      int32                     `json:"parallelism,omitempty"`
	NextSchedule     string                    `json:"next_schedule,omitempty"`
	ProjectCount     int                       `json:"project_count"`
	ProjectsByStatus map[string]int            `json:"projects_by_status"`
}

type mcpLogIssuesSummary struct {
	WarnCount          int   `json:"warn_count"`
	ErrorCount         int   `json:"error_count"`
	HasConfigMigration *bool `json:"has_config_migration,omitempty"`
	AbandonedCount     *int  `json:"abandoned_count,omitempty"`
	Truncated          bool  `json:"truncated,omitempty"`
}

type mcpProjectSummary struct {
	Project              string                        `json:"project"`
	Namespace            string                        `json:"namespace"`
	RenovateJob          string                        `json:"renovate_job"`
	Status               api.RenovateProjectStatus     `json:"status"`
	Priority             int32                         `json:"priority,omitempty"`
	LastTransition       string                        `json:"last_transition,omitempty"`
	Duration             string                        `json:"duration,omitempty"`
	RenovateResultStatus string                        `json:"renovate_result_status,omitempty"`
	PRActivity           *api.PRActivity               `json:"pr_activity,omitempty"`
	LogIssues            *mcpLogIssuesSummary          `json:"log_issues,omitempty"`
	ExecutionOptions     *api.RenovateExecutionOptions `json:"execution_options,omitempty"`
}

func mcpTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func (s *Server) mcpDiscoveryStatus(ctx context.Context, job *api.RenovateJob) api.RenovateProjectStatus {
	if s.discovery == nil {
		return ""
	}
	status, err := s.discovery.GetDiscoveryJobStatus(ctx, job)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return api.JobStatusScheduled
		}
		return api.JobStatusFailed
	}
	return status
}

func (s *Server) mcpJobSummary(ctx context.Context, job *api.RenovateJob, projects []crdmanager.RenovateProjectStatus) mcpJobSummary {
	accepted, acceptedMessage := acceptedState(job)
	platform, _ := mcpPlatformEndpoint(job)
	counts := map[string]int{}
	for _, p := range projects {
		counts[string(p.Status)]++
	}
	summary := mcpJobSummary{
		Name:             job.Name,
		Namespace:        job.Namespace,
		Schedule:         job.Spec.Schedule,
		Suspended:        job.Spec.GetSuspend(),
		Accepted:         accepted,
		AcceptedMessage:  acceptedMessage,
		Platform:         platform,
		DiscoveryStatus:  s.mcpDiscoveryStatus(ctx, job),
		DiscoveryFilters: job.Spec.DiscoveryFilters,
		DiscoverTopics:   job.Spec.DiscoverTopics,
		Parallelism:      job.Spec.Parallelism,
		ProjectCount:     len(projects),
		ProjectsByStatus: counts,
	}
	if !summary.Suspended && s.scheduler != nil {
		summary.NextSchedule = mcpTime(s.scheduler.GetNextRunOnSchedule(job.Spec.Schedule, job.Fullname()))
	}
	return summary
}

func mcpPlatformEndpoint(job *api.RenovateJob) (string, string) {
	if job.Spec.Provider == nil {
		return "", ""
	}
	platform := job.Spec.Provider.Name
	endpoint := job.Spec.Provider.PublicEndpoint
	if endpoint == "" {
		endpoint = job.Spec.Provider.Endpoint
	}
	return platform, endpoint
}

func mcpToProjectSummary(job *api.RenovateJob, p crdmanager.RenovateProjectStatus) mcpProjectSummary {
	summary := mcpProjectSummary{
		Project:              p.Name,
		Namespace:            p.Namespace,
		RenovateJob:          job.Name,
		Status:               p.Status,
		Priority:             p.Priority,
		LastTransition:       mcpTime(p.LastTransition.Time),
		RenovateResultStatus: "",
		PRActivity:           p.PRActivity,
		ExecutionOptions:     p.ExecutionOptions,
	}
	if p.Duration != nil {
		summary.Duration = *p.Duration
	}
	if p.RenovateResultStatus != nil {
		summary.RenovateResultStatus = *p.RenovateResultStatus
	}
	if p.LogIssues != nil {
		summary.LogIssues = &mcpLogIssuesSummary{
			WarnCount:          p.LogIssues.WarnCount,
			ErrorCount:         p.LogIssues.ErrorCount,
			HasConfigMigration: p.LogIssues.HasConfigMigration,
			AbandonedCount:     p.LogIssues.AbandonedCount,
			Truncated:          p.LogIssues.Truncated,
		}
	}
	return summary
}

func (s *Server) mcpProjectsForJob(ctx context.Context, job *api.RenovateJob) ([]crdmanager.RenovateProjectStatus, error) {
	return s.manager.GetProjectsForRenovateJob(ctx, crdmanager.RenovateJobIdentifier{Name: job.Name, Namespace: job.Namespace})
}

func (s *Server) resolveMCPJob(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
	name = strings.TrimSpace(name)
	namespace = strings.TrimSpace(namespace)
	if name == "" {
		return nil, errors.New("name is required")
	}
	if namespace != "" {
		job, err := s.manager.GetRenovateJob(ctx, name, namespace)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("renovate job not found: %s/%s", namespace, name)
			}
			return nil, err
		}
		if job == nil {
			return nil, fmt.Errorf("renovate job not found: %s/%s", namespace, name)
		}
		return job, nil
	}

	jobs, err := s.manager.ListEffectiveRenovateJobsFull(ctx)
	if err != nil {
		return nil, err
	}
	var matches []*api.RenovateJob
	for i := range jobs {
		if jobs[i].Name == name {
			matches = append(matches, &jobs[i])
		}
	}
	switch len(matches) {
	case 0:
		return nil, fmt.Errorf("renovate job not found: %s", name)
	case 1:
		return matches[0], nil
	default:
		return nil, fmt.Errorf("multiple renovate jobs named %s; specify namespace", name)
	}
}

func (s *Server) toolListRenovateJobs(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Namespace string `json:"namespace"`
		Platform  string `json:"platform"`
		Suspended *bool  `json:"suspended"`
		Accepted  *bool  `json:"accepted"`
		Query     string `json:"query"`
		Limit     int    `json:"limit"`
	}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	limit := clampMCPLimit(args.Limit)
	jobs, err := s.manager.ListEffectiveRenovateJobsFull(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list renovatejobs: %v", err)
	}

	query := strings.ToLower(strings.TrimSpace(args.Query))
	platformFilter := strings.ToLower(strings.TrimSpace(args.Platform))
	namespaceFilter := strings.TrimSpace(args.Namespace)

	filtered := make([]mcpJobSummary, 0)
	for i := range jobs {
		job := &jobs[i]
		if namespaceFilter != "" && job.Namespace != namespaceFilter {
			continue
		}
		platform, _ := mcpPlatformEndpoint(job)
		if platformFilter != "" && strings.ToLower(platform) != platformFilter {
			continue
		}
		if args.Suspended != nil && job.Spec.GetSuspend() != *args.Suspended {
			continue
		}
		accepted, _ := acceptedState(job)
		if args.Accepted != nil && accepted != *args.Accepted {
			continue
		}
		if query != "" && !strings.Contains(strings.ToLower(job.Name+" "+job.Namespace), query) {
			continue
		}

		projects, _ := s.mcpProjectsForJob(ctx, job)
		filtered = append(filtered, s.mcpJobSummary(ctx, job, projects))
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].Namespace != filtered[j].Namespace {
			return filtered[i].Namespace < filtered[j].Namespace
		}
		return filtered[i].Name < filtered[j].Name
	})

	total := len(filtered)
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}
	return map[string]any{
		"count":         len(filtered),
		"total_matched": total,
		"jobs":          filtered,
	}, nil
}

func (s *Server) toolGetRenovateJob(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
		Limit     int    `json:"limit"`
	}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	limit := clampMCPLimit(args.Limit)
	job, err := s.resolveMCPJob(ctx, args.Name, args.Namespace)
	if err != nil {
		return nil, err
	}
	projects, err := s.mcpProjectsForJob(ctx, job)
	if err != nil {
		return nil, fmt.Errorf("failed to get projects for %s/%s: %v", job.Namespace, job.Name, err)
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].Name < projects[j].Name })
	projectSummaries := make([]mcpProjectSummary, 0, len(projects))
	for _, p := range projects {
		projectSummaries = append(projectSummaries, mcpToProjectSummary(job, p))
	}
	total := len(projectSummaries)
	if len(projectSummaries) > limit {
		projectSummaries = projectSummaries[:limit]
	}
	return map[string]any{
		"job":            s.mcpJobSummary(ctx, job, projects),
		"projects_total": total,
		"projects":       projectSummaries,
	}, nil
}

func (s *Server) toolGetJobStatus(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	job, err := s.resolveMCPJob(ctx, args.Name, args.Namespace)
	if err != nil {
		return nil, err
	}
	projects, err := s.mcpProjectsForJob(ctx, job)
	if err != nil {
		return nil, fmt.Errorf("failed to get projects for %s/%s: %v", job.Namespace, job.Name, err)
	}
	return map[string]any{"job": s.mcpJobSummary(ctx, job, projects)}, nil
}

var mcpProjectStatuses = map[string]bool{
	string(api.JobStatusScheduled): true,
	string(api.JobStatusRunning):   true,
	string(api.JobStatusCompleted): true,
	string(api.JobStatusFailed):    true,
	string(api.JobStatusCancelled): true,
}

func (s *Server) toolListProjects(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Namespace string `json:"namespace"`
		Job       string `json:"job"`
		Status    string `json:"status"`
		Query     string `json:"query"`
		Limit     int    `json:"limit"`
	}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	limit := clampMCPLimit(args.Limit)
	statusFilter := strings.ToLower(strings.TrimSpace(args.Status))
	if statusFilter != "" && !mcpProjectStatuses[statusFilter] {
		return nil, fmt.Errorf("invalid status %q; use scheduled, running, completed, failed or cancelled", args.Status)
	}
	namespaceFilter := strings.TrimSpace(args.Namespace)
	jobFilter := strings.TrimSpace(args.Job)
	query := strings.ToLower(strings.TrimSpace(args.Query))

	jobs, err := s.manager.ListEffectiveRenovateJobsFull(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list renovatejobs: %v", err)
	}
	results := make([]mcpProjectSummary, 0)
	for i := range jobs {
		job := &jobs[i]
		if namespaceFilter != "" && job.Namespace != namespaceFilter {
			continue
		}
		if jobFilter != "" && job.Name != jobFilter {
			continue
		}
		projects, err := s.mcpProjectsForJob(ctx, job)
		if err != nil {
			return nil, fmt.Errorf("failed to get projects for %s/%s: %v", job.Namespace, job.Name, err)
		}
		for _, p := range projects {
			if statusFilter != "" && string(p.Status) != statusFilter {
				continue
			}
			if query != "" && !strings.Contains(strings.ToLower(p.Name+" "+job.Name), query) {
				continue
			}
			results = append(results, mcpToProjectSummary(job, p))
		}
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Namespace != results[j].Namespace {
			return results[i].Namespace < results[j].Namespace
		}
		if results[i].RenovateJob != results[j].RenovateJob {
			return results[i].RenovateJob < results[j].RenovateJob
		}
		return results[i].Project < results[j].Project
	})
	total := len(results)
	if len(results) > limit {
		results = results[:limit]
	}
	return map[string]any{
		"count":         len(results),
		"total_matched": total,
		"projects":      results,
	}, nil
}

func (s *Server) toolGetProjectLogs(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Name           string `json:"name"`
		Namespace      string `json:"namespace"`
		Project        string `json:"project"`
		Lines          int    `json:"lines"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	projectName := strings.TrimSpace(args.Project)
	if projectName == "" {
		return nil, errors.New("project is required")
	}
	maxLines := clampMCPLines(args.Lines)
	timeoutSeconds := clampMCPTimeout(args.TimeoutSeconds)

	job, err := s.resolveMCPJob(ctx, args.Name, args.Namespace)
	if err != nil {
		return nil, err
	}
	projects, err := s.mcpProjectsForJob(ctx, job)
	if err != nil {
		return nil, fmt.Errorf("failed to get projects for %s/%s: %v", job.Namespace, job.Name, err)
	}
	found := false
	for _, p := range projects {
		if p.Name == projectName {
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("project not found in %s/%s: %s", job.Namespace, job.Name, projectName)
	}

	timeout := time.Duration(timeoutSeconds) * time.Second
	streamCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stream, err := s.manager.StreamLogsForProject(streamCtx, crdmanager.RenovateJobIdentifier{Name: job.Name, Namespace: job.Namespace}, projectName)
	if err != nil {
		return nil, fmt.Errorf("failed to get logs for %s/%s: %v", job.Namespace, job.Name, err)
	}
	if stream == nil {
		return nil, fmt.Errorf("failed to get logs for %s/%s: empty stream", job.Namespace, job.Name)
	}

	lines, truncated, timedOut := readMCPLogTail(stream, maxLines, mcpMaxLogReadBytes, timeout)
	return map[string]any{
		"job":          map[string]any{"name": job.Name, "namespace": job.Namespace},
		"project":      projectName,
		"lines":        lines,
		"count":        len(lines),
		"line_limit":   maxLines,
		"byte_limit":   mcpMaxLogReadBytes,
		"truncated":    truncated,
		"timed_out":    timedOut,
		"timeout_secs": timeoutSeconds,
	}, nil
}

// readMCPLogTail reads NDJSON log lines from stream until EOF, the line/byte
// cap, or timeout, keeping only the last maxLines lines. It always closes the
// stream and never blocks longer than timeout.
func readMCPLogTail(stream io.ReadCloser, maxLines int, maxBytes int64, timeout time.Duration) (lines []string, truncated bool, timedOut bool) {
	lineCh := make(chan string, 128)
	stopCh := make(chan struct{})
	go func() {
		defer close(lineCh)
		scanner := bufio.NewScanner(stream)
		scanner.Buffer(make([]byte, mcpMaxLogLineBytes), 1<<20)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			select {
			case lineCh <- line:
			case <-stopCh:
				return
			}
		}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	ring := make([]string, 0, maxLines)
	var totalBytes int64
	timeoutHit := false
loop:
	for {
		select {
		case line, ok := <-lineCh:
			if !ok {
				break loop
			}
			if len(line) > mcpMaxLogLineBytes {
				line = line[:mcpMaxLogLineBytes]
				truncated = true
			}
			ring = append(ring, line)
			if len(ring) > maxLines {
				ring = ring[1:]
				truncated = true
			}
			totalBytes += int64(len(line))
			if totalBytes > maxBytes {
				truncated = true
				break loop
			}
		case <-timer.C:
			timeoutHit = true
			truncated = true
			break loop
		}
	}
	close(stopCh)
	_ = stream.Close()
	return ring, truncated, timeoutHit
}

func (s *Server) toolGetOperatorStatus(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct{}
	if err := decodeMCPArgs(rawArgs, &args); err != nil {
		return nil, err
	}

	jobs, err := s.manager.ListEffectiveRenovateJobsFull(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list renovatejobs: %v", err)
	}

	access := map[string]any{"misconfigured": false}
	if mis := s.accessEnforceable(ctx); mis != nil {
		access["misconfigured"] = true
		access["reason"] = mis.Reason
		access["message"] = mis.Message
	} else if warning := s.lockedOutJobsWarning(ctx); warning != nil {
		access["warning"] = warning
	}

	setup := SetupStatus{}
	if s.setupGuideAvailable() {
		setup = s.setupStatus(ctx)
	}

	authEnabled := s.auth != nil
	supportsGroups := false
	if s.auth != nil {
		supportsGroups = s.auth.SupportsGroups()
	}

	return map[string]any{
		"version":                s.version,
		"auth_enabled":           authEnabled,
		"supports_groups":        supportsGroups,
		"authorization_disabled": s.accessDefaults.AuthorizationDisabled,
		"total_jobs":             len(jobs),
		"access":                 access,
		"setup":                  setup,
	}, nil
}
