# Read-Only MCP Server

The operator exposes a read-only [Model Context Protocol](https://modelcontextprotocol.io/)
server over Streamable HTTP at `POST /api/mcp` on the UI server. It uses a
single operator-wide bearer token and **does not** use browser OIDC/GitHub OAuth
sessions, cookies, CSRF or redirects, so machine clients can call it directly.

The endpoint is mounted before the browser auth middleware: it is reachable
even when UI authentication is enabled, and it answers with JSON `401` +
`WWW-Authenticate: Bearer` rather than a login redirect.

## Configuration

| Setting | Default | Description |
| --- | --- | --- |
| `RENOVATE_OPERATOR_MCP_TOKEN` | empty (disabled) | Bearer token for `/api/mcp`. The endpoint is active only when non-empty; any request without the exact token gets `401`. |
| `SERVER_PORT` | `8081` | Port of the UI server that serves `/api/mcp`. Health (`8083`) and webhook (`8082`) are separate servers and do **not** serve MCP. |

With the Helm chart, pass the token through `extraEnv` (prefer a Secret
reference in production rather than a literal value):

```yaml
extraEnv:
  - name: RENOVATE_OPERATOR_MCP_TOKEN
    valueFrom:
      secretKeyRef:
        name: renovate-operator-mcp
        key: token
```

The token grants read-only visibility across **all** RenovateJobs in the
cluster, regardless of per-job `spec.access` rules; treat it as an admin read
credential. Rotate it by updating the environment variable/Secret and
restarting the operator.

Requests must use:

```
Authorization: Bearer <RENOVATE_OPERATOR_MCP_TOKEN>
```

Only `POST` is accepted (`GET`/`DELETE` return `405` with `Allow: POST`), and
request bodies larger than 4 MiB are rejected with `413`.

## Tools

All tools are read-only. None of them expose Secret values, webhook auth
tokens, OAuth/session secrets, raw `spec.extraEnv`, `spec.renovateConfig`,
webhook or secret references, or mutation endpoints.

| Tool | Description |
| --- | --- |
| `list_renovatejobs` | List RenovateJobs with schedule, suspend/accepted state, provider platform, discovery status, next schedule and project counts. Filters: `namespace`, `platform`, `suspended`, `accepted`, `query`, `limit`. |
| `get_renovatejob` | One RenovateJob's summary plus a bounded list of its projects. `namespace` is optional when the job name is unique. |
| `get_job_status` | One RenovateJob's status summary: accepted/suspended state, discovery status, next schedule and project counts by status. |
| `list_projects` | Project statuses across jobs (optionally filtered by `namespace`, `job`, `status`, `query`, `limit`) with duration, PR activity and log issue counts. |
| `get_project_logs` | Bounded tail of a project's Renovate logs (`lines` default 100/max 500, `timeout_seconds` default 5/max 30, capped bytes). Running pods cannot block the call indefinitely. |
| `get_operator_status` | Operator version, auth/authorization mode, access enforcement warnings, setup guide status and total RenovateJob count. |

Limits are clamped server-side (lists default 100, max 500). Tool results
include both a JSON text block and `structuredContent`.

## Client example (OpenCode)

When the operator is port-forwarded locally, `http://localhost:8081/api/mcp`
is the UI server (not the health or webhook port). Store the token in a file
readable only by its owner (`chmod 600`):

```json
{
  "mcp": {
    "servers": {
      "renovate-operator": {
        "type": "remote",
        "url": "https://renovate-operator.example.com/api/mcp",
        "headers": {
          "Authorization": "Bearer {file:/root/.config/opencode/secrets/renovate-operator-mcp-token}"
        },
        "oauth": false,
        "disabled": false,
        "codemode": false
      }
    }
  }
}
```

For local access replace the URL with `http://localhost:8081/api/mcp`. If
`BASE_PATH` (chart `basePath`) is configured, `/api/mcp` is also mounted under
that prefix (for example `https://example.com/renovate/api/mcp`).
