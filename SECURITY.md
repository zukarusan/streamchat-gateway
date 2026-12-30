# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.1.x-alpha` | Yes |
| `< 0.1.0-alpha` / other | No |

## Reporting a Vulnerability

Please report security vulnerabilities privately using [GitHub Private Security Advisories](https://github.com/zukarusan/streamchat-gateway/security/advisories/new).

**Do not open public GitHub issues for security bugs.** Include steps to reproduce, affected endpoints or packages, and any relevant configuration details so we can investigate and ship a fix before public disclosure.

## Deployment & Operational Security Notes

- **Admin authentication:** Always set `ADMIN_TOKEN` (`server.admin_token`) outside `localhost` / local development. Leaving it empty allows unauthenticated requests to admin and connection mutation endpoints (`POST /v1/admin/send`, `POST /v1/connections`, `DELETE /v1/connections/{id}`, `POST /v1/events`, and corresponding gRPC RPCs).
- **Transport security:** HTTP and gRPC servers bind plain TCP by default; terminate TLS at a reverse proxy or ingress before exposing the gateway on untrusted networks.
- **Secrets management:** Keep tokens, OAuth credentials, and API keys out of `config.yaml` and `deploy/k8s/conf.yaml`. Inject secrets via environment variables or a Kubernetes `Secret` (`envFrom`).
- **Signed media proxy:** When enabling `media.enabled: true`, configure a persistent `MEDIA_PROXY_SECRET` (if unset, an ephemeral secret is generated per restart). The proxy enforces HMAC-SHA256 URL signatures and blocks private, loopback, link-local, and cloud metadata IPs with DNS pinning and redirect checks against SSRF.
