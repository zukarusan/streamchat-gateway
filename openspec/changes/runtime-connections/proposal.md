# Change: Runtime Multi-Stream Connections API and Per-Stream Filtering

- **Issue:** [zukarusan/streamchat-gateway#8](https://github.com/zukarusan/streamchat-gateway/issues/8)
- **Project #2 Item:** `PVTI_lAHOAp-_Dc4BxlOhzhWdRg4` (`In Progress`)
- **Target Repo:** `streamchat-gateway`
- **SemVer Impact:** Additive feature (`feat(connections)`), next pre-release bump (`v0.1.0-alpha.5` or minor while on `v0.x`). No breaking proto or SDK changes.

## Problem

Streams are currently fixed at process startup via `config.yaml` (`platforms.{twitch,youtube,kick}`). Adding or dropping a stream requires restarting `streamchat-gateway`, which drops in-memory history, recordings, and active SSE/WS/gRPC subscribers. Consumers also lack a `video_id` alias across read/stream/record endpoints, and `GET /v1/ws` ignores query filters altogether.

## Goals

1. Add a zero-dependency `chat.ConnectionManager` and `chat.NormalizeTarget` in `chat/connections.go` using an `AdapterFactory` callback (no circular imports, no external deps in `chat/`).
2. Expose runtime connection management over HTTP (`GET /v1/connections`, `POST /v1/connections`, `DELETE /v1/connections/{id}`) and gRPC (`ListConnections`, `AddConnection`, `RemoveConnection` via `buf`), auth-protected by `ADMIN_TOKEN` when set.
3. Track static (`config.yaml`) and runtime connections in one unified list with duplicate protection (`409 Conflict` / `codes.AlreadyExists`) and a bounded runtime cap (`50`).
4. Support `channel` and `video_id` CSV query aliases across `GET /v1/chats`, `GET /v1/chats/stream`, `POST /v1/recordings`, `GET /v1/ws`, and additive `ChatFilter.video_ids` on gRPC `GetChats`, `StreamChats`, `StartRecording`.
5. Keep existing `chat.Hub`, `httpapi.New`, `grpcapi.New`, and `wsapi.New` signatures backward compatible.

## Non-Goals (Ponytail Ultra Pushback)

- **No persistence:** Runtime connections are in-memory only and lost on restart unless declared in `config.yaml`.
- **No YouTube `@handle/live` network scraping:** Fetching channel HTML adds redirect/SSRF surface and breaks on markup/consent changes. Defer behind a separate issue if needed (guardrails noted in `design.md`).
- **No Kick slug-to-chatroom resolution:** Resolving `kick.com/<slug>` requires undocumented APIs behind WAF/Cloudflare. Require numeric chatroom ID.
- **No removal of static connections at runtime:** Static Twitch IRC shares one client across channels (required for `Send()`). Return `409 Conflict` / `codes.FailedPrecondition` on `DELETE`/`RemoveConnection` for `source: "static"`.
- **No new YAML/ConfigMap keys or secret env vars:** Use constant `DefaultMaxConnections = 50` (with optional `WithMaxConnections` Go option). Re-use existing `ADMIN_TOKEN` and platform env vars.
- **No adapter-internal rewrites or `chat/hub.go` churn:** Runtime adapters run via per-connection buffered pump -> `hub.Publish(m)` without touching `chat/hub.go` or `h.adapters`.

## Affected Specs & Files

- **New:** `chat/connections.go`, `chat/connections_test.go`
- **Modified:**
  - `proto/chat/v1/chat.proto` (+ `make proto` regenerating `gen/chat/v1/*.pb.go`)
  - `transport/httpapi/server.go`, `transport/httpapi/server_test.go`
  - `transport/grpcapi/server.go`, `transport/grpcapi/server_test.go`
  - `transport/wsapi/server.go`, `transport/wsapi/server_test.go`
  - `cmd/gateway/main.go`
  - `CAVEATS.md`, `README.md`

## Caveats to Update (on Ship)

Mirror these in `CAVEATS.md` when implementing:
- Runtime connections are in-memory only (lost on restart unless added to `config.yaml`), capped at `50` concurrent runtime connections.
- Static `config.yaml` connections appear in `GET /v1/connections` with `source: "static"` and cannot be deleted at runtime.
- `POST /v1/connections`, `DELETE /v1/connections/{id}`, gRPC `AddConnection`, and `RemoveConnection` allow unauthenticated requests when `ADMIN_TOKEN` is empty — always set `ADMIN_TOKEN` outside localhost.
- YouTube runtime targets accept video IDs or `watch`/`live`/`live_chat`/`embed`/`youtu.be` URLs (no `@handle/live` lookup). When `platforms.youtube.use_official_api: true`, runtime YouTube targets require a `liveChatId` instead of a video ID.
- Kick runtime targets require numeric chatroom IDs (no slug lookup / anti-bot bypass).
- YouTube InnerTube and Kick adapters retry internally until canceled, so unreachable/offline streams stay in `connecting` until their first message promotes them to `connected` or they are deleted.
