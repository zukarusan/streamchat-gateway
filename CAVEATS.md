# Caveats & Known Limitations

## Platform Adapters

- **YouTube (`adapter/youtube`):** Uses the Strategy pattern (`ReaderStrategy`) with two modes controlled by `platforms.youtube.use_official_api` (`YOUTUBE_USE_OFFICIAL_API`):
  - **InnerTube (default, `use_official_api: false`):** Free, quota-free ingestion via YouTube's web popout chat endpoint (`live_chat?is_popout=1` + `youtubei/v1/live_chat/get_live_chat`), matching how browser/OBS docks read chat. Uses `video_ids` and requires no API key, but relies on YouTube's undocumented web JSON structure and is read-only.
  - **Official Data API v3 (`use_official_api: true`):** Feature-flagged fallback using `LiveChatMessages.List` with `live_chat_ids` (~5 quota units/request against daily quota; upgrade to `liveChatMessages.streamList` for high volume).
  - **Admin send:** Always uses official `LiveChatMessages.Insert` and requires `YOUTUBE_OAUTH_TOKEN` with YouTube write scope plus the channel's `liveChatId`.
- **Kick (`adapter/kick`):** Incoming chat reading defaults to Kick's Centrifugo realtime transport negotiated via Kick's undocumented web endpoints (`POST https://web.kick.com/api/v1/realtime/channels/{chatroomID}/chat/connection` and optional `POST /api/v1/realtime/auth/connection`), subscribing to `chatrooms.<id>.v2`. If those undocumented endpoints change schema or are blocked by anti-bot/WAF responses (403/429/etc.), the adapter fails loudly with the HTTP status error and retries with backoff — no Cloudflare/anti-bot bypass is attempted. To use a legacy Pusher WebSocket endpoint instead, set `platforms.kick.pusher_url` in config. Admin send uses `github.com/scorfly/gokick` against Kick's official API, requiring `KICK_USER_ACCESS_TOKEN` and a numeric broadcaster user ID as the `channel` parameter (distinct from the chatroom ID used for reading).
- **Twitch (`adapter/twitch`):** Runs in anonymous read-only IRC mode when `username` or `oauth_token` is omitted. Admin send requires both `username` and `oauth_token` (`oauth:...`).

## Hub, Storage & Pub/Sub

- **In-memory history:** `chat.Hub` stores recent messages in a fixed-size ring buffer (`hub.history_size`, default `2000`). History is lost on restart, and `LatestN`, `Since`, and `[from, to]` (`Between` / `QueryRange`) queries cannot return messages older than the buffer window. Swap for SQLite or Redis when persistence is required.
- **In-memory recordings:** Timed recordings (`StartRecording` / `POST /v1/recordings`) are kept in memory (capped at 100 entries, lost on restart). Completion emits a `recording` pub/sub event carrying `meta.messages_json` inline; for very large windows, fetch via `GET /v1/recordings/{id}` / `GetRecording` or back recordings with persistent storage.
- **In-process pub/sub:** Realtime streaming (HTTP SSE, WebSocket `/v1/ws`, and gRPC `StreamChats`) uses in-process Go channels with non-blocking fan-out. Slow consumers drop messages (tracked via `Hub.Dropped()` / `GET /healthz`) rather than blocking ingestion. Multi-replica deployments or durable event replay will require an external broker (e.g., NATS or RabbitMQ).
- **Local event ingest & state telemetry:** `POST /v1/events` injects/edits/soft-deletes messages locally only (never publishes upstream) and shares `ADMIN_TOKEN` auth when set. `chat.Hub.IngestLocal` scans the ring buffer linearly (`O(history_size)`). Adapters currently report `connecting`/`not_connected` with `-1` (unknown) viewer/follower counts until per-platform viewer pollers are wired.
- **Runtime multi-stream connections (`chat.ConnectionManager`):**
  - Runtime connections are in-memory only (lost on restart unless declared in `config.yaml`) and capped at `50` concurrent runtime connections (`DefaultMaxConnections`).
  - Static `config.yaml` connections appear in `GET /v1/connections` / `ListConnections` with `source: "static"` and cannot be deleted at runtime (`409` / `FailedPrecondition`).
  - YouTube runtime targets accept 11-char video IDs or `watch`/`live`/`live_chat`/`embed`/`shorts`/`youtu.be` URLs (no `@handle/live` lookup). When `platforms.youtube.use_official_api: true`, runtime YouTube targets require a `liveChatId` instead of a video ID.
  - Kick runtime targets require strictly positive numeric chatroom IDs (no slug lookup / anti-bot bypass).
  - YouTube InnerTube and Kick adapters retry internally until canceled, so unreachable/offline streams stay in `connecting` until their first message promotes them to `connected` or they are deleted.
- **Emotes & signed media proxy (`emote/`, `media/`):** Both are opt-in (`emotes.enabled: false`, `media.enabled: false`). `emote.Store` warms global BTTV/FFZ/7TV catalogs asynchronously at startup; message-level emote projection is not wired into adapters yet. `media.Handler` enforces HMAC-SHA256 verification (random ephemeral secret if `MEDIA_PROXY_SECRET` is unset, invalidating signatures on restart), strict SSRF blocking (private/loopback/link-local/metadata IPs + DNS pinning + 3-hop redirect checks), `image/*` only, and buffers up to `max_bytes+1` (default 5 MiB) to return `413` on oversized chunked bodies.
- **WebSocket origin policy (`/v1/ws`):** Allows empty origin (non-browser) and loopback origins (`localhost`, `127.0.0.1`, `::1`) by default; untrusted browser origins receive `403`. Configure `allowedOrigins` when embedding browser widgets from a separate LAN origin.
- **Ecosystem-only filters:** `filter` (`IngressPolicy`) drops blocked users, words, and regex matches inside this gateway only. It does not delete or moderate messages on Twitch, YouTube, or Kick.

## Security & Operations

- **Admin auth:** If `server.admin_token` (`ADMIN_TOKEN`) is empty, `POST /v1/admin/send`, `PATCH /v1/config`, `POST /v1/connections`, `DELETE /v1/connections/{id}`, gRPC `SendChat`, `AddConnection`, and `RemoveConnection` allow unauthenticated requests. Always set `ADMIN_TOKEN` outside local development.
- **Runtime configuration (`GET/PATCH /v1/config`, `v0.1.0-alpha.7`):** Exposes non-secret settings only (`filter`, `pubsub.publish_filter`, `emotes`, `media`, `platforms`) and read-only `restart_required` (`http_addr`, `grpc_addr`, `history_size`). `PATCH /v1/config` requires `ADMIN_TOKEN` Bearer auth when configured, applies updates in-memory only (lost on restart unless persisted in `config.yaml` / ConfigMap), and rejects unknown fields, secret keys (`admin_token`, `media_proxy_secret`, `oauth_token`, `api_key`, `user_access_token`), and `restart_required` fields with `400`. Already-running platform connections keep their existing adapter settings until reconnected; `enabled` toggles and updated platform settings apply to new operations.
- **TLS:** HTTP and gRPC servers bind plain TCP by default; terminate TLS at a reverse proxy/ingress or add TLS credentials before exposing publicly.
- **Secrets in Kubernetes:** `deploy/k8s/conf.yaml` holds non-sensitive settings only. Inject tokens/API keys via a Kubernetes `Secret` (`envFrom`).

## Development & Testing

- **Live integration tests:** Automated tests cover hub logic, filters, Kick payload parsing, Viper config loading, HTTP+SSE, and gRPC using in-memory/stub adapters. Live platform connections require valid credentials and active streams.
- **Race detector on Windows:** `make test-race` (`go test -race ./...`) requires CGO and a C compiler (`gcc`) on Windows; use `make test` when CGO is unavailable and run `make test-race` in Linux/CI.
- **OSS licensing & CI:** Licensed under Apache-2.0 (`LICENSE`), with vulnerability reporting in `SECURITY.md` and Linux CI (`.github/workflows/ci.yml`) running `buf lint`, `golangci-lint`, `go test -race ./...`, `go build`, and `gitleaks`.
