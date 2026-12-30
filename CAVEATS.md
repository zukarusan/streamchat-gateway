# Caveats & Known Limitations

## Platform Adapters

- **YouTube (`adapter/youtube`):** Uses the Strategy pattern (`ReaderStrategy`) with two modes controlled by `platforms.youtube.use_official_api` (`YOUTUBE_USE_OFFICIAL_API`):
  - **InnerTube (default, `use_official_api: false`):** Free, quota-free ingestion via YouTube's web popout chat endpoint (`live_chat?is_popout=1` + `youtubei/v1/live_chat/get_live_chat`), matching how browser/OBS docks read chat. Uses `video_ids` and requires no API key, but relies on YouTube's undocumented web JSON structure and is read-only.
  - **Official Data API v3 (`use_official_api: true`):** Feature-flagged fallback using `LiveChatMessages.List` with `live_chat_ids` (~5 quota units/request against daily quota; upgrade to `liveChatMessages.streamList` for high volume).
  - **Admin send:** Always uses official `LiveChatMessages.Insert` and requires `YOUTUBE_OAUTH_TOKEN` with YouTube write scope plus the channel's `liveChatId`.
- **Kick (`adapter/kick`):** Incoming chat reading connects over Kick's Pusher WebSocket (`chatrooms.<id>.v2`). If Kick rotates its Pusher app key or endpoint, override `platforms.kick.pusher_url` in config. Admin send uses `github.com/scorfly/gokick` against Kick's official API, requiring `KICK_USER_ACCESS_TOKEN` and a numeric broadcaster user ID as the `channel` parameter (distinct from the chatroom ID used for reading).
- **Twitch (`adapter/twitch`):** Runs in anonymous read-only IRC mode when `username` or `oauth_token` is omitted. Admin send requires both `username` and `oauth_token` (`oauth:...`).

## Hub, Storage & Pub/Sub

- **In-memory history:** `chat.Hub` stores recent messages in a fixed-size ring buffer (`hub.history_size`, default `2000`). History is lost on restart, and `LatestN`, `Since`, and `[from, to]` (`Between` / `QueryRange`) queries cannot return messages older than the buffer window. Swap for SQLite or Redis when persistence is required.
- **In-memory recordings:** Timed recordings (`StartRecording` / `POST /v1/recordings`) are kept in memory (capped at 100 entries, lost on restart). Completion emits a `recording` pub/sub event carrying `meta.messages_json` inline; for very large windows, fetch via `GET /v1/recordings/{id}` / `GetRecording` or back recordings with persistent storage.
- **In-process pub/sub:** Realtime streaming (HTTP SSE and gRPC `StreamChats`) uses in-process Go channels with non-blocking fan-out. Slow consumers drop messages (tracked via `Hub.Dropped()` / `GET /healthz`) rather than blocking ingestion. Multi-replica deployments or durable event replay will require an external broker (e.g., NATS or RabbitMQ).
- **Ecosystem-only filters:** `filter` (`IngressPolicy`) drops blocked users, words, and regex matches inside this gateway only. It does not delete or moderate messages on Twitch, YouTube, or Kick.

## Security & Operations

- **Admin auth:** If `server.admin_token` (`ADMIN_TOKEN`) is empty, `POST /v1/admin/send` and gRPC `SendChat` allow unauthenticated requests. Always set `ADMIN_TOKEN` outside local development.
- **TLS:** HTTP and gRPC servers bind plain TCP by default; terminate TLS at a reverse proxy/ingress or add TLS credentials before exposing publicly.
- **Secrets in Kubernetes:** `deploy/k8s/conf.yaml` holds non-sensitive settings only. Inject tokens/API keys via a Kubernetes `Secret` (`envFrom`).

## Development & Testing

- **Live integration tests:** Automated tests cover hub logic, filters, Kick payload parsing, Viper config loading, HTTP+SSE, and gRPC using in-memory/stub adapters. Live platform connections require valid credentials and active streams.
- **Race detector on Windows:** `make test-race` (`go test -race ./...`) requires CGO and a C compiler (`gcc`) on Windows; use `make test` when CGO is unavailable and run `make test-race` in Linux/CI.
