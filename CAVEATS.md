# Caveats & Known Limitations

## Platform Adapters

- **YouTube (`adapter/youtube`):** Uses YouTube Data API v3 polling (`LiveChatMessages.List`), which consumes ~5 quota units per request against the default daily quota. Respects `PollingIntervalMillis` and `poll_interval`, but high-frequency or multi-channel usage can exhaust quota; upgrade to `liveChatMessages.streamList` when higher throughput is needed. Admin send (`LiveChatMessages.Insert`) requires an OAuth access token (`YOUTUBE_OAUTH_TOKEN`) with YouTube write scope, not an API key.
- **Kick (`adapter/kick`):** Incoming chat reading connects over Kick's Pusher WebSocket (`chatrooms.<id>.v2`). If Kick rotates its Pusher app key or endpoint, override `platforms.kick.pusher_url` in config. Admin send uses `github.com/scorfly/gokick` against Kick's official API, requiring `KICK_USER_ACCESS_TOKEN` and a numeric broadcaster user ID as the `channel` parameter (distinct from the chatroom ID used for reading).
- **Twitch (`adapter/twitch`):** Runs in anonymous read-only IRC mode when `username` or `oauth_token` is omitted. Admin send requires both `username` and `oauth_token` (`oauth:...`).

## Hub, Storage & Pub/Sub

- **In-memory history:** `chat.Hub` stores recent messages in a fixed-size ring buffer (`hub.history_size`, default `2000`). History is lost on restart, and `LatestN` / `Since` queries cannot return messages older than the buffer window. Swap for SQLite or Redis when persistence is required.
- **In-process pub/sub:** Realtime streaming (HTTP SSE and gRPC `StreamChats`) uses in-process Go channels with non-blocking fan-out. Slow consumers drop messages (tracked via `Hub.Dropped()` / `GET /healthz`) rather than blocking ingestion. Multi-replica deployments or durable event replay will require an external broker (e.g., NATS or RabbitMQ).
- **Ecosystem-only filters:** `filter` (`IngressPolicy`) drops blocked users, words, and regex matches inside this gateway only. It does not delete or moderate messages on Twitch, YouTube, or Kick.

## Security & Operations

- **Admin auth:** If `server.admin_token` (`ADMIN_TOKEN`) is empty, `POST /v1/admin/send` and gRPC `SendChat` allow unauthenticated requests. Always set `ADMIN_TOKEN` outside local development.
- **TLS:** HTTP and gRPC servers bind plain TCP by default; terminate TLS at a reverse proxy/ingress or add TLS credentials before exposing publicly.
- **Secrets in Kubernetes:** `deploy/k8s/configmap.yaml` holds non-sensitive settings only. Inject tokens/API keys via a Kubernetes `Secret` (`envFrom`).

## Development & Testing

- **Live integration tests:** Automated tests cover hub logic, filters, Kick payload parsing, Viper config loading, HTTP+SSE, and gRPC using in-memory/stub adapters. Live platform connections require valid credentials and active streams.
- **Race detector on Windows:** `make test-race` (`go test -race ./...`) requires CGO and a C compiler (`gcc`) on Windows; use `make test` when CGO is unavailable and run `make test-race` in Linux/CI.
