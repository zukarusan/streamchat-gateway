# streamchat-gateway

Go SDK and multi-platform streaming chat gateway for **Twitch**, **YouTube**, and **Kick**, exposing unified query, filtered realtime pub/sub (HTTP SSE & gRPC), timed chat recording, ecosystem-only filtering, and admin send APIs.

## Features

- **Multi-platform ingestion:** Concurrent Go channel fan-in across Twitch (IRC), YouTube (free quota-free InnerTube by default, feature-flagged official Data API v3 via Strategy pattern), and Kick (Pusher WebSocket read + official API send).
- **Querying:** Latest `N` chats, trailing duration window (`window=5m`), and explicit `[from, to]` RFC3339 time ranges with platform/channel/event/user/substring filters.
- **Selective realtime pub/sub:** Non-blocking Go channel fan-out over **HTTP SSE** and **gRPC server streaming**, gated by hub-level `publish_filter` and per-subscriber filters.
- **Timed recordings:** Trigger recording from `start_at` for `duration`; captures matching messages without ring-buffer eviction, emits a `recording` pub/sub event on completion, and serves results by ID.
- **Ecosystem-only filters:** Drop blocked users, words, and regex matches inside the gateway before storage and fan-out.
- **Admin send:** Dispatch messages to Twitch, YouTube, or Kick protected by `ADMIN_TOKEN`.
- **Importable Go SDK:** Zero-dependency `chat` package (`Hub`, `Message`, `Filter`, `IngressPolicy`, `Adapter`).

## Quick Start

```bash
cp config.example.yaml config.yaml
# Edit config.yaml to enable desired platforms and set secrets via env vars
make run
```

### Makefile Targets

| Target | Action |
|---|---|
| `make proto` | Run `buf lint` and `buf generate` |
| `make lint` | Run `golangci-lint run ./...` |
| `make test` | Run `go test ./...` |
| `make test-race` | Run `go test -race ./...` (requires CGO/gcc) |
| `make build` | Build binary to `bin/gateway` |
| `make check` | Run `proto`, `lint`, `test`, and `build` |

## Configuration

Loaded via Viper (`mapstructure` tags) from `-config <path>` / `CONFIG_PATH` with environment variable overrides. See [config.example.yaml](config.example.yaml) and the Kubernetes ConfigMap in [deploy/k8s/conf.yaml](deploy/k8s/conf.yaml).

### Key Environment Variables

- `HTTP_ADDR` (default `:18080`), `GRPC_ADDR` (default `:19090`)
- `ADMIN_TOKEN` (Bearer token for admin send and `/v1/connections` mutations)
- `TWITCH_OAUTH_TOKEN` (`oauth:...`; omit for anonymous read-only)
- `YOUTUBE_USE_OFFICIAL_API` (`false` = free InnerTube via `video_ids`; `true` = Data API v3 via `live_chat_ids`)
- `YOUTUBE_API_KEY`, `YOUTUBE_OAUTH_TOKEN` (OAuth required for admin send)
- `KICK_USER_ACCESS_TOKEN` (required for Kick admin send)

## HTTP + SSE API (`:18080`)

| Method & Path | Description |
|---|---|
| `GET /healthz` | Health check and dropped subscriber message count |
| `GET /v1/connections` | List static (`config.yaml`) and runtime stream connections |
| `POST /v1/connections` | Add runtime stream (`Authorization: Bearer <ADMIN_TOKEN>`, body `{"platform":"youtube|twitch|kick","target":"..."}`) |
| `DELETE /v1/connections/{id}` | Remove runtime stream (`Authorization: Bearer <ADMIN_TOKEN>`); static entries return `409` |
| `GET /v1/chats` | Query chats (`limit`, `window`, or `from` & `to` RFC3339, plus `platform`, `channel`, `video_id`, `event`, `user`, `contains`) |
| `GET /v1/chats/stream` | Realtime SSE stream with the same filter query params including `video_id` CSV alias (20s keepalive) |
| `GET /v1/ws` | WebSocket live stream with snapshot + delta sync; supports same filter query params (`channel`, `video_id`, etc.) |
| `POST /v1/recordings` | Start timed recording (`{"start_at":"...","duration":"1m","filter":{...}}`; merges query-string filters including `video_id`) |
| `GET /v1/recordings/{id}` | Fetch recording status and captured messages |
| `POST /v1/admin/send` | Send message to a platform (`Authorization: Bearer <ADMIN_TOKEN>`, body `{"platform","channel","text"}`) |

## gRPC API (`:19090`, Reflection Enabled)

Defined in [proto/chat/v1/chat.proto](proto/chat/v1/chat.proto) (`chat.v1.ChatGatewayService`):

- `GetChats(GetChatsRequest) returns (GetChatsResponse)` (`ChatFilter` supports `channels` and `video_ids` alias)
- `StreamChats(StreamChatsRequest) returns (stream StreamChatsResponse)`
- `StartRecording(StartRecordingRequest) returns (StartRecordingResponse)`
- `GetRecording(GetRecordingRequest) returns (GetRecordingResponse)`
- `GetState(GetStateRequest) returns (GetStateResponse)`
- `ListConnections(ListConnectionsRequest) returns (ListConnectionsResponse)`
- `AddConnection(AddConnectionRequest) returns (AddConnectionResponse)` (metadata `authorization: Bearer <ADMIN_TOKEN>`)
- `RemoveConnection(RemoveConnectionRequest) returns (RemoveConnectionResponse)` (metadata `authorization: Bearer <ADMIN_TOKEN>`)
- `SendChat(SendChatRequest) returns (SendChatResponse)` (metadata `authorization: Bearer <ADMIN_TOKEN>`)

## Go SDK Example

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/zukarusan/streamchat-gateway/adapter/twitch"
	"github.com/zukarusan/streamchat-gateway/chat"
)

func main() {
	hub := chat.NewHub(chat.Options{HistorySize: 2000})
	hub.Register(twitch.New(twitch.Config{Channels: []string{"channel_name"}}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Start(ctx)

	sub := hub.Subscribe(ctx, chat.Filter{Events: []chat.EventType{chat.EventChat}}, 64)
	for msg := range sub {
		fmt.Printf("[%s] %s: %s\n", msg.Platform, msg.Username, msg.Text)
	}
	_ = hub.Since(5*time.Minute, chat.Filter{})
}
```

## Caveats

See [CAVEATS.md](CAVEATS.md) for platform limitations, shortcuts, and security notes.
