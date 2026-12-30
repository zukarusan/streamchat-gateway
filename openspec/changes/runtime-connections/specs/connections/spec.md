# Spec: Runtime Connections & Per-Stream Filtering

## ADDED Requirements

### Requirement: Target Normalization (`chat.NormalizeTarget`)
- `NormalizeTarget(platform Platform, raw string) (string, error)` MUST trim whitespace, reject invalid/unknown platforms or empty input with `ErrInvalidInput`, and return a canonical, slash-free target string.
- **YouTube (`youtube`):**
  - Accept raw 11-character base64url video ID (`^[A-Za-z0-9_-]{11}$`), preserving case.
  - Accept `http`/`https` URLs (or scheme-less URLs starting with an allowed host) on `youtube.com`, `www.youtube.com`, `m.youtube.com`, `music.youtube.com`, or `youtu.be`:
    - `youtu.be/<id>`
    - `youtube.com/watch?v=<id>`
    - `youtube.com/live_chat?v=<id>` (including `is_popout=1`)
    - `youtube.com/live/<id>`, `/embed/<id>`, `/shorts/<id>`
  - Reject spoofed hosts (e.g. `evil-youtube.com`, `youtube.com.evil.com`), non-HTTP(S) schemes (e.g. `javascript:`, `file:`), and `@handle` / `@handle/live` URLs with `ErrInvalidInput`.
- **Twitch (`twitch`):**
  - Accept raw login (optional leading `#` or `@`) or `http`/`https` URL on `twitch.tv`, `www.twitch.tv`, `m.twitch.tv` (including `/<login>` and `/popout/<login>/chat`).
  - Lowercase the login and validate against `^[a-z0-9_]{1,25}$`. Reject otherwise with `ErrInvalidInput`.
- **Kick (`kick`):**
  - Accept strictly positive base-10 numeric chatroom ID (`^[0-9]+$`, parsed `uint64 > 0`). Return canonical base-10 string without leading zeros.
  - Reject non-numeric strings or Kick slug URLs with `ErrInvalidInput`.

### Requirement: Deterministic Connection IDs
- Connection ID MUST be `<platform>:<normalized_target>` (e.g. `youtube:dQw4w9WgXcQ`, `twitch:shroud`, `kick:123456`).
- All normalized targets contain no `/` characters, so IDs are safe in `DELETE /v1/connections/{id}`.

### Requirement: Runtime Connection Lifecycle (`chat.ConnectionManager`)
- `ConnectionManager` manages runtime connections derived from a gateway lifecycle `baseCtx` (connections MUST outlive the triggering HTTP/gRPC request).
- Duplicate `(platform, normalized_target)` across both static and runtime entries MUST be rejected with `ErrConnectionExists` (returning the existing ID).
- Concurrent runtime connections MUST be capped at `DefaultMaxConnections` (`50`, overridable via `WithMaxConnections`), rejecting excess additions with `ErrTooManyConnections`.
- Concurrent `Add` calls for the same target or at capacity MUST be race-free (slot reserved under lock before invoking `AdapterFactory`; rolled back if factory fails).
- Runtime adapter runs in its own goroutine with a dedicated buffered channel drained into `hub.Publish(m)`.
  - Initial `state`: `"connecting"`, `source`: `"runtime"`, `started_at`: UTC timestamp.
  - Receiving the first message promotes `state` from `"connecting"` to `"connected"`.
  - If the adapter implements `chat.StatusReporter`, its callback updates `state` (and `error` from `Detail` when relevant).
  - Non-cancel return error sets `state`: `"error"` and populates `error`; clean non-error exit before cancel sets `state`: `"not_connected"`.
- `Remove(ctx, id)`:
  - Returns `ErrConnectionNotFound` if `id` does not exist.
  - Returns `ErrStaticConnection` if `source == "static"`.
  - Cancels the connection's `context.Context`, deletes the entry from the active map, releases mutex, and waits for goroutine exit until `entry.done` closes or `ctx.Done()` fires.
- `List()` returns a deterministic slice sorted by `id` (never `nil`), containing value copies of both static and runtime connections.
- `Wait()` blocks until all runtime adapter goroutines and pump goroutines exit (for graceful shutdown).
- `Add` MUST NOT overwrite `hub.adapters[platform]` used by `hub.Send`.

### Requirement: Static Connection Tracking
- `RegisterStatic(platform Platform, rawTarget string)` registers config-seeded connections with `source: "static"` and normalized target (preserving opaque strings such as YouTube official API `live_chat_id` when raw normalization fails).
- Static connections participate in duplicate detection and appear in `List()`.

### Requirement: HTTP Connections API
- `GET /v1/connections`:
  - Unauthenticated read (matches `GET /v1/state`).
  - Returns `200 OK` with `{"connections": [...]}` (`[]` when empty or manager unset).
- `POST /v1/connections`:
  - Auth-protected by `ADMIN_TOKEN` (`Authorization: Bearer <token>`) when set (`401` on mismatch/missing).
  - Body limit `16 KiB`; JSON `{"platform":"youtube|twitch|kick","target":"..."}`.
  - Returns `201 Created` with the created `ConnectionInfo`.
  - Error mapping: `ErrInvalidInput` -> `400`, `ErrUnknownPlatform` -> `404`, `ErrConnectionExists` -> `409` (`{"error":"...","id":"<existing-id>"}`), `ErrTooManyConnections` -> `429`, manager `nil` -> `501`.
- `DELETE /v1/connections/{id}`:
  - Auth-protected by `ADMIN_TOKEN` when set (`401`).
  - Returns `200 OK` with `{"ok": true, "id": "<id>"}`.
  - Error mapping: `ErrConnectionNotFound` -> `404`, `ErrStaticConnection` -> `409`, manager `nil` -> `501`.

### Requirement: gRPC Connections API Parity
- `ChatGatewayService` MUST expose:
  - `ListConnections(ListConnectionsRequest) returns (ListConnectionsResponse)` — unauthenticated read; returns empty list if manager `nil`.
  - `AddConnection(AddConnectionRequest) returns (AddConnectionResponse)` — `ADMIN_TOKEN` metadata auth when set (`codes.Unauthenticated`). Error mapping: `ErrInvalidInput` -> `InvalidArgument`, `ErrUnknownPlatform` -> `NotFound`, `ErrConnectionExists` -> `AlreadyExists`, `ErrTooManyConnections` -> `ResourceExhausted`, manager `nil` -> `Unimplemented`.
  - `RemoveConnection(RemoveConnectionRequest) returns (RemoveConnectionResponse)` — `ADMIN_TOKEN` metadata auth when set. Error mapping: `ErrConnectionNotFound` -> `NotFound`, `ErrStaticConnection` -> `FailedPrecondition`, manager `nil` -> `Unimplemented`.

## MODIFIED Requirements

### Requirement: Per-Stream Aggregation Filter (`channel` / `video_id` Alias)
- **HTTP `GET /v1/chats` and `GET /v1/chats/stream`:**
  - `parseFilter` MUST accept both `channel` and `video_id` (repeated params and comma-separated values), merging all non-empty trimmed values into `chat.Filter.Channels`.
- **HTTP `POST /v1/recordings`:**
  - MUST merge query-string filter parameters (`platform`, `channel`, `video_id`, `event`, `user`, `contains`) with the JSON body's `filter` (body `contains` wins if both are non-empty).
- **WebSocket `GET /v1/ws`:**
  - MUST parse query-string filter parameters (including `channel` and `video_id` CSV aliases) via `httpapi.ParseFilter` and apply them to both the initial `LatestN` snapshot and `hub.Subscribe`.
  - Initial `HELLO` and `STATES_CHANGED` snapshot frames remain unfiltered. Subsequent `EventStateChanged` / `EventRecording` frames follow `Filter.Matches`.
- **gRPC `ChatFilter` (`GetChats`, `StreamChats`, `StartRecording`):**
  - Add non-breaking `repeated string video_ids = 6;` to `ChatFilter`.
  - `fromProtoFilter` MUST merge `channels` and `video_ids` into `chat.Filter.Channels`.

## Acceptance Criteria

1. `chat/connections.go` has zero external dependencies (`go list -f '{{.Imports}}' ./chat` shows stdlib only).
2. `POST /v1/connections` connects multiple YouTube, Twitch, and Kick streams at runtime with no restart; duplicate URL/ID variants return `409` / `AlreadyExists` with existing ID; exceeding `50` returns `429` / `ResourceExhausted`.
3. `DELETE /v1/connections/{id}` cancels adapter context and exits goroutines cleanly before returning `200`; deleting a static connection returns `409` / `FailedPrecondition`.
4. Querying `GET /v1/chats`, streaming `GET /v1/chats/stream`, recording `POST /v1/recordings`, connecting `GET /v1/ws`, and calling gRPC `GetChats`/`StreamChats`/`StartRecording` with multiple `channel` and/or `video_id` CSV values return only matching streams.
5. `ADMIN_TOKEN` protects `POST /v1/connections`, `DELETE /v1/connections/{id}`, `AddConnection`, and `RemoveConnection` when set; empty `ADMIN_TOKEN` allows local dev requests.
6. `make check` (`buf lint`, `buf generate`, `golangci-lint`, `go test ./...`, `go build`) passes; `make test-race` clean where CGO is available; `codegraph sync` run after edits.
