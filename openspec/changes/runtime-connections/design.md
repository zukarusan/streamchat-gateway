# Design: Runtime Multi-Stream Connections

## Architecture Overview

Keep `chat/` zero-dependency and `chat/hub.go` untouched. Introduce `chat/connections.go` with `ConnectionManager` and an `AdapterFactory` callback wired in `cmd/gateway/main.go`.

```
HTTP /v1/connections  ─┐
gRPC *Connection RPCs ─┴─► *chat.ConnectionManager ──► AdapterFactory(connCtx, platform, target)
                                │                             │
                                │ (per-conn goroutine)        ▼
                                ├──► adapter.Run(connCtx, ch) ──► pump ──► hub.Publish(m)
                                └──► static entries (tracked only; run by hub.Start)
```

### Why per-connection `ch -> hub.Publish(m)` instead of shared `hub.in`?
- `hub.Start(ctx)` currently keeps `ingress` local and returns when `ctx` cancels.
- A shared channel risks blocking when `hub.Start` isn't running (unit tests) or send-on-closed-channel panics during shutdown.
- A per-connection buffered channel (`defaultIngressBuf = 256`) closed **only after `adapter.Run` returns** guarantees:
  - Single-sender close safety.
  - Works in unit tests without starting `hub.Start`.
  - Drains buffered messages before `entry.done` closes.

### Why NOT overwrite `hub.adapters[platform]`?
- `hub.adapters` stores one adapter per `Platform` for `hub.Send` (admin send, requiring OAuth tokens).
- `twitch.Adapter.Send` requires `a.client != nil`, which is only set inside `a.Run(...)`.
- Therefore, static adapters stay registered and running inside `hub.Start(ctx)` with zero regressions; `ConnectionManager` tracks them as `source: "static"` via `RegisterStatic`.

## Go Types & Signatures (`chat/connections.go`)

```go
const DefaultMaxConnections = 50

var (
	ErrConnectionExists   = errors.New("connection already exists")
	ErrConnectionNotFound = errors.New("connection not found")
	ErrStaticConnection   = errors.New("static connection cannot be removed at runtime")
	ErrTooManyConnections = errors.New("maximum runtime connections reached")
)

type AdapterFactory func(ctx context.Context, platform Platform, target string) (Adapter, error)

type ConnectionInfo struct {
	ID        string    `json:"id"`
	Platform  Platform  `json:"platform"`
	Target    string    `json:"target"`
	Source    string    `json:"source"` // "static" | "runtime"
	State     string    `json:"state"`  // "connecting" | "connected" | "waiting_for_live" | "not_connected" | "error"
	StartedAt time.Time `json:"started_at"`
	Error     string    `json:"error,omitempty"`
}

// ConnectionExistsError lets transports return the existing ID on 409 / AlreadyExists.
type ConnectionExistsError struct {
	ID string
}

func (e *ConnectionExistsError) Error() string { return "connection already exists: " + e.ID }
func (e *ConnectionExistsError) Unwrap() error { return ErrConnectionExists }

type ConnOption func(*ConnectionManager)
func WithMaxConnections(n int) ConnOption

func NewConnectionManager(baseCtx context.Context, hub *Hub, factory AdapterFactory, opts ...ConnOption) *ConnectionManager
func (m *ConnectionManager) RegisterStatic(platform Platform, rawTarget string) ConnectionInfo
func (m *ConnectionManager) Add(platform Platform, rawTarget string) (ConnectionInfo, error)
func (m *ConnectionManager) Remove(ctx context.Context, id string) error
func (m *ConnectionManager) List() []ConnectionInfo
func (m *ConnectionManager) Wait()
func NormalizeTarget(platform Platform, raw string) (string, error)
```

### Concurrency & Slot Reservation in `Add`
1. Normalize `(platform, rawTarget)` -> `(p, target)` and `id = string(p) + ":" + target`.
2. If `m.factory == nil` -> return `ErrUnknownPlatform`.
3. Under `m.mu.Lock()`:
   - If `existing, ok := m.conns[id]; ok` -> unlock, return `&ConnectionExistsError{ID: existing.info.ID}`.
   - If `m.runtimeCount >= m.maxConns` -> unlock, return `ErrTooManyConnections`.
   - Create `connCtx, cancel := context.WithCancel(m.baseCtx)`, reserve `m.conns[id]` placeholder (`source: "runtime"`, `state: "connecting"`, `startedAt: now`), increment `m.runtimeCount`.
   - Unlock `m.mu`.
4. Call `adp, err := m.factory(connCtx, p, target)` outside the lock.
   - If `err != nil`: cancel `connCtx`, lock `m.mu`, delete `m.conns[id]` (only if same entry pointer), decrement `m.runtimeCount`, unlock, return `err`.
5. If `sr, ok := adp.(StatusReporter); ok`, register callback updating `entry.info.State` (and `entry.info.Error` when non-empty).
6. Increment `m.wg`, spawn runner goroutine:
   - Spawn pump goroutine draining `ch` -> `m.hub.Publish(msg)` (promoting `connecting` -> `connected` on first message via `m.setConnectedIfConnecting(entry)`).
   - Call `err := adp.Run(connCtx, ch)`.
   - `close(ch)` and wait for pump goroutine to finish draining.
   - Update final state under `m.mu` (if `err != nil && !errors.Is(err, context.Canceled)` -> `state = "error"`, `error = err.Error()`; else `state = "not_connected"`).
   - `close(entry.done)` and `m.wg.Done()`.
7. Return value snapshot of `entry.info`.

### Concurrency in `Remove(ctx, id)`
1. Under `m.mu.Lock()`:
   - Look up `entry, ok := m.conns[id]`. Missing -> unlock, return `ErrConnectionNotFound`.
   - If `entry.info.Source == "static"` -> unlock, return `ErrStaticConnection`.
   - Delete `m.conns[id]`, decrement `m.runtimeCount`, capture `cancel` and `done`.
   - Unlock `m.mu`.
2. Call `cancel()`.
3. `select { case <-done: return nil; case <-ctx.Done(): return ctx.Err() }`.

Note: `Remove` releases `m.mu` before waiting, so `List()` and other `Add`/`Remove` calls never stall. Also guard against `Remove` racing with step 4 (`factory` failing or finishing): if `entry` was already removed while `factory` ran, skip starting goroutines and close `entry.done` immediately!

## Proto Schema (`proto/chat/v1/chat.proto`)

Additive changes only (passes `buf lint` `STANDARD` and `buf breaking` `FILE`):

```protobuf
service ChatGatewayService {
  // ... existing RPCs ...
  rpc ListConnections(ListConnectionsRequest) returns (ListConnectionsResponse);
  rpc AddConnection(AddConnectionRequest) returns (AddConnectionResponse);
  rpc RemoveConnection(RemoveConnectionRequest) returns (RemoveConnectionResponse);
}

message ChatFilter {
  repeated string platforms = 1;
  repeated string channels = 2;
  repeated string events = 3;
  repeated string users = 4;
  string contains = 5;
  repeated string video_ids = 6;
}

message ConnectionInfo {
  string id = 1;
  string platform = 2;
  string target = 3;
  string source = 4;
  string state = 5;
  google.protobuf.Timestamp started_at = 6;
  string error = 7;
}

message ListConnectionsRequest {}
message ListConnectionsResponse {
  repeated ConnectionInfo connections = 1;
}
message AddConnectionRequest {
  string platform = 1;
  string target = 2;
}
message AddConnectionResponse {
  ConnectionInfo connection = 1;
}
message RemoveConnectionRequest {
  string id = 1;
}
message RemoveConnectionResponse {
  bool ok = 1;
  string id = 2;
}
```

## Transport Wiring (Backward Compatible)

- `transport/httpapi`:
  - Export `ParseFilter(r *http.Request) chat.Filter` (merging `channel` + `video_id` CSV query params into `Channels`).
  - Add `func (s *Server) SetConnectionManager(cm *chat.ConnectionManager)`.
  - Register `GET /v1/connections`, `POST /v1/connections`, `DELETE /v1/connections/{id}`.
  - Update `handleStartRecording` to merge `ParseFilter(r)` with `req.Filter`.
- `transport/wsapi`:
  - In `ServeHTTP`, parse `filter := httpapi.ParseFilter(r)` and pass to both `s.hub.Subscribe(ctx, filter, subBufferSize)` and `s.hub.LatestN(snapshotMessageLimit, filter)`.
  - Verify no import cycle (`transport/wsapi` -> `transport/httpapi` -> `chat`; `httpapi` does not import `wsapi`).
- `transport/grpcapi`:
  - Add `func (s *Server) SetConnectionManager(cm *chat.ConnectionManager)`.
  - Implement `ListConnections`, `AddConnection`, `RemoveConnection`.
  - Update `fromProtoFilter` to append `pf.GetVideoIds()` into `f.Channels`.

## `cmd/gateway/main.go` Wiring

1. Build `factory`:
   - `chat.PlatformTwitch`: `twitch.New(twitch.Config{Channels: []string{target}, Username: cfg.Platforms.Twitch.Username, OAuthToken: cfg.Platforms.Twitch.OAuthToken})`
   - `chat.PlatformYouTube`: `youtube.New(ctx, youtube.Config{UseOfficialAPI: cfg.Platforms.YouTube.UseOfficialAPI, VideoIDs: []string{target} /* or LiveChatIDs when UseOfficialAPI */, APIKey: ..., OAuthToken: ..., PollInterval: ..., Logger: logger})`
   - `chat.PlatformKick`: `kick.New(kick.Config{ChatroomIDs: []string{target}, PusherURL: cfg.Platforms.Kick.PusherURL, UserAccessToken: cfg.Platforms.Kick.UserAccessToken, Logger: logger})`
2. `cm := chat.NewConnectionManager(ctx, hub, factory)`.
3. For each static channel/video_id/live_chat_id/chatroom_id enabled in `cfg`, call `cm.RegisterStatic(platform, target)`.
4. Attach `cm` to both `httpSrv` (`SetConnectionManager`) and `grpcSrv` (`SetConnectionManager`).
5. On shutdown after `<-ctx.Done()` (after `httpSrv.Shutdown` and `grpcSrv.GracefulStop`), call `cm.Wait()`.

## Optional Future Guardrails: YouTube `@handle/live` Resolution

Deferred from this change. If requested later, implement **outside `chat/`** (e.g. `adapter/youtube`):
- Validate handle matches `^@[A-Za-z0-9_.-]{3,30}$`.
- Fetch `https://www.youtube.com/<handle>/live` only — never arbitrary user URLs.
- Custom `http.Client.CheckRedirect`: max 3 hops, `https` only, host strictly in `{youtube.com, www.youtube.com, m.youtube.com}`.
- `io.LimitReader` cap (`2 MiB`) and 10s timeout.
- Reuse SSRF/IP checks from `media/` if ever accepting non-hardcoded origins.
