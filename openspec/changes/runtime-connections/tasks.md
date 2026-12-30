# Tasks: Runtime Multi-Stream Connections API & Per-Stream Filtering

## Implementation

- [ ] **1. Core manager & target normalization (`chat/connections.go`):**
  - Implement `NormalizeTarget` (YouTube ID/URLs, Twitch login/URLs, Kick numeric chatroom IDs; reject `@handle/live`, slug URLs, spoofed hosts, non-HTTP(S) schemes).
  - Implement `ConnectionManager` (`NewConnectionManager`, `WithMaxConnections`, `RegisterStatic`, `Add`, `Remove`, `List`, `Wait`), `AdapterFactory`, `ConnectionInfo`, `ConnectionExistsError`, sentinel errors, and `DefaultMaxConnections = 50`.
  - Reserve slot under lock before calling `AdapterFactory`; handle `Remove`-during-`Add` race safely; promote `connecting` -> `connected` on first message; hook optional `StatusReporter`.
  - Verify `chat/` remains zero external dependencies.
- [ ] **2. Proto & codegen (`proto/chat/v1/chat.proto`):**
  - Add `ListConnections`, `AddConnection`, `RemoveConnection` RPCs and messages.
  - Add `repeated string video_ids = 6;` to `ChatFilter`.
  - Run `make proto` (never hand-edit `gen/`).
- [ ] **3. HTTP transport (`transport/httpapi/server.go`):**
  - Export `ParseFilter(r *http.Request) chat.Filter` merging `channel` and `video_id` CSV query params into `Channels`.
  - Merge `ParseFilter(r)` into `handleStartRecording` alongside JSON `req.Filter`.
  - Add `SetConnectionManager(cm *chat.ConnectionManager)` and register `GET /v1/connections`, `POST /v1/connections`, `DELETE /v1/connections/{id}` with `ADMIN_TOKEN` auth on `POST`/`DELETE` and exact status code mapping (`201`, `200`, `400`, `401`, `404`, `409` with existing `id`, `429`, `501`).
- [ ] **4. WebSocket transport (`transport/wsapi/server.go`):**
  - Apply `httpapi.ParseFilter(r)` to `hub.Subscribe` and `hub.LatestN` in `ServeHTTP`.
- [ ] **5. gRPC transport (`transport/grpcapi/server.go`):**
  - Add `SetConnectionManager(cm *chat.ConnectionManager)`.
  - Implement `ListConnections`, `AddConnection`, `RemoveConnection` with `ADMIN_TOKEN` metadata auth on `Add`/`Remove` and exact gRPC status code mapping.
  - Merge `pf.GetVideoIds()` into `f.Channels` in `fromProtoFilter`.
- [ ] **6. Gateway wiring (`cmd/gateway/main.go`):**
  - Construct `ConnectionManager` with `AdapterFactory` covering Twitch, YouTube (InnerTube + `use_official_api` branch), and Kick.
  - Register enabled static config targets via `cm.RegisterStatic`.
  - Attach `cm` to HTTP and gRPC servers; call `cm.Wait()` during graceful shutdown.
- [ ] **7. Docs & caveats:**
  - Update `CAVEATS.md` with the caveats listed in `proposal.md`.
  - Update `README.md` with `/v1/connections` endpoints, gRPC RPCs, and `video_id` alias examples.

## Verification

- [ ] **8. Unit tests:**
  - `chat/connections_test.go`: target normalization table tests (valid/invalid/spoofed hosts/case sensitivity/schemes), duplicate protection across static + runtime, max connections cap (`50`), `Add`/`Remove` goroutine exit, `Remove`-during-`factory` race, `connecting` -> `connected` promotion, error state recording, `Wait()`.
  - `transport/httpapi/server_test.go`: `GET`/`POST`/`DELETE /v1/connections`, `ADMIN_TOKEN` 401 vs 201/200, duplicate `409` with `id`, cap `429`, static `409`, nil manager `501`, `video_id` CSV alias on `GET /v1/chats`, `GET /v1/chats/stream`, and `POST /v1/recordings`.
  - `transport/wsapi/server_test.go`: `GET /v1/ws?video_id=a,b` filters both snapshot and live delta frames while keeping `HELLO`/`STATES_CHANGED` handshake intact.
  - `transport/grpcapi/server_test.go`: `ListConnections`, `AddConnection`, `RemoveConnection` (auth, duplicate `AlreadyExists`, cap `ResourceExhausted`, static `FailedPrecondition`), `ChatFilter.video_ids` aggregation on `GetChats`/`StreamChats`/`StartRecording`.
- [ ] **9. Checks & hygiene:**
  - Verify `go list -f '{{.Imports}}' ./chat` has stdlib imports only.
  - Run `make check` (`proto`, `lint`, `test`, `build`).
  - Run `make test-race` if CGO/gcc is available.
  - Run `codegraph sync`.
