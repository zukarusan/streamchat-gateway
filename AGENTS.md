# Agent Rules — streamchat-gateway

## Stack & Toolchain

- **Language:** Go (`module github.com/zukarusan/streamchat-gateway`).
- **Protobuf / gRPC:** Use `buf` (`buf.yaml`, `buf.gen.yaml`) with `protoc-gen-go` and `protoc-gen-go-grpc`. Never hand-edit files under `gen/`.
- **Linting:** Use `golangci-lint` v2 (`.golangci.yml`). Always run `make lint` before committing.
- **Configuration:** Use `github.com/spf13/viper` with `mapstructure` struct tags in `config/` and `chat/filter.go`. Keep secrets out of YAML files and ConfigMaps; override via environment variables (`ADMIN_TOKEN`, `TWITCH_OAUTH_TOKEN`, `YOUTUBE_API_KEY`, `YOUTUBE_OAUTH_TOKEN`, `KICK_USER_ACCESS_TOKEN`).
- **Task Runner:** Use `Makefile` targets (`make proto`, `make lint`, `make test`, `make build`, `make check`). When adding multi-step build/dev actions, add them to `Makefile`.

## Architecture

Keep packages flat and dependencies pointing inward:

- `chat/`: Core domain (`Message`, `Platform`, `EventType`, `Adapter` interface), filtering (`Filter`, `IngressPolicy`), and `Hub` (ring buffer, goroutine fan-in, filtered non-blocking pub/sub channels, admin send dispatch). **Zero external dependencies.** Importable directly as a Go SDK.
- `adapter/{twitch,youtube,kick}`: Platform-specific `chat.Adapter` implementations. Reuse maintained MIT/BSD protocol libraries rather than reimplementing wire protocols.
- `transport/{httpapi,grpcapi}`: Thin transport adapters over `*chat.Hub`. No business logic or platform coupling.
- `config/`: Viper loader for YAML/ConfigMap + env overrides.
- `cmd/gateway/`: Wiring, server startup, and graceful shutdown only.
- `deploy/k8s/`: Kubernetes manifests (`configmap.yaml`).

## Engineering Standards

- **Smallest complete change:** Avoid speculative abstractions, unused brokers, or premature persistence layers. Document intentional shortcuts inline as `shortcut: <limit>, <when to upgrade>` and mirror them in `CAVEATS.md`.
- **Concurrency:** Use Go channels and goroutines for concurrent platform ingestion and subscriber fan-out. Subscriber sends must remain non-blocking so a slow consumer cannot stall ingestion.
- **Licensing:** Only add dependencies with permissive open-source licenses (MIT, Apache-2.0, BSD). Do not vendor or fork unlicensed or copyleft (GPL/AGPL) repositories.
- **Testing:** Any new non-trivial logic (filters, parsers, hub mechanics, transport endpoints, config loaders) requires focused unit tests.
- **Verification & Releases:** Run `make check` before committing. Use Conventional Commits and SemVer tags (e.g., `v0.1.0-alpha.1`).
