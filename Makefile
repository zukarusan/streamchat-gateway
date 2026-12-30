ifeq ($(OS),Windows_NT)
GATEWAY_BIN := bin/gateway.exe
else
GATEWAY_BIN := bin/gateway
endif

.PHONY: proto lint test test-race build run check

proto:
	buf lint
	buf generate

lint:
	golangci-lint run ./...

test:
	go test ./...

test-race:
	go test -race ./...

build:
	go build -o $(GATEWAY_BIN) ./cmd/gateway

run:
	go run ./cmd/gateway -config config.yaml

check: proto lint test build
