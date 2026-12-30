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
	go build -o bin/gateway ./cmd/gateway

run:
	go run ./cmd/gateway -config config.yaml

check: proto lint test build
