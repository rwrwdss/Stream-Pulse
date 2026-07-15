.PHONY: proto build test lint up down tidy

PROTO_DIR := api/proto
GEN_DIR := api/gen

proto:
	@mkdir -p api/gen
	protoc --go_out=. --go_opt=module=github.com/streampulse/streampulse \
		--go-grpc_out=. --go-grpc_opt=module=github.com/streampulse/streampulse \
		api/proto/*.proto

build:
	go build -o bin/ingestion ./cmd/ingestion
	go build -o bin/analytics ./cmd/analytics
	go build -o bin/dashboard ./cmd/dashboard

test:
	go test ./...

lint:
	golangci-lint run ./...

tidy:
	go mod tidy

up:
	docker compose -f deployments/docker-compose.yaml up -d --build

down:
	docker compose -f deployments/docker-compose.yaml down
