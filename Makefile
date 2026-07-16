.PHONY: proto build test lint up down tidy load-test-quick load-test load-test-report load-test-k6 load-test-k6-quick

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

load-test-quick:
	./scripts/load/run-vegeta.sh 1000 30s

load-test:
	./scripts/load/run-vegeta.sh 5000 60s

load-test-report:
	@mkdir -p .load-results
	./scripts/load/run-vegeta.sh 1000 30s .load-results/vegeta.bin
	@PATH="$$(go env GOPATH)/bin:$$PATH" vegeta plot .load-results/vegeta.bin > .load-results/latency.html
	@echo "Report: .load-results/latency.html"

load-test-k6:
	K6_MAX_RATE=5000 k6 run scripts/load/k6-heartbeat.js

load-test-k6-quick:
	K6_MAX_RATE=2000 k6 run scripts/load/k6-heartbeat.js

