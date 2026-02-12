.PHONY: build run-api run-worker test clean docker-build docker-up docker-down docker-logs

# Build both API and worker
build:
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker

# Run API server locally
run-api:
	go run cmd/api/main.go

# Run worker locally
run-worker:
	go run cmd/worker/main.go

# Run tests
test:
	go test ./...

# Clean build artifacts
clean:
	rm -rf bin/

# Docker commands
docker-build:
	docker-compose build

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-logs:
	docker-compose logs -f

docker-logs-api:
	docker-compose logs -f api

docker-logs-worker:
	docker-compose logs -f worker

# Start all services
start: docker-up

# Stop all services
stop: docker-down

# Restart services
restart: docker-down docker-up
