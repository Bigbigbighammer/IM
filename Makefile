.PHONY: proto build test run start stop docker-up docker-down docker-init clean integration-test

# Generate protobuf Go code
proto:
	@echo "Generating protobuf code..."
	@for f in proto/*.proto; do \
		protoc --go_out=. --go_opt=paths=source_relative \
			--go-grpc_out=. --go-grpc_opt=paths=source_relative \
			$$f; \
	done

# Build all services
build:
	@mkdir -p bin
	@echo "Building all services..."
	go build -o bin/gateway ./services/gateway
	go build -o bin/message ./services/message
	go build -o bin/group ./services/group
	go build -o bin/presence ./services/presence
	go build -o bin/push ./services/push
	go build -o bin/auth ./services/auth
	go build -o bin/discovery ./services/discovery
	@echo "Build complete"

# Run tests
test:
	go test ./... -v

# Start infrastructure (MySQL, Redis, Kafka)
docker-up:
	docker compose up -d mysql redis kafka

# Initialize database schema
docker-init:
	docker exec -i im-mysql mysql -uim -pim123 im < scripts/init_db.sql

# Start all services locally
start:
	./scripts/start.sh

# Run integration tests (requires services running)
integration-test:
	./scripts/integration_test.sh

# Stop infrastructure
docker-down:
	docker compose down

# Clean build artifacts
clean:
	rm -rf bin/