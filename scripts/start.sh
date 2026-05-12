#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_DIR"

echo "=== Starting IM System ==="

# Start infrastructure
echo "[1/3] Starting infrastructure (MySQL, Redis, Kafka)..."
docker-compose up -d mysql redis kafka zookeeper

# Wait for infrastructure to be ready
echo "[2/3] Waiting for infrastructure to be ready..."
sleep 5

# Initialize database
echo "[2/3] Initializing database..."
docker exec -i im-mysql-1 mysql -uim -pim123 im < scripts/init_db.sql 2>/dev/null || true

# Start services in dependency order
echo "[3/3] Starting services..."

# Layer 1: No dependencies on other services (discovery first, then independent services)
go run services/discovery/main.go configs/discovery.json &
DISCOVERY_PID=$!
sleep 1

go run services/auth/main.go configs/auth.json &
AUTH_PID=$!
go run services/presence/main.go configs/presence.json &
PRESENCE_PID=$!
go run services/push/main.go configs/push.json &
PUSH_PID=$!

sleep 2

# Layer 2: Depends on discovery, presence
go run services/message/main.go configs/message.json &
MESSAGE_PID=$!
go run services/group/main.go configs/group.json &
GROUP_PID=$!

sleep 2

# Layer 3: Depends on all other services
go run services/gateway/main.go configs/gateway.json &
GATEWAY_PID=$!

echo ""
echo "=== All services started ==="
echo "  Discovery : gRPC :50066 (PID $DISCOVERY_PID)"
echo "  Auth      : HTTP :8081 | gRPC :50065 (PID $AUTH_PID)"
echo "  Presence  : gRPC :50063 (PID $PRESENCE_PID)"
echo "  Push      : gRPC :50064 (PID $PUSH_PID)"
echo "  Message   : gRPC :50061 (PID $MESSAGE_PID)"
echo "  Group     : gRPC :50062 (PID $GROUP_PID)"
echo "  Gateway   : HTTP :8080 | gRPC :50060 (PID $GATEWAY_PID)"
echo ""

# Wait for any process to exit
wait -n 2>/dev/null || wait

# If we get here, a process exited
echo "A service process exited. Shutting down..."
kill $DISCOVERY_PID $AUTH_PID $PRESENCE_PID $PUSH_PID $MESSAGE_PID $GROUP_PID $GATEWAY_PID 2>/dev/null || true
wait
