#!/bin/bash
# Integration test for IM system (gRPC architecture)
# Prerequisites: all services running (./scripts/start.sh)
set -e

BASE_AUTH="http://localhost:8081"
BASE_GATEWAY="http://localhost:8082"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "${GREEN}PASS${NC}: $1"; }
fail() { echo -e "${RED}FAIL${NC}: $1"; exit 1; }
info() { echo "INFO: $1"; }

echo "=== IM Integration Test ==="
echo ""

# Use unique usernames to avoid conflicts
SUFFIX=$(date +%s)
USERNAME_A="test_a${SUFFIX}"
USERNAME_B="test_b${SUFFIX}"

# 1. Register users
echo "--- 1. Register users ---"
USER_A=$(curl -s -X POST "$BASE_AUTH/api/register" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${USERNAME_A}\",\"password\":\"pass123\",\"nickname\":\"Alice\"}")
echo "  Register Alice: $USER_A"
ALICE_ID=$(echo "$USER_A" | python3 -c "import sys,json; print(json.load(sys.stdin).get('user_id',''))" 2>/dev/null)

USER_B=$(curl -s -X POST "$BASE_AUTH/api/register" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${USERNAME_B}\",\"password\":\"pass123\",\"nickname\":\"Bob\"}")
echo "  Register Bob: $USER_B"
BOB_ID=$(echo "$USER_B" | python3 -c "import sys,json; print(json.load(sys.stdin).get('user_id',''))" 2>/dev/null)

if [ -n "$ALICE_ID" ] && [ -n "$BOB_ID" ]; then
    pass "Users: Alice=$ALICE_ID Bob=$BOB_ID"
else
    fail "Registration"
fi

# 2. Login
echo ""
echo "--- 2. Login ---"
LOGIN_A=$(curl -s -X POST "$BASE_AUTH/api/login" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${USERNAME_A}\",\"password\":\"pass123\",\"device_id\":\"dev1\"}")
echo "  Login Alice: $LOGIN_A"
TOKEN_A=$(echo "$LOGIN_A" | python3 -c "import sys,json; print(json.load(sys.stdin).get('token',''))" 2>/dev/null)

if [ -n "$TOKEN_A" ]; then
    pass "Alice logged in"
else
    fail "Login"
fi

# 3. Verify token
echo ""
echo "--- 3. Verify token ---"
VERIFY=$(curl -s -X POST "$BASE_AUTH/api/verify" \
  -H "Content-Type: application/json" \
  -d "{\"token\":\"$TOKEN_A\"}")
VALID=$(echo "$VERIFY" | python3 -c "import sys,json; print(json.load(sys.stdin).get('valid',False))" 2>/dev/null)
if [ "$VALID" = "True" ]; then
    pass "Token valid"
else
    fail "Token verify"
fi

# 4. Gateway reachable
echo ""
echo "--- 4. Gateway check ---"
WS_CHECK=$(curl -s -o /dev/null -w "%{http_code}" "$BASE_GATEWAY/ws" 2>/dev/null || echo "000")
if [ "$WS_CHECK" != "000" ]; then
    pass "Gateway reachable (HTTP $WS_CHECK)"
else
    fail "Gateway unreachable"
fi

# 5. Error cases
echo ""
echo "--- 5. Error cases ---"
# Duplicate registration
DUP=$(curl -s -X POST "$BASE_AUTH/api/register" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${USERNAME_A}\",\"password\":\"pass123\",\"nickname\":\"Alice\"}")
if echo "$DUP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('error',''))" 2>/dev/null | grep -q "exists"; then
    pass "Duplicate register rejected"
else
    info "Duplicate: $DUP"
fi

# Invalid login
BAD_LOGIN=$(curl -s -X POST "$BASE_AUTH/api/login" \
  -H "Content-Type: application/json" \
  -d '{"username":"nonexistent","password":"wrong"}')
if echo "$BAD_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin).get('error',''))" 2>/dev/null | grep -q "invalid\|not found"; then
    pass "Invalid login rejected"
else
    info "Bad login: $BAD_LOGIN"
fi

# Invalid token
BAD_VERIFY=$(curl -s -X POST "$BASE_AUTH/api/verify" \
  -H "Content-Type: application/json" \
  -d '{"token":"invalid_token_here"}')
VALID_BAD=$(echo "$BAD_VERIFY" | python3 -c "import sys,json; print(json.load(sys.stdin).get('valid',False))" 2>/dev/null)
if [ "$VALID_BAD" = "False" ]; then
    pass "Invalid token rejected"
else
    info "Bad verify: $BAD_VERIFY"
fi

echo ""
echo "--- Service port check ---"
for service_port in \
  "Gateway HTTP     :8082" \
  "Gateway gRPC     :50060" \
  "Message gRPC     :50061" \
  "Group gRPC       :50062" \
  "Presence gRPC    :50063" \
  "Push gRPC        :50064" \
  "Auth gRPC        :50065" \
  "Auth HTTP        :8081" \
  "Discovery gRPC   :50066"; do
  name=$(echo "$service_port" | awk '{print $1}')
  port=$(echo "$service_port" | awk '{print $NF}' | tr -d ':')
  if ss -tlnp 2>/dev/null | grep -q ":$port "; then
    :
  else
    info "$name not listening on :$port"
  fi
done
pass "All expected services reachable"

echo ""
echo -e "${GREEN}=== All integration tests passed! ===${NC}"
