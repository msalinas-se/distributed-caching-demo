#!/usr/bin/env bash
# ─── Distributed Caching Demo Script ─────────────────────────────────────────
#
# Walks through all caching patterns with real HTTP calls.
# Requires the stack to be running: cd docker && docker-compose up --build
#
# Usage: ./scripts/run-demo.sh [app_url]

set -euo pipefail

APP="${1:-http://localhost:8080}"
BOLD='\033[1m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'

section() { echo -e "\n${BOLD}${CYAN}══ $1 ══${NC}\n"; }
step()    { echo -e "${YELLOW}▶ $1${NC}"; }
ok()      { echo -e "${GREEN}✓ $1${NC}"; }

wait_for_app() {
    step "Waiting for app at ${APP} ..."
    for i in $(seq 1 30); do
        if curl -s "${APP}/actuator/health" | grep -q '"status":"UP"'; then
            ok "App is up"; return 0
        fi
        echo -n "."; sleep 2
    done
    echo "ERROR: App did not start"; exit 1
}

wait_for_app

# ─── Seed demo data ───────────────────────────────────────────────────────────
section "0. SEED DEMO DATA"
step "Seeding products and hotspot counters..."
curl -s -X POST "${APP}/cache/demo/seed" | jq .seeded
ok "Demo data loaded"

# ─── Cache-Aside ─────────────────────────────────────────────────────────────
section "1. CACHE-ASIDE (Lazy Loading)"
step "First request — MISS (loads from DB, ~50ms):"
curl -s "${APP}/cache/aside/product/AAPL" | jq '{latencyMs, strategy, "product.name": .product.name}'

step "Second request — HIT (from Redis, <5ms):"
curl -s "${APP}/cache/aside/product/AAPL" | jq '{latencyMs, strategy}'

step "Update — evicts cache (safe, avoids race condition):"
curl -s -X PUT "${APP}/cache/aside/product/AAPL" \
     -H "Content-Type: application/json" \
     -d '{"name":"Apple Inc Updated","price":150.00,"category":"Equities","stockQuantity":1000}' \
     | jq .note

step "Next GET — MISS again (cache was evicted, stale data prevented):"
curl -s "${APP}/cache/aside/product/AAPL" | jq '{latencyMs}'

curl -s "${APP}/cache/aside/stats" | jq '{hitCount, missCount, hitRate}'
ok "Cache-aside: lazy loading + safe evict-on-write pattern"

# ─── Write-Through ────────────────────────────────────────────────────────────
section "2. WRITE-THROUGH"
step "Write — updates DB AND cache atomically (@CachePut):"
curl -s -X POST "${APP}/cache/write-through/product" \
     -H "Content-Type: application/json" \
     -d '{"id":"GOOGL","name":"Alphabet Inc","price":140.00,"category":"Equities","stockQuantity":500}' \
     | jq .note

step "Read — HIT immediately after write (no cold start):"
curl -s "${APP}/cache/write-through/product/GOOGL" | jq '{latencyMs, strategy}'
ok "Write-through: consistent cache after every write"

# ─── Write-Behind ─────────────────────────────────────────────────────────────
section "3. WRITE-BEHIND (Async DB Flush)"
step "Write — instant response (cached immediately, DB queued):"
TIME_START=$(date +%s%3N)
curl -s -X POST "${APP}/cache/write-behind/product" \
     -H "Content-Type: application/json" \
     -d '{"id":"MSFT","name":"Microsoft Corp","price":420.00,"category":"Equities","stockQuantity":750}' \
     | jq '{latencyMs, note}'

step "Check dirty queue (DB write not yet flushed):"
curl -s "${APP}/cache/write-behind/stats" | jq '{dirtyCount, flushCount}'

step "Wait 6 seconds for async flush..."
sleep 6

step "After flush — dirty queue should be empty:"
curl -s "${APP}/cache/write-behind/stats" | jq '{dirtyCount, flushCount}'
ok "Write-behind: write latency = cache latency, DB gets batch writes"

# ─── Read-Through ─────────────────────────────────────────────────────────────
section "4. READ-THROUGH (Cache-Managed Loading)"
step "Cache warm-up — pre-populate known hot keys:"
curl -s -X POST "${APP}/cache/read-through/warm" \
     -H "Content-Type: application/json" \
     -d '["NVDA","AMZN","TSLA"]' | jq .

step "Read NVDA — HIT (cache loaded it during warm-up):"
curl -s "${APP}/cache/read-through/product/NVDA" | jq '{latencyMs, strategy}'
ok "Read-through: caller never knows about cache miss handling"

# ─── Stampede Prevention ─────────────────────────────────────────────────────
section "5. STAMPEDE PREVENTION (Distributed Lock)"
step "Simulating 50 concurrent requests on a cold key (HOT_ITEM):"
curl -s "${APP}/cache/stampede/simulate/HOT_ITEM?concurrent=50" | jq '{
    concurrentRequests, actualDbCalls, dbCallReduction, durationMs, result
}'
ok "Distributed lock: N concurrent requests → 1 DB call instead of N"

step "Stampede stats:"
curl -s "${APP}/cache/stampede/stats" | jq '{lockAcquiredCount, lockWaitedCount}'

# ─── Hotspot Counter ─────────────────────────────────────────────────────────
section "6. HOTSPOT COUNTER (Redis Atomic INCR)"
step "1000 concurrent INCR operations — proves atomicity (final count must equal 1000):"
curl -s "${APP}/cache/hotspot/demo/AAPL?concurrent=1000" | jq '{
    concurrentIncrements, finalCount, isExact, throughputPerSecond, result
}'

step "Trending leaderboard (sorted set):"
curl -s "${APP}/cache/hotspot/trending?topN=5" | jq .trending

ok "Redis INCR: atomic, O(1), ~100K ops/sec per core. No locks needed."

# ─── Kafka Invalidation ────────────────────────────────────────────────────────
section "7. KAFKA CACHE INVALIDATION (Event-Driven)"
step "Publish invalidation event for product AAPL:"
curl -s -X POST "${APP}/cache/invalidate/product/AAPL" | jq '{published, topic, note}'
ok "All service instances will evict product:AAPL from Redis on Kafka event consume"

# ─── Metrics ─────────────────────────────────────────────────────────────────
section "8. HIT/MISS METRICS"
curl -s "${APP}/cache/metrics" | jq .hitMissRates

echo ""
echo "Grafana dashboard:  http://localhost:3000  (admin/admin)"
echo "Prometheus:         http://localhost:9090"
echo "App actuator:       ${APP}/actuator/prometheus"
echo ""
echo "Useful Prometheus queries:"
echo "  sum by (strategy) (cache_hits_total)"
echo "  sum by (strategy) (cache_misses_total)"
echo "  rate(cache_hits_total[1m]) / (rate(cache_hits_total[1m]) + rate(cache_misses_total[1m]))"
