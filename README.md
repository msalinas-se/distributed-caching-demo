# Distributed Caching Demo

Redis caching strategies in depth: Cache-aside, Write-through, Write-behind, and Read-through — implemented side by side on the same domain model. Includes cache stampede prevention with distributed locks, event-driven cross-instance invalidation via Kafka, hit/miss rate metrics in Grafana, and hotspot resolution with Redis atomic counters.

## Architecture

```
REST API  →  4 Cache Strategies (Spring Boot)
                │
          ┌─────┴───────────────────┐
          ▼                         ▼
       Redis                      Kafka
  (shared cache store)    (invalidation events)
          │                         │
     Lettuce pool            consumer group
          │                "cache-invalidation-group"
     ┌────┴────┐
  Prometheus  Grafana
  (hit/miss)  (dashboard)
```

## Caching Strategies

### 1. Cache-Aside (Lazy Loading)
Application manages the cache lifecycle. Reads check cache first; on miss, load from DB and populate cache. Writes evict the cache entry (not update) to avoid race conditions.

```
Read:  cache.get(key) → MISS → db.load() → cache.set(key, value) → return value
Write: db.save(entity) → cache.evict(key)   ← never write-on-write (race condition risk)
```

**When to use:** General-purpose reads, user-specific data, any cache where miss is acceptable.

### 2. Write-Through
Every write updates both DB and cache synchronously. Cache is always consistent after a write. Uses Spring `@CachePut`.

```
Write: db.save(entity) AND cache.set(key, entity)   ← both in same call
Read:  @Cacheable → cache.get(key) → HIT (always fresh after write)
```

**When to use:** Read-heavy, write-infrequent data where consistency matters (preferences, settings, feature flags).

**Trade-off:** Write latency = DB latency + cache latency (both in critical path).

### 3. Write-Behind (Write-Back)
Writes go to cache immediately (instant ack to client). DB is written asynchronously by a background scheduler every 5 seconds. Dirty keys tracked in a Redis SET.

```
Write: cache.set(key, value) → dirty_set.add(key)      ← instant
       ↑ client returns here
       scheduler (every 5s): foreach dirty_key → db.upsert()
```

**When to use:** High write throughput with eventual consistency tolerance (view counts, activity events, session state).

**Risk:** Data loss if Redis goes down before flush. Not for financial transactions.

### 4. Read-Through
The cache layer (not the application) is responsible for loading data on miss. Application calls `cache.get(key)` — the cache calls the DB loader internally on miss.

```
Read:  application.get(id)
           → cache.get(key) → MISS
           → [cache calls loader] → db.load()  ← app doesn't do this
           → cache.set(key, value)
           → return value to application
```

**Key distinction from cache-aside:** The DB load happens inside the cache layer. Application is unaware of whether data came from cache or DB.

Supports **cache warming** — pre-populate known hot keys at startup.

### 5. Cache Stampede Prevention
**Problem:** When a popular key expires, all concurrent requesters see a miss and all fire DB queries simultaneously (thundering herd).

**Solution:** Redis distributed lock (SETNX — atomic set-if-not-exists):

```
On MISS:
  Thread 1: SETNX lock:key → SUCCESS → loads DB → populates cache → releases lock
  Thread 2-N: SETNX lock:key → FAIL → wait 100ms → retry → HIT (Thread 1 populated it)
```

The lock TTL prevents infinite wait if the holder crashes. Retry timeout prevents starvation.

```java
// Simulate a stampede
curl "http://localhost:8080/cache/stampede/simulate/HOT_ITEM?concurrent=100"
// → {actualDbCalls: 1, dbCallsWithoutLock: 100}  ← lock saved 99 DB calls
```

### 6. Event-Driven Cache Invalidation (Kafka)
In multi-instance deployments with a local L1 cache (Caffeine) in front of Redis (L2), invalidating a key only on the instance that wrote is not enough — other instances serve stale L1 data.

**Solution:** Publish a `CacheInvalidationEvent` to Kafka after every write. All instances consume the topic and evict from their caches.

```
Instance A writes product:123
  → publishes {entityType:"product", entityId:"123"} to topic "cache-invalidation"

All instances consume:
  Instance A: evicts L1 + Redis
  Instance B: evicts L1 + Redis
  Instance C (was offline): replays on reconnect, evicts stale entry
```

**Why Kafka over Redis Pub/Sub?** Kafka is durable — offline instances replay missed events on reconnect. Pub/Sub is fire-and-forget.

### 7. Hotspot Counter (Redis Atomic INCR)
For metrics that need to count under extreme concurrency (view counts, like counts, leaderboards), Redis `INCR` is atomic by virtue of Redis's single-threaded event loop — no locks, no race conditions, no read-modify-write.

```
1000 concurrent INCR product:views:AAPL → final count is exactly 1000 (always)
```

**Sliding window:** Bucket by minute, sum last N buckets for "views in last 5 minutes".

**Leaderboard:** Redis Sorted Set — `ZADD leaderboard INCR 1.0 AAPL` is atomic. `ZREVRANGE leaderboard 0 9` returns top-10 in O(log N).

## Quick Start

```bash
cd docker
docker-compose up --build
```

**Seed demo data:**
```bash
curl -X POST http://localhost:8080/cache/demo/seed
```

**Run full demo:**
```bash
./scripts/run-demo.sh
```

## API Reference

```bash
# ── Cache-Aside ──────────────────────────────────────────────────────────
GET  /cache/aside/product/{id}                     # get (HIT or MISS)
PUT  /cache/aside/product/{id}                     # update → evict
DELETE /cache/aside/product/{id}                   # delete → evict
GET  /cache/aside/stats                            # hit/miss counts

# ── Write-Through ────────────────────────────────────────────────────────
GET  /cache/write-through/product/{id}             # read
POST /cache/write-through/product                  # write (DB + cache)
DELETE /cache/write-through/product/{id}           # delete (DB + evict)

# ── Write-Behind ─────────────────────────────────────────────────────────
POST /cache/write-behind/product                   # instant write to cache
GET  /cache/write-behind/product/{id}              # read
GET  /cache/write-behind/stats                     # dirty queue size

# ── Read-Through ─────────────────────────────────────────────────────────
GET  /cache/read-through/product/{id}              # transparent read
POST /cache/read-through/warm                      # warm cache: ["id1","id2"]

# ── Stampede Prevention ──────────────────────────────────────────────────
GET  /cache/stampede/product/{id}                  # get with lock protection
GET  /cache/stampede/simulate/{id}?concurrent=100  # simulate stampede
GET  /cache/stampede/stats                         # lock contention metrics

# ── Hotspot Counter ───────────────────────────────────────────────────────
POST /cache/hotspot/view/{assetId}                 # record 1 view (INCR)
GET  /cache/hotspot/stats/{assetId}                # counter + 5min window
GET  /cache/hotspot/trending?topN=10               # sorted set leaderboard
GET  /cache/hotspot/demo/{assetId}?concurrent=1000 # prove atomic correctness

# ── Kafka Invalidation ────────────────────────────────────────────────────
POST /cache/invalidate/{entityType}/{entityId}     # publish invalidation event
POST /cache/invalidate/{type}/pattern/{pattern}    # bulk pattern invalidation

# ── Metrics ───────────────────────────────────────────────────────────────
GET  /cache/metrics                                # all hit/miss rates
GET  /actuator/prometheus                          # Prometheus scrape endpoint
```

## Key Design Decisions

| Decision | Choice | Reason |
|---|---|---|
| Redis serialization | JSON (Jackson) | Human-readable in `redis-cli`, no classloader issues, cross-language |
| Null caching | Disabled | Prevents null from masking real DB errors |
| Cache error handling | Log + continue | Redis failure should degrade performance, not take down the service |
| Invalidation durability | Kafka | Redis Pub/Sub loses events if consumer is offline |
| Lock implementation | SETNX + TTL | Atomic, prevents infinite lock if holder crashes |
| Counter concurrency | Redis INCR | Single-threaded Redis = atomic by design, no application locking |

## Tech Stack

- **Java 21** / Spring Boot 3.3
- **Spring Data Redis** (Lettuce client)
- **Spring Cache** (`@Cacheable`, `@CachePut`, `@CacheEvict`)
- **Spring Kafka** — event-driven cache invalidation
- **Micrometer + Prometheus** — hit/miss counter metrics
- **Grafana** — dashboard
- **Docker Compose** — Redis, Kafka, Prometheus, Grafana
