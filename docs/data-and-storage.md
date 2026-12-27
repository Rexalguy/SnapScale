# SnapScale Data, Caching & Sharding Design

Architectural specification for PostgreSQL read/write routing, Redis key layout, and future horizontal sharding aligned with [openapi.yaml](../api/openapi.yaml) and [001_initial_schema.sql](../src/infrastructure/db/migrations/001_initial_schema.sql).

---

## 1. Read/Write & Replication Flow

SnapScale maintains two separate PostgreSQL connection pools in the stateless API tier (`DB_PRIMARY_DSN` and `DB_REPLICA_DSN`), backed by streaming WAL replication from `postgres-primary` to `postgres-replica` (`default_transaction_read_only=on`).

### Routing Matrix

| Target | Callers / Endpoints | Tables Touched | Rationale |
| :--- | :--- | :--- | :--- |
| **`postgres-primary`** (Read/Write) | `POST /users` | `users` | Authoritative account creation. |
| **`postgres-primary`** (Strongly Consistent Read) | `POST /auth/sessions` | `users` | Prevents login failures caused by async WAL replication lag immediately after `POST /users`. |
| **`postgres-primary`** (Read/Write) | `POST /uploads/presign`, `POST /uploads/{uploadId}/complete` | `uploads`, `images`, `jobs` | Atomic upload state transition (`pending_upload` -> `queued`), idempotency enforcement, and job row creation before publishing to RabbitMQ. |
| **`postgres-primary`** (Write) | `PATCH /images/{imageId}`, `DELETE /images/{imageId}` | `images`, `jobs` | Mutates metadata or soft-deletes image (`status='deleted'`, `deleted_at=NOW()`) and records `image.cleanup` job. |
| **`postgres-primary`** (Write) | `POST /images/{imageId}/shares`, `DELETE /images/{imageId}/shares/{shareId}` | `share_links` | Creates or revokes (`revoked_at=NOW()`) share grants. |
| **`postgres-primary`** (Write) | `worker-1` (`image.process`, `image.cleanup`) | `uploads`, `images`, `jobs` | Updates job attempts/status, records `thumbnail_object_key`, transitions image `processing` -> `ready`, and finalizes cleanup. |
| **`postgres-replica`** (Read-Only + Redis Read-Through) | `GET /images`, `GET /images/{imageId}`, `GET /shares/{shareToken}` | `images`, `share_links` | High-fanout read endpoints served from Redis first, falling back to `postgres-replica` on cache miss. |
| **`postgres-replica`** (Read-Only) | `GET /users/me`, `GET /images/{imageId}/shares`, `GET /jobs/{jobId}` | `users`, `share_links`, `jobs` | Offloads point lookups and polling traffic away from `postgres-primary`. |

### Replication & Consistency Flow

1. **Write path**: `api-1`/`api-2` (or `worker-1`) commits to `postgres-primary` -> PostgreSQL streams WAL records asynchronously to `postgres-replica` -> caller explicitly invalidates affected Redis read-through cache keys (cache-aside invalidation on write).
2. **Read path**: `api-1`/`api-2` checks Redis -> on **cache hit**, returns immediately without touching PostgreSQL -> on **cache miss**, queries `postgres-replica`, populates Redis with the endpoint's contract TTL, and returns.
3. **Eventual consistency boundary**: Newly updated metadata or recently finished jobs may lag by tens of milliseconds on `postgres-replica`. Authentication (`POST /auth/sessions`) and write-time ownership checks bypass the replica to guarantee read-your-writes correctness.

---

## 2. Redis Key Naming & TTL Table

All session state, rate-limit counters, idempotency locks, and read-through caches are externalized to Redis (`--appendonly yes`, `--maxmemory-policy volatile-lru`). All keys MUST carry an explicit TTL.

| Domain | Key Pattern | Redis Data Type | TTL | Invalidation / Lifecycle Rules |
| :--- | :--- | :--- | :--- | :--- |
| **Session** | `sess:{sid_hash}` | `HASH` (fields: `user_id`, `issued_at`, `expires_at`) | `86400s` (24h sliding; reset on `POST /auth/sessions/refresh`) | Deleted immediately on `DELETE /auth/sessions/current`. `sid_hash` is `SHA-256(opaque_token)` so raw tokens are never stored in Redis. |
| **User Session Index** *(helper)* | `sess:user:{user_id}` | `SET` (members: active `{sid_hash}` values) | `86400s` (refreshed when adding a session) | Enables `DELETE /auth/sessions` (revoke all sessions) by deleting every referenced `sess:{sid_hash}` key and then deleting the set. |
| **Rate Limit** | `rl:{scope}:{identifier}` | `STRING` (integer counter) or `ZSET` (sliding window timestamps) | Window duration (`60s` for `auth`, `300s` for `upload_presign` / `upload_complete`) | Auto-expires at window boundary (`EXPIRE`). Emits `429 Too Many Requests` with `Retry-After` and `X-RateLimit-Remaining` headers when threshold is exceeded. Examples: `rl:auth:ip:{ip}`, `rl:upload_presign:user:{user_id}`, `rl:upload_complete:user:{user_id}`. |
| **Idempotency Key** | `idem:{user_id}:{key}` | `STRING` (JSON payload: `status`, `job_id`, `image_id`) | `86400s` (24h) | Created atomically with `SET ... NX EX 86400` on `POST /uploads/{uploadId}/complete` when `Idempotency-Key` is provided. Replays return the stored `202 Accepted` payload without republishing to RabbitMQ. |
| **Read-Through Cache: Image Feed** | `cache:images:list:{user_id}` | `STRING` (serialized page payload; or `HASH` keyed by `cursor:limit:filter_hash`) | **`30s`** (matches `GET /images` `x-cache-ttl-seconds: 30`) | Deleted on `POST /uploads/{uploadId}/complete`, `PATCH /images/{imageId}`, `DELETE /images/{imageId}`, and when `worker-1` marks an image `ready`. |
| **Read-Through Cache: Image Detail** | `cache:image:{image_id}` | `STRING` (serialized `ImageResource` JSON) | **`300s`** (matches `GET /images/{imageId}` `x-cache-ttl-seconds: 300`) | Deleted on `PATCH /images/{imageId}`, `DELETE /images/{imageId}`, and when `worker-1` transitions the image to `ready` or `deleted`. |
| **Read-Through Cache: Share Link** | `cache:share:{token}` | `STRING` (serialized `SharedImageView` JSON or tombstone for revoked/expired links) | **`120s`** (matches `GET /shares/{shareToken}` `x-cache-ttl-seconds: 120`) | Deleted immediately on `DELETE /images/{imageId}/shares/{shareId}`, `PATCH /images/{imageId}` (title/visibility change), and `DELETE /images/{imageId}`. |

> **Cache Invalidation Rule of Thumb**: Always commit the primary DB transaction *before* deleting Redis cache keys so concurrent readers do not repopulate stale data from an uncommitted transaction. Short TTLs act as a safety net against any missed invalidation or replica lag race.

---

## 3. Sharding Strategy (Future Horizontal Scale)

When vertical scaling and read replicas are no longer sufficient for write throughput or dataset size, SnapScale horizontally partitions PostgreSQL across $N$ logical shards (each shard consisting of its own primary + read replicas).

### 3.1 Shard Key Choice: `user_id`

- **Placement function**: `shard_id = hash(user_id) % N` (using consistent hashing with virtual buckets—e.g., 1,024 logical buckets mapped onto $N$ physical shards—so adding shards only migrates a fraction of buckets instead of reshuffling all rows).
- **Co-located tables**: `users`, `uploads`, `images`, `jobs`, and `share_links` all include `user_id` and live on the **same shard** as the owning user.
- **Why `user_id` works well here**:
  - Every authenticated write (`POST /uploads/presign`, `POST /uploads/{uploadId}/complete`, `PATCH /images/{imageId}`, `DELETE /images/{imageId}`, `POST /images/{imageId}/shares`) already carries `user_id` in the Redis session (`sess:{sid_hash}`), enabling **single-shard transactions and foreign-key integrity** with zero cross-shard distributed transactions (no 2PC).
  - Primary feed and job queries (`GET /images`, `GET /jobs/{jobId}`) target a single shard without scatter-gather fan-out.
  - Trade-off: `POST /users` and `POST /auth/sessions` look up by `email`, not `user_id`; at shard scale, maintain a lightweight global `email_to_user_shard(email_lower -> user_id, shard_id)` directory table (replicated/cached) to route logins in one hop.

### 3.2 Cross-Shard Routing for `share_links` (`GET /shares/{shareToken}`)

Public visitors opening a shared URL only provide `token`, not the owner's `user_id`. Querying all $N$ shards (scatter-gather) degrades latency and multiplies load as $N$ grows. Two complementary mechanisms solve this:

1. **Primary Strategy — Shard-Routable Opaque Tokens (Zero Extra Hop)**:
   - Format `share_links.token` as `{bucket_id}_{random_secret}` (e.g., a 4-char base36 virtual bucket derived from `user_id` + 128-bit cryptographic random suffix), while keeping `user_id` denormalized on `share_links`.
   - On `GET /shares/{shareToken}`:
     1. Check Redis `cache:share:{token}` (handles >95% of reads with zero DB access).
     2. On cache miss, parse `bucket_id` from the token -> resolve the physical shard via the in-memory/Redis shard map -> query that single shard's read replica (`WHERE token = $1 AND revoked_at IS NULL`) and join `images` locally on the same shard.
2. **Fallback / Migration Strategy — Global Secondary Lookup Directory**:
   - If opaque tokens cannot embed a bucket prefix (or during live bucket migration), maintain a compact global lookup table `share_token_directory(token PRIMARY KEY, user_id UUID, image_id UUID)` replicated globally and fronted by Redis.
   - Cache misses perform a single key-value lookup to retrieve `user_id`, compute `shard_id`, and fetch the authoritative `share_links` + `images` rows from that shard's replica.

### 3.3 Mitigating the Celebrity / Hotspot Key Problem (Viral Public Shares)

If a single public share link goes viral (tens of thousands of requests per second for one `token` and one image), sharding by `user_id` concentrates all traffic for that item onto a single shard and a single Redis key. SnapScale mitigates hotspots at four layers:

1. **Binary Traffic Offloaded to CDN (`nginx-cdn` / Edge CDN)**:
   - Processed image variants are content-addressed/immutable object keys served with `Cache-Control: public, max-age=31536000, immutable`. Viral image downloads hit CDN edge PoPs and never touch API nodes, PostgreSQL, or MinIO/S3.
2. **Request Coalescing (Single-Flight) + Soft-TTL Refresh**:
   - When `cache:share:{token}` nears or hits its 120s TTL under high concurrency, API instances use single-flight coalescing (or a short Redis lock `lock:cache:share:{token}`) so only **one** request refreshes from `postgres-replica` while concurrent callers receive the coalesced result or slightly stale value—eliminating cache stampedes (thundering herd).
3. **Hot-Key Replication & Micro-Caching for Redis**:
   - **Redis read replicas** absorb read throughput across multiple Redis nodes.
   - **Salted hot-key fan-out**: For detected hot tokens (exceeding an RPS threshold), replicate the cached payload across $K$ salted keys (`cache:share:{token}:0` .. `cache:share:{token}:{K-1}`) distributed across Redis Cluster hash slots; readers pick a random suffix `[0, K-1]`.
   - **Short-TTL read-only L1 micro-cache (2–5s)** in API memory (or Nginx `proxy_cache` on `GET /shares/{shareToken}` responses): strictly non-authoritative response caching (zero session or upload state) that caps Redis RPS to a tiny constant rate per API/edge node during viral spikes.
4. **Decoupled Analytics / View Counting**:
   - Never execute synchronous `UPDATE share_links SET view_count = view_count + 1` on `postgres-primary` inside `GET /shares/{shareToken}`. Instead, emit view events to a Redis counter / message queue and flush asynchronously in batches so viral reads never create row-lock contention on the primary DB.
