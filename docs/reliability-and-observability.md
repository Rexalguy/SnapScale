# SnapScale Reliability, Failure Modes & Observability Specification

Pre-implementation reliability baseline accompanying [openapi.yaml](../api/openapi.yaml), [docker-compose.yml](../deploy/docker/docker-compose.yml), [components.md](./components.md), and [data-and-storage.md](./data-and-storage.md).

---

## 1. Failure Modes & Graceful Degradation

| Failure Scenario | Internal System Behavior | User-Visible Behavior | Recovery Steps |
| :--- | :--- | :--- | :--- |
| **`api-1` crashes** | `nginx-lb` detects upstream failure via passive/active health checks and routes 100% of requests to `api-2`. Zero sessions are lost (externalized in Redis) and zero upload bytes are lost (direct-to-MinIO uploads, read-only rootfs). | Seamless continuation for all subsequent requests (existing users remain logged in). At most one in-flight non-idempotent request sees a connection reset/502 and can retry with `Idempotency-Key`. | Container restarts (`restart: unless-stopped`). Once `GET /v1/health/live` and `GET /v1/health/ready` return `200`, `nginx-lb` automatically restores `api-1` to the upstream pool. |
| **`postgres-replica` goes down** | Read pool (`DB_REPLICA_DSN`) health check fails; API circuit breaker temporarily falls back uncached `GET` queries to `postgres-primary` (`dbRoute: "primary_fallback"`). Redis read-through cache continues serving hot `GET /v1/images`, `GET /v1/images/{imageId}`, and `GET /v1/shares/{shareToken}`. `/v1/health/ready` reports `dbReplica: down`. | Transparent to users; reads keep succeeding with slightly higher `postgres-primary` load on cache misses. | Restart `postgres-replica`, verify streaming WAL replication resumes (`pg_stat_replication` lag `< 1s`), and let the read pool health probe automatically restore traffic to `postgres-replica`. |
| **`postgres-primary` goes down** | Write pool (`DB_PRIMARY_DSN`) fails; `/v1/health/ready` returns `503` (`dbPrimary: down`). All write endpoints, `POST /v1/auth/sessions`, and `worker-1` DB commits abort cleanly. Redis read-through cache + `postgres-replica` continue serving read traffic for already-authenticated users and public share links. | Writes (`POST`/`PATCH`/`DELETE`) and logins return RFC 9457 `503 Service Unavailable`. Read endpoints (`GET /v1/images`, `GET /v1/images/{imageId}`, `GET /v1/shares/{shareToken}`) and CDN image delivery (`nginx-cdn`) continue working in read-only degraded mode. | Restart/restore `postgres-primary` (in production: promote synchronous standby via Patroni/Multi-AZ RDS), verify `pg_isready` and WAL streaming, confirm `/v1/health/ready` returns `200`, and allow RabbitMQ to redeliver paused worker jobs. |
| **`redis` goes down** | Session store (`sess:*`), rate-limit counters (`rl:*`), idempotency keys (`idem:*`), and read-through caches (`cache:*`) are unreachable; `/v1/health/ready` returns `503` (`redis: down`). | **Authenticated & rate-limited endpoints fail closed** with `503 Service Unavailable` (API never bypasses auth or stores sessions in local RAM). **Public share resolution (`GET /v1/shares/{shareToken}`)** degrades gracefully by bypassing Redis directly to `postgres-replica` under a concurrency cap. | Restart `redis`; AOF (`appendonly yes` on `redis_data`) restores persisted sessions. Confirm `redis-cli ping` passes and monitor transient `postgres-replica` read spike while cache keys rewarm. |
| **`rabbitmq` goes down** | AMQP publisher channel drops; `/v1/health/ready` returns `503` (`messageQueue: down`). In `POST /v1/uploads/{uploadId}/complete`, broker publish happens with publisher confirms; on publish failure, the API rolls back/preserves the `uploads` row as `pending_upload` (never marking it `queued` without broker persistence) and preserves the raw object in MinIO. | `POST /v1/uploads/{uploadId}/complete` and `DELETE /v1/images/{imageId}` return RFC 9457 `503 Service Unavailable`. Clients can safely retry `/complete` with the same `Idempotency-Key` once recovered without re-uploading the image binary. All reads, logins, and presigns stay online. | Restart `rabbitmq` (durable queues/messages recover from `rabbitmq_data`), verify `rabbitmq-diagnostics -q ping`, confirm API publisher & worker consumer reconnect automatically, and allow clients (or a reconciliation sweep) to retry pending completions. |
| **`worker-1` crashes mid-job** | Workers use **manual acknowledgements (`noAck: false`)** and bounded prefetch (`WORKER_CONCURRENCY`). When `worker-1` crashes before `basic.ack`, RabbitMQ detects the broken channel and immediately requeues the unacked message (`redelivered=true`). Processing and cleanup steps are idempotent (deterministic S3 keys + DB state guards), so partial work is safely overwritten. | Zero API errors and zero lost uploads; `GET /v1/jobs/{jobId}` simply remains in `queued`/`processing` slightly longer until redelivery completes. | Container restarts (`restart: unless-stopped`), reconnects to RabbitMQ, re-consumes the message, updates `images` + `jobs` on `postgres-primary`, invalidates Redis cache keys, and sends `basic.ack`. |

---

## 2. Retries & Dead Letter Queue (DLQ) Policy

Async jobs (`image.process` and `image.cleanup`) must never create infinite retry loops or allow poison messages (e.g., corrupted binaries, invalid codecs) to block healthy jobs.

### Queue & DLQ Topology

| Primary Queue | Dead Letter Queue (DLQ) | Trigger for Dead-Lettering |
| :--- | :--- | :--- |
| `image.process` | `image.process.dlq` | Exhausted max retries (`3`) or non-retryable poison error (corrupt image header, SHA-256 mismatch, missing source object after grace window). |
| `image.cleanup` | `image.cleanup.dlq` | Exhausted max retries (`3`) or permanent payload deserialization failure. |

### Retry & Exponential Backoff Schedule

- **Max Retry Attempts**: **`3`** (`WORKER_MAX_RETRIES=3`; 1 initial delivery + up to 3 scheduled retries before routing to the DLQ).
- **Non-Blocking Delayed Retries**: Instead of `sleep()` inside worker threads or immediate `basic.nack(requeue=true)` tight loops, transient failures (e.g., temporary MinIO/Postgres timeout) are published to per-delay TTL retry queues that dead-letter back to the primary queue after expiration:

| Retry # | Base Delay | Jitter (±20%) | Action on Failure |
| :--- | :--- | :--- | :--- |
| Initial (`attempt=1`) | `0s` | — | Increment `jobs.attempts`, record `last_error`, publish to Retry 1 queue. |
| Retry 1 (`attempt=2`) | `5s` | `4s – 6s` | Increment `jobs.attempts`, update `last_error`, publish to Retry 2 queue. |
| Retry 2 (`attempt=3`) | `25s` | `20s – 30s` | Increment `jobs.attempts`, update `last_error`, publish to Retry 3 queue. |
| Retry 3 (`attempt=4`) | `125s` | `100s – 150s` | Mark `jobs.status = 'failed'` on `postgres-primary`, route message to `image.process.dlq` or `image.cleanup.dlq`, emit alert metric. |

- **Fast-Fail Poison Messages**: Permanent errors (malformed JSON, unsupported/corrupt image binary, checksum mismatch) bypass retries immediately (`basic.nack(requeue=false)` -> DLQ) and set `jobs.status = 'failed'` with a structured `errorCode`.
- **DLQ Operations**: Inspect dead-lettered messages in RabbitMQ Management UI (`http://127.0.0.1:15672`), triage root cause via `requestId`/`jobId` logs, and selectively replay repaired jobs via RabbitMQ Shovel or an admin replay command.

---

## 3. Observability Baseline

Aligned with the three-tier metric framework (Host, Aggregated, Business) and the four Golden Signals (Latency, Traffic, Errors, Saturation).

### 3.1 Structured JSON Logging

All containers emit single-line JSON logs to `stdout`/`stderr` (zero local log files on read-only rootfs). Sensitive values (`password`, `Authorization`, `snapscale_sid`, presigned signatures, `S3_SECRET_KEY`) MUST be redacted.

#### API Request Log Example
```json
{
  "timestamp": "2026-12-27T09:15:42.183Z",
  "level": "info",
  "service": "snapscale-api",
  "instanceId": "api-1",
  "requestId": "9f3c2d8a-6b4e-4b72-9d21-4a7e1c8b3f10",
  "userId": "5a9e10c2-74b1-4b22-8f60-2c31d41f8a11",
  "method": "GET",
  "route": "/v1/images/{imageId}",
  "statusCode": 200,
  "dbRoute": "replica",
  "cacheStatus": "hit",
  "latencyMs": 14.6
}
```

Required fields on every API request log: `timestamp`, `level`, `service`, `instanceId`, `requestId`, `userId` (`null` if unauthenticated), `route` (parameterized path template, never raw IDs/tokens), `dbRoute` (`primary` | `replica` | `primary_fallback` | `none`), `latencyMs`, `statusCode`.

#### Worker Job Log Example
```json
{
  "timestamp": "2026-12-27T09:15:44.912Z",
  "level": "info",
  "service": "snapscale-worker",
  "instanceId": "worker-1",
  "requestId": "9f3c2d8a-6b4e-4b72-9d21-4a7e1c8b3f10",
  "userId": "5a9e10c2-74b1-4b22-8f60-2c31d41f8a11",
  "jobId": "b72e4c19-1f3a-4782-9a14-e8c7f1234567",
  "imageId": "3b2e7c44-8a19-4c60-9a11-7e8123456789",
  "queue": "image.process",
  "attempt": 1,
  "dbRoute": "primary",
  "outcome": "succeeded",
  "latencyMs": 842.3
}
```

### 3.2 Key Metrics (3 Categories + Golden Signals)

| Category | Metric Name | Signal | What It Monitors |
| :--- | :--- | :--- | :--- |
| **Host-Level** | `container_cpu_usage_percent` | Saturation | CPU utilization across `api-1`, `api-2`, `worker-1`, `postgres-*`, `redis`, `rabbitmq`, `minio`. |
| **Host-Level** | `container_memory_working_set_bytes` | Saturation | RAM pressure (especially `worker-1` image decoding/tmpfs and `redis` vs `256mb` `maxmemory`). |
| **Host-Level** | `container_fs_write_bytes_total` | Saturation / Invariant | Disk write volume on `postgres-*`/`minio`/`rabbitmq` volumes; MUST stay `0` on `api-1`/`api-2`. |
| **Aggregated-Level** | `http_requests_total{route, method, status}` | Traffic / Errors | Request volume and `4xx`/`5xx` error rates per endpoint across the API tier. |
| **Aggregated-Level** | `http_request_duration_ms{route, dbRoute}` | Latency | End-to-end API response latency histograms (`p50`, `p95`, `p99`). |
| **Aggregated-Level** | `db_query_duration_ms{pool}` & `db_pool_in_use{pool}` | Latency / Saturation | Primary vs. replica query latency, connection pool exhaustion, and fallback triggers. |
| **Aggregated-Level** | `pg_replication_lag_seconds` | Saturation | Streaming WAL lag between `postgres-primary` and `postgres-replica`. |
| **Aggregated-Level** | `redis_ops_duration_ms` & `redis_cache_requests_total{prefix, result}` | Latency / Efficiency | Redis operation latency, cache hit/miss ratios (`cache:image`, `cache:images:list`, `cache:share`), and evictions. |
| **Aggregated-Level** | `rabbitmq_queue_messages_ready{queue}` & `rabbitmq_dlq_messages{queue}` | Saturation / Errors | Pending queue depth (`image.process`, `image.cleanup`) and DLQ accumulation (`*.dlq`). |
| **Business** | `snapscale_uploads_presigned_total` & `snapscale_uploads_completed_total` | Traffic / Funnel | Direct upload initiation vs. completion conversion rate (detects broken MinIO presigned URLs or client failures). |
| **Business** | `snapscale_jobs_total{type, outcome}` & `snapscale_job_duration_ms{type}` | Errors / Latency | Async job throughput (`succeeded`, `retried`, `failed`, `dead_lettered`) and end-to-end processing time. |
| **Business** | `snapscale_share_resolutions_total{result}` & `snapscale_rate_limit_rejections_total{scope}` | Traffic / Abuse | Viral share traffic volume (`200`, `404`, `410`) and `429` throttling events by scope. |

---

## 4. Service Level Objectives (SLOs)

Concrete local verification targets to validate against the Docker Compose topology before scaling out:

| Domain | Service Level Indicator (SLI) | Target SLO | Local Verification / Alert Condition |
| :--- | :--- | :--- | :--- |
| **Cached Read Latency** | `p95` response time for `GET /v1/images`, `GET /v1/images/{imageId}`, `GET /v1/shares/{shareToken}` | **`< 200ms`** (`< 50ms` on Redis hit) | Load test steady read traffic through `nginx-lb`; alert if `p95 > 200ms` over 5m. |
| **Write & Auth Latency** | `p95` response time for `POST /v1/auth/sessions`, `POST /v1/uploads/presign`, `POST /v1/uploads/{uploadId}/complete` | **`< 400ms`** | Synthetic presign -> MinIO PUT -> complete flow; alert if `p95 > 400ms` over 5m. |
| **Stateless API Availability** | Ratio of non-`5xx` responses across all endpoints during single-node failure | **`>= 99.9%`** during `api-1` kill test | Kill `snapscale-api-1` under continuous traffic through `nginx-lb`; `api-2` absorbs traffic with zero session drops. |
| **Async Job Processing Time** | Elapsed time from `POST /v1/uploads/{uploadId}/complete` (`queued`) to `images.status = 'ready'` | **`p95 < 5s`** under normal load (`<= 10 MiB` images) | Measure timestamp delta `jobs.updated_at - jobs.created_at`; alert if `p95 > 5s` or queue depth grows continuously. |
| **Job Reliability (DLQ)** | Percentage of valid image jobs dead-lettered to `image.process.dlq` / `image.cleanup.dlq` | **`0%`** for valid inputs (`< 0.1%` overall) | Alert immediately whenever `rabbitmq_dlq_messages > 0`. |
| **Cache & Replication Health** | Redis read-through hit ratio (warm feed/share workload) & PostgreSQL replica lag | **Hit ratio `>= 80%`**; **WAL lag `< 1s`** | Alert if hit ratio `< 70%` for 10m or `pg_replication_lag_seconds > 1.0`. |
