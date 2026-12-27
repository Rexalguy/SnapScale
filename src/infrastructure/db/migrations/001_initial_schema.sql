-- SnapScale Initial PostgreSQL Schema (Migration 001)
-- Target: PostgreSQL 16+ (uses built-in gen_random_uuid() and TIMESTAMPTZ)
-- Architecture: Primary/Replica DB separation, zero local disk uploads,
--               async RabbitMQ job tracking, and Redis read-through caching.

BEGIN;

-- ---------------------------------------------------------------------------
-- 1. users
--    Written on POST /users (primary).
--    Read on POST /auth/sessions (primary, avoids replication lag after signup)
--    and GET /users/me (replica).
-- ---------------------------------------------------------------------------
CREATE TABLE users (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email         TEXT        NOT NULL UNIQUE,
    password_hash TEXT        NOT NULL,
    display_name  TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_users_email_nonempty CHECK (length(trim(email)) > 0),
    CONSTRAINT chk_users_display_name_nonempty CHECK (length(trim(display_name)) > 0)
);

-- Enforce case-insensitive email uniqueness and accelerate login lookups
CREATE UNIQUE INDEX idx_users_email_lower ON users (LOWER(email));

-- ---------------------------------------------------------------------------
-- 2. uploads
--    Tracks zero-disk direct-to-object-storage presigned upload intents.
--    Written on POST /uploads/presign and POST /uploads/{uploadId}/complete (primary).
-- ---------------------------------------------------------------------------
CREATE TABLE uploads (
    id                    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id               UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    object_key            TEXT        NOT NULL UNIQUE,
    expected_content_type TEXT        NOT NULL,
    expected_checksum     TEXT        NOT NULL,
    status                TEXT        NOT NULL DEFAULT 'pending_upload',
    idempotency_key       TEXT,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at            TIMESTAMPTZ NOT NULL,

    CONSTRAINT chk_uploads_status CHECK (
        status IN ('pending_upload', 'queued', 'completed', 'failed')
    ),
    CONSTRAINT chk_uploads_checksum_sha256 CHECK (
        expected_checksum ~ '^[a-fA-F0-9]{64}$'
    ),
    CONSTRAINT chk_uploads_expires_after_created CHECK (
        expires_at > created_at
    ),
    CONSTRAINT uq_uploads_user_idempotency UNIQUE (user_id, idempotency_key)
);

-- Lookup user uploads by status and sweep expired pending uploads
CREATE INDEX idx_uploads_user_status ON uploads (user_id, status);
CREATE INDEX idx_uploads_pending_expires_at ON uploads (expires_at)
    WHERE status = 'pending_upload';

-- ---------------------------------------------------------------------------
-- 3. images
--    Canonical image metadata & object storage keys for original/derived variants.
--    Written on upload completion, PATCH/DELETE /images/{imageId}, and worker callbacks (primary).
--    Read on GET /images and GET /images/{imageId} (replica behind Redis read-through cache).
-- ---------------------------------------------------------------------------
CREATE TABLE images (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id              UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    upload_id            UUID        NOT NULL UNIQUE REFERENCES uploads (id) ON DELETE RESTRICT,
    title                TEXT,
    original_object_key  TEXT        NOT NULL,
    thumbnail_object_key TEXT,
    status               TEXT        NOT NULL DEFAULT 'processing',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at           TIMESTAMPTZ,

    CONSTRAINT chk_images_status CHECK (
        status IN ('processing', 'ready', 'deleted')
    )
);

-- Primary read-replica index for cursor-paginated GET /images feed by owner
CREATE INDEX idx_images_user_created_at ON images (user_id, created_at DESC);

-- Partial index for active/ready images by owner (excludes soft-deleted rows)
CREATE INDEX idx_images_user_ready_created_at ON images (user_id, created_at DESC, id DESC)
    WHERE status = 'ready' AND deleted_at IS NULL;

-- ---------------------------------------------------------------------------
-- 4. jobs
--    Durable execution state for async RabbitMQ jobs (image.process, image.cleanup).
--    Written by API on publish and updated by worker-1 (primary).
--    Read on GET /jobs/{jobId} (replica).
-- ---------------------------------------------------------------------------
CREATE TABLE jobs (
    id         UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    image_id   UUID        REFERENCES images (id) ON DELETE SET NULL,
    type       TEXT        NOT NULL,
    status     TEXT        NOT NULL DEFAULT 'queued',
    attempts   INTEGER     NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_jobs_type CHECK (
        type IN ('image.process', 'image.cleanup')
    ),
    CONSTRAINT chk_jobs_status CHECK (
        status IN ('queued', 'processing', 'succeeded', 'failed')
    ),
    CONSTRAINT chk_jobs_attempts_nonnegative CHECK (attempts >= 0)
);

-- Targeted read-replica indexes for user job queries and per-image job lookup
CREATE INDEX idx_jobs_user_status ON jobs (user_id, status);
CREATE INDEX idx_jobs_image_id ON jobs (image_id)
    WHERE image_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 5. share_links
--    Public/tokenized sharing grants for images.
--    Written on POST/DELETE /images/{imageId}/shares (primary).
--    Read on GET /shares/{shareToken} and GET /images/{imageId}/shares (replica + Redis cache).
-- ---------------------------------------------------------------------------
CREATE TABLE share_links (
    id         UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    image_id   UUID        NOT NULL REFERENCES images (id) ON DELETE CASCADE,
    user_id    UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    token      TEXT        NOT NULL UNIQUE,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_share_links_token_len CHECK (length(token) >= 16)
);

-- Targeted read-replica index for active token resolution on GET /shares/{shareToken}
CREATE INDEX idx_share_links_token ON share_links (token)
    WHERE revoked_at IS NULL;

-- Supports GET /images/{imageId}/shares listing active share links for an image
CREATE INDEX idx_share_links_image_active ON share_links (image_id, created_at DESC)
    WHERE revoked_at IS NULL;

COMMIT;
