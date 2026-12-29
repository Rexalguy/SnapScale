import "dotenv/config";
import amqp, { type Channel } from "amqplib";
import express from "express";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import multer from "multer";
import { Redis } from "ioredis";
import { Pool } from "pg";
import { PutObjectCommand, S3Client } from "@aws-sdk/client-s3";

const app = express();
const PORT = Number(process.env.PORT || 3000);
const SERVER_NAME = process.env.SERVER_NAME || `Server-${PORT}`;
const serverDirectory = path.dirname(fileURLToPath(import.meta.url));

// WRITE pool -> Primary DB
const writeDb = new Pool({
  connectionString: process.env.DATABASE_URL,
});

// READ pool -> Streaming replica
const readDb = new Pool({
  connectionString: process.env.REPLICA_DATABASE_URL,
});

const shard0Url = process.env.SHARD_0_DATABASE_URL;
const shard1Url = process.env.SHARD_1_DATABASE_URL;
if (!shard0Url || !shard1Url) {
  throw new Error("SHARD_0_DATABASE_URL and SHARD_1_DATABASE_URL must be configured");
}

const shard0 = new Pool({ connectionString: shard0Url });
const shard1 = new Pool({ connectionString: shard1Url });

function getShard(userId: number) {
  const shardIndex = userId % 2;
  return { shardIndex, pool: shardIndex === 0 ? shard0 : shard1 };
}

const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6380");
redis.on("error", (error) => {
  console.error("Redis client error:", error);
});

const minioEndpoint = process.env.MINIO_ENDPOINT;
const minioAccessKey = process.env.MINIO_ACCESS_KEY;
const minioSecretKey = process.env.MINIO_SECRET_KEY;
if (!minioEndpoint || !minioAccessKey || !minioSecretKey) {
  throw new Error("MINIO_ENDPOINT, MINIO_ACCESS_KEY, and MINIO_SECRET_KEY must be configured");
}

const s3 = new S3Client({
  region: "us-east-1",
  endpoint: minioEndpoint,
  credentials: {
    accessKeyId: minioAccessKey,
    secretAccessKey: minioSecretKey,
  },
  forcePathStyle: true,
});
const IMAGE_BUCKET = process.env.MINIO_BUCKET ?? "snapscale-images";
const CDN_BASE_URL = process.env.CDN_BASE_URL ?? "http://localhost:8081";

let channel: Channel;
async function connectQueue(): Promise<void> {
  const connection = await amqp.connect(
    process.env.RABBITMQ_URL ?? "amqp://localhost:5672",
  );
  channel = await connection.createChannel();
  await channel.assertQueue("photo_jobs", { durable: true });
  console.log("Connected to RabbitMQ queue: photo_jobs");
}

// Parse incoming JSON request bodies (Chapter 1, p. 3: JSON API format)
app.use(express.json());

app.use(express.static(path.join(serverDirectory, "Public")));

// Keep uploaded bytes in memory until they are sent to shared object storage
const upload = multer({ storage: multer.memoryStorage() });

// GET /sharded/users/:id — routes directly to the user's shard
app.get("/sharded/users/:id", async (req, res) => {
  const userId = Number(req.params.id);
  if (!Number.isInteger(userId) || userId < 0) {
    res.status(400).json({ error: "Invalid user ID" });
    return;
  }

  const { shardIndex, pool } = getShard(userId);
  try {
    const result = await pool.query(
      "SELECT id, name FROM users WHERE id = $1",
      [userId],
    );
    if (result.rows.length === 0) {
      res.status(404).json({
        shard: `Shard-${shardIndex}`,
        error: "User not found on this shard",
      });
      return;
    }

    res.json({
      answeredBy: SERVER_NAME,
      shard: `Shard-${shardIndex}`,
      user: result.rows[0],
    });
  } catch (error) {
    console.error(`Failed to fetch user from Shard-${shardIndex}:`, error);
    res.status(500).json({ error: "Database error" });
  }
});

// GET /users/:id — matches the Chapter 1 JSON example (p. 3)
app.get("/users/:id", async (req, res) => {
  const userId = Number(req.params.id);
  if (!Number.isInteger(userId)) {
    res.status(400).json({ error: "Invalid user ID" });
    return;
  }

  try {
    const result = await readDb.query(
      "SELECT id, name FROM users WHERE id = $1",
      [userId],
    );
    if (result.rows.length === 0) {
      res.status(404).json({ error: "User not found" });
      return;
    }
    res.json(result.rows[0]);
  } catch (error) {
    console.error("Failed to fetch user:", error);
    res.status(500).json({ error: "Database error" });
  }
});

// POST /photos — uploads the image to MinIO and metadata to PostgreSQL
app.post("/photos", upload.single("photo"), async (req, res) => {
  if (!req.file) {
    res.status(400).json({ error: "Please attach a file with field name 'photo'" });
    return;
  }

  const userId = Number(req.body.userId || 1);
  const title = req.body.title || "Untitled";

  if (!Number.isInteger(userId)) {
    res.status(400).json({ error: "Invalid user ID" });
    return;
  }

  try {
    const userResult = await writeDb.query("SELECT id FROM users WHERE id = $1", [userId]);
    if (userResult.rows.length === 0) {
      res.status(404).json({ error: "User not found" });
      return;
    }

    const fileName = `${randomUUID()}-${req.file.originalname}`;
    await s3.send(
      new PutObjectCommand({
        Bucket: IMAGE_BUCKET,
        Key: fileName,
        Body: req.file.buffer,
        ContentType: req.file.mimetype,
      }),
    );

    const imageUrl = `${CDN_BASE_URL}/${IMAGE_BUCKET}/${encodeURIComponent(fileName)}`;
    const result = await writeDb.query(
      `INSERT INTO photos (user_id, title, image_url)
       VALUES ($1, $2, $3)
       RETURNING id, user_id, title, image_url, created_at`,
      [userId, title, imageUrl],
    );
    await redis.del("photos:all");
    const job = {
      photoId: result.rows[0].id,
      fileName,
      action: "resize-thumbnail",
    };
    channel.sendToQueue("photo_jobs", Buffer.from(JSON.stringify(job)), {
      persistent: true,
    });
    res.status(202).json({
      uploadedTo: SERVER_NAME,
      status: "queued_for_processing",
      photo: result.rows[0],
    });
  } catch (error) {
    console.error("Failed to create photo:", error);
    res.status(500).json({ error: "Failed to create photo" });
  }
});

// GET /photos — lists all uploaded photos
app.get("/photos", async (_req, res) => {
  try {
    const cacheKey = "photos:all";
    const cached = await redis.get(cacheKey);
    if (cached) {
      res.json({
        answeredBy: SERVER_NAME,
        source: "redis-cache (HIT)",
        photos: JSON.parse(cached),
      });
      return;
    }

    const result = await readDb.query(
      `SELECT id, user_id, title, image_url, created_at
       FROM photos
       ORDER BY id DESC`,
    );
    await redis.set(cacheKey, JSON.stringify(result.rows), "EX", 30);
    res.json({
      answeredBy: SERVER_NAME,
      source: "postgres-replica (MISS)",
      photos: result.rows,
    });
  } catch (error) {
    console.error("Failed to fetch photos:", error);
    res.status(500).json({ error: "Failed to fetch photos" });
  }
});

// POST /login — stores a random session token in shared Redis for one hour
app.post("/login", async (req, res) => {
  const userId = Number(req.body.userId || 1);
  if (!Number.isInteger(userId)) {
    res.status(400).json({ error: "Invalid user ID" });
    return;
  }

  try {
    const result = await readDb.query(
      "SELECT id, name FROM users WHERE id = $1",
      [userId],
    );
    if (result.rows.length === 0) {
      res.status(404).json({ error: "User not found" });
      return;
    }

    const user = result.rows[0];
    const token = randomUUID();
    const sessionData = { userId: user.id, name: user.name };
    await redis.set(`sess:${token}`, JSON.stringify(sessionData), "EX", 3600);
    res.json({ answeredBy: SERVER_NAME, token });
  } catch (error) {
    console.error("Failed to log in:", error);
    res.status(500).json({ error: "Failed to create session" });
  }
});

// GET /me — any server can validate the session through shared Redis
app.get("/me", async (req, res) => {
  const token = req.headers.authorization?.replace("Bearer ", "");
  try {
    const raw = token ? await redis.get(`sess:${token}`) : null;
    if (!raw) {
      res.status(401).json({
        answeredBy: SERVER_NAME,
        error: "Invalid or expired session",
      });
      return;
    }

    res.json({ answeredBy: SERVER_NAME, user: JSON.parse(raw) });
  } catch (error) {
    console.error("Failed to validate session:", error);
    res.status(500).json({ error: "Failed to validate session" });
  }
});

await connectQueue();

app.listen(PORT, () => {
  console.log(`${SERVER_NAME} running at http://localhost:${PORT}`);
});
