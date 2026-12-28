import "dotenv/config";
import express from "express";
import { mkdirSync } from "node:fs";
import multer from "multer";
import path from "path";
import { fileURLToPath } from "node:url";
import { Redis } from "ioredis";
import { Pool } from "pg";

const app = express();
const PORT = Number(process.env.PORT || 3000);
const SERVER_NAME = process.env.SERVER_NAME || `Server-${PORT}`;
const serverDirectory = path.dirname(fileURLToPath(import.meta.url));
const UPLOAD_DIR = path.resolve(serverDirectory, process.env.UPLOAD_DIR || "uploads");

mkdirSync(UPLOAD_DIR, { recursive: true });

// WRITE pool -> Primary DB
const writeDb = new Pool({
  connectionString: process.env.DATABASE_URL,
});

// READ pool -> Streaming replica
const readDb = new Pool({
  connectionString: process.env.REPLICA_DATABASE_URL,
});

const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6380");
redis.on("error", (error) => {
  console.error("Redis client error:", error);
});

// Parse incoming JSON request bodies (Chapter 1, p. 3: JSON API format)
app.use(express.json());

// Serve uploaded images directly from THIS server's local hard drive
app.use("/images", express.static(UPLOAD_DIR));

// Save uploaded files to this server instance's local directory
const upload = multer({ dest: UPLOAD_DIR });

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

// POST /photos — uploads a file and stores photo metadata in PostgreSQL
app.post("/photos", upload.single("photo"), async (req, res) => {
  if (!req.file) {
    res.status(400).json({ error: "Please attach a file with field name 'photo'" });
    return;
  }

  const userId = Number(req.body.userId || 1);
  const title = req.body.title || "Untitled";
  const imageUrl = `http://localhost:8080/images/${req.file.filename}`;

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

    const result = await writeDb.query(
      `INSERT INTO photos (user_id, title, image_url)
       VALUES ($1, $2, $3)
       RETURNING id, user_id, title, image_url, created_at`,
      [userId, title, imageUrl],
    );
    await redis.del("photos:all");
    res.status(201).json({ uploadedTo: SERVER_NAME, ...result.rows[0] });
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

app.listen(PORT, () => {
  console.log(`${SERVER_NAME} running at http://localhost:${PORT}`);
});
