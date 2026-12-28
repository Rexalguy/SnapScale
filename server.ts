import express from "express";
import multer from "multer";
import path from "path";

const app = express();
const PORT = 3000;

// Parse incoming JSON request bodies (Chapter 1, p. 3: JSON API format)
app.use(express.json());

// Serve uploaded images directly from THIS server's local hard drive
app.use("/images", express.static(path.join(__dirname, "uploads")));

// Configure multer to save uploaded files into ./uploads
const upload = multer({ dest: path.join(__dirname, "uploads") });

// In-memory "database" living right inside this single Node.js process
interface User {
  id: number;
  name: string;
}

interface Photo {
  id: number;
  userId: number;
  title: string;
  imageUrl: string;
}

const users: User[] = [{ id: 1, name: "Manuel" }];
const photos: Photo[] = [];

// GET /users/:id — matches the Chapter 1 JSON example (p. 3)
app.get("/users/:id", (req, res) => {
  const userId = Number(req.params.id);
  const user = users.find((u) => u.id === userId);
  if (!user) {
    res.status(404).json({ error: "User not found" });
    return;
  }
  res.json(user);
});

// POST /photos — uploads a file to local disk and saves metadata in memory
app.post("/photos", upload.single("photo"), (req, res) => {
  if (!req.file) {
    res.status(400).json({ error: "Please attach a file with field name 'photo'" });
    return;
  }

  const newPhoto: Photo = {
    id: photos.length + 1,
    userId: Number(req.body.userId || 1),
    title: req.body.title || "Untitled",
    imageUrl: `http://localhost:${PORT}/images/${req.file.filename}`,
  };

  photos.push(newPhoto);
  res.status(201).json(newPhoto);
});

// GET /photos — lists all uploaded photos
app.get("/photos", (_req, res) => {
  res.json(photos);
});

app.listen(PORT, () => {
  console.log(`SnapScale v1 (Single Server) running at http://localhost:${PORT}`);
});
