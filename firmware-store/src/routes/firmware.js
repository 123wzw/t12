const express = require("express");
const multer = require("multer");
const path = require("path");
const fs = require("fs");
const os = require("os");
const Firmware = require("../models/firmware");
const redis = require("../redis/client");

const router = express.Router();

const storagePath = process.env.FS_STORAGE_PATH || "./data/firmware";
const tempPath = path.join(storagePath, ".tmp");
const MAX_DISK_USAGE_PERCENT = 85;
const MAX_FILE_SIZE_MB = 500;

fs.mkdirSync(storagePath, { recursive: true });
fs.mkdirSync(tempPath, { recursive: true });

function checkDiskSpace() {
  try {
    const total = os.totalmem ? os.totalmem() : 10 * 1024 * 1024 * 1024;
    const free = os.freemem ? os.freemem() : 5 * 1024 * 1024 * 1024;
    const usagePercent = ((total - free) / total) * 100;
    return usagePercent < MAX_DISK_USAGE_PERCENT;
  } catch (e) {
    console.warn("Disk check failed:", e.message);
    return true;
  }
}

function cleanupTempFiles() {
  try {
    const now = Date.now();
    const files = fs.readdirSync(tempPath);
    for (const file of files) {
      const filePath = path.join(tempPath, file);
      try {
        const stats = fs.statSync(filePath);
        if (now - stats.mtime.getTime() > 2 * 60 * 60 * 1000) {
          fs.unlinkSync(filePath);
          console.log("Cleaned stale temp file:", file);
        }
      } catch (e) {}
    }
  } catch (e) {
    console.warn("Temp cleanup failed:", e.message);
  }
}

setInterval(cleanupTempFiles, 30 * 60 * 1000);

const diskUsageMiddleware = (req, res, next) => {
  if (!checkDiskSpace()) {
    return res.status(507).json({ error: "Insufficient disk space" });
  }
  next();
};

const upload = multer({
  storage: multer.diskStorage({
    destination: (req, file, cb) => {
      cb(null, tempPath);
    },
    filename: (req, file, cb) => {
      const ext = path.extname(file.originalname);
      cb(null, `upload_${Date.now()}_${Math.random().toString(36).slice(2)}${ext}`);
    },
  }),
  limits: {
    fileSize: MAX_FILE_SIZE_MB * 1024 * 1024,
  },
  fileFilter: (req, file, cb) => {
    if (!checkDiskSpace()) {
      return cb(new Error("INSUFFICIENT_DISK_SPACE"));
    }
    cb(null, true);
  },
});

const uploadMiddleware = (req, res, next) => {
  upload.single("file")(req, res, (err) => {
    if (err) {
      if (req.file && fs.existsSync(req.file.path)) {
        try {
          fs.unlinkSync(req.file.path);
        } catch (e) {}
      }
      if (err.code === "LIMIT_FILE_SIZE") {
        return res.status(413).json({ error: `File too large, max ${MAX_FILE_SIZE_MB}MB` });
      }
      if (err.message === "INSUFFICIENT_DISK_SPACE") {
        return res.status(507).json({ error: "Insufficient disk space" });
      }
      return res.status(400).json({ error: err.message });
    }
    next();
  });
};

process.on("SIGTERM", () => {
  cleanupTempFiles();
  process.exit(0);
});

router.post("/", diskUsageMiddleware, uploadMiddleware, (req, res) => {
  let tempFilePath = null;
  try {
    if (!req.file) {
      return res.status(400).json({ error: "No file uploaded" });
    }
    tempFilePath = req.file.path;

    const { version, model, checksum, description } = req.body;
    if (!version || !model) {
      if (tempFilePath && fs.existsSync(tempFilePath)) {
        fs.unlinkSync(tempFilePath);
      }
      return res.status(400).json({ error: "version and model are required" });
    }

    const existing = Firmware.findByVersion(version);
    if (existing) {
      if (tempFilePath && fs.existsSync(tempFilePath)) {
        fs.unlinkSync(tempFilePath);
      }
      return res.status(409).json({ error: "Firmware version already exists" });
    }

    const finalPath = path.join(storagePath, req.file.filename);
    fs.renameSync(tempFilePath, finalPath);
    tempFilePath = null;

    const firmware = Firmware.create({
      version,
      model,
      fileName: req.file.filename,
      fileSize: req.file.size,
      checksum: checksum || "",
      description: description || "",
    });

    redis.publish("firmware:events", {
      event: "firmware_uploaded",
      firmware_id: firmware.id,
      version: firmware.version,
      model: firmware.model,
    });

    res.status(201).json(firmware);
  } catch (error) {
    if (tempFilePath && fs.existsSync(tempFilePath)) {
      try {
        fs.unlinkSync(tempFilePath);
      } catch (e) {}
    }
    console.error("Upload error:", error);
    res.status(500).json({ error: "Upload failed" });
  }
});

router.get("/", (req, res) => {
  const { model } = req.query;
  const list = Firmware.findAll(model);
  res.json(list);
});

router.get("/latest", (req, res) => {
  const { model } = req.query;
  if (!model) {
    return res.status(400).json({ error: "model query parameter is required" });
  }
  const latest = Firmware.getLatest(model);
  if (!latest) {
    return res.status(404).json({ error: "No firmware found for model" });
  }
  res.json(latest);
});

router.get("/:id", (req, res) => {
  const firmware = Firmware.findById(req.params.id);
  if (!firmware) {
    return res.status(404).json({ error: "Firmware not found" });
  }
  res.json(firmware);
});

router.get("/:id/download", (req, res) => {
  const firmware = Firmware.findById(req.params.id);
  if (!firmware) {
    return res.status(404).json({ error: "Firmware not found" });
  }

  const filePath = path.join(storagePath, firmware.fileName);
  if (!fs.existsSync(filePath)) {
    return res.status(404).json({ error: "Firmware file not found on disk" });
  }

  res.download(filePath, firmware.fileName);
});

router.delete("/:id", (req, res) => {
  const firmware = Firmware.findById(req.params.id);
  if (!firmware) {
    return res.status(404).json({ error: "Firmware not found" });
  }

  const filePath = path.join(storagePath, firmware.fileName);
  if (fs.existsSync(filePath)) {
    fs.unlinkSync(filePath);
  }

  Firmware.deleteById(req.params.id);

  redis.publish("firmware:events", {
    event: "firmware_deleted",
    firmware_id: req.params.id,
  });

  res.json({ message: "Firmware deleted" });
});

module.exports = router;
