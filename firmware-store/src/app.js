const express = require("express");
const firmwareRouter = require("./routes/firmware");
require("./redis/client");

const app = express();
const port = process.env.FS_HTTP_PORT || 8082;

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

app.use("/api/firmware", firmwareRouter);

app.get("/health", (req, res) => {
  res.json({ status: "ok", service: "firmware-store" });
});

app.use((err, req, res, _next) => {
  console.error("Unhandled error:", err);
  res.status(500).json({ error: "Internal server error" });
});

app.listen(port, () => {
  console.log(`Firmware-Store listening on port ${port}`);
});
