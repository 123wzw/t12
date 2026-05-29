const Redis = require("ioredis");

let client = null;

function getClient() {
  if (client) return client;

  const host = process.env.FS_REDIS_HOST || "localhost";
  const port = parseInt(process.env.FS_REDIS_PORT || "6379", 10);

  client = new Redis({ host, port });

  client.on("error", (err) => console.error("Redis error:", err));
  client.on("connect", () => console.log("Connected to Redis"));

  return client;
}

async function publish(channel, data) {
  const r = getClient();
  await r.publish(channel, JSON.stringify(data));
}

module.exports = { getClient, publish };
