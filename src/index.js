const express = require("express");
const http = require("http");
const path = require("path");
const bodyParser = require("body-parser");
const socketIo = require("socket.io");
const mqtt = require("mqtt");
const mysql = require("mysql2");
require("dotenv").config();

let lastSensorData = null;

// --- Konfigurasi MQTT ---
const mqttOptions = {
  host: process.env.MQTT_HOST,
  port: process.env.MQTT_PORT,
  protocol: "mqtts",
  username: process.env.MQTT_USERNAME,
  password: process.env.MQTT_PASSWORD,
  rejectUnauthorized: true,
};
const topicData = `sensor/data`;
const mqttClient = mqtt.connect(mqttOptions);

// --- Konfigurasi MySQL ---
const db = mysql
  .createPool({
    host: process.env.DB_HOST,
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_NAME,
    timezone: "+07:00",
  })
  .promise();

// --- Konfigurasi Express & socket.io ---
const app = express();
const server = http.createServer(app);
const io = socketIo(server);

app.use(bodyParser.json());
app.use(express.static(path.join(__dirname, "public")));

// --- Routes ---
app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "views", "index.html"));
});

app.get("/api/sensor-data", async (req, res) => {
  try {
    const [rows] = await db.query(
      "SELECT *, DATE_FORMAT(CONVERT_TZ(timestamp, '+00:00', '+07:00'), '%Y-%m-%dT%H:%i:%s.000') AS timestamp FROM sensor_data ORDER BY timestamp DESC LIMIT 10"
    );
    res.status(200).json(rows);
  } catch (error) {
    console.error("Database error:", error);
    res.status(500).send("internal server error");
  }
});

app.get("/api/stats-today", async (req, res) => {
  try {
    // Query untuk mendapatkan MAX dan MIN ketinggian air pada hari ini (berdasarkan zona waktu +07:00)
    const [rows] = await db.query(
      "SELECT MAX(ketinggian_air) as max_ketinggian, MIN(ketinggian_air) as min_ketinggian FROM sensor_data WHERE DATE(CONVERT_TZ(timestamp, '+00:00', '+07:00')) = CURDATE()"
    );
    // rows[0] akan berisi { max_ketinggian: ..., min_ketinggian: ... }
    res
      .status(200)
      .json(rows[0] || { max_ketinggian: null, min_ketinggian: null });
  } catch (error) {
    console.error("Database error on stats-today:", error);
    res.status(500).send("Internal server error");
  }
});

// --- Socket.IO Connection ---
io.on("connection", (socket) => {
  console.log("New Client connected");

  if (lastSensorData) {
    socket.emit("sensorData", lastSensorData);
  }

  socket.on("disconnect", () => {
    console.log("Client disconnected");
  });
});

// --- MQTT Client Event Handlers ---
mqttClient.on("connect", () => {
  console.log("Connected to MQTT broker");
  mqttClient.subscribe(topicData, (err) => {
    if (!err) {
      console.log(`Subscribed to ${topicData}`);
    } else {
      console.error(`Subscription error:`, err);
    }
  });
});

// Mapping for integer status to string representation
const statusMapping = {
  0: "Aman",
  1: "Waspada",
  2: "Siaga",
  3: "Bahaya",
};

// MQTT Message Handler
mqttClient.on("message", async (topic, message) => {
  console.log(`Received message on topic ${topic}`);
  if (topic === topicData) {
    try {
      const timestamp = new Date();

      const parsed = JSON.parse(message.toString());
      console.log("Raw MQTT message:", parsed);

      // Extract data - both are integers now
      const ketinggianAir = parseInt(parsed.ketinggian_air);
      const statusSiaga = parseInt(parsed.status);

      // Validate the parsed data
      if (isNaN(ketinggianAir) || isNaN(statusSiaga)) {
        console.warn("Invalid sensor data format - not integers:", parsed);
        return;
      }

      // Check if status is within valid range
      if (statusSiaga < 0 || statusSiaga > 3) {
        console.warn("Status out of valid range (0-3):", statusSiaga);
        return;
      }

      // Get status text for display purposes
      const statusText = statusMapping[statusSiaga];

      // Save to MySQL database first
      await db.query(
        "INSERT INTO sensor_data (ketinggian_air, status, timestamp) VALUES (?, ?, ?)",
        [ketinggianAir, statusSiaga, timestamp]
      );

      console.log("Data saved to MySQL successfully.");

      // Get the saved data with proper timestamp formatting from database
      const [savedData] = await db.query(
        "SELECT *, DATE_FORMAT(CONVERT_TZ(timestamp, '+00:00', '+07:00'), '%Y-%m-%dT%H:%i:%s.000Z') AS formatted_timestamp FROM sensor_data ORDER BY timestamp DESC LIMIT 1"
      );

      if (savedData.length > 0) {
        const dbRecord = savedData[0];

        // Prepare data for broadcasting using database timestamp
        lastSensorData = {
          data: {
            ketinggian_air: dbRecord.ketinggian_air,
            status_siaga: dbRecord.status,
            status: statusMapping[dbRecord.status], // Text representation for frontend display
          },
          timestamp: dbRecord.formatted_timestamp, // Use timestamp from database
        };

        // Emit data to all connected web clients via Socket.IO
        io.emit("sensorData", lastSensorData);

        console.log("Broadcasting with database timestamp:", {
          ...lastSensorData.data,
          timestamp: new Date(dbRecord.formatted_timestamp).toLocaleString(
            "id-ID",
            {
              timeZone: "Asia/Jakarta",
            }
          ),
        });
      }
    } catch (err) {
      console.error("Failed to parse or save data:", err);
    }
  }
});

mqttClient.on("reconnect", () => {
  console.log("Reconnecting to MQTT broker...");
});

mqttClient.on("offline", () => {
  console.log("MQTT broker is offline...");
});

mqttClient.on("error", (err) => {
  console.error("MQTT error:", err);
});

const PORT = 3002;
async function startServer() {
  try {
    // Test koneksi database
    await db.getConnection();
    console.log("Successfully connected to the database.");

    server.listen(PORT, () => {
      console.log(`Server is running on http://localhost:${PORT}`);
    });
  } catch (error) {
    console.error(
      "Failed to connect to the database. Server is not starting.",
      error
    );
    process.exit(1);
  }
}

startServer();

process.on("SIGINT", () => {
  console.log("SIGINT signal received: closing connections.");

  // Hentikan langganan dan tutup koneksi MQTT
  mqttClient.end(true, () => {
    console.log("MQTT client disconnected.");
  });

  // Tutup pool koneksi database
  db.end((err) => {
    if (err) {
      console.error("Error closing database pool:", err);
    } else {
      console.log("Database pool closed.");
    }

    // Hentikan server dan keluar dari proses
    server.close(() => {
      console.log("HTTP server closed.");
      process.exit(0);
    });
  });
});
