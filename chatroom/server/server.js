/**
 * ChatRoom Server
 * Node.js + Express + Socket.IO + SQLite (better-sqlite3)
 * Author: Lalit Gonji
 */

const express = require("express");
const http    = require("http");
const { Server } = require("socket.io");
const Database = require("better-sqlite3");
const path    = require("path");
const crypto  = require("crypto");

const app    = express();
const server = http.createServer(app);
const io     = new Server(server);

app.use(express.json());
app.use(express.static(path.join(__dirname, "../public")));

// ── DATABASE SETUP ──
const db = new Database("chatroom.db");

db.exec(`
  CREATE TABLE IF NOT EXISTS rooms (
    id        TEXT PRIMARY KEY,
    name      TEXT NOT NULL UNIQUE,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS messages (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id    TEXT    NOT NULL REFERENCES rooms(id),
    username   TEXT    NOT NULL,
    text       TEXT    NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
  );

  INSERT OR IGNORE INTO rooms (id, name) VALUES
    ('general', 'General'),
    ('tech',    'Tech Talk'),
    ('random',  'Random');
`);

// ── REST API ──
app.get("/api/rooms", (req, res) => {
  const rooms = db.prepare(`
    SELECT r.*, COUNT(m.id) as message_count
    FROM rooms r
    LEFT JOIN messages m ON m.room_id = r.id
    GROUP BY r.id ORDER BY r.name
  `).all();
  res.json(rooms);
});

app.post("/api/rooms", (req, res) => {
  const { name } = req.body;
  if (!name || name.trim().length < 2) return res.status(400).json({ error: "Room name too short" });
  const id = name.toLowerCase().replace(/\s+/g, "-").replace(/[^a-z0-9-]/g, "");
  try {
    db.prepare("INSERT INTO rooms (id, name) VALUES (?, ?)").run(id, name.trim());
    res.status(201).json({ id, name: name.trim() });
  } catch {
    res.status(409).json({ error: "Room already exists" });
  }
});

app.get("/api/rooms/:id/messages", (req, res) => {
  const messages = db.prepare(
    "SELECT * FROM messages WHERE room_id = ? ORDER BY created_at DESC LIMIT 50"
  ).all(req.params.id).reverse();
  res.json(messages);
});

// ── SOCKET.IO ──
const onlineUsers = new Map();  // socketId → { username, roomId }

io.on("connection", socket => {
  console.log(`Connected: ${socket.id}`);

  // Join a room
  socket.on("joinRoom", ({ username, roomId }) => {
    // Leave previous room
    const prev = onlineUsers.get(socket.id);
    if (prev) {
      socket.leave(prev.roomId);
      io.to(prev.roomId).emit("userLeft", { username: prev.username });
      broadcastRoomUsers(prev.roomId);
    }

    onlineUsers.set(socket.id, { username, roomId });
    socket.join(roomId);

    // Send message history
    const history = db.prepare(
      "SELECT * FROM messages WHERE room_id = ? ORDER BY created_at DESC LIMIT 50"
    ).all(roomId).reverse();
    socket.emit("history", history);

    // Announce join
    io.to(roomId).emit("userJoined", { username });
    broadcastRoomUsers(roomId);
  });

  // Send message
  socket.on("sendMessage", ({ text }) => {
    const user = onlineUsers.get(socket.id);
    if (!user || !text?.trim()) return;

    const stmt = db.prepare(
      "INSERT INTO messages (room_id, username, text) VALUES (?, ?, ?)"
    );
    const result = stmt.run(user.roomId, user.username, text.trim());

    const msg = {
      id:         result.lastInsertRowid,
      room_id:    user.roomId,
      username:   user.username,
      text:       text.trim(),
      created_at: new Date().toISOString(),
    };
    io.to(user.roomId).emit("newMessage", msg);
  });

  // Typing
  socket.on("typing", () => {
    const user = onlineUsers.get(socket.id);
    if (user) socket.to(user.roomId).emit("userTyping", user.username);
  });
  socket.on("stopTyping", () => {
    const user = onlineUsers.get(socket.id);
    if (user) socket.to(user.roomId).emit("userStoppedTyping", user.username);
  });

  // Disconnect
  socket.on("disconnect", () => {
    const user = onlineUsers.get(socket.id);
    if (user) {
      onlineUsers.delete(socket.id);
      io.to(user.roomId).emit("userLeft", { username: user.username });
      broadcastRoomUsers(user.roomId);
    }
    console.log(`Disconnected: ${socket.id}`);
  });
});

function broadcastRoomUsers(roomId) {
  const users = [...onlineUsers.values()]
    .filter(u => u.roomId === roomId)
    .map(u => u.username);
  io.to(roomId).emit("roomUsers", users);
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`✓ ChatRoom running at http://localhost:${PORT}`));
