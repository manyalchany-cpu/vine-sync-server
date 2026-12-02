const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Vine WebSocket Sync Server OK");
});

const wss = new WebSocket.Server({ server });
const clients = new Map();

function broadcastRoomPeers(roomName) {
  const peers = [];
  for (const info of clients.values()) {
    if (info.room === roomName && info.nodeId) {
      peers.push({ nodeId: info.nodeId, name: info.name, online: true });
    }
  }
  const msg = JSON.stringify({ type: "room_peers", peers });
  for (const [sock, info] of clients.entries()) {
    if (info.room === roomName && sock.readyState === WebSocket.OPEN) {
      sock.send(msg);
    }
  }
}

wss.on("connection", (ws) => {
  clients.set(ws, { nodeId: "", name: "", room: "thrive-community" });

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(String(raw));
    } catch {
      return;
    }
    const meta = clients.get(ws);
    if (!meta) return;

    if (data.type === "register") {
      meta.nodeId = String(data.nodeId || "").trim().toUpperCase();
      meta.name = String(data.name || meta.nodeId).trim();
      meta.room = String(data.room || "thrive-community").trim() || "thrive-community";
      broadcastRoomPeers(meta.room);
      return;
    }

    if (data.type === "ping_health") {
      ws.send(JSON.stringify({ type: "pong_health", ts: data.ts || Date.now() }));
      return;
    }

    if (data.type === "sync_push") {
      if (data.ackId) {
        ws.send(JSON.stringify({ type: "sync_ack", ackId: data.ackId }));
      }
      const out = JSON.stringify({
        type: "sync_broadcast",
        fromNodeId: meta.nodeId,
        payload: data.payload
      });
      for (const [sock, info] of clients.entries()) {
        if (sock !== ws && info.room === meta.room && sock.readyState === WebSocket.OPEN) {
          sock.send(out);
        }
      }
      return;
    }

    if (data.type === "rtc_signal" && data.toNodeId) {
      const targetCode = String(data.toNodeId).trim().toUpperCase();
      let targetSocket = null;
      for (const [sock, info] of clients.entries()) {
        if (info.room === meta.room && info.nodeId === targetCode && sock.readyState === WebSocket.OPEN) {
          targetSocket = sock;
          break;
        }
      }
      if (targetSocket) {
        targetSocket.send(
          JSON.stringify({
            type: "rtc_signal",
            fromNodeId: meta.nodeId,
            fromName: data.fromName || meta.name || meta.nodeId,
            signal: data.signal
          })
        );
      } else {
        ws.send(JSON.stringify({ type: "rtc_error", message: `${targetCode} is not connected.` }));
      }
    }
  });

  ws.on("close", () => {
    const meta = clients.get(ws);
    clients.delete(ws);
    if (meta && meta.room) {
      broadcastRoomPeers(meta.room);
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Vine sync server listening on port ${PORT}`);
});