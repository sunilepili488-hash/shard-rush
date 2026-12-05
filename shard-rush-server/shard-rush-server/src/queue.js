// Cloudflare Durable Object — ShardQueue (Matchmaking)

const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_WAITING = 8;

function makeCode() {
  let out = "";
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  for (let i = 0; i < 6; i++) out += CODE_CHARS[bytes[i] % CODE_CHARS.length];
  return out;
}

export class ShardQueue {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.waiting = new Map(); // connId -> { name, avatarSeed, capacity, durationSec, ws }
    this.sessions = new Map(); // connId -> WebSocket
  }

  broadcastQueue() {
    const first = [...this.waiting.values()][0];
    const capacity = first?.capacity || 2;
    const msg = JSON.stringify({
      type: "queue",
      count: this.waiting.size,
      capacity,
      players: [...this.waiting.values()].map((p) => ({ name: p.name, avatarSeed: p.avatarSeed })),
    });
    for (const ws of this.sessions.values()) {
      try { ws.send(msg); } catch {}
    }
  }

  sendTo(connId, msg) {
    const ws = this.sessions.get(connId);
    if (ws) try { ws.send(JSON.stringify(msg)); } catch {}
  }

  async tryMatch() {
    if (this.waiting.size === 0) return;
    const first = [...this.waiting.values()][0];
    const capacity = first.capacity || 2;
    if (this.waiting.size < capacity) return;

    const ids = [...this.waiting.keys()].slice(0, capacity);
    const code = makeCode();
    const durationSec = first.durationSec || 180;

    for (const id of ids) this.waiting.delete(id);
    for (const id of ids) {
      this.sendTo(id, { type: "matched", code, capacity, durationSec, ids });
    }
    this.broadcastQueue();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const connId = url.searchParams.get("_pk") || url.searchParams.get("id") || crypto.randomUUID();

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    if (!this.waiting.has(connId) && this.waiting.size >= MAX_WAITING) {
      return new Response("Queue is busy", { status: 503 });
    }

    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();
    this.sessions.set(connId, server);

    if (!this.waiting.has(connId)) {
      this.waiting.set(connId, {
        name: "Player", avatarSeed: 1,
        capacity: 2, durationSec: 180,
        joinedAt: Date.now(),
      });
    }

    server.send(JSON.stringify({ type: "you", id: connId }));
    this.broadcastQueue();

    server.addEventListener("message", async (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        const me = this.waiting.get(connId);
        if (!me) return;
        if (msg.type === "hello") {
          me.name = String(msg.name ?? "Player").slice(0, 16) || "Player";
          me.avatarSeed = Math.max(1, Math.min(9999, Number(msg.avatarSeed) || 1));
          me.capacity = Math.max(2, Math.min(4, Number(msg.capacity) || 2));
          me.durationSec = Math.max(60, Math.min(7200, Number(msg.durationSec) || 180));
          this.broadcastQueue();
          await this.tryMatch();
        }
      } catch {}
    });

    server.addEventListener("close", () => {
      this.sessions.delete(connId);
      this.waiting.delete(connId);
      this.broadcastQueue();
    });

    return new Response(null, { status: 101, webSocket: client });
  }
}
