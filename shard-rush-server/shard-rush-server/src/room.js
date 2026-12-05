// Cloudflare Durable Object — ShardRoom
// Tera original Base44 ShardRoom ka same logic, Cloudflare Workers ke liye

const MAX_PLAYERS = 4;

function hashSeed(str) {
  let h = 2166136261;
  for (let i = 0; i < str.length; i++) h = Math.imul(h ^ str.charCodeAt(i), 16777619);
  return h >>> 0;
}

export class ShardRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.players = new Map();
    this.sessions = new Map(); // connId -> WebSocket
    this.nextSeat = 1;
    this.hostSeat = 0;
    this.capacity = 2;
    this.durationSec = 60;
    this.status = "lobby";
    this.startsAt = 0;
    this.endsAt = 0;
    this.puzzles = {};
    this.results = null;
    this.round = 0;
    this.autoStart = false;
    this.configured = false;
    this.deadlineTimer = null;
    this.loaded = false;
  }

  async load() {
    if (this.loaded) return;
    this.loaded = true;
    const saved = await this.state.storage.get("room");
    if (saved) {
      this.players = new Map(saved.players || []);
      this.nextSeat = saved.nextSeat || 1;
      this.hostSeat = saved.hostSeat || 0;
      this.capacity = saved.capacity || 2;
      this.durationSec = saved.durationSec || 60;
      this.status = saved.status || "lobby";
      this.startsAt = saved.startsAt || 0;
      this.endsAt = saved.endsAt || 0;
      this.puzzles = saved.puzzles || {};
      this.results = saved.results || null;
      this.round = saved.round || 0;
      this.autoStart = !!saved.autoStart;
      this.configured = !!saved.configured;
    }
  }

  async save() {
    await this.state.storage.put("room", {
      players: [...this.players.entries()],
      nextSeat: this.nextSeat,
      hostSeat: this.hostSeat,
      capacity: this.capacity,
      durationSec: this.durationSec,
      status: this.status,
      startsAt: this.startsAt,
      endsAt: this.endsAt,
      puzzles: this.puzzles,
      results: this.results,
      round: this.round,
      autoStart: this.autoStart,
      configured: this.configured,
    });
  }

  snapshot() {
    return {
      type: "state",
      capacity: this.capacity,
      durationSec: this.durationSec,
      status: this.status,
      hostSeat: this.hostSeat,
      startsAt: this.startsAt,
      endsAt: this.endsAt,
      serverNow: Date.now(),
      puzzles: this.puzzles,
      results: this.results,
      autoStart: this.autoStart,
      players: [...this.players.values()]
        .map((p) => ({
          seat: p.seat,
          name: p.name,
          avatarSeed: p.avatarSeed,
          ready: !!p.ready,
          connected: !!p.connected,
          score: p.score || 0,
          shapes: p.shapes || 0,
          filled: p.filled || 0,
          total: p.total || 0,
        }))
        .sort((a, b) => a.seat - b.seat),
    };
  }

  broadcast(msg) {
    const data = JSON.stringify(msg);
    for (const ws of this.sessions.values()) {
      try { ws.send(data); } catch {}
    }
  }

  sendTo(connId, msg) {
    const ws = this.sessions.get(connId);
    if (ws) try { ws.send(JSON.stringify(msg)); } catch {}
  }

  async fetch(request) {
    await this.load();

    const url = new URL(request.url);
    const connId = url.searchParams.get("_pk") || url.searchParams.get("id") || crypto.randomUUID();

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    // Check room full
    if (!this.players.has(connId)) {
      if (this.players.size >= this.capacity) {
        return new Response("Room is full", { status: 4001 });
      }
      if (this.status === "playing" || this.status === "finished") {
        return new Response("Match already started", { status: 4002 });
      }
    }

    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();

    // Add player
    if (!this.players.has(connId)) {
      const seat = this.nextSeat++;
      this.players.set(connId, {
        seat, name: "Player", avatarSeed: 1,
        ready: false, score: 0, shapes: 0,
        filled: 0, total: 0, connected: true,
      });
      if (!this.hostSeat) this.hostSeat = seat;
      await this.save();
    } else {
      const p = this.players.get(connId);
      p.connected = true;
      await this.save();
    }

    this.sessions.set(connId, server);
    this.sendTo(connId, { type: "you", seat: this.players.get(connId).seat });
    this.broadcast(this.snapshot());
    await this.maybeAutoStart();

    server.addEventListener("message", async (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        await this.handleMessage(connId, msg, server);
      } catch {}
    });

    server.addEventListener("close", async () => {
      this.sessions.delete(connId);
      const p = this.players.get(connId);
      if (!p) return;
      if (this.status === "lobby") {
        this.players.delete(connId);
        if (this.hostSeat === p.seat) {
          const next = [...this.players.values()].sort((a, b) => a.seat - b.seat)[0];
          this.hostSeat = next ? next.seat : 0;
        }
      } else {
        p.connected = false;
      }
      await this.save();
      this.broadcast(this.snapshot());
    });

    return new Response(null, { status: 101, webSocket: client });
  }

  async handleMessage(connId, msg, ws) {
    if (!msg || typeof msg !== "object") return;
    const me = this.players.get(connId);
    if (!me) return;
    const isHost = me.seat === this.hostSeat;

    if (msg.type === "hello") {
      me.name = String(msg.name ?? "Player").slice(0, 16) || "Player";
      me.avatarSeed = Math.max(1, Math.min(9999, Number(msg.avatarSeed) || 1));
      if (this.status === "lobby" && !this.configured) {
        if (msg.capacity !== undefined) {
          this.capacity = Math.max(2, Math.min(MAX_PLAYERS, Number(msg.capacity) || 2));
          this.durationSec = Math.max(60, Math.min(7200, Number(msg.durationSec) || this.durationSec));
          this.autoStart = msg.autoStart === true;
          this.configured = true;
        } else if (this.players.size <= 1) {
          this.configured = true;
        }
      }
      await this.save();
      this.broadcast(this.snapshot());
      await this.maybeAutoStart();
      return;
    }

    if (msg.type === "config" && this.status === "lobby") {
      if (this.players.size <= 1) {
        this.capacity = Math.max(2, Math.min(MAX_PLAYERS, Number(msg.capacity) || this.capacity));
        this.durationSec = Math.max(60, Math.min(7200, Number(msg.durationSec) || this.durationSec));
        this.autoStart = !!msg.autoStart;
        this.configured = true;
        await this.save();
        this.broadcast(this.snapshot());
      }
      return;
    }

    if (msg.type === "ready" && this.status === "lobby") {
      me.ready = !!msg.ready;
      await this.save();
      this.broadcast(this.snapshot());
      return;
    }

    if (msg.type === "capacity" && isHost && this.status === "lobby") {
      const cap = Math.max(2, Math.min(MAX_PLAYERS, Number(msg.value) || 2));
      if (cap < this.players.size) {
        ws.send(JSON.stringify({ type: "error", message: "Remove players before shrinking the room." }));
        return;
      }
      this.capacity = cap;
      await this.save();
      this.broadcast(this.snapshot());
      return;
    }

    if (msg.type === "kick" && isHost && this.status === "lobby") {
      const seat = Number(msg.seat);
      for (const [id, p] of this.players) {
        if (p.seat === seat && id !== connId) {
          this.players.delete(id);
          this.broadcast({ type: "kicked", seat });
          await this.save();
          this.broadcast(this.snapshot());
          break;
        }
      }
      return;
    }

    if (msg.type === "start" && isHost && this.status === "lobby") {
      if (this.players.size < this.capacity) {
        ws.send(JSON.stringify({ type: "error", message: "Waiting for players to join." }));
        return;
      }
      await this.startMatch(Math.max(60, Math.min(7200, Number(msg.durationSec) || this.durationSec)));
      return;
    }

    if (msg.type === "score" && this.status === "playing") {
      me.score = Math.max(0, Math.min(2000000, Math.round(Number(msg.score) || 0)));
      me.shapes = Math.max(0, Math.min(999, Math.round(Number(msg.shapes) || 0)));
      me.filled = Math.max(0, Math.min(100, Math.round(Number(msg.filled) || 0)));
      me.total = Math.max(0, Math.min(100, Math.round(Number(msg.total) || 0)));
      this.broadcast({
        type: "scores",
        players: [...this.players.values()].map((p) => ({
          seat: p.seat, score: p.score || 0,
          shapes: p.shapes || 0, filled: p.filled || 0, total: p.total || 0,
        })),
      });
      return;
    }

    if (msg.type === "done" && this.status === "playing") {
      me.score = Math.max(0, Math.min(2000000, Math.round(Number(msg.score) || 0)));
      me.shapes = Math.max(0, Math.min(999, Math.round(Number(msg.shapes) || 0)));
      me.done = true;
      await this.save();
      this.broadcast(this.snapshot());
      const all = [...this.players.values()];
      if (all.length >= this.capacity && all.every((p) => p.done)) await this.finish();
    }
  }

  async maybeAutoStart() {
    if (!this.autoStart || this.status !== "lobby") return;
    if (this.players.size >= this.capacity) {
      await this.startMatch(this.durationSec);
    }
  }

  async startMatch(durationSec) {
    this.status = "playing";
    this.durationSec = durationSec;
    this.startsAt = Date.now() + 3600;
    this.endsAt = this.startsAt + durationSec * 1000;
    this.round += 1;
    this.results = null;
    this.puzzles = {};
    const seed = hashSeed(`${this.round}:${this.startsAt}`);
    for (const p of this.players.values()) {
      this.puzzles[String(p.seat)] = `${seed.toString(36)}-26-0`;
      p.score = 0; p.shapes = 0; p.filled = 0; p.total = 0; p.done = false;
    }
    await this.save();
    this.broadcast(this.snapshot());
    // Schedule deadline check
    const delay = this.endsAt - Date.now() + 1000;
    setTimeout(() => this.checkDeadline(), delay);
  }

  async checkDeadline() {
    if (this.status === "playing" && Date.now() >= this.endsAt) {
      await this.finish();
    }
  }

  async finish() {
    if (this.status === "finished") return;
    this.status = "finished";
    const rows = [...this.players.values()]
      .sort((a, b) => (b.score || 0) - (a.score || 0) || (b.shapes || 0) - (a.shapes || 0))
      .map((p) => ({ seat: p.seat, name: p.name, avatarSeed: p.avatarSeed, score: p.score || 0, shapes: p.shapes || 0 }));
    let place = 1;
    this.results = rows.map((r, i) => {
      if (i > 0 && rows[i - 1].score !== r.score) place = i + 1;
      return { ...r, placement: place };
    });
    await this.save();
    this.broadcast(this.snapshot());
  }
}
