// Cloudflare Worker — Main Entry Point
// Routes /room/* to ShardRoom, /queue/* to ShardQueue

export { ShardRoom } from "./room.js";
export { ShardQueue } from "./queue.js";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    // CORS headers for all responses
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Upgrade, Connection",
    };

    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    // Health check
    if (url.pathname === "/") {
      return new Response("SHARD RUSH Server OK", { headers: corsHeaders });
    }

    // Room connections: /room?room=room-ABCDEF&_pk=connId
    if (url.pathname === "/room" || url.pathname.startsWith("/room/")) {
      const roomId = url.searchParams.get("room") || "default";
      const id = env.SHARD_ROOM.idFromName(roomId);
      const stub = env.SHARD_ROOM.get(id);
      return stub.fetch(request);
    }

    // Queue connections: /queue?room=queue-2&_pk=connId
    if (url.pathname === "/queue" || url.pathname.startsWith("/queue/")) {
      const queueId = url.searchParams.get("room") || "queue-2";
      const id = env.SHARD_QUEUE.idFromName(queueId);
      const stub = env.SHARD_QUEUE.get(id);
      return stub.fetch(request);
    }

    return new Response("Not found", { status: 404, headers: corsHeaders });
  },
};
