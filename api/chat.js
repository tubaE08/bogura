import crypto from "crypto";
import { Redis } from "@upstash/redis";

const redis = Redis.fromEnv();

function cleanId(v) {
  return String(v || "").replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 64);
}

function cleanToken(v) {
  return String(v || "").replace(/[^a-f0-9]/g, "").slice(0, 40);
}

async function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const raw = Buffer.concat(chunks).toString("utf8");
  const params = new URLSearchParams(raw);
  return Object.fromEntries(params.entries());
}

export default async function handler(req, res) {
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", "no-store");

  const action = String(req.query.action || "");
  const body = req.method === "POST" ? await readBody(req) : {};
  const vid = cleanId(body.vid ?? req.query.vid);

  if (!vid) {
    return res.status(400).json({ ok: false, error: "missing_vid" });
  }

  const now = Math.floor(Date.now() / 1000);

  if (action === "find") {
    // Check if another user already matched this visitor into an active room
    const existingRoomId = await redis.get(`map:${vid}`);
    if (existingRoomId) {
      const existingRoom = await redis.get(`room:${existingRoomId}`);
      if (existingRoom && (!existingRoom.left || !existingRoom.left.includes(vid))) {
        return res.status(200).json({
          ok: true,
          status: "matched",
          roomId: existingRoomId,
          token: existingRoom.token || null
        });
      }
      await redis.del(`map:${vid}`);
    }

    const token = cleanToken(body.token);

    // Optional short-lived "Talk again" handshake (TTL 60s)
    if (token) {
      const againKey = `again:${token}`;
      const again = await redis.get(againKey);
      if (again && Array.isArray(again.allowed) && again.allowed.includes(vid)) {
        const users = Array.from(new Set([...(again.users || []), vid]));
        if (users.length >= 2) {
          const roomId = `room_${crypto.randomBytes(8).toString("hex")}`;
          const room = { users, left: [], msgs: [], token };
          await redis.set(`room:${roomId}`, room, { ex: 900 });
          await redis.set(`map:${users[0]}`, roomId, { ex: 900 });
          await redis.set(`map:${users[1]}`, roomId, { ex: 900 });
          await redis.del(againKey);
          return res.status(200).json({ ok: true, status: "matched", roomId, token });
        }
        await redis.set(againKey, { ...again, users }, { ex: 60 });
        return res.status(200).json({ ok: true, status: "waiting_again" });
      }
    }

    // Atomic queue pop/set via Lua to prevent race conditions
    const queuedPeer = await redis.eval(
      `
      local q = redis.call("GET", KEYS[1])
      if q and q ~= ARGV[1] then
        redis.call("DEL", KEYS[1])
        return q
      end
      redis.call("SET", KEYS[1], ARGV[1], "EX", 25)
      return nil
      `,
      ["queue:strangers"],
      [vid]
    );

    if (queuedPeer) {
      const roomId = `room_${crypto.randomBytes(8).toString("hex")}`;
      const pairToken = crypto.randomBytes(10).toString("hex");
      const room = { users: [vid, queuedPeer], left: [], msgs: [], token: pairToken };
      await redis.set(`room:${roomId}`, room, { ex: 900 });
      await redis.set(`map:${vid}`, roomId, { ex: 900 });
      await redis.set(`map:${queuedPeer}`, roomId, { ex: 900 });
      return res.status(200).json({ ok: true, status: "matched", roomId, token: pairToken });
    }

    return res.status(200).json({ ok: true, status: "waiting" });
  }

  const roomId = await redis.get(`map:${vid}`);
  const roomKey = roomId ? `room:${roomId}` : null;

  if (action === "send") {
    const text = String(body.text || "").trim().slice(0, 1000);
    if (!roomKey || !text) return res.status(200).json({ ok: false });

    const room = await redis.get(roomKey);
    if (!room || (room.left && room.left.length > 0)) {
      return res.status(200).json({ ok: false, left: true });
    }

    const last = room.msgs[room.msgs.length - 1];
    const seq = last ? Number(last.seq) + 1 : 1;
    room.msgs.push({ seq, from: vid, text, ts: now });
    room.msgs = room.msgs.slice(-60);
    await redis.set(roomKey, room, { ex: 900 });

    return res.status(200).json({ ok: true, seq });
  }

  if (action === "poll") {
    const after = Number(req.query.after || 0);
    const roomKeys = await redis.keys("room:*");
    const activeRooms = Array.isArray(roomKeys) ? roomKeys.length : 0;

    if (!roomKey) {
      return res.status(200).json({ ok: true, status: "idle", msgs: [], activeRooms });
    }

    const room = await redis.get(roomKey);
    if (!room) {
      return res.status(200).json({ ok: true, status: "idle", msgs: [], activeRooms });
    }

    const msgs = (room.msgs || []).filter((m) => m.seq > after && m.from !== vid);
    const partnerLeft = (room.left || []).some((u) => u !== vid);

    return res.status(200).json({
      ok: true,
      status: "active",
      partnerLeft,
      token: room.token || null,
      msgs,
      activeRooms
    });
  }

  if (action === "want_again") {
    if (!roomKey) return res.status(200).json({ ok: false });
    const room = await redis.get(roomKey);
    if (!room?.token) return res.status(200).json({ ok: false });

    await redis.set(
      `again:${room.token}`,
      { allowed: room.users, users: [vid], ts: now },
      { ex: 60 }
    );
    return res.status(200).json({ ok: true, token: room.token });
  }

  if (action === "leave") {
    const q = await redis.get("queue:strangers");
    if (q === vid) await redis.del("queue:strangers");

    if (roomKey) {
      const room = await redis.get(roomKey);
      if (room) {
        const leftSet = new Set([...(room.left || []), vid]);
        if (leftSet.size >= 2) {
          await redis.del(roomKey);
        } else {
          room.left = Array.from(leftSet);
          await redis.set(roomKey, room, { ex: 300 });
        }
      }
    }
    await redis.del(`map:${vid}`);
    return res.status(200).json({ ok: true });
  }

  if (action === "report") {
    if (!roomKey) return res.status(200).json({ ok: false });
    const room = await redis.get(roomKey);
    if (room) {
      const repId = `report:${Date.now()}_${crypto.randomBytes(4).toString("hex")}`;
      await redis.set(
        repId,
        { by: vid, at: now, msgs: (room.msgs || []).slice(-25) },
        { ex: 86400 }
      );
    }
    return res.status(200).json({ ok: true });
  }

  return res.status(400).json({ ok: false, error: "unknown_action" });
}
