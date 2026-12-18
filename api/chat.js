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
  return Object.fromEntries(new URLSearchParams(raw).entries());
}

export default async function handler(req, res) {
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", "no-store");

  try {
    const action = String(req.query.action || "");
    const body = req.method === "POST" ? await readBody(req) : {};
    const vid = cleanId(body.vid ?? req.query.vid);
    const reqRoomId = cleanId(body.roomId ?? req.query.roomId);

    if (!vid) {
      return res.status(400).json({ ok: false, error: "missing_vid" });
    }

    const now = Math.floor(Date.now() / 1000);

    if (action === "find") {
      // 1) Already mapped to an active room?
      const existingRoomId = await redis.get(`map:${vid}`);
      if (existingRoomId) {
        const room = await redis.get(`room:${existingRoomId}`);
        if (
          room &&
          Array.isArray(room.users) &&
          room.users.includes(vid) &&
          !(room.left || []).includes(vid)
        ) {
          return res.status(200).json({
            ok: true,
            status: "matched",
            roomId: existingRoomId,
            token: room.token || null
          });
        }
        await redis.del(`map:${vid}`);
      }

      // 2) Optional "Talk again" handshake
      const token = cleanToken(body.token);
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

      // 3) FIFO Queue matching using Redis List
      const queuedKey = `qwait:${vid}`;
      let peerVid = null;

      for (let i = 0; i < 6; i++) {
        const candidate = await redis.lpop("queue:strangers");
        if (!candidate) break;
        const cleanCand = cleanId(candidate);
        if (!cleanCand || cleanCand === vid) continue;

        const stillWaiting = await redis.get(`qwait:${cleanCand}`);
        const alreadyMapped = await redis.get(`map:${cleanCand}`);
        if (stillWaiting && !alreadyMapped) {
          peerVid = cleanCand;
          await redis.del(`qwait:${cleanCand}`);
          break;
        }
      }

      if (peerVid) {
        const roomId = `room_${crypto.randomBytes(8).toString("hex")}`;
        const pairToken = crypto.randomBytes(10).toString("hex");
        const room = { users: [vid, peerVid], left: [], msgs: [], token: pairToken };

        await redis.set(`room:${roomId}`, room, { ex: 900 });
        await redis.set(`map:${vid}`, roomId, { ex: 900 });
        await redis.set(`map:${peerVid}`, roomId, { ex: 900 });

        return res.status(200).json({
          ok: true,
          status: "matched",
          roomId,
          token: pairToken
        });
      }

      // 4) Register self in queue once (refresh TTL if already waiting)
      const alreadyQueued = await redis.get(queuedKey);
      await redis.set(queuedKey, "1", { ex: 35 });
      if (!alreadyQueued) {
        await redis.rpush("queue:strangers", vid);
        await redis.expire("queue:strangers", 120);
      }

      return res.status(200).json({ ok: true, status: "waiting" });
    }

    const mappedRoomId = await redis.get(`map:${vid}`);
    const roomId = reqRoomId && reqRoomId === mappedRoomId ? reqRoomId : mappedRoomId;
    const roomKey = roomId ? `room:${roomId}` : null;

    if (action === "send") {
      const text = String(body.text || "").trim().slice(0, 1000);
      if (!roomKey || !text) {
        return res.status(200).json({ ok: false, reason: "no_room_or_text" });
      }

      const room = await redis.get(roomKey);
      if (!room || !Array.isArray(room.users) || !room.users.includes(vid)) {
        return res.status(200).json({ ok: false, left: true });
      }
      if (room.left && room.left.length > 0) {
        return res.status(200).json({ ok: false, left: true });
      }

      const last = room.msgs?.[room.msgs.length - 1];
      const seq = last ? Number(last.seq) + 1 : 1;
      room.msgs = [...(room.msgs || []), { seq, from: vid, text, ts: now }].slice(-60);
      await redis.set(roomKey, room, { ex: 900 });

      return res.status(200).json({ ok: true, seq, roomId });
    }

    if (action === "poll") {
      const after = Number(req.query.after || 0);
      const roomKeys = await redis.keys("room:*");
      const activeRooms = Array.isArray(roomKeys) ? roomKeys.length : 0;

      if (!roomKey) {
        return res.status(200).json({ ok: true, status: "idle", roomId: null, msgs: [], activeRooms });
      }

      const room = await redis.get(roomKey);
      if (!room) {
        await redis.del(`map:${vid}`);
        return res.status(200).json({ ok: true, status: "idle", roomId: null, msgs: [], activeRooms });
      }

      const msgs = (room.msgs || []).filter((m) => m.seq > after && m.from !== vid);
      const partnerLeft = (room.left || []).some((u) => u !== vid);

      return res.status(200).json({
        ok: true,
        status: "active",
        roomId,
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
      await redis.del(`qwait:${vid}`);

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
          { by: vid, roomId, at: now, msgs: (room.msgs || []).slice(-25) },
          { ex: 86400 }
        );
      }
      return res.status(200).json({ ok: true });
    }

    return res.status(400).json({ ok: false, error: "unknown_action" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
