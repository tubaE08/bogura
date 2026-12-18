import crypto from "crypto";
import { Redis } from "@upstash/redis";

const redis = Redis.fromEnv();

function cleanId(v) {
  return String(v || "").replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 64);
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

    if (!vid) {
      return res.status(400).json({ ok: false, error: "missing_vid" });
    }

    const now = Math.floor(Date.now() / 1000);

    if (action === "find") {
      // ১) আগে চেক করুন অন্য কেউ এই ইউজারকে ইতিমধ্যেই রুমে ঢুকিয়েছে কি না
      const existingRoomId = await redis.get(`map:${vid}`);
      if (existingRoomId) {
        const existingRoom = await redis.get(`room:${existingRoomId}`);
        if (existingRoom && !(existingRoom.left || []).includes(vid)) {
          return res.status(200).json({
            ok: true,
            status: "matched",
            roomId: existingRoomId,
            token: existingRoom.token || null,
            vid
          });
        }
        await redis.del(`map:${vid}`);
      }

      // ২) সিম্পল কিউ চেক (কোনো Lua script ছাড়া)
      const waitingVid = await redis.get("queue:strangers");

      if (waitingVid && String(waitingVid) !== String(vid)) {
        // অন্য একজন অপেক্ষা করছে — দুজনকে ম্যাচ করান
        await redis.del("queue:strangers");
        const peerVid = String(waitingVid);
        const roomId = `room_${crypto.randomBytes(8).toString("hex")}`;
        const pairToken = crypto.randomBytes(10).toString("hex");
        const room = { users: [vid, peerVid], left: [], msgs: [], token: pairToken };

        await redis.set(`room:${roomId}`, room, { ex: 900 });
        await redis.set(`map:${vid}`, roomId, { ex: 900 });
        await redis.set(`map:${peerVid}`, roomId, { ex: 900 });

        return res.status(200).json({ ok: true, status: "matched", roomId, token: pairToken, vid, peerVid });
      }

      // কেউ না থাকলে নিজেকে কিউতে রাখুন (৩০ সেকেন্ডের জন্য)
      await redis.set("queue:strangers", String(vid), { ex: 30 });
      return res.status(200).json({ ok: true, status: "waiting", vid, queue: String(vid) });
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
      if (!roomKey) {
        return res.status(200).json({ ok: true, status: "idle", msgs: [] });
      }

      const room = await redis.get(roomKey);
      if (!room) {
        await redis.del(`map:${vid}`);
        return res.status(200).json({ ok: true, status: "idle", msgs: [] });
      }

      const msgs = (room.msgs || []).filter((m) => m.seq > after && m.from !== vid);
      const partnerLeft = (room.left || []).some((u) => u !== vid);
      return res.status(200).json({
        ok: true,
        status: "active",
        partnerLeft,
        token: room.token || null,
        msgs
      });
    }

    if (action === "leave") {
      const q = await redis.get("queue:strangers");
      if (String(q) === String(vid)) await redis.del("queue:strangers");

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
        await redis.set(repId, { by: vid, at: now, msgs: (room.msgs || []).slice(-25) }, { ex: 86400 });
      }
      return res.status(200).json({ ok: true });
    }

    if (action === "reset") {
      await redis.del("queue:strangers");
      return res.status(200).json({ ok: true, reset: true });
    }

    return res.status(400).json({ ok: false, error: "unknown_action" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
