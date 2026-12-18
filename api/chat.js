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

async function getActiveRoomId(vid) {
  const rid = cleanId(await redis.get(`map:${vid}`));
  if (!rid) return null;
  const meta = await redis.get(`room:${rid}`);
  if (!meta || meta.left || !Array.isArray(meta.users) || !meta.users.includes(vid)) {
    await redis.del(`map:${vid}`);
    return null;
  }
  return rid;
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

    // 1) Any two users clicking Start chatting -> instant FIFO pairing
    if (action === "find") {
      const existing = await getActiveRoomId(vid);
      if (existing) {
        return res.status(200).json({ ok: true, status: "matched", roomId: existing });
      }

      // Mark self as alive in queue
      await redis.set(`alive:${vid}`, "1", { ex: 35 });

      // Pop a valid waiting peer (skip self, dead, or already-mapped peers)
      let peer = null;
      for (let i = 0; i < 12; i++) {
        const raw = await redis.lpop("queue:ts");
        const cand = raw ? cleanId(raw) : "";
        if (!cand || cand === vid) continue;

        const alive = await redis.get(`alive:${cand}`);
        const candRoom = await getActiveRoomId(cand);
        if (alive && !candRoom) {
          peer = cand;
          break;
        }
      }

      if (peer) {
        const roomId = "r_" + crypto.randomBytes(6).toString("hex");

        // Double-check neither got mapped while popping
        const myRoomNow = await getActiveRoomId(vid);
        const peerRoomNow = await getActiveRoomId(peer);
        if (myRoomNow) {
          await redis.rpush("queue:ts", peer);
          return res.status(200).json({ ok: true, status: "matched", roomId: myRoomNow });
        }
        if (peerRoomNow) {
          // Re-run find logic by pushing self back only if not queued
          await redis.rpush("queue:ts", vid);
          return res.status(200).json({ ok: true, status: "waiting" });
        }

        await redis.del(`alive:${vid}`);
        await redis.del(`alive:${peer}`);
        await redis.del(`queued:${vid}`);
        await redis.del(`queued:${peer}`);

        await redis.set(`room:${roomId}`, { users: [vid, peer], left: false }, { ex: 900 });
        await redis.set(`map:${vid}`, roomId, { ex: 900 });
        await redis.set(`map:${peer}`, roomId, { ex: 900 });

        return res.status(200).json({ ok: true, status: "matched", roomId });
      }

      // Push self to queue once if not already queued
      const alreadyQueued = await redis.get(`queued:${vid}`);
      if (!alreadyQueued) {
        await redis.set(`queued:${vid}`, "1", { ex: 35 });
        await redis.rpush("queue:ts", vid);
        await redis.expire("queue:ts", 180);
      }

      return res.status(200).json({ ok: true, status: "waiting" });
    }

    // 2) Send message
    if (action === "send") {
      const text = String(body.text || "").trim().slice(0, 1000);
      const roomId = (await getActiveRoomId(vid)) || cleanId(body.roomId);
      if (!roomId || !text) return res.status(200).json({ ok: false });

      const meta = await redis.get(`room:${roomId}`);
      if (!meta || meta.left) return res.status(200).json({ ok: false, left: true });

      const msgObj = JSON.stringify({ from: vid, text, ts: Date.now() });
      const total = await redis.rpush(`msgs:${roomId}`, msgObj);
      await redis.expire(`msgs:${roomId}`, 900);

      return res.status(200).json({ ok: true, total });
    }

    // 3) Poll messages & room state
    if (action === "poll") {
      const fromIdx = Math.max(0, Number(req.query.after || 0));
      const roomId = await getActiveRoomId(vid);

      if (!roomId) {
        return res.status(200).json({ ok: true, status: "idle", roomId: null, msgs: [], next: 0 });
      }

      const meta = await redis.get(`room:${roomId}`);
      if (!meta) {
        await redis.del(`map:${vid}`);
        return res.status(200).json({ ok: true, status: "idle", roomId: null, msgs: [], next: 0 });
      }

      const rawList = await redis.lrange(`msgs:${roomId}`, fromIdx, -1);
      const msgs = (rawList || [])
        .map((item) => {
          if (typeof item === "string") {
            try { return JSON.parse(item); } catch { return null; }
          }
          return item;
        })
        .filter(Boolean);

      return res.status(200).json({
        ok: true,
        status: meta.left ? "left" : "active",
        roomId,
        msgs,
        next: fromIdx + msgs.length
      });
    }

    // 4) Leave room & cleanup
    if (action === "leave") {
      await redis.del(`alive:${vid}`);
      await redis.del(`queued:${vid}`);

      const roomId = cleanId(await redis.get(`map:${vid}`)) || cleanId(body.roomId);
      if (roomId) {
        const meta = await redis.get(`room:${roomId}`);
        if (meta && Array.isArray(meta.users)) {
          meta.left = true;
          await redis.set(`room:${roomId}`, meta, { ex: 120 });
          for (const u of meta.users) {
            await redis.del(`map:${u}`);
          }
        }
        await redis.del(`msgs:${roomId}`);
      }
      await redis.del(`map:${vid}`);
      return res.status(200).json({ ok: true });
    }

    // 5) Report last messages
    if (action === "report") {
      const roomId = (await getActiveRoomId(vid)) || cleanId(body.roomId);
      if (roomId) {
        const rawList = await redis.lrange(`msgs:${roomId}`, -25, -1);
        const repId = `report:${Date.now()}_${crypto.randomBytes(3).toString("hex")}`;
        await redis.set(repId, { by: vid, roomId, msgs: rawList }, { ex: 86400 });
      }
      return res.status(200).json({ ok: true });
    }

    return res.status(400).json({ ok: false, error: "unknown_action" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
