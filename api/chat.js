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

    // ১) ম্যাচ খোঁজা (Find)
    if (action === "find") {
      // আগে থেকেই রুমে আছে কি না চেক
      const existing = await redis.get(`map:${vid}`);
      if (existing) {
        const meta = await redis.get(`room:${existing}`);
        if (meta && !meta.left) {
          return res.status(200).json({ ok: true, status: "matched", roomId: existing });
        }
        await redis.del(`map:${vid}`);
      }

      // কিউ থেকে অন্য একজনকে তোলা
      const rawPeer = await redis.lpop("queue:ts");
      const peer = rawPeer ? cleanId(rawPeer) : "";

      if (peer && peer !== vid) {
        const peerStillHere = await redis.get(`q:${peer}`);
        const peerInRoom = await redis.get(`map:${peer}`);
        if (peerStillHere && !peerInRoom) {
          const roomId = "r_" + crypto.randomBytes(6).toString("hex");
          await redis.del(`q:${peer}`);
          await redis.del(`q:${vid}`);

          // রুম মেটাডাটা ও ম্যাপিং (১৫ মিনিট TTL)
          await redis.set(`room:${roomId}`, { users: [vid, peer], left: false }, { ex: 900 });
          await redis.set(`map:${vid}`, roomId, { ex: 900 });
          await redis.set(`map:${peer}`, roomId, { ex: 900 });

          return res.status(200).json({ ok: true, status: "matched", roomId });
        }
      }

      // কেউ না থাকলে নিজেকে কিউতে রাখা
      const inQ = await redis.get(`q:${vid}`);
      await redis.set(`q:${vid}`, "1", { ex: 30 });
      if (!inQ) {
        await redis.rpush("queue:ts", vid);
        await redis.expire("queue:ts", 120);
      }
      return res.status(200).json({ ok: true, status: "waiting" });
    }

    // ২) মেসেজ পাঠানো (Send) — Redis List RPUSH (কখনো ওভাররাইট হবে না)
    if (action === "send") {
      const text = String(body.text || "").trim().slice(0, 1000);
      const roomId = cleanId(body.roomId) || cleanId(await redis.get(`map:${vid}`));
      if (!roomId || !text) return res.status(200).json({ ok: false });

      const meta = await redis.get(`room:${roomId}`);
      if (!meta || meta.left) return res.status(200).json({ ok: false, left: true });

      const msgObj = JSON.stringify({ from: vid, text, ts: Date.now() });
      const total = await redis.rpush(`msgs:${roomId}`, msgObj);
      await redis.expire(`msgs:${roomId}`, 900);

      return res.status(200).json({ ok: true, total });
    }

    // ৩) মেসেজ পড়া (Poll) — Redis List LRANGE
    if (action === "poll") {
      const fromIdx = Math.max(0, Number(req.query.after || 0));
      const roomId = cleanId(req.query.roomId) || cleanId(await redis.get(`map:${vid}`));

      if (!roomId) {
        return res.status(200).json({ ok: true, status: "idle", msgs: [], next: 0 });
      }

      const meta = await redis.get(`room:${roomId}`);
      if (!meta) {
        await redis.del(`map:${vid}`);
        return res.status(200).json({ ok: true, status: "idle", msgs: [], next: 0 });
      }

      const rawList = await redis.lrange(`msgs:${roomId}`, fromIdx, -1);
      const msgs = (rawList || []).map((item) => {
        if (typeof item === "string") {
          try { return JSON.parse(item); } catch { return null; }
        }
        return item;
      }).filter(Boolean);

      return res.status(200).json({
        ok: true,
        status: meta.left ? "left" : "active",
        roomId,
        msgs,
        next: fromIdx + msgs.length
      });
    }

    // ৪) বের হয়ে যাওয়া (Leave)
    if (action === "leave") {
      await redis.del(`q:${vid}`);
      const roomId = cleanId(body.roomId) || cleanId(await redis.get(`map:${vid}`));
      if (roomId) {
        const meta = await redis.get(`room:${roomId}`);
        if (meta) {
          meta.left = true;
          await redis.set(`room:${roomId}`, meta, { ex: 120 });
        }
        await redis.del(`msgs:${roomId}`);
      }
      await redis.del(`map:${vid}`);
      return res.status(200).json({ ok: true });
    }

    // ৫) রিপোর্ট (Report)
    if (action === "report") {
      const roomId = cleanId(body.roomId) || cleanId(await redis.get(`map:${vid}`));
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
