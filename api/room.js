import crypto from "crypto";

// এখানে শুধু এই ২টা লাইন বসান (Environment Variable লাগবে না)
const SUPABASE_URL = "https://vjckftbfqwurhjrupnrj.supabase.co";
const SUPABASE_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InZqY2tmdGJmcXd1cmhqcnVwbnJqIiwicm9sZSI6ImFub24iLCJpYXQiOjE3OTc2MjI2MTQsImV4cCI6MjExMzE5ODYxNH0.rjmAk4s6g7pWPggrv3NkQapg9dyJAKTL1hpXTrtsiVs";

const BASE = SUPABASE_URL.replace(/\/+$/, "");

function cleanId(v) {
  return String(v || "").replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 64);
}

async function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch {
    return Object.fromEntries(new URLSearchParams(raw).entries());
  }
}

async function sb(path, { method = "GET", body, prefer } = {}) {
  const res = await fetch(`${BASE}/rest/v1/${path}`, {
    method,
    headers: {
      apikey: SUPABASE_KEY,
      Authorization: `Bearer ${SUPABASE_KEY}`,
      "Content-Type": "application/json",
      ...(prefer ? { Prefer: prefer } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  return { ok: res.ok, status: res.status, data };
}

export default async function handler(req, res) {
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", "no-store");

  const action = String(req.query.action || "health");

  if (action === "health") {
    const ok = !BASE.includes("YOUR_PROJECT_REF") && !SUPABASE_KEY.includes("YOUR_KEY");
    return res.status(200).json({ ok, base: BASE });
  }

  try {
    const body = req.method === "POST" ? await readBody(req) : {};
    const uid = cleanId(body.uid ?? req.query.uid);

    if (action === "match") {
      if (!uid) return res.status(400).json({ ok: false, error: "missing_uid" });
      const now = new Date().toISOString();

      const meRes = await sb(`ts_queue?uid=eq.${encodeURIComponent(uid)}&select=*`);
      if (!meRes.ok) return res.status(500).json({ ok: false, step: "me", detail: meRes.data });

      const me = Array.isArray(meRes.data) ? meRes.data[0] : null;
      if (me?.status === "matched" && me.room_id) {
        return res.status(200).json({ ok: true, status: "matched", room_id: me.room_id, peer_uid: me.peer_uid });
      }

      if (!me || me.status === "left") {
        const up = await sb("ts_queue?on_conflict=uid", {
          method: "POST",
          prefer: "resolution=merge-duplicates,return=representation",
          body: [{ uid, status: "waiting", room_id: null, peer_uid: null, updated_at: now }],
        });
        if (!up.ok) return res.status(500).json({ ok: false, step: "queue_upsert", detail: up.data });
      } else {
        await sb(`ts_queue?uid=eq.${encodeURIComponent(uid)}`, {
          method: "PATCH",
          body: { updated_at: now },
        });
      }

      const cutoff = new Date(Date.now() - 120000).toISOString();
      const qRes = await sb(
        `ts_queue?status=eq.waiting&uid=neq.${encodeURIComponent(uid)}&updated_at=gte.${encodeURIComponent(cutoff)}&order=updated_at.asc&limit=1`
      );
      if (!qRes.ok) return res.status(500).json({ ok: false, step: "find_peer", detail: qRes.data });

      const peer = Array.isArray(qRes.data) ? qRes.data[0] : null;
      if (!peer) return res.status(200).json({ ok: true, status: "waiting" });

      const roomId = "room_" + crypto.randomBytes(6).toString("hex");
      const claim = await sb(
        `ts_queue?uid=eq.${encodeURIComponent(peer.uid)}&status=eq.waiting`,
        {
          method: "PATCH",
          prefer: "return=representation",
          body: { status: "matched", room_id: roomId, peer_uid: uid, updated_at: now },
        }
      );
      if (!claim.ok || !Array.isArray(claim.data) || !claim.data.length) {
        return res.status(200).json({ ok: true, status: "waiting" });
      }

      await sb("ts_queue?on_conflict=uid", {
        method: "POST",
        prefer: "resolution=merge-duplicates",
        body: [{ uid, status: "matched", room_id: roomId, peer_uid: peer.uid, updated_at: now }],
      });

      return res.status(200).json({ ok: true, status: "matched", room_id: roomId, peer_uid: peer.uid });
    }

    if (action === "send") {
      const roomId = cleanId(body.room_id ?? body.roomId);
      const text = String(body.text || "").trim().slice(0, 1000);
      if (!uid || !roomId || !text) {
        return res.status(400).json({ ok: false, error: "missing_uid_room_or_text" });
      }

      const ins = await sb("ts_msgs", {
        method: "POST",
        prefer: "return=representation",
        body: [{ room_id: roomId, sender_uid: uid, body: text }],
      });
      if (!ins.ok) return res.status(500).json({ ok: false, step: "insert_msg", detail: ins.data });

      return res.status(200).json({ ok: true, message: ins.data?.[0] || null });
    }

    if (action === "msgs") {
      const roomId = cleanId(req.query.room_id ?? req.query.roomId);
      const afterId = Math.max(0, Number(req.query.after_id ?? req.query.afterId ?? 0));
      if (!roomId) return res.status(400).json({ ok: false, error: "missing_room_id" });

      const mRes = await sb(
        `ts_msgs?room_id=eq.${encodeURIComponent(roomId)}&id=gt.${afterId}&order=id.asc`
      );
      if (!mRes.ok) return res.status(500).json({ ok: false, step: "read_msgs", detail: mRes.data });

      let status = "active";
      if (uid) {
        const qRes = await sb(`ts_queue?uid=eq.${encodeURIComponent(uid)}&select=status,room_id`);
        const row = Array.isArray(qRes.data) ? qRes.data[0] : null;
        if (!row || row.status === "left" || (row.room_id && row.room_id !== roomId)) {
          status = "left";
        }
      }

      return res.status(200).json({
        ok: true,
        room_id: roomId,
        status,
        messages: Array.isArray(mRes.data) ? mRes.data : [],
      });
    }

    if (action === "leave") {
      const roomId = cleanId(body.room_id ?? body.roomId);
      if (roomId) {
        await sb(`ts_queue?room_id=eq.${encodeURIComponent(roomId)}`, {
          method: "PATCH",
          body: { status: "left", updated_at: new Date().toISOString() },
        });
        await sb(`ts_msgs?room_id=eq.${encodeURIComponent(roomId)}`, { method: "DELETE" });
      }
      if (uid) {
        await sb(`ts_queue?uid=eq.${encodeURIComponent(uid)}`, { method: "DELETE" });
      }
      return res.status(200).json({ ok: true });
    }

    return res.status(400).json({ ok: false, error: "unknown_action" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
