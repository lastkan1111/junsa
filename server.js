import express from "express";
import http from "http";
import { Server } from "socket.io";

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" },
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 3000;

// Serve client from ./public
app.use(express.static("public"));
// Also serve static assets from project root (so existing png/ogg files work even if not inside /public)
app.use(express.static("."));
// Avoid noisy favicon 404
app.get("/favicon.ico",(req,res)=>res.status(204).end());

/**
 * Phase-1:
 * - Server does presence + last known state (player positions/anim).
 * - Client remains authoritative for movement/combat/mobs for now.
 * - Map/room separation: only same-map players see each other.
 */
const players = new Map();

// Step13: downstream delta tracking
const lastSentByMap = new Map(); // mapId -> Map(id -> key)

// Step15: mob sync (host-authoritative per map)
const mapHost = new Map(); // mapId -> socketId
const mobsByMap = new Map(); // mapId -> { t:number, rabbits:[], cats:[], circles:[] }
let __lastFullSnapAt = 0;
 // socket.id -> state

// ✅ 몹(토끼/고양이) 비활성화 옵션 (기존 코드에서 참조됨)
const DISABLE_RABBIT_CAT = true;

// ✅ 대표님 요청: "동그라미 몹"(서버가 권위적으로 스폰/동기화)
const MAP_W = 2400;
const MAP_H = 2400;
const rand = (a,b)=> a + Math.random()*(b-a);
function ensureCircleMobs(mapId, count){
  mapId = String(mapId||"forest");
  const cur = mobsByMap.get(mapId) || { t: Date.now(), rabbits:[], cats:[], circles:[] };
  if(!Array.isArray(cur.circles)) cur.circles = [];
  if(cur.circles.length >= count){ mobsByMap.set(mapId, cur); return cur; }
  const need = count - cur.circles.length;
  for(let i=0;i<need;i++){
    cur.circles.push({
      id: `c_${Date.now()}_${Math.floor(Math.random()*1e9)}`,
      kind: "circle",
      x: rand(80, MAP_W-80),
      y: rand(80, MAP_H-80),
      r: 18,
      hpMax: 30,
      hp: 30,
      state: "alive",
      alpha: 1,
    });
  }
  cur.t = Date.now();
  mobsByMap.set(mapId, cur);
  return cur;
}

const num = (v, d = 0) => (Number.isFinite(+v) ? +v : d);
const str = (v, d = "forest") =>
  typeof v === "string" && v.trim().length ? v.trim() : d;

function sanitizeState(s, id, fallbackMap = "forest") {
  return {
    id,
    mapId: str(s?.mapId, fallbackMap),
    x: num(s?.x, 0),
    y: num(s?.y, 0),
    dir: Math.max(0, Math.min(3, Math.floor(num(s?.dir, 0)))),
    level: Math.max(1, Math.floor(num(s?.level, 1))),
    hp: Math.max(0, num(s?.hp, 1)),
    hpMax: Math.max(1, num(s?.hpMax, 1)),
    alpha: Math.max(0, Math.min(1, num(s?.alpha, 1))),
    attacking: !!s?.attacking,
    walkFrame: Math.max(0, Math.floor(num(s?.walkFrame, 0))),
    atkFrame: Math.max(0, Math.floor(num(s?.atkFrame, 0))),
    name:
      typeof s?.name === "string" && s.name.trim().length
        ? s.name.trim().slice(0, 12)
        : null,
    t: num(s?.t, Date.now()),
  };
}

function roomOf(mapId) {
  return `map:${mapId}`;
}

function getRoomPlayers(mapId) {
  const list = [];
  for (const p of players.values()) {
    if (p && p.mapId === mapId) list.push(p);
  }
  return list;
}

function moveSocketToMap(socket, nextMap) {
  const prev = players.get(socket.id);
  const prevMap = prev?.mapId || "forest";
  if (nextMap === prevMap) return prevMap;

  // ✅ Leave ALL map:* rooms (prevents being in multiple maps at once)
  try{
    for (const r of socket.rooms){
      if (typeof r === "string" && r.startsWith("map:") && r !== roomOf(nextMap)){
        try{ socket.to(r).emit("player_leave", { id: socket.id }); }catch(_){}
        try{ socket.leave(r); }catch(_){}
      }
    }
  }catch(_){}

  // notify old room as well (prevents "ghost" players lingering)
  try { socket.to(roomOf(prevMap)).emit("player_leave", { id: socket.id }); } catch (_) {}

  try { socket.leave(roomOf(prevMap)); } catch (_) {}
  socket.join(roomOf(nextMap));

  if (prev) players.set(socket.id, { ...prev, mapId: nextMap });

  // let the new room know I exist
  try { socket.to(roomOf(nextMap)).emit("player_join", players.get(socket.id)); } catch (_) {}

  return prevMap;
}

io.on("connection", (socket) => {
  // Step15: host election helpers
  function ensureHost(mapId){
    mapId = String(mapId || "forest");
    const cur = mapHost.get(mapId);
    if(cur && players.has(cur)) return cur;
    // choose any player currently in that map
    for(const [id,p] of players.entries()){
      if(String(p.mapId||"forest") === mapId){
        mapHost.set(mapId, id);
        io.to(id).emit("map_host", { mapId, isHost:true });
        // notify others
        io.to(roomOf(mapId)).volatile.emit("map_host_announce", { mapId, hostId:id });
        return id;
      }
    }
    mapHost.delete(mapId);
    return null;
  }

  function notifyHostStatus(id, mapId){
    try{
      const hostId = ensureHost(mapId);
      io.to(id).emit("map_host", { mapId:String(mapId||"forest"), isHost: (hostId===id) });
    }catch(_){}
  }

  // Step15: accept mobs state only from host, relay to room
  socket.on("mobs_state_delta", (payload) => {
    try{
      if(!payload || typeof payload !== "object") return;
      const mapId = String(payload.mapId || "forest");
      const hostId = ensureHost(mapId);
      if(hostId !== socket.id) return; // only host can publish
      const prev = mobsByMap.get(mapId) || { t:0, rabbits:[], cats:[], circles:[] };
      // merge: replace arrays if provided (delta lists)
      if(Array.isArray(payload.rabbits)) prev.rabbits = payload.rabbits;
      if(Array.isArray(payload.cats)) prev.cats = payload.cats;
      if(Array.isArray(payload.circles)) prev.circles = payload.circles;
      prev.t = Date.now();
      mobsByMap.set(mapId, prev);
      io.to(roomOf(mapId)).volatile.emit("mobs_delta", { mapId, rabbits: prev.rabbits||[], cats: prev.cats||[], circles: prev.circles||[], t: prev.t });
    }catch(_){}
  });

  socket.on("mobs_state_full", (payload) => {
    try{
      if(!payload || typeof payload !== "object") return;
      const mapId = String(payload.mapId || "forest");
      const hostId = ensureHost(mapId);
      if(hostId !== socket.id) return;
      const st = {
        t: Date.now(),
        rabbits: (DISABLE_RABBIT_CAT ? [] : (Array.isArray(payload.rabbits) ? payload.rabbits : [])),
        cats: (DISABLE_RABBIT_CAT ? [] : (Array.isArray(payload.cats) ? payload.cats : [])),
        circles: (Array.isArray(payload.circles) ? payload.circles : (mobsByMap.get(mapId)?.circles || [])),
      };
      mobsByMap.set(mapId, st);
      io.to(roomOf(mapId)).volatile.emit("mobs_state", { mapId, ...st });
    }catch(_){}
  });


  // Step10: latency probe
  socket.on("net_ping", (t0) => {
    try{ socket.emit("net_pong", t0); }catch(_){}
  });


  // placeholder default state
  players.set(socket.id, {
    id: socket.id,
    mapId: "forest",
    x: 0,
    y: 0,
    dir: 0,
    level: 1,
    hp: 1,
    hpMax: 1,
    alpha: 1,
    attacking: false,
    walkFrame: 0,
    atkFrame: 0,
    name: null,
    t: Date.now(),
  });

  socket.join(roomOf("forest"));
  socket.emit("hello", { id: socket.id });

  // ✅ initial mobs state (forest)
  try{
    const st = ensureCircleMobs("forest", 5);
    socket.emit("mobs_state", { mapId: "forest", rabbits: st.rabbits||[], cats: st.cats||[], circles: st.circles||[], t: st.t||Date.now() });
  }catch(_){ }

  socket.on("join_map", ({ mapId }) => {
    const nextMap = str(mapId, "forest");
    moveSocketToMap(socket, nextMap);

    // ✅ ensure + send mob state for that map
    try{
      const need = (String(nextMap) === "forest") ? 5 : 0;
      const st = ensureCircleMobs(nextMap, need);
      socket.emit("mobs_state", { mapId: nextMap, rabbits: st.rabbits||[], cats: st.cats||[], circles: st.circles||[], t: st.t||Date.now() });
    }catch(_){ }
  });

  socket.on("req_snapshot", () => {
    const me = players.get(socket.id);
    const mapId = me?.mapId || "forest";
    socket.emit("snapshot", getRoomPlayers(mapId));
  });

  // === Step8: delta updates (smaller upstream payloads) ===
  socket.on("me_state_delta", (patch) => {
    try{
      if(!patch || typeof patch !== "object") return;
      const prev = players.get(socket.id);
      const prevMap = prev?.mapId || "forest";
      // reuse sanitizeState: merge patch over previous known fields
      const merged = Object.assign({}, prev || {}, patch);
      const st = sanitizeState(merged, socket.id, prevMap);

      // If client changed map, move them room-side too
      if (String(st.mapId) !== String(prevMap)) {
        socket.leave(roomOf(prevMap));
        socket.join(roomOf(st.mapId));
      }

      players.set(socket.id, st);
      try{ notifyHostStatus(socket.id, st.mapId); }catch(_){ }

    }catch(_){}
  });



  socket.on("me_state", (s) => {
    const prev = players.get(socket.id);
    const prevMap = prev?.mapId || "forest";
    const st = sanitizeState(s, socket.id, prevMap);

    // If client changed map, move them room-side too (even if join_map missed)
    if (st.mapId !== prevMap) {
      moveSocketToMap(socket, st.mapId);
    }

    players.set(socket.id, { ...(players.get(socket.id) || {}), ...st });
    // Step7: avoid per-update broadcast; snapshots handle sync
  });

  // Simple room chat
  socket.on("chat_send", (payload) => {
    const me = players.get(socket.id);
    const mapId = me?.mapId || "forest";
    const raw = typeof payload?.text === "string" ? payload.text : "";
    const text = raw.replace(/[\r\n\t]/g, " ").trim().slice(0, 120);
    if (!text) return;
    io.to(roomOf(mapId)).emit("chat_msg", {
      id: socket.id,
      name: me?.name || null,
      text,
      t: Date.now(),
      mapId,
    });
  });

  socket.on("disconnect", () => {
    const me = players.get(socket.id);
    const mapId = me?.mapId || "forest";
    try {
      socket.to(roomOf(mapId)).emit("player_leave", { id: socket.id });
    } catch (_) {}
    players.delete(socket.id);
      // Step15: host reelect if needed
      try{
        for(const [mapId, hostId] of mapHost.entries()){
          if(hostId === socket.id){ mapHost.delete(mapId); ensureHost(mapId); }
        }
      }catch(_){ }

  });
});

// Periodic room snapshots
setInterval(() => {
  const now = Date.now();
  const byMap = new Map();
  for (const p of players.values()){
    const mapId = String(p.mapId || "forest");
    if(!byMap.has(mapId)) byMap.set(mapId, []);
    byMap.get(mapId).push(p);
  }

  const doFull = (now - __lastFullSnapAt) > 3000; // full snapshot every 3s for safety
  if(doFull) __lastFullSnapAt = now;

  for (const [mapId, list] of byMap.entries()) {
    // pack
    const packed = list.map(p => ({
      id: p.id,
      x: p.x, y: p.y,
      dir: p.dir,
      level: p.level,
      hp: p.hp, hpMax: p.hpMax,
      alpha: p.alpha,
      attacking: p.attacking,
      walkFrame: p.walkFrame,
      atkFrame: p.atkFrame,
      name: p.name || null,
      t: p.t || now,
    }));

    // Full snapshot periodically (keeps client resilient)
    if(doFull){
      io.to(roomOf(mapId)).volatile.emit("players_state", packed);
      const m = new Map();
      for(const p of packed){
        const key = [
          p.x, p.y, p.dir,
          p.attacking?1:0, (p.walkFrame|0), (p.atkFrame|0),
          (p.hp|0), (p.hpMax|0), (p.alpha||1)
        ].join("|");
        m.set(p.id, key);
      }
      lastSentByMap.set(mapId, m);
      continue;
    }

    // Delta mode
    let prevMap = lastSentByMap.get(mapId);
    if(!prevMap) prevMap = new Map();

    const changed = [];
    const cur = new Map();
    for(const p of packed){
      const key = [
        p.x, p.y, p.dir,
        p.attacking?1:0, (p.walkFrame|0), (p.atkFrame|0),
        (p.hp|0), (p.hpMax|0), (p.alpha||1)
      ].join("|");
      cur.set(p.id, key);
      if(prevMap.get(p.id) !== key){
        changed.push(p);
      }
    }

    // removals
    const removed = [];
    for(const id of prevMap.keys()){
      if(!cur.has(id)) removed.push(id);
    }

    // emit only if needed
    if(changed.length){
      io.to(roomOf(mapId)).volatile.emit("players_delta", changed);
    }
    if(removed.length){
      io.to(roomOf(mapId)).volatile.emit("players_remove", removed);
    }

    lastSentByMap.set(mapId, cur);
  }
}, 120);

// ✅ circle mobs broadcast (server authoritative)
setInterval(() => {
  try{
    // ensure forest always has 5
    ensureCircleMobs("forest", 5);
    for (const [mapId, st] of mobsByMap.entries()){
      if(!st) continue;
      io.to(roomOf(mapId)).volatile.emit("mobs_state", {
        mapId,
        rabbits: Array.isArray(st.rabbits)?st.rabbits:[],
        cats: Array.isArray(st.cats)?st.cats:[],
        circles: Array.isArray(st.circles)?st.circles:[],
        t: st.t || Date.now(),
      });
    }
  }catch(_){ }
}, 800);

// === Step14: stale cleanup (ghost prevention) ===
// If a client disappears without clean disconnect, remove after TTL and notify room.
setInterval(() => {
  try{
    const now = Date.now();
    const ttl = 6000; // 6s no updates => stale
    const removedByMap = new Map(); // mapId -> [id]
    for(const [id, p] of players.entries()){
      const t = Number(p.t || 0);
      if(now - t > ttl){
        const mapId = String(p.mapId || "forest");
        players.delete(id);
        if(!removedByMap.has(mapId)) removedByMap.set(mapId, []);
        removedByMap.get(mapId).push(id);
      }
    }
    for(const [mapId, ids] of removedByMap.entries()){
      try{ io.to(roomOf(mapId)).volatile.emit("players_remove", ids); }catch(_){}
    }
  }catch(_){}
}, 1500);



server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
