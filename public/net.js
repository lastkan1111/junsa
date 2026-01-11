(() => {
  // Lightweight realtime presence: sync only other players (NOT mobs/combat yet)
  if (typeof io === "undefined") {
    console.warn("[NET] socket.io client not found. Did you include /socket.io/socket.io.js ?");
    return;
  }

  const __NET_STATS = { tx:0, rx:0, ping:0, lastPong:0, reconnects:0 };
const socket = io({ transports: ["websocket", "polling"] });

  const others = new Map(); // id -> state
  
  // === Step5: normalized remote state ===
  function upsertOther(p){
    if(!p || !p.id) return;
    const id = String(p.id);
    // Step13-FIX3: never create/update 'other' entry for myself
    try{ if(id === String(myId) || id === String(socket.id)) return; }catch(_){ }

    const prev = others.get(id);
    const nx = Number.isFinite(+p.x) ? +p.x : (prev ? (+prev.targetX||+prev.x||0) : 0);
    const ny = Number.isFinite(+p.y) ? +p.y : (prev ? (+prev.targetY||+prev.y||0) : 0);
    const now = Date.now();
    
    if(prev){
      // copy all incoming fields first (keeps animation fields like attacking/walkFrame/atkFrame)
      try{ Object.assign(prev, p); }catch(_){}
      // normalize position into target
      prev.x = nx; prev.y = ny;
      prev.targetX = nx; prev.targetY = ny;
      prev.lastNetAt = now;
      // do NOT overwrite renderX/renderY here (smoothing loop will move it)
      if(!Number.isFinite(prev.renderX)) prev.renderX = nx;
      if(!Number.isFinite(prev.renderY)) prev.renderY = ny;
    }else{

      const o = Object.assign({}, p);
      o.x = nx; o.y = ny;
      o.targetX = nx; o.targetY = ny;
      o.renderX = nx; o.renderY = ny;
      o.lastNetAt = now;
      others.set(id, o);
    }
  }

  let myId = null;
  let myMapId = "forest";

  function getPlayer(){
    try{ return (typeof player !== "undefined" ? player : (window.player || null)); }catch(_){ return window.player || null; }
  }
  function getMapId(){
    // ✅ mapId는 반드시 '논리 맵ID'여야 합니다.
    // index.html에서 currentMapId가 let으로 선언돼도, window.currentMapId는 항상 접근 가능하게 맞춰둡니다.
    try{
      if (window.currentMapId) return String(window.currentMapId);
    }catch(_){}
    return "forest";
  }

  function setMapId(next){
    const m = (next ? String(next) : getMapId());
    if (!m || m === myMapId) return;
    myMapId = m;
    try{
      socket.emit("join_map", { mapId: myMapId });
      socket.emit("req_snapshot");
    }catch(_){}
    // clear stale players from other room
    others.clear();
  }

  // expose for debugging + index.html hooks
  
  // === Step5: internal smoothing loop (decoupled) ===
  let _smoothLast = performance.now();
  function _netSmoothingLoop(t){
    try{
      const now = Date.now();
      const dt = Math.min(0.05, Math.max(0, (t - _smoothLast) / 1000));
      _smoothLast = t;
      // cleanup stale to prevent ghost players
      const STALE_MS = 12000; // safer than too aggressive
      for(const [id, op] of others.entries()){
        if(!op){ others.delete(id); continue; }
        const last = op.lastNetAt || 0;
        if(last && (now - last) > STALE_MS){ others.delete(id); }
      }
      // smoothing
      const base = 0.16; // 0.12~0.22
      const disconnected = (typeof __DISCONNECTED !== 'undefined') ? __DISCONNECTED : false;
      const k = 1 - Math.pow(1-base, (dt/0.016));
      for(const op of others.values()){
        if(disconnected) continue;
        if(!op) continue;
        const tx = Number.isFinite(+op.targetX) ? +op.targetX : (+op.x||0);
        const ty = Number.isFinite(+op.targetY) ? +op.targetY : (+op.y||0);
        if(!Number.isFinite(op.renderX)) op.renderX = tx;
        if(!Number.isFinite(op.renderY)) op.renderY = ty;
        // snap if huge jump (teleport / map change)
        const dx = tx - op.renderX, dy = ty - op.renderY;
        if((dx*dx + dy*dy) > (240*240)){
          op.renderX = tx; op.renderY = ty;
        }else{
          op.renderX += dx * k;
          op.renderY += dy * k;
        }
      }
    }catch(_){}
    requestAnimationFrame(_netSmoothingLoop);
  }
  requestAnimationFrame(_netSmoothingLoop);

window.__NET = {
    stats: __NET_STATS,
    socket,
    others,
    get myId(){ return myId; },
    get mapId(){ return myMapId; },
    setMapId,
    sendChat(text){ try{ socket.emit('chat_send', { text: String(text||'') }); }catch(_){} },
  };

  
  // Step10: ping measurement (1s)
  socket.on("net_pong", (t0) => {
    try{
      const rtt = Date.now() - (t0||Date.now());
      __NET_STATS.ping = Math.max(0, Math.min(999, rtt));
      __NET_STATS.lastPong = Date.now();
    }catch(_){}
  });
  setInterval(()=>{
    try{
      const t0 = Date.now();
      __NET_STATS.tx++;
      socket.emit("net_ping", t0);
    }catch(_){}
  }, 1000);

socket.on("hello", (payload) => {
    myId = (payload && payload.id) ? String(payload.id) : String(socket.id);
    // Step13-FIX3: purge any accidental self-ghost
    try{ others.delete(String(myId)); }catch(_){ }
    try{ others.delete(String(socket.id)); }catch(_){ }
    myMapId = getMapId();
    socket.emit("join_map", { mapId: myMapId });
    socket.emit("req_snapshot");
  });

  socket.on("snapshot", (list) => {
    others.clear();
    if (!Array.isArray(list)) return;
    for (const p of list){
      if (!p || !p.id) continue;
      try{ if (String(p.id) === String(myId) || String(p.id) === String(socket.id)) continue; }catch(_){ if (p.id === myId) continue; }
upsertOther(p);
    }
  });

  socket.on("player_join", (p) => {
    if (!p || !p.id) return;
    if (p.id === myId) return;
    if (p.mapId && String(p.mapId) !== String(myMapId)) return;
    upsertOther(p);
  });

  socket.on("player_leave", ({id}) => {
    if (!id) return;
    others.delete(id);
  });

  
  // Step11: disconnect handling (avoid weird drift)
  let __DISCONNECTED = false;
  socket.on("disconnect", () => {
    __DISCONNECTED = true;
    try{ __NET_STATS.reconnects++; }catch(_){}
  });
  socket.on("connect", () => {
    // Step13-FIX3: ensure myId is available immediately
    try{ if(!myId) myId = String(socket.id); }catch(_){ }
    // Step11: force full sync after reconnect
    try{ lastFullSent = null; lastSentKey = ""; lastSentAt = 0; }catch(_){ }

    __DISCONNECTED = false;
  });


  // Step13: downstream delta updates (smaller snapshots)
  socket.on("players_delta", (list) => {
    try{ if(window.__NET && window.__NET.stats) window.__NET.stats.rx++; }catch(_){ }
    try{ if(!Array.isArray(list)) return; }catch(_){ return; }
    // Step13-FIX3: ignore my own id
try{ if(window.__NET && window.__NET.stats) window.__NET.stats.rx++; }catch(_){}
    try{
      if(!Array.isArray(list)) return;
      for(const p of list){
        if(!p || !p.id) continue;
        try{ if(String(p.id)===String(myId) || String(p.id)===String(socket.id)) continue; }catch(_){ }
        upsertOther(p);
      }
    }catch(_){}
  });

  socket.on("players_remove", (ids) => {
    try{ if(window.__NET && window.__NET.stats) window.__NET.stats.rx++; }catch(_){}
    try{
      if(!Array.isArray(ids)) return;
      for(const id of ids){
        try{ if(typeof myId !== 'undefined' && myId && String(id) === String(myId)) continue; }catch(_){ }
        try{ others.delete(String(id)); }catch(_){ }
      }
    }catch(_){}
  });


  // Step15: mob sync client
  window.__IS_HOST = false;
  window.__MOBS_REMOTE = true; // non-host uses remote mobs rendering

  socket.on("map_host", (msg) => {
    try{
      const isHost = !!(msg && msg.isHost);
      window.__IS_HOST = isHost;
      window.__MOBS_REMOTE = !isHost;
    }catch(_){}
  });

  // full mobs state
  socket.on("mobs_state", (st) => {
    try{ if(window.__NET && window.__NET.stats) window.__NET.stats.rx++; }catch(_){}
    try{
      window.__MOBS_STATE = {
        mapId: st?.mapId,
        rabbits: Array.isArray(st?.rabbits) ? st.rabbits : [],
        cats: Array.isArray(st?.cats) ? st.cats : [],
        circles: Array.isArray(st?.circles) ? st.circles : [],
        t: st?.t || Date.now(),
      };
    }catch(_){}
  });

  // delta mobs state
  socket.on("mobs_delta", (st) => {
    try{ if(window.__NET && window.__NET.stats) window.__NET.stats.rx++; }catch(_){}
    try{
      if(!window.__MOBS_STATE || window.__MOBS_STATE.mapId !== st.mapId){
        window.__MOBS_STATE = {
          mapId: st?.mapId,
          rabbits: Array.isArray(st?.rabbits) ? st.rabbits : [],
          cats: Array.isArray(st?.cats) ? st.cats : [],
          circles: Array.isArray(st?.circles) ? st.circles : [],
          t: st?.t || Date.now(),
        };
        return;
      }
      if(Array.isArray(st.rabbits)) window.__MOBS_STATE.rabbits = st.rabbits;
      if(Array.isArray(st.cats)) window.__MOBS_STATE.cats = st.cats;
      if(Array.isArray(st.circles)) window.__MOBS_STATE.circles = st.circles;
      window.__MOBS_STATE.t = st.t || Date.now();
    }catch(_){}
  });

  // publish helpers (host only)
  window.__publishMobsFull = function(mapId, rabbits, cats, circles){
    try{
      if(!window.__IS_HOST) return;
      __NET.stats && (__NET.stats.tx++);
      socket.volatile.emit("mobs_state_full", { mapId, rabbits, cats, circles });
    }catch(_){}
  };
  window.__publishMobsDelta = function(mapId, rabbits, cats, circles){
    try{
      if(!window.__IS_HOST) return;
      __NET.stats && (__NET.stats.tx++);
      socket.volatile.emit("mobs_state_delta", { mapId, rabbits, cats, circles });
    }catch(_){}
  };

socket.on("players_state", (list) => {
    __NET_STATS.rx++;
    if (!Array.isArray(list)) return;

    // keep only same-map players (extra safety vs map ghosts)
    const alive = new Set();
    for (const p of list){
      if (!p || !p.id) continue;
      try{ if (String(p.id) === String(myId) || String(p.id) === String(socket.id)) continue; }catch(_){ if (p.id === myId) continue; }
upsertOther(p);
      alive.add(p.id);
    }
    for (const id of Array.from(others.keys())){
      if (!alive.has(id)) others.delete(id);
    }
  });


  // Chat messages (server already rooms it by map)
  socket.on("chat_msg", (msg) => {
    __NET_STATS.rx++;
    try{ window.dispatchEvent(new CustomEvent("net_chat_msg", { detail: msg })); }catch(_){}
  });

  // Send my state ~10 times/sec (client-authoritative for now)
  let lastSentKey = "";
  let lastFullSent = null;
  let lastSentAt = 0;

  setInterval(() => {
    const pl = getPlayer();
    if (!pl) return;
    const mapId = getMapId();
    if (mapId !== myMapId) setMapId(mapId);

    // Basic state + anim frames so remote looks alive
    const qx = Math.round(pl.x * 10) / 10;
    const qy = Math.round(pl.y * 10) / 10;
    const st = {
      mapId,
      x: qx,
      y: qy,
      dir: pl.dir,
      level: pl.level,
      hp: pl.hp,
      hpMax: pl.hpMax,
      alpha: pl.alpha,
      attacking: pl.attacking,
      walkFrame: pl.walkFrame,
      atkFrame: pl.atkFrame,
      name: (pl.name || pl.nick || pl.nickname || null),
      t: Date.now(),
    };

    // Step8: build delta patch compared to lastFullSent
    let patch = null;
    try{
      if(!lastFullSent){ patch = st; }
      else{
        patch = {};
        for(const k in st){
          if(st[k] !== lastFullSent[k]) patch[k] = st[k];
        }
        const keys = Object.keys(patch);
        if(keys.length === 0) patch = null;
        if(keys.length === 1 && keys[0] === "t") patch = null;
      }
    }catch(_){ patch = st; }


    // Step7: delta suppression (skip if nothing meaningful changed)
    const key = [
      mapId, qx, qy, st.dir,
      st.attacking ? 1 : 0,
      st.walkFrame|0, st.atkFrame|0,
      st.hp|0, st.hpMax|0
    ].join("|");

    const nowMs = Date.now();
    // allow heartbeat every 500ms even if idle (keeps presence fresh)
    const heartbeat = (nowMs - lastSentAt) > 500;

    if (heartbeat || key !== lastSentKey) {
      // Step14: heartbeat bump even when idle
      if(heartbeat && (!patch || Object.keys(patch||{}).length===0)) patch = { t: st.t };
      lastSentKey = key;
      lastSentAt = nowMs;
      try{ if(patch) lastFullSent = st; }catch(_){ }
      try{ if(patch) __NET_STATS.tx++; socket.volatile.emit("me_state_delta", patch); }catch(_){}
    }
  }, 100);
})();