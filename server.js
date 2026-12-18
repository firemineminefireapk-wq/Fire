'use strict';
/*
 * Low Poly Fire - servidor da partida (Socket.IO)
 *
 * O líder da equipe simula bots, itens e zona. Este servidor:
 *  - gerencia salas, líder e início de partida (seed compartilhada);
 *  - repassa posição, animação, armas e tiros entre os jogadores;
 *  - valida dano (limite por arma, vida no servidor, cura limitada);
 *  - arbitra coleta de itens (quem pediu é quem recebe);
 *  - guarda amizades e convites (em memória).
 *
 * Rotas HTTP: /health, a página do jogo (GAME_FILE) e /api/* (conta, perfil,
 * ranking e correio). As rotas /api/* NÃO estão aqui: mantenha as que já
 * existem no seu server.js e cole este bloco de Socket.IO nele.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT) || 3000;
const GAME_FILE = process.env.GAME_FILE || path.join(__dirname, 'index.html');

// Mesmos valores de BR.WEAPONS do jogo (dano e pellets). Cap de cabeça = 2.2x.
const WEAPONS = {
  pistola: { dmg: 26, pellets: 1 },
  smg: { dmg: 17, pellets: 1 },
  rifle: { dmg: 33, pellets: 1 },
  escopeta: { dmg: 14, pellets: 8 },
  sniper: { dmg: 80, pellets: 1 },
};
const AMMO_KINDS = ['9mm', '556', '12g', '762'];
const HEAD_MAX = 2.2;
const PUNCH_DMG = 14;
const MAX_BOTS = 40;
const MAX_ITEMS = 600;
const HEAL_PER_SEC = 40;
const PID_RE = /^[A-Z0-9]{6,12}$/;
const PLAY_MODES = { cs: true, treino: true, ranqueada: true };
const normPid = (v) => String(v == null ? '' : v).toUpperCase().replace(/[^A-Z0-9]/g, '');
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map(); // código -> sala
const sessions = new Map(); // id do socket -> sessão
const accounts = new Map(); // ID da conta -> { id, name, friends, incoming, outgoing }
const onlineByPid = new Map(); // ID da conta -> id do socket

/* ---------- utilidades ---------- */

const num = (v, min, max, fallback) => {
  const n = Number(v);
  return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : fallback;
};
const str = (v, max) => (typeof v === 'string' ? v.slice(0, max) : '');
const sanitizeName = (v) => {
  const s = String(v == null ? '' : v).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 20);
  return s || 'Jogador';
};
const vec3 = (a) =>
  Array.isArray(a) && a.length === 3 && a.every((n) => Number.isFinite(n)) ? a.map(Number) : null;
const weaponKind = (v) =>
  typeof v === 'string' && Object.prototype.hasOwnProperty.call(WEAPONS, v) ? v : null;
const roomChan = (code) => 'room:' + code;
const maxMembers = (room) => (room.mode === 'duo' ? 2 : 4);
const currentRoom = (sess) => (sess.room ? rooms.get(sess.room) || null : null);

// Limite de eventos por segundo para cada sessão (evita flood).
function allow(sess, key, perSecond) {
  const now = Date.now();
  sess.rl = sess.rl || {};
  const b = sess.rl[key] || (sess.rl[key] = { t: now, n: 0 });
  if (now - b.t >= 1000) {
    b.t = now;
    b.n = 0;
  }
  b.n += 1;
  return b.n <= perSecond;
}

/* ---------- contas e amizades ---------- */

function getAccount(pid, name) {
  let acc = accounts.get(pid);
  if (!acc) {
    acc = { id: pid, name: name || 'Jogador', friends: new Set(), incoming: new Set(), outgoing: new Set() };
    accounts.set(pid, acc);
  }
  if (name) acc.name = name;
  return acc;
}

const nameOf = (pid) => (accounts.get(pid) ? accounts.get(pid).name : pid);

function socialPayload(acc) {
  return {
    friends: [...acc.friends].map((id) => ({ id, name: nameOf(id), online: onlineByPid.has(id) })),
    incoming: [...acc.incoming].map((id) => ({ id, name: nameOf(id) })),
    outgoing: [...acc.outgoing].map((id) => ({ id, name: nameOf(id) })),
  };
}

function pushSocial(pid) {
  const acc = accounts.get(pid);
  const sid = onlineByPid.get(pid);
  if (!acc || !sid) return;
  const s = sessions.get(sid);
  if (s) s.sock.emit('social-update', socialPayload(acc));
}

function notifyFriends(pid) {
  const acc = accounts.get(pid);
  if (!acc) return;
  for (const f of acc.friends) pushSocial(f);
}

function acceptFriend(me, from) {
  me.incoming.delete(from.id);
  from.outgoing.delete(me.id);
  me.outgoing.delete(from.id);
  from.incoming.delete(me.id);
  me.friends.add(from.id);
  from.friends.add(me.id);
  const fsid = onlineByPid.get(from.id);
  if (fsid && sessions.get(fsid)) {
    sessions.get(fsid).sock.emit('friend-request-accepted', { id: me.id, name: me.name });
  }
  pushSocial(me.id);
  pushSocial(from.id);
}

/* ---------- salas ---------- */

function makeCode() {
  let code;
  do {
    code = '';
    for (let i = 0; i < 5; i++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
  } while (rooms.has(code));
  return code;
}

function membersOf(room) {
  return [...room.members].map((sid) => sessions.get(sid)).filter(Boolean);
}

function membersPayload(room) {
  return membersOf(room).map((s) => ({ id: s.sid, name: s.name, leader: room.leader === s.sid }));
}

// Cada membro recebe o próprio flag de líder.
function sendRoomUpdate(room) {
  const members = membersPayload(room);
  for (const s of membersOf(room)) {
    s.sock.emit('room-update', {
      code: room.code,
      mode: room.mode,
      started: room.started,
      members,
      leader: room.leader === s.sid,
    });
  }
}

function leaveRoom(sess) {
  const room = currentRoom(sess);
  sess.room = null;
  sess.hp = 100;
  sess.alive = true;
  if (!room) return;
  room.members.delete(sess.sid);
  sess.sock.leave(roomChan(room.code));
  if (room.members.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.leader === sess.sid) room.leader = [...room.members][0];
  for (const s of membersOf(room)) s.sock.emit('player-left', { id: sess.sid });
  sendRoomUpdate(room);
}

function joinRoom(sess, room, evt) {
  const fresh = sess.room !== room.code;
  if (fresh) {
    leaveRoom(sess);
    room.members.add(sess.sid);
    sess.room = room.code;
    sess.sock.join(roomChan(room.code));
    if (room.started) {
      sess.hp = 100;
      sess.alive = true;
    }
  }
  if (evt) {
    sess.sock.emit(evt, {
      code: room.code,
      mode: room.mode,
      leader: room.leader === sess.sid,
      members: membersPayload(room),
      started: room.started,
    });
  }
  sendRoomUpdate(room);
  // Quem entra numa partida já iniciada recebe a mesma seed e entra no mundo do líder.
  if (fresh && room.started) sess.sock.emit('match-start', { mode: room.play, seed: room.seed, humans: room.members.size });
}

/* ---------- validação de estado ---------- */

function sanitizeInventory(inv) {
  if (!inv || typeof inv !== 'object') return null;
  const weapons = Array.isArray(inv.weapons)
    ? inv.weapons.slice(0, 3).map((w) => (w && weaponKind(w.kind) ? { kind: w.kind, mag: num(w.mag, 0, 500, 0) } : null))
    : [];
  const ammo = {};
  for (const k of AMMO_KINDS) ammo[k] = num(inv.ammo ? inv.ammo[k] : 0, 0, 9999, 0);
  return {
    weapons,
    ammo,
    medkits: num(inv.medkits, 0, 9, 0),
    hasBag: !!inv.hasBag,
    slot: Math.round(num(inv.slot, -1, 2, -1)),
  };
}

function pickBot(b) {
  const o = b && typeof b === 'object' ? b : {};
  return {
    x: num(o.x, -5000, 5000, 0),
    y: num(o.y, -500, 500, 0),
    z: num(o.z, -5000, 5000, 0),
    yaw: num(o.yaw, -1e6, 1e6, 0),
    hp: num(o.hp, 0, 100, 0),
    alive: o.alive !== false,
    weapon: weaponKind(o.weapon),
    mag: num(o.mag, 0, 500, 0),
    name: sanitizeName(o.name),
    rc: num(o.rc, 0, 1, 0),
    rt: num(o.rt, 0, 5, 0),
    rl: num(o.rl, 0, 10, 0),
    rd: num(o.rd, 0.1, 10, 1),
    ht: num(o.ht, 0, 10, 0),
    pt: num(o.pt, 0, 5, 0),
    og: o.og !== false,
    vy: num(o.vy, -80, 80, 0),
    cr: !!o.cr,
    ai: !!o.ai,
    pi: num(o.pi, -2, 2, 0),
  };
}

function pickItem(it) {
  if (!it || typeof it !== 'object') return null;
  const key = str(it.key, 160);
  const type = str(it.type, 20);
  if (!key || !type) return null;
  return {
    key,
    type,
    x: num(it.x, -5000, 5000, 0),
    y: num(it.y, -500, 500, 0),
    z: num(it.z, -5000, 5000, 0),
    kind: str(it.kind, 12) || null,
    mag: num(it.mag, 0, 500, 0),
    count: num(it.count, 0, 9999, 0),
    dropped: num(it.dropped, 0, 1, 0),
    reserved: !!it.reserved,
  };
}

function pickZone(z) {
  if (!z || typeof z !== 'object') return null;
  return {
    x: num(z.x, -5000, 5000, 0),
    z: num(z.z, -5000, 5000, 0),
    r: num(z.r, 0, 5000, 215),
    phase: Math.round(num(z.phase, 0, 50, 0)),
    dps: num(z.dps, 0, 1000, 0),
  };
}

/*
 * Aplica dano no alvo. A vida do servidor é a referência para o cálculo de morte
 * e de kill credit. O cliente do alvo recebe combat-damage e aplica o mesmo valor.
 */
function applyHit(room, target, attacker, amount, head, weapon, attackerName) {
  const prev = target.hp;
  const hp = Math.max(0, prev - amount);
  const dealt = Math.round((prev - hp) * 10) / 10;
  if (dealt <= 0) return;
  target.hp = hp;
  const killed = hp <= 0;
  if (killed) target.alive = false;
  target.sock.emit('combat-damage', {
    attackerId: attacker ? attacker.sid : null,
    attackerName: attackerName || null,
    damage: dealt,
    head: !!head,
    weapon,
  });
  io.to(roomChan(room.code)).emit('combat-vitals', { id: target.sid, hp: target.hp, alive: target.alive });
  if (attacker) {
    attacker.sock.emit('combat-confirm', { damage: dealt, weapon, head: !!head, killed });
  }
}

/* ---------- HTTP ---------- */

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('ok');
  }
  if (url === '/' || url === '/index.html') {
    if (fs.existsSync(GAME_FILE)) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return fs.createReadStream(GAME_FILE).pipe(res);
    }
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('Low Poly Fire: servidor no ar. Coloque o HTML do jogo como index.html ao lado do server.js.');
  }
  if (url.startsWith('/api/')) {
    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ error: 'Recurso de conta indisponível neste servidor.', code: 'NOT_IMPLEMENTED' }));
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Não encontrado');
});

/* ---------- Socket.IO ---------- */

const io = new Server(server, {
  cors: { origin: '*' },
  maxHttpBufferSize: 2e6,
  pingInterval: 20000,
  pingTimeout: 30000,
});

io.on('connection', (socket) => {
  const sess = {
    sid: socket.id,
    sock: socket,
    pid: null,
    name: 'Jogador',
    room: null,
    hp: 100,
    alive: true,
    stateAt: 0,
    acc: false,
    rl: {},
  };
  sessions.set(socket.id, sess);

  // Cada handler roda protegido: um erro em um evento não derruba o servidor.
  const on = (ev, fn) =>
    socket.on(ev, (...args) => {
      try {
        fn(...args);
      } catch (e) {
        console.error('[' + ev + ']', e);
      }
    });
  const partyErr = (message) => sess.sock.emit('party-error', { message });
  const socialErr = (message) => sess.sock.emit('social-error', { message });
  const me = () => (sess.pid ? accounts.get(sess.pid) : null);

  /* identidade */
  on('register-player', (d) => {
    const pid = normPid(d && d.id);
    if (!PID_RE.test(pid)) return;
    sess.name = sanitizeName(d.name);
    sess.acc = !!d.acc;
    const prev = onlineByPid.get(pid);
    if (prev && prev !== sess.sid) {
      const old = sessions.get(prev);
      if (old) {
        old.pid = null;
        old.sock.emit('session-replaced');
        leaveRoom(old);
      }
    }
    if (sess.pid && sess.pid !== pid && onlineByPid.get(sess.pid) === sess.sid) onlineByPid.delete(sess.pid);
    sess.pid = pid;
    onlineByPid.set(pid, sess.sid);
    const acc = getAccount(pid, sess.name);
    sess.sock.emit('social-init', socialPayload(acc));
    notifyFriends(pid);
  });

  /* salas */
  on('create-room', (d) => {
    const data = d || {};
    if (data.name) sess.name = sanitizeName(data.name);
    leaveRoom(sess);
    const room = {
      code: makeCode(),
      mode: data.mode === 'duo' ? 'duo' : 'squad',
      leader: sess.sid,
      members: new Set(),
      started: false,
      seed: 0,
      play: 'cs',
    };
    rooms.set(room.code, room);
    joinRoom(sess, room, 'room-created');
  });

  on('join-room', (d) => {
    const data = d || {};
    if (data.name) sess.name = sanitizeName(data.name);
    const room = rooms.get(str(data.code, 8).trim().toUpperCase());
    if (!room) return partyErr('Sala não encontrada. Confira o código.');
    if (room.members.size >= maxMembers(room) && !room.members.has(sess.sid)) {
      return partyErr('Esta equipe já está cheia.');
    }
    joinRoom(sess, room, 'room-joined');
  });

  on('leave-room', () => leaveRoom(sess));

  on('start-match', (d) => {
    const room = currentRoom(sess);
    if (!room) return partyErr('Crie uma equipe antes de iniciar.');
    if (room.leader !== sess.sid) return partyErr('Só o líder pode iniciar a partida.');
    const play = d && typeof d.mode === 'string' ? d.mode : 'cs';
    if (!Object.prototype.hasOwnProperty.call(PLAY_MODES, play)) return partyErr('Modo de jogo inválido.');
    const members = membersOf(room);
    if (play === 'ranqueada' && members.some((m) => !m.acc)) {
      return partyErr('A ranqueada exige conta em todos os membros da equipe.');
    }
    room.started = true;
    room.play = play;
    room.seed = 1 + Math.floor(Math.random() * 2147483646);
    for (const m of members) {
      m.hp = 100;
      m.alive = true;
    }
    io.to(roomChan(room.code)).emit('match-start', { mode: play, seed: room.seed, humans: members.length });
  });

  // Tamanho da equipe (Duo ou Squad) muda só pelo líder, e só se couber quem já está lá.
  on('set-party-size', (d) => {
    const room = currentRoom(sess);
    if (!room) return partyErr('Você não está em uma equipe.');
    if (room.leader !== sess.sid) return partyErr('Só o líder muda o tamanho da equipe.');
    const size = d && (d.size || d.mode);
    if (size !== 'duo' && size !== 'squad') return partyErr('Tamanho de equipe inválido.');
    if (room.members.size > (size === 'duo' ? 2 : 4)) return partyErr('A equipe tem mais gente do que esse tamanho.');
    room.mode = size;
    sendRoomUpdate(room);
  });

  /* estado dos jogadores */
  on('player-state', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || !d || typeof d !== 'object') return;
    const now = Date.now();
    if (now - sess.stateAt < 40) return; // no máximo ~25 pacotes por segundo
    const prevAt = sess.stateAt || now - 100;
    sess.stateAt = now;
    const dtS = Math.min(1, Math.max(0.04, (now - prevAt) / 1000));
    if (d.name) sess.name = sanitizeName(d.name);

    // A vida só sobe durante cura (healT > 0) e com limite de velocidade.
    const hpIn = num(d.hp, 0, 100, sess.hp);
    if (hpIn > sess.hp) {
      const healing = num(d.healT, 0, 10, 0) > 0;
      sess.hp = healing ? Math.min(hpIn, sess.hp + HEAL_PER_SEC * dtS) : sess.hp;
    } else {
      sess.hp = hpIn;
    }
    if (d.alive === false || sess.hp <= 0) sess.alive = false;

    socket.to(roomChan(room.code)).volatile.emit('player-state', {
      id: sess.sid,
      name: sess.name,
      x: num(d.x, -5000, 5000, 0),
      y: num(d.y, -500, 500, 0),
      z: num(d.z, -5000, 5000, 0),
      yaw: num(d.yaw, -1e6, 1e6, 0),
      pitch: num(d.pitch, -2, 2, 0),
      vx: num(d.vx, -60, 60, 0),
      vz: num(d.vz, -60, 60, 0),
      crouching: !!d.crouching,
      aiming: !!d.aiming,
      grounded: d.grounded !== false,
      vy: num(d.vy, -80, 80, 0),
      alive: sess.alive,
      hp: sess.hp,
      weapon: weaponKind(d.weapon),
      mag: num(d.mag, 0, 500, 0),
      recoil: num(d.recoil, 0, 1, 0),
      raiseT: num(d.raiseT, 0, 5, 0),
      reloadT: num(d.reloadT, 0, 10, 0),
      reloadDur: num(d.reloadDur, 0.1, 10, 1),
      healT: num(d.healT, 0, 10, 0),
      punchT: num(d.punchT, 0, 5, 0),
      inventory: sanitizeInventory(d.inventory),
    });
  });

  /* tiros (só para animação, tracer e som) */
  on('player-shot', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || !d || !allow(sess, 'shot', 25)) return;
    const w = weaponKind(d.w);
    const o = vec3(d.o);
    const dv = vec3(d.d);
    if (!w || !o || !dv) return;
    socket.to(roomChan(room.code)).emit('player-shot', { id: sess.sid, w, o, d: dv });
  });

  on('bot-shot', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || room.leader !== sess.sid || !d || !allow(sess, 'bot-shot', 400)) return;
    const w = weaponKind(d.w);
    const o = vec3(d.o);
    const dv = vec3(d.d);
    const i = num(d.i, 0, MAX_BOTS - 1, -1);
    if (!w || !o || !dv || i < 0) return;
    socket.to(roomChan(room.code)).emit('bot-shot', { i: Math.floor(i), w, o, d: dv });
  });

  /* mundo: só o líder envia snapshot */
  on('world-snapshot', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || room.leader !== sess.sid || !d || !allow(sess, 'snap', 15)) return;
    const bots = Array.isArray(d.bots) ? d.bots.slice(0, MAX_BOTS).map(pickBot) : [];
    const items = Array.isArray(d.items) ? d.items.slice(0, MAX_ITEMS).map(pickItem).filter(Boolean) : [];
    socket.to(roomChan(room.code)).volatile.emit('world-snapshot', {
      t: Date.now(),
      bots,
      items,
      zone: pickZone(d.zone),
    });
  });

  /* coleta: o pedido vai para o líder, que aprova e responde só a quem pediu */
  on('world-pickup-request', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || room.leader === sess.sid || !d || !allow(sess, 'pick', 15)) return;
    io.to(room.leader).emit('world-pickup-request', { key: str(d.key, 160), playerId: sess.sid });
  });

  on('world-pickup-approved', (d) => {
    const room = currentRoom(sess);
    if (!room || room.leader !== sess.sid || !d) return;
    const target = sessions.get(str(d.playerId, 40));
    if (!target || target.room !== room.code) return;
    target.sock.emit('world-pickup-approved', {
      playerId: target.sid,
      key: str(d.key, 160),
      type: str(d.type, 20),
      kind: str(d.kind, 12) || null,
      mag: num(d.mag, 0, 500, 0),
      count: num(d.count, 0, 9999, 0),
    });
  });

  /* combate */
  on('combat-hit', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || !d || !allow(sess, 'hit', 30)) return;
    const target = sessions.get(str(d.targetId, 40));
    if (!target || target === sess || target.room !== room.code || !target.alive) return;
    const isBot = d.bot === true;
    if (isBot) {
      if (room.leader !== sess.sid) return; // dano de bot só vem do líder
    } else if (!sess.alive) {
      return;
    }
    const weapon = d.weapon == null ? null : weaponKind(d.weapon);
    if (d.weapon != null && !weapon) return;
    const cap = weapon ? WEAPONS[weapon].dmg * WEAPONS[weapon].pellets * HEAD_MAX : PUNCH_DMG * 1.3;
    const amount = num(d.damage, 0, cap, 0);
    applyHit(room, target, isBot ? null : sess, amount, d.head, weapon, isBot ? sanitizeName(d.botName) : null);
  });

  // Tiro de um não-líder em bot: o líder é quem tem os bots e aplica o dano.
  on('bot-hit', (d) => {
    const room = currentRoom(sess);
    if (!room || !room.started || room.leader === sess.sid || !d || !sess.alive || !allow(sess, 'hit', 30)) return;
    const weapon = d.weapon == null ? null : weaponKind(d.weapon);
    if (d.weapon != null && !weapon) return;
    const cap = weapon ? WEAPONS[weapon].dmg * WEAPONS[weapon].pellets * HEAD_MAX : PUNCH_DMG * 1.3;
    const i = num(d.i, 0, MAX_BOTS - 1, -1);
    if (i < 0) return;
    io.to(room.leader).emit('bot-hit', {
      i: Math.floor(i),
      damage: num(d.damage, 0, cap, 0),
      head: !!d.head,
      weapon,
      shooterId: sess.sid,
    });
  });

  on('bot-confirm', (d) => {
    const room = currentRoom(sess);
    if (!room || room.leader !== sess.sid || !d) return;
    const shooter = sessions.get(str(d.shooterId, 40));
    if (!shooter || shooter.room !== room.code) return;
    const damage = num(d.damage, 0, 5000, 0);
    if (damage <= 0 && !d.killed) return;
    shooter.sock.emit('combat-confirm', {
      damage,
      weapon: weaponKind(d.weapon),
      head: !!d.head,
      killed: !!d.killed,
    });
  });

  /* amizades */
  on('send-friend-request', (d) => {
    const acc = me();
    if (!acc) return socialErr('Entre no jogo para usar amigos.');
    const tid = normPid(d && d.targetId);
    if (!PID_RE.test(tid)) return socialErr('ID inválido. Confira e tente de novo.');
    if (tid === acc.id) return socialErr('Você não pode adicionar a si mesmo.');
    const target = accounts.get(tid);
    if (!target) return socialErr('Jogador não encontrado. Confira o ID.');
    if (acc.friends.has(tid)) return socialErr('Vocês já são amigos.');
    if (acc.outgoing.has(tid)) return socialErr('Pedido já enviado.');
    if (acc.incoming.has(tid)) return acceptFriend(acc, target); // os dois pediram: vira amizade
    acc.outgoing.add(tid);
    target.incoming.add(acc.id);
    const tsid = onlineByPid.get(tid);
    if (tsid && sessions.get(tsid)) sessions.get(tsid).sock.emit('friend-request', { id: acc.id, name: acc.name });
    sess.sock.emit('friend-request-sent', { targetId: tid });
    pushSocial(acc.id);
    pushSocial(tid);
  });

  on('accept-friend-request', (d) => {
    const acc = me();
    if (!acc) return;
    const fid = String(d && d.fromId ? d.fromId : '');
    const from = accounts.get(fid);
    if (!from || !acc.incoming.has(fid)) return socialErr('Pedido não encontrado.');
    acceptFriend(acc, from);
  });

  on('decline-friend-request', (d) => {
    const acc = me();
    if (!acc) return;
    const fid = String(d && d.fromId ? d.fromId : '');
    acc.incoming.delete(fid);
    const from = accounts.get(fid);
    if (from) from.outgoing.delete(acc.id);
    pushSocial(acc.id);
    pushSocial(fid);
  });

  on('remove-friend', (d) => {
    const acc = me();
    if (!acc) return;
    const fid = String(d && d.friendId ? d.friendId : '');
    acc.friends.delete(fid);
    const other = accounts.get(fid);
    if (other) other.friends.delete(acc.id);
    pushSocial(acc.id);
    pushSocial(fid);
  });

  on('invite-friend-to-party', (d) => {
    const acc = me();
    if (!acc) return;
    const fid = String(d && d.friendId ? d.friendId : '');
    if (!acc.friends.has(fid)) return socialErr('Só é possível convidar amigos.');
    const fsid = onlineByPid.get(fid);
    if (!fsid || !sessions.get(fsid)) return socialErr('Seu amigo está offline.');
    const room = currentRoom(sess);
    if (!room) return socialErr('Crie ou entre em uma equipe antes de convidar.');
    if (room.members.size >= maxMembers(room)) return socialErr('A equipe já está cheia.');
    sessions.get(fsid).sock.emit('party-invite', {
      fromName: acc.name,
      fromId: acc.id,
      mode: room.mode,
      code: room.code,
    });
    sess.sock.emit('party-invite-sent', {});
  });

  on('accept-party-invite', (d) => {
    const code = str(d && d.code, 8).toUpperCase();
    const fid = String(d && d.fromId ? d.fromId : '');
    const room = rooms.get(code);
    if (!room) return partyErr('Essa equipe não existe mais.');
    const inviterHere = membersOf(room).some((s) => s.pid === fid);
    if (!inviterHere) return partyErr('O convite expirou.');
    if (room.members.size >= maxMembers(room) && !room.members.has(sess.sid)) {
      return partyErr('A equipe já está cheia.');
    }
    joinRoom(sess, room, 'room-joined');
  });

  on('decline-party-invite', (d) => {
    const fsid = onlineByPid.get(String(d && d.fromId ? d.fromId : ''));
    const s = fsid ? sessions.get(fsid) : null;
    if (s) s.sock.emit('party-invite-declined', { name: sess.name });
  });

  socket.on('disconnect', () => {
    try {
      leaveRoom(sess);
    } catch (e) {
      console.error('[disconnect]', e);
    }
    if (sess.pid && onlineByPid.get(sess.pid) === sess.sid) {
      onlineByPid.delete(sess.pid);
      notifyFriends(sess.pid);
    }
    sessions.delete(sess.sid);
  });
});

server.listen(PORT, () => {
  console.log('Low Poly Fire: servidor no ar na porta ' + PORT);
});

process.on('unhandledRejection', (e) => console.error('unhandledRejection', e));
