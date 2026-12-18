const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

const rooms = new Map();
const players = new Map();

app.get('/', (_, res) => res.json({
  name: 'Low Poly Fire Multiplayer Server',
  status: 'online',
  rooms: rooms.size,
  players: players.size,
  socketio: true
}));

app.get('/health', (_, res) => res.status(200).json({
  ok: true,
  status: 'online',
  socketio: true,
  rooms: rooms.size,
  players: players.size
}));

function code() {
  let s;
  do {
    s = crypto.randomBytes(3).toString('hex').toUpperCase();
  } while (rooms.has(s));
  return s;
}

function clean(v, n = 20) {
  return String(v || 'Jogador')
    .replace(/[<>\u0000-\u001f]/g, '')
    .trim()
    .slice(0, n) || 'Jogador';
}

function validId(v) {
  return /^LPF-[A-F0-9]{8}$/.test(String(v || ''));
}

function getPlayer(id) {
  return players.get(id) || null;
}

function online(p) {
  return !!(p && p.socketId && io.sockets.sockets.get(p.socketId));
}

function friendList(p) {
  return [...p.friends].map(id => {
    const f = getPlayer(id);
    return {
      id,
      name: f?.name || 'Jogador',
      online: online(f)
    };
  }).sort((a, b) =>
    Number(b.online) - Number(a.online) ||
    a.name.localeCompare(b.name)
  );
}

function socialUpdate(p) {
  const s = p && io.sockets.sockets.get(p.socketId);
  if (s) s.emit('social-update', {
    id: p.id,
    name: p.name,
    friends: friendList(p),
    incoming: [...p.incoming].map(([id, name]) => ({ id, name })),
    outgoing: [...p.outgoing]
  });
}

function members(r) {
  return [...r.members.entries()].map(([id, p]) => ({
    id,
    name: p.name,
    playerId: p.playerId,
    leader: id === r.leader
  }));
}

function update(c) {
  const r = rooms.get(c);
  if (!r) return;
  io.to(c).emit('room-update', {
    code: c,
    members: members(r),
    leader: r.leader,
    mode: r.mode
  });
}

function fail(s, msg) {
  s.emit('party-error', { message: msg });
}

function removeFromRoom(s) {
  const c = s.data.room;
  if (!c) return;

  const r = rooms.get(c);
  s.data.room = null;
  if (!r) return;

  r.members.delete(s.id);
  s.to(c).emit('player-left', { id: s.id });
  s.leave(c);

  if (!r.members.size) {
    rooms.delete(c);
    return;
  }

  if (r.leader === s.id) {
    r.leader = r.members.keys().next().value;
  }

  update(c);
}

function joinRoom(socket, c) {
  const r = rooms.get(c);
  if (!r) return fail(socket, 'A sala não existe mais.');
  if (r.started) return fail(socket, 'A partida já começou.');

  const max = r.mode === 'duo' ? 2 : 4;
  if (r.members.size >= max) {
    return fail(socket, 'A equipe está cheia.');
  }

  const prof = getPlayer(socket.data.playerId);

  r.members.set(socket.id, {
    name: clean(prof?.name || socket.data.name),
    playerId: socket.data.playerId,
    hp: 100,
    kills: 0,
    damage: 0,
    x: 0,
    y: 0,
    z: 0
  });

  socket.join(c);
  socket.data.room = c;

  socket.emit('room-joined', {
    code: c,
    leader: false,
    members: members(r),
    mode: r.mode
  });

  update(c);
}

function safeInventory(v) {
  if (!v || typeof v !== 'object') return null;

  const weapons = Array.isArray(v.weapons)
    ? v.weapons.slice(0, 8).map(w =>
        w && typeof w === 'object'
          ? {
              kind: clean(w.kind, 24),
              mag: Math.max(0, Math.min(500, Number(w.mag) || 0))
            }
          : null
      )
    : [];

  const ammo = {};

  if (v.ammo && typeof v.ammo === 'object') {
    for (const [k, n] of Object.entries(v.ammo).slice(0, 24)) {
      const value = Number(n);
      if (Number.isFinite(value)) {
        ammo[clean(k, 24)] = Math.max(0, Math.min(9999, value));
      }
    }
  }

  return {
    weapons,
    ammo,
    medkits: Math.max(0, Math.min(99, Number(v.medkits) || 0)),
    hasBag: !!v.hasBag,
    slot: Math.max(-1, Math.min(7, Number(v.slot) || 0))
  };
}

io.on('connection', socket => {
  socket.data.room = null;
  socket.data.playerId = null;
  socket.data.lastState = 0;
  socket.data.lastHit = 0;

  socket.on('register-player', data => {
    const id = String(data?.id || '').toUpperCase();

    if (!validId(id)) {
      return socket.emit('social-error', {
        message: 'ID de jogador inválido. Atualize o jogo.'
      });
    }

    const previous = getPlayer(id);

    if (previous && previous.socketId && previous.socketId !== socket.id) {
      const old = io.sockets.sockets.get(previous.socketId);
      if (old) {
        old.emit('session-replaced');
        old.disconnect(true);
      }
    }

    const p = previous || {
      id,
      friends: new Set(),
      incoming: new Map(),
      outgoing: new Set()
    };

    p.name = clean(data?.name);
    p.socketId = socket.id;
    players.set(id, p);

    socket.data.playerId = id;
    socket.data.name = p.name;

    socket.emit('social-init', {
      id,
      name: p.name,
      friends: friendList(p),
      incoming: [...p.incoming].map(([fid, name]) => ({ id: fid, name })),
      outgoing: [...p.outgoing]
    });

    for (const fid of p.friends) {
      const f = getPlayer(fid);
      if (online(f)) socialUpdate(f);
    }
  });

  socket.on('update-player-name', data => {
    const p = getPlayer(socket.data.playerId);
    if (!p) return;

    p.name = clean(data?.name);
    socket.data.name = p.name;
    socialUpdate(p);
  });

  socket.on('send-friend-request', data => {
    const from = getPlayer(socket.data.playerId);
    const toId = String(data?.targetId || '').toUpperCase();
    const to = getPlayer(toId);

    if (!from || !validId(toId)) {
      return socket.emit('social-error', { message: 'Digite um ID válido.' });
    }

    if (toId === from.id) {
      return socket.emit('social-error', {
        message: 'Você não pode adicionar seu próprio ID.'
      });
    }

    if (!to) {
      return socket.emit('social-error', {
        message: 'Esse ID ainda não foi encontrado. Peça para o jogador abrir o jogo e conectar.'
      });
    }

    if (from.friends.has(toId)) {
      return socket.emit('social-error', {
        message: 'Esse jogador já está na sua lista de amigos.'
      });
    }

    if (to.incoming.has(from.id)) {
      return socket.emit('social-error', {
        message: 'Você já enviou um pedido para esse jogador.'
      });
    }

    to.incoming.set(from.id, from.name);
    from.outgoing.add(toId);

    socket.emit('friend-request-sent', { targetId: toId });
    socialUpdate(to);
    socialUpdate(from);

    const ts = io.sockets.sockets.get(to.socketId);
    if (ts) ts.emit('friend-request', {
      id: from.id,
      name: from.name
    });
  });

  socket.on('accept-friend-request', data => {
    const p = getPlayer(socket.data.playerId);
    const fid = String(data?.fromId || '').toUpperCase();
    const f = getPlayer(fid);

    if (!p || !p.incoming.has(fid) || !f) {
      return socket.emit('social-error', {
        message: 'Pedido não encontrado.'
      });
    }

    p.incoming.delete(fid);
    p.friends.add(fid);
    f.outgoing.delete(p.id);
    f.friends.add(p.id);

    socialUpdate(p);
    socialUpdate(f);

    const fs = io.sockets.sockets.get(f.socketId);
    if (fs) fs.emit('friend-request-accepted', {
      id: p.id,
      name: p.name
    });
  });

  socket.on('decline-friend-request', data => {
    const p = getPlayer(socket.data.playerId);
    const fid = String(data?.fromId || '').toUpperCase();
    const f = getPlayer(fid);

    if (!p) return;

    p.incoming.delete(fid);
    if (f) f.outgoing.delete(p.id);

    socialUpdate(p);
    if (f) socialUpdate(f);
  });

  socket.on('remove-friend', data => {
    const p = getPlayer(socket.data.playerId);
    const fid = String(data?.friendId || '').toUpperCase();
    const f = getPlayer(fid);

    if (!p) return;

    p.friends.delete(fid);
    if (f) f.friends.delete(p.id);

    socialUpdate(p);
    if (f) socialUpdate(f);
  });

  socket.on('create-room', data => {
    if (socket.data.room) {
      return fail(socket, 'Saia da equipe atual primeiro.');
    }

    const c = code();
    const prof = getPlayer(socket.data.playerId);

    const r = {
      leader: socket.id,
      mode: data?.mode === 'duo' ? 'duo' : 'squad',
      members: new Map([[
        socket.id,
        {
          name: clean(prof?.name || data?.name),
          playerId: socket.data.playerId,
          hp: 100,
          kills: 0,
          damage: 0,
          x: 0,
          y: 0,
          z: 0
        }
      ]]),
      started: false
    };

    rooms.set(c, r);
    socket.join(c);
    socket.data.room = c;

    socket.emit('room-created', {
      code: c,
      leader: true,
      members: members(r),
      mode: r.mode
    });
  });

  socket.on('join-room', data => {
    if (socket.data.room) {
      return fail(socket, 'Você já está em uma equipe.');
    }

    joinRoom(socket, String(data?.code || '').toUpperCase());
  });

  socket.on('invite-friend-to-party', data => {
    const p = getPlayer(socket.data.playerId);
    const fid = String(data?.friendId || '').toUpperCase();
    const f = getPlayer(fid);
    const r = rooms.get(socket.data.room);

    if (!p || !r) return fail(socket, 'Crie uma equipe antes de convidar.');
    if (!p.friends.has(fid) || !f) {
      return fail(socket, 'Esse jogador não está na sua lista de amigos.');
    }
    if (!online(f)) return fail(socket, 'Seu amigo está offline.');
    if (r.started) return fail(socket, 'A partida já começou.');

    const max = r.mode === 'duo' ? 2 : 4;
    if (r.members.size >= max) return fail(socket, 'A equipe está cheia.');

    const target = io.sockets.sockets.get(f.socketId);

    if (target) {
      target.emit('party-invite', {
        fromId: p.id,
        fromName: p.name,
        code: socket.data.room,
        mode: r.mode
      });
    }

    socket.emit('party-invite-sent', { friendId: fid });
  });

  socket.on('accept-party-invite', data => {
    if (socket.data.room) {
      return fail(socket, 'Saia da equipe atual antes de aceitar outro convite.');
    }

    const c = String(data?.code || '').toUpperCase();
    joinRoom(socket, c);
  });

  socket.on('decline-party-invite', data => {
    const f = getPlayer(String(data?.fromId || '').toUpperCase());

    if (online(f)) {
      io.sockets.sockets.get(f.socketId)?.emit('party-invite-declined', {
        name: getPlayer(socket.data.playerId)?.name || 'Jogador'
      });
    }
  });

  socket.on('leave-room', () => removeFromRoom(socket));

  socket.on('start-match', () => {
    const c = socket.data.room;
    const r = rooms.get(c);

    if (!r) return fail(socket, 'Você não está em uma sala.');
    if (r.leader !== socket.id) {
      return fail(socket, 'Somente o líder pode iniciar.');
    }
    if (r.members.size < 2) {
      return fail(socket, 'Convide pelo menos um amigo para iniciar.');
    }

    r.started = true;
    r.seed = crypto.randomBytes(4).readUInt32BE(0);

    for (const p of r.members.values()) {
      p.hp = 100;
      p.kills = 0;
      p.damage = 0;
    }

    io.to(c).emit('match-start', {
      code: c,
      mode: r.mode,
      seed: r.seed,
      members: members(r)
    });
  });

  socket.on('world-snapshot', data => {
    const c = socket.data.room;
    const r = rooms.get(c);

    if (!r || !r.started || r.leader !== socket.id ||
        !data || typeof data !== 'object') return;

    const safe = {
      t: Date.now(),
      bots: Array.isArray(data.bots) ? data.bots.slice(0, 80) : [],
      items: Array.isArray(data.items) ? data.items.slice(0, 600) : [],
      zone: data.zone || null
    };

    io.to(c).emit('world-snapshot', safe);
  });

  socket.on('world-pickup-request', data => {
    const c = socket.data.room;
    const r = rooms.get(c);

    if (!r || !r.started || !data ||
        typeof data.key !== 'string' || data.key.length > 180) return;

    io.to(r.leader).emit('world-pickup-request', {
      playerId: socket.id,
      key: data.key
    });
  });

  socket.on('player-state', data => {
    const c = socket.data.room;
    const r = rooms.get(c);

    if (!r || !r.started || !r.members.has(socket.id)) return;

    const now = Date.now();
    if (now - socket.data.lastState < 45) return;
    socket.data.lastState = now;

    const p = r.members.get(socket.id);
    const n = v => {
      v = Number(v);
      return Number.isFinite(v)
        ? Math.max(-5000, Math.min(5000, v))
        : 0;
    };

    p.x = n(data?.x);
    p.y = n(data?.y);
    p.z = n(data?.z);
    p.hp = Math.max(0, Math.min(100, Number(data?.hp) || 0));
    p.alive = data?.alive !== false && p.hp > 0;

    const weapon = typeof data?.weapon === 'string'
      ? data.weapon.slice(0, 24)
      : null;

    io.to(c).except(socket.id).emit('player-state', {
      id: socket.id,
      name: p.name,
      x: p.x,
      y: p.y,
      z: p.z,
      yaw: n(data?.yaw),
      pitch: n(data?.pitch),
      vx: n(data?.vx),
      vz: n(data?.vz),
      crouching: !!data?.crouching,
      alive: p.alive,
      hp: p.hp,
      weapon,
      mag: Math.max(0, Math.min(500, Number(data?.mag) || 0)),
      aiming: !!data?.aiming,
      inventory: safeInventory(data?.inventory)
    });
  });

  socket.on('combat-hit', data => {
    const c = socket.data.room;
    const r = rooms.get(c);

    if (!r || !r.started) return;

    const now = Date.now();
    if (now - socket.data.lastHit < 45) return;
    socket.data.lastHit = now;

    const targetId = String(data?.targetId || '');
    const attacker = r.members.get(socket.id);
    const target = r.members.get(targetId);

    if (!attacker || !target || targetId === socket.id || !target.alive) return;

    const dx = attacker.x - target.x;
    const dy = attacker.y - target.y;
    const dz = attacker.z - target.z;

    if (Math.hypot(dx, dy, dz) >
        Math.max(1, Math.min(180, Number(data?.range) || 1)) + 4) return;

    const damage = Math.max(0, Math.min(80, Number(data?.damage) || 0));
    if (!damage) return;

    const dealt = Math.min(target.hp, damage);
    target.hp = Math.max(0, target.hp - dealt);
    target.alive = target.hp > 0;
    attacker.damage = (attacker.damage || 0) + dealt;

    const killed = !target.alive;
    if (killed) attacker.kills = (attacker.kills || 0) + 1;

    io.to(targetId).emit('combat-damage', {
      damage: dealt,
      head: !!data?.head,
      attackerId: socket.id,
      killed
    });

    io.to(c).emit('combat-vitals', {
      id: targetId,
      hp: target.hp,
      alive: target.alive
    });

    socket.emit('combat-confirm', {
      damage: dealt,
      head: !!data?.head,
      killed,
      kills: attacker.kills
    });
  });

  socket.on('disconnect', () => {
    removeFromRoom(socket);

    const p = getPlayer(socket.data.playerId);

    if (p && p.socketId === socket.id) {
      p.socketId = null;

      for (const fid of p.friends) {
        const f = getPlayer(fid);
        if (online(f)) socialUpdate(f);
      }
    }
  });
});

const port = process.env.PORT || 3000;

server.listen(port, '0.0.0.0', () => {
  console.log('Multiplayer server listening on ' + port);
});
