const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*', methods: ['GET','POST'] } });
const rooms = new Map();
app.get('/', (_,res)=>res.json({name:'Low Poly Fire Multiplayer Server',status:'online',rooms:rooms.size}));
function code(){let s;do{s=crypto.randomBytes(3).toString('hex').toUpperCase()}while(rooms.has(s));return s;}
function members(r){return [...r.members.entries()].map(([id,p])=>({id,name:p.name,leader:id===r.leader}));}
function update(c){const r=rooms.get(c);if(!r)return;io.to(c).emit('room-update',{code:c,members:members(r),leader:r.leader,mode:r.mode});}
function fail(s,msg){s.emit('party-error',{message:msg});}
function clamp(v,min,max){v=Number(v);return Number.isFinite(v)?Math.max(min,Math.min(max,v)):min;}
io.on('connection',socket=>{
 socket.data.room=null; socket.data.lastState=0; socket.data.lastHit=0;
 socket.on('create-room',data=>{if(socket.data.room)return fail(socket,'Saia da equipe atual primeiro.');const c=code();const r={leader:socket.id,mode:data?.mode==='duo'?'duo':'squad',members:new Map([[socket.id,{name:String(data?.name||'Jogador').slice(0,20),hp:100,kills:0,damage:0,x:0,y:0,z:0}] ]),started:false};rooms.set(c,r);socket.join(c);socket.data.room=c;socket.emit('room-created',{code:c,leader:true,members:members(r),mode:r.mode});});
 socket.on('join-room',data=>{if(socket.data.room)return fail(socket,'Você já está em uma equipe.');const c=String(data?.code||'').toUpperCase();const r=rooms.get(c);if(!r)return fail(socket,'Código de sala inválido.');if(r.started)return fail(socket,'A partida já começou.');const max=r.mode==='duo'?2:4;if(r.members.size>=max)return fail(socket,'A equipe está cheia.');r.members.set(socket.id,{name:String(data?.name||'Jogador').slice(0,20),hp:100,kills:0,damage:0,x:0,y:0,z:0});socket.join(c);socket.data.room=c;socket.emit('room-joined',{code:c,leader:false,members:members(r),mode:r.mode});update(c);});
 socket.on('leave-room',()=>leave(socket));
 socket.on('start-match',()=>{const c=socket.data.room,r=rooms.get(c);if(!r)return fail(socket,'Você não está em uma sala.');if(r.leader!==socket.id)return fail(socket,'Somente o líder pode iniciar.');if(r.members.size<2)return fail(socket,'Convide pelo menos um amigo para iniciar.');r.started=true;r.seed=crypto.randomBytes(4).readUInt32BE(0);for(const p of r.members.values()){p.hp=100;p.kills=0;p.damage=0;}io.to(c).emit('match-start',{code:c,mode:r.mode,seed:r.seed,members:members(r)});});
 socket.on('player-state',data=>{const c=socket.data.room,r=rooms.get(c);if(!r||!r.started||!r.members.has(socket.id))return;const now=Date.now();if(now-socket.data.lastState<45)return;socket.data.lastState=now;const p=r.members.get(socket.id);const n=v=>clamp(v,-5000,5000);p.x=n(data?.x);p.y=n(data?.y);p.z=n(data?.z);p.hp=clamp(data?.hp,0,100);p.alive=data?.alive!==false&&p.hp>0;p.name=String(data?.name||p.name).slice(0,20);const weapon=typeof data?.weapon==='string'?data.weapon.slice(0,24):null;io.to(c).except(socket.id).emit('player-state',{id:socket.id,name:p.name,x:p.x,y:p.y,z:p.z,yaw:n(data?.yaw),pitch:n(data?.pitch),vx:n(data?.vx),vz:n(data?.vz),crouching:!!data?.crouching,alive:p.alive,hp:p.hp,weapon,mag:clamp(data?.mag,0,500),aiming:!!data?.aiming});});
 socket.on('combat-hit',data=>{const c=socket.data.room,r=rooms.get(c);if(!r||!r.started)return;const now=Date.now();if(now-socket.data.lastHit<45)return;socket.data.lastHit=now;const targetId=String(data?.targetId||'');const attacker=r.members.get(socket.id),target=r.members.get(targetId);if(!attacker||!target||targetId===socket.id||!target.alive)return;const dx=attacker.x-target.x,dy=(attacker.y||0)-(target.y||0),dz=attacker.z-target.z;const distance=Math.hypot(dx,dy,dz);const maxRange=clamp(data?.range,1,180);if(distance>maxRange+(maxRange<=3?0.8:4))return;const damage=clamp(data?.damage,0,80);if(damage<=0)return;const dealt=Math.min(target.hp,damage);target.hp=Math.max(0,target.hp-dealt);target.alive=target.hp>0;attacker.damage+=dealt;const killed=!target.alive;if(killed)attacker.kills++;io.to(targetId).emit('combat-damage',{damage:dealt,head:!!data?.head,attackerId:socket.id,killed});io.to(c).emit('combat-vitals',{id:targetId,hp:target.hp,alive:target.alive});socket.emit('combat-confirm',{damage:dealt,head:!!data?.head,killed,kills:attacker.kills});});
 socket.on('disconnect',()=>leave(socket));
});
function leave(s){const c=s.data.room;if(!c)return;const r=rooms.get(c);s.data.room=null;if(!r)return;r.members.delete(s.id);s.to(c).emit('player-left',{id:s.id});s.leave(c);if(!r.members.size){rooms.delete(c);return;}if(r.leader===s.id)r.leader=r.members.keys().next().value;update(c);}
const port=process.env.PORT||3000;server.listen(port,'0.0.0.0',()=>console.log('Multiplayer server listening on '+port));
