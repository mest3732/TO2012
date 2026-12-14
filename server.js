import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocketServer, WebSocket } from "ws";

const root = path.dirname(fileURLToPath(import.meta.url));
const port = Number(process.env.PORT || 10000);
const rooms = new Map();
const clients = new Map();
const mime = {".html":"text/html; charset=utf-8",".js":"text/javascript; charset=utf-8",".css":"text/css; charset=utf-8",".json":"application/json; charset=utf-8",".png":"image/png",".jpg":"image/jpeg",".webp":"image/webp",".svg":"image/svg+xml"};

const server = http.createServer((req,res) => {
  const pathname = decodeURIComponent(new URL(req.url,"http://localhost").pathname);
  const requested = pathname === "/" ? "/index.html" : pathname;
  const file = path.resolve(root, "." + requested);
  if (!file.startsWith(root + path.sep) && file !== path.join(root,"index.html")) { res.writeHead(403); return res.end("Forbidden"); }
  fs.readFile(file,(err,data) => {
    if (err) { res.writeHead(404,{"content-type":"text/plain; charset=utf-8"}); return res.end("Not found"); }
    res.writeHead(200,{"content-type":mime[path.extname(file)] || "application/octet-stream","cache-control":"no-cache"});
    res.end(data);
  });
});
const wss = new WebSocketServer({server,path:"/multiplayer"});
const clean = value => String(value ?? "").replace(/[<>]/g,"").trim().slice(0,24);
function send(ws,data){ if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(data)); }
function roomSnapshot(room){ return {type:"room",room:room.name,players:[...room.players.values()].map(p=>({id:p.id,name:p.name,x:p.x,z:p.z,rotation:p.rotation,turret:p.turret,tank:p.tank}))}; }
function broadcast(room,data,except){ for(const p of room.players.values()) if(p.ws!==except) send(p.ws,data); }
function leave(ws){ const p=clients.get(ws); if(!p)return; const room=rooms.get(p.room); if(room){room.players.delete(p.id);broadcast(room,{type:"leave",id:p.id});if(!room.players.size)rooms.delete(p.room);else broadcast(room,roomSnapshot(room));} clients.delete(ws); }
wss.on("connection",ws=>{
  ws.on("message",raw=>{
    let msg; try{msg=JSON.parse(raw.toString())}catch{return}
    if(!msg || typeof msg.type!=="string")return;
    if(msg.type==="join"){
      leave(ws);
      const roomName=clean(msg.room || "PUBLIC").toUpperCase().replace(/[^A-Z0-9_-]/g,"").slice(0,16) || "PUBLIC";
      const room=rooms.get(roomName)||{name:roomName,players:new Map()};
      if(room.players.size>=8){send(ws,{type:"error",message:"Комната заполнена (максимум 8 игроков)."});return}
      const id=Math.random().toString(36).slice(2,10);
      const player={id,ws,room:roomName,name:clean(msg.name)||"Танк",x:0,z:0,rotation:0,turret:0,tank:0};
      room.players.set(id,player);rooms.set(roomName,room);clients.set(ws,player);
      send(ws,{type:"joined",id,room:roomName});
      send(ws,roomSnapshot(room));
      broadcast(room,{type:"enter",player:{id,name:player.name,x:0,z:0,rotation:0,turret:0,tank:0}},ws);
      return;
    }
    const p=clients.get(ws); if(!p)return; const room=rooms.get(p.room); if(!room)return;
    if(msg.type==="state"){
      p.x=Number.isFinite(msg.x)?Math.max(-48,Math.min(48,msg.x)):p.x;
      p.z=Number.isFinite(msg.z)?Math.max(-48,Math.min(48,msg.z)):p.z;
      p.rotation=Number.isFinite(msg.rotation)?msg.rotation:p.rotation;
      p.turret=Number.isFinite(msg.turret)?msg.turret:p.turret;
      p.tank=Number.isInteger(msg.tank)?Math.max(0,Math.min(2,msg.tank)):p.tank;
      broadcast(room,{type:"state",player:{id:p.id,x:p.x,z:p.z,rotation:p.rotation,turret:p.turret,tank:p.tank}},ws);
    } else if(msg.type==="chat"){
      const text=String(msg.text||"").replace(/[<>]/g,"").trim().slice(0,160);
      if(text)broadcast(room,{type:"chat",name:p.name,text});
    }
  });
  ws.on("close",()=>leave(ws));
  ws.on("error",()=>leave(ws));
});
server.listen(port,"0.0.0.0",()=>console.log("TO2012 multiplayer server listening on "+port));
