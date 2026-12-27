// Cycle Race multiplayer server. No dependencies:  node server.js   (PORT env optional)
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8080,MAX=6,LAPS=2,MAXSPEED=17,WAIT=+process.env.WAIT||12000;
const LEN=[0,1,2].map(()=>300); // lower bound of lap length, used to reject impossible finish times
const rooms=new Map();
const server=http.createServer((q,r)=>{if(q.url==='/health'){r.end('ok');return}
 fs.readFile(path.join(__dirname,'index.html'),(e,d)=>{if(e){r.writeHead(404);r.end('index.html missing');return}r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});r.end(d)})});
function frame(data,op=1){const b=Buffer.from(data),n=b.length;const h=n<126?Buffer.from([128|op,n]):Buffer.from([128|op,126,n>>8,n&255]);return Buffer.concat([h,b])}
const send=(p,o)=>{if(!p.sock.destroyed)p.sock.write(frame(JSON.stringify(o)))};
const cast=(room,o,except)=>room.players.forEach(p=>p!==except&&send(p,o));
const info=room=>room.players.forEach(p=>send(p,{t:'room',code:room.code,priv:room.priv,phase:room.phase,you:p.id,host:room.players[0].id,track:room.track,players:room.players.map(x=>({id:x.id,name:x.name,color:x.color,ready:x.ready}))}));
let nextId=1;
function newRoom(priv){let code;do code=crypto.randomBytes(3).toString('hex').toUpperCase();while(rooms.has(code));const room={code,priv,players:[],phase:'lobby',track:crypto.randomInt(3),timer:null,end:null};rooms.set(code,room);return room}
function stopCount(room){if(room.timer){clearTimeout(room.timer);room.timer=null;cast(room,{t:'count',in:0})}}
function start(room){clearTimeout(room.timer);room.timer=null;const racers=room.players.filter(p=>p.ready);if(racers.length<2){info(room);return}
 room.phase='race';room.t0=Date.now()+4000;room.res=[];racers.forEach(p=>{p.racing=true;p.done=false});
 racers.forEach(p=>send(p,{t:'go',in:4000,track:room.track,ids:racers.map(x=>x.id)}));info(room)}
function check(room){if(room.phase!=='lobby')return;const n=room.players.filter(p=>p.ready).length;
 if(n<2)return stopCount(room);if(!room.priv){if(n>=MAX)return start(room);if(!room.timer){room.timer=setTimeout(()=>start(room),WAIT);cast(room,{t:'count',in:WAIT})}}}
function finishRace(room){clearTimeout(room.end);room.end=null;const list=room.res.slice();room.players.filter(p=>p.racing&&!p.done).forEach(p=>list.push({id:p.id,name:p.name,time:null}));
 room.players.forEach(p=>{if(p.racing){send(p,{t:'res',list});p.racing=false;p.ready=false}});room.phase='lobby';room.track=(room.track+1)%3;info(room)}
function maybeEnd(room){if(room.phase==='race'&&!room.players.some(p=>p.racing&&!p.done))finishRace(room)}
function leave(p){const room=p.room;if(!room)return;p.room=null;room.players=room.players.filter(x=>x!==p);cast(room,{t:'left',id:p.id});
 if(!room.players.length){clearTimeout(room.timer);clearTimeout(room.end);rooms.delete(room.code);return}maybeEnd(room);info(room);check(room)}
function join(p,m){leave(p);p.name=String(m.name||'Rider').replace(/[^\p{L}\p{N} _-]/gu,'').slice(0,14)||'Rider';p.color=Math.max(0,Math.min(5,m.color|0));
 let room;if(m.create)room=newRoom(true);else if(m.room){room=rooms.get(String(m.room).toUpperCase());if(!room)return send(p,{t:'err',m:'Room not found'});if(room.players.length>=MAX)return send(p,{t:'err',m:'Room is full'})}
 else room=[...rooms.values()].find(r=>!r.priv&&r.phase==='lobby'&&r.players.length<MAX)||newRoom(false);
 const used=room.players.map(x=>x.color);while(used.includes(p.color))p.color=(p.color+1)%6;p.room=room;p.ready=true;p.racing=false;room.players.push(p);info(room);check(room)}
function handle(p,m){const room=p.room;if(m.t==='join')return join(p,m);if(!room)return;
 if(m.t==='leave')leave(p);
 else if(m.t==='ready'){p.ready=true;info(room);check(room)}
 else if(m.t==='start'){if(room.priv&&room.players[0]===p&&room.phase==='lobby')start(room)}
 else if(m.t==='p'&&p.racing){if([m.s,m.l,m.v].every(Number.isFinite))cast(room,{t:'p',id:p.id,s:m.s,l:m.l,v:m.v},p)}
 else if(m.t==='fin'&&p.racing&&!p.done){const time=(Date.now()-room.t0)/1000;if(time<LEN[room.track]*LAPS/MAXSPEED)return;p.done=true;room.res.push({id:p.id,name:p.name,time});
  if(!room.end)room.end=setTimeout(()=>finishRace(room),30000);maybeEnd(room)}}
server.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 sock.setNoDelay(true);const p={id:nextId++,sock,room:null,alive:true,count:0};let buf=Buffer.alloc(0);
 const kill=()=>{clearInterval(beat);leave(p);sock.destroy()};
 const beat=setInterval(()=>{if(!p.alive)return kill();p.alive=false;sock.write(frame('',9))},15000),rate=setInterval(()=>p.count=0,1000);
 sock.on('close',()=>{clearInterval(beat);clearInterval(rate);leave(p)});sock.on('error',kill);
 sock.on('data',d=>{buf=Buffer.concat([buf,d]);if(buf.length>8192)return kill();
  while(buf.length>=6){const op=buf[0]&15;let n=buf[1]&127,o=2;if(!(buf[1]&128)||n===127)return kill();if(n===126){n=buf.readUInt16BE(2);o=4}if(n>1024)return kill();if(buf.length<o+4+n)return;
   const mask=buf.subarray(o,o+4),body=Buffer.from(buf.subarray(o+4,o+4+n));for(let i=0;i<n;i++)body[i]^=mask[i&3];buf=buf.subarray(o+4+n);p.alive=true;
   if(op===8)return kill();if(op===1){if(++p.count>60)return kill();try{const m=JSON.parse(body);if(m&&typeof m==='object')handle(p,m)}catch(e){}}}})});
server.listen(PORT,()=>console.log('Cycle race server on http://localhost:'+PORT));
