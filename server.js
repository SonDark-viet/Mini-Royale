const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,rooms={};
const send=(s,d)=>{try{s.send(d)}catch(e){}};
const srv=http.createServer((q,r)=>{
  const u=q.url.split('?')[0].replace(/\.\./g,''),f=path.join(__dirname,'public',u==='/'?'index.html':u);
  fs.readFile(f,(e,d)=>{if(e){r.writeHead(404);r.end('404');return}
    r.writeHead(200,{'Content-Type':f.endsWith('.html')?'text/html; charset=utf-8':'application/octet-stream'});r.end(d)})});
const wss=new WebSocketServer({server:srv});
const newCode=()=>{let c;do{c=Array.from({length:4},()=>'ABCDEFGHJKLMNPQRSTUVWXYZ'[Math.random()*24|0]).join('')}while(rooms[c]);return c};
wss.on('connection',ws=>{
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(m.t==='host'){const c=newCode();rooms[c]={host:ws,g:{},n:0,lock:false};ws.room=c;ws.role='h';send(ws,JSON.stringify({t:'room',code:c}));return}
    if(m.t==='join'){
      const r=rooms[m.code];
      if(!r||r.lock||Object.keys(r.g).length>=3){send(ws,JSON.stringify({t:'err',s:!r?'Không có phòng này':r.lock?'Phòng đã bắt đầu':'Phòng đã đủ người'}));return}
      const id=++r.n;r.g[id]=ws;ws.room=m.code;ws.role='g';ws.gid=id;
      send(ws,JSON.stringify({t:'joined',id}));send(r.host,JSON.stringify({t:'peer',id,join:1}));return}
    const r=rooms[ws.room];if(!r)return;
    if(ws.role==='h'){
      if(m.t==='lock')r.lock=true;
      else if(m.to)r.g[m.to]&&send(r.g[m.to],raw.toString());
      else for(const k in r.g)send(r.g[k],raw.toString());
    }else{m.from=ws.gid;send(r.host,JSON.stringify(m))}
  });
  ws.on('close',()=>{
    const r=rooms[ws.room];if(!r)return;
    if(ws.role==='h'){for(const k in r.g)send(r.g[k],JSON.stringify({t:'end'}));delete rooms[ws.room]}
    else{delete r.g[ws.gid];send(r.host,JSON.stringify({t:'peer',id:ws.gid,left:1}))}
  });
});
setInterval(()=>wss.clients.forEach(c=>{try{c.ping()}catch(e){}}),25000);
srv.listen(PORT,()=>console.log('Mini Royale chạy ở cổng '+PORT));
