const http=require("http"),fs=require("fs"),path=require("path"),{WebSocketServer}=require("ws");
const PORT=process.env.PORT||3000,DIR=path.join(__dirname,"public");
const T={".html":"text/html; charset=utf-8",".js":"text/javascript",".json":"application/json",".svg":"image/svg+xml"};
const srv=http.createServer((q,r)=>{
  let u=decodeURIComponent(q.url.split("?")[0]);if(u==="/")u="/index.html";
  const f=path.join(DIR,path.normalize(u));
  if(!f.startsWith(DIR)||!fs.existsSync(f)||fs.statSync(f).isDirectory()){r.writeHead(404);return r.end("Not found")}
  r.writeHead(200,{"Content-Type":T[path.extname(f)]||"application/octet-stream"});fs.createReadStream(f).pipe(r);
});
const wss=new WebSocketServer({server:srv,path:"/ws",maxPayload:64*1024});
const rooms=new Map();
const count=s=>{const m=JSON.stringify({n:s.size});s.forEach(c=>c.readyState===1&&c.send(m))};
wss.on("connection",(ws,req)=>{
  const name=(new URL(req.url,"http://x").searchParams.get("room")||"main").slice(0,40);
  const set=rooms.get(name)||rooms.set(name,new Set()).get(name);
  if(set.size>=8){ws.close();return}
  set.add(ws);count(set);
  ws.on("message",d=>{
    let m;try{m=JSON.parse(d)}catch(e){return}
    if(typeof m.t!=="string")return;
    const out=JSON.stringify({t:m.t,d:m.d});
    set.forEach(c=>c.readyState===1&&c.send(out));
  });
  ws.on("close",()=>{set.delete(ws);set.size?count(set):rooms.delete(name)});
});
srv.listen(PORT,()=>console.log("Running on http://localhost:"+PORT));
