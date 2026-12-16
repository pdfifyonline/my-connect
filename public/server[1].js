const http = require("http"),
  fs = require("fs"),
  path = require("path"),
  https = require("https"),
  { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const DIR = path.join(__dirname, "public");
const T = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".css": "text/css; charset=utf-8",
  ".png": "image/png"
};

function fetchCloudflareTurn(tokenId, apiToken) {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify({ ttl: 86400 });
    const req = https.request(
      {
        hostname: "rtc.live.cloudflare.com",
        path: `/v1/turn/keys/${encodeURIComponent(tokenId)}/credentials/generate`,
        method: "POST",
        headers: {
          Authorization: `Bearer ${apiToken}`,
          "Content-Type": "application/json",
          "Content-Length": Buffer.byteLength(payload)
        }
      },
      (res) => {
        let body = "";
        res.on("data", (chunk) => (body += chunk));
        res.on("end", () => {
          if (res.statusCode < 200 || res.statusCode >= 300) {
            return reject(new Error(`Cloudflare TURN error ${res.statusCode}: ${body}`));
          }
          try {
            const parsed = JSON.parse(body);
            resolve(parsed.iceServers || parsed);
          } catch (e) {
            reject(e);
          }
        });
      }
    );
    req.on("error", reject);
    req.setTimeout(8000, () => req.destroy(new Error("TURN request timeout")));
    req.write(payload);
    req.end();
  });
}

const srv = http.createServer(async (q, r) => {
  const cleanUrl = (q.url || "/").split("?")[0];

  if (cleanUrl === "/api/turn") {
    const fallbackServers = [{ urls: "stun:stun.l.google.com:19302" }];
    if (process.env.TURN_URLS && process.env.TURN_USERNAME && process.env.TURN_CREDENTIAL) {
      fallbackServers.push({
        urls: process.env.TURN_URLS.split(",").map((s) => s.trim()).filter(Boolean),
        username: process.env.TURN_USERNAME,
        credential: process.env.TURN_CREDENTIAL
      });
    }

    const tokenId = process.env.CF_TURN_TOKEN_ID;
    const apiToken = process.env.CF_TURN_API_TOKEN;

    if (tokenId && apiToken) {
      try {
        const cfIce = await fetchCloudflareTurn(tokenId, apiToken);
        const list = Array.isArray(cfIce) ? cfIce : [cfIce];
        r.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
        return r.end(JSON.stringify({ iceServers: [...fallbackServers, ...list], turnEnabled: true }));
      } catch (err) {
        console.error("TURN generation failed:", err.message);
      }
    }

    r.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    return r.end(JSON.stringify({ iceServers: fallbackServers, turnEnabled: false }));
  }

  let u = decodeURIComponent(cleanUrl);
  if (u === "/") u = "/index.html";
  const f = path.join(DIR, path.normalize(u));
  if (!f.startsWith(DIR) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) {
    r.writeHead(404);
    return r.end("Not found");
  }
  r.writeHead(200, { "Content-Type": T[path.extname(f)] || "application/octet-stream" });
  fs.createReadStream(f).pipe(r);
});

const wss = new WebSocketServer({ server: srv, path: "/ws", maxPayload: 64 * 1024 });
const rooms = new Map();
const count = (s) => {
  const m = JSON.stringify({ n: s.size });
  s.forEach((c) => c.readyState === 1 && c.send(m));
};

wss.on("connection", (ws, req) => {
  const name = (new URL(req.url, "http://x").searchParams.get("room") || "main").slice(0, 40);
  const set = rooms.get(name) || rooms.set(name, new Set()).get(name);
  if (set.size >= 8) {
    ws.close();
    return;
  }
  set.add(ws);
  count(set);

  ws.on("message", (d) => {
    let m;
    try {
      m = JSON.parse(d);
    } catch (e) {
      return;
    }
    if (typeof m.t !== "string") return;
    const out = JSON.stringify({ t: m.t, d: m.d });
    set.forEach((c) => c.readyState === 1 && c.send(out));
  });

  ws.on("close", () => {
    set.delete(ws);
    set.size ? count(set) : rooms.delete(name);
  });
});

srv.listen(PORT, () => console.log("Running on http://localhost:" + PORT));
