// notes-sync relay: VLESS-over-WebSocket entry that dials out through a
// URnetwork HTTPS hosted proxy. Written for james, 2026-12-23.
//
// Env:
//   PORT          listen port (platform assigned, default 3000)
//   VLESS_UUID    uuid clients must present
//   WS_PATH       websocket path, default /ws-us
//   UR_API_KEY    URnetwork long-lived API key (urn_...). The relay polls
//                 /network/proxies and uses the first hosted proxy, so a
//                 re-screened exit is picked up without redeploying.
//   UPSTREAM_HOST / UPSTREAM_PORT  optional static upstream override (tests)

const http = require("http");
const tls = require("tls");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const VLESS_UUID = (process.env.VLESS_UUID || "").toLowerCase();
const WS_PATH = process.env.WS_PATH || "/ws-us";
const UR_API_KEY = process.env.UR_API_KEY || "";

let upstream = null;
if (process.env.UPSTREAM_HOST) {
  upstream = {
    host: process.env.UPSTREAM_HOST,
    port: Number(process.env.UPSTREAM_PORT || 443),
    plain: process.env.UPSTREAM_PLAIN === "1",
  };
}

async function refreshUpstream() {
  if (!UR_API_KEY) return;
  try {
    const res = await fetch("https://api.bringyour.com/network/proxies", {
      headers: { Authorization: `Bearer ${UR_API_KEY}` },
    });
    if (!res.ok) throw new Error(`api ${res.status}`);
    const data = await res.json();
    const clients = data.clients || [];
    for (const c of clients) {
      const url = c.proxy_client && c.proxy_client.https_proxy_url;
      if (url) {
        const u = new URL(url);
        upstream = { host: u.hostname, port: Number(u.port || 443), plain: false };
        console.log("upstream updated");
        return;
      }
    }
    console.log("no hosted proxy found");
  } catch (e) {
    console.log("upstream refresh failed:", e.message);
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end("<!doctype html><title>notes-sync</title><p>notes-sync is running.</p>");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const { pathname } = new URL(req.url, "http://localhost");
  if (pathname !== WS_PATH) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
});

function uuidToBytes(uuid) {
  return Buffer.from(uuid.replace(/-/g, ""), "hex");
}

wss.on("connection", (ws) => {
  let stage = "header";
  let buffer = Buffer.alloc(0);
  let remote = null;
  const queued = [];

  const fail = () => {
    try { ws.close(); } catch {}
    if (remote) remote.destroy();
  };

  ws.on("message", (data) => {
    if (stage === "pipe") {
      if (remote && remote.writable) remote.write(data);
      return;
    }
    if (stage === "dialing") {
      queued.push(Buffer.from(data));
      return;
    }
    buffer = Buffer.concat([buffer, data]);
    // VLESS header: version(1) uuid(16) addonLen(1) addon command(1)
    // port(2) addrType(1) addr
    if (buffer.length < 18) return;
    const version = buffer[0];
    const uuid = buffer.subarray(1, 17);
    if (!uuid.equals(uuidToBytes(VLESS_UUID))) return fail();
    const addonLen = buffer[17];
    const cmdOff = 18 + addonLen;
    if (buffer.length < cmdOff + 4) return;
    const command = buffer[cmdOff];
    if (command !== 1) return fail(); // TCP only
    const port = buffer.readUInt16BE(cmdOff + 1);
    const addrType = buffer[cmdOff + 3];
    let off = cmdOff + 4;
    let host;
    if (addrType === 1) {
      if (buffer.length < off + 4) return;
      host = [...buffer.subarray(off, off + 4)].join(".");
      off += 4;
    } else if (addrType === 2) {
      if (buffer.length < off + 1) return;
      const len = buffer[off];
      if (buffer.length < off + 1 + len) return;
      host = buffer.subarray(off + 1, off + 1 + len).toString();
      off += 1 + len;
    } else if (addrType === 3) {
      if (buffer.length < off + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buffer.readUInt16BE(off + i).toString(16));
      host = parts.join(":");
      off += 16;
    } else {
      return fail();
    }
    const payload = buffer.subarray(off);
    stage = "dialing";
    dial(host, port, version, payload);
  });

  function dial(host, port, version, payload) {
    if (!upstream) return fail();
    const onConnect = () => {
      const target = host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
      remote.write(`CONNECT ${target} HTTP/1.1\r\nHost: ${target}\r\n\r\n`);
      let resp = Buffer.alloc(0);
      const onData = (chunk) => {
        resp = Buffer.concat([resp, chunk]);
        const idx = resp.indexOf("\r\n\r\n");
        if (idx === -1) return;
        remote.removeListener("data", onData);
        const statusLine = resp.subarray(0, resp.indexOf("\r\n")).toString();
        if (!statusLine.includes(" 200")) return fail();
        stage = "pipe";
        ws.send(Buffer.from([version, 0]));
        const rest = resp.subarray(idx + 4);
        if (rest.length) ws.send(rest);
        if (payload.length) remote.write(payload);
        for (const chunk of queued) remote.write(chunk);
        queued.length = 0;
        remote.on("data", (d) => { if (ws.readyState === ws.OPEN) ws.send(d); });
      };
      remote.on("data", onData);
    };
    if (upstream.plain) {
      const net = require("net");
      remote = net.connect(upstream.port, upstream.host, onConnect);
    } else {
      remote = tls.connect(
        { host: upstream.host, port: upstream.port, servername: upstream.host },
        onConnect
      );
    }
    remote.on("error", fail);
    remote.on("close", () => { try { ws.close(); } catch {} });
  }

  ws.on("close", () => { if (remote) remote.destroy(); });
  ws.on("error", fail);
});

server.listen(PORT, async () => {
  console.log(`listening on ${PORT}`);
  await refreshUpstream();
  setInterval(refreshUpstream, 5 * 60 * 1000);
});
