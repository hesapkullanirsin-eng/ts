// 3D Kamera Macera sunucusu: oyun sayfasını verir, /ws üzerinden iki cihazı eşleştirir
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PAGE = ['index.html', 'index_3.html']
  .map(f => path.join(__dirname, f))
  .find(f => fs.existsSync(f));

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/ping') {
    res.writeHead(200, { 'content-type': 'text/plain', 'cache-control': 'no-store' });
    return res.end('kbs-ok');
  }
  if ((url === '/' || url === '/index.html') && PAGE) {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    return fs.createReadStream(PAGE).pipe(res);
  }
  res.writeHead(404);
  res.end('Bulunamadi');
});

const rooms = new Map(); // kod -> { host, guest }
const send = (ws, msg) => {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
};

function leave(ws) {
  const room = rooms.get(ws.code);
  if (!room) return;
  if (room.host === ws) {
    send(room.guest, { t: 'bye' });
    if (room.guest) room.guest.code = null;
    rooms.delete(ws.code);
  } else if (room.guest === ws) {
    room.guest = null;
    send(room.host, { t: 'bye' });
  }
  ws.code = null;
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 256 * 1024 });

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', data => {
    let m;
    try { m = JSON.parse(data); } catch (e) { return; }
    if (!m) return;

    if (m.t === 'host' && typeof m.code === 'string') {
      leave(ws);
      if (rooms.has(m.code)) return send(ws, { t: 'err', e: 'unavailable-id' });
      rooms.set(m.code, { host: ws, guest: null });
      ws.code = m.code;
      send(ws, { t: 'hosted' });
    } else if (m.t === 'join' && typeof m.code === 'string') {
      leave(ws);
      const room = rooms.get(m.code);
      if (!room) return send(ws, { t: 'err', e: 'peer-unavailable' });
      if (room.guest) return send(ws, { t: 'err', e: 'full' });
      room.guest = ws;
      ws.code = m.code;
      send(room.host, { t: 'joined' });
      send(ws, { t: 'joined' });
    } else if (m.t === 'd') {
      const room = rooms.get(ws.code);
      if (room) send(room.host === ws ? room.guest : room.host, { t: 'd', d: m.d });
    }
  });
});

// Kopmuş bağlantıları temizle
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(process.env.PORT || 3000, () => console.log('Sunucu hazir'));
