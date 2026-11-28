// CLAWS & BULLETS - relay server (WebSocket)
//
// Hindi nito pinapatakbo ang laro. Ipinapasa lang nito ang bawat mensahe
// sa ibang players na nasa parehong room (ang host pa rin ang may hawak ng zombies).
//
// Protocol (text):
//   unang mensahe ng client:  "join|ROOMCODE|uid"
//   "ping|oras"               -> sasagot ng "pong|oras" sa nagpadala lang (pang-sukat ng ms)
//   lahat ng sumunod:         kahit ano -> ipapasa sa ibang players sa room (hindi sa nagpadala)
//
// Run:  npm install  ->  npm start

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;          // pareho sa Lobby
const MAX_MSG_BYTES = 64 * 1024; // proteksyon laban sa sobrang laking mensahe

// code -> Set ng mga socket
const rooms = new Map();

// HTTP server: para sa health check ng hosting (Render, Railway, atbp.)
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Claws & Bullets server OK v2 (ping)  |  rooms: ' + rooms.size + '\n');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG_BYTES });

function leave(ws) {
  if (!ws.code) return;
  const room = rooms.get(ws.code);
  if (room) {
    room.delete(ws);
    if (room.size === 0) rooms.delete(ws.code);
  }
  ws.code = null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.code = null;
  ws.uid = null;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data) => {
    const msg = data.toString();

    // ping: isauli agad sa nagpadala (para masukat ang ms)
    if (msg.startsWith('ping|')) {
      ws.send('pong|' + msg.slice(5));
      return;
    }

    // pagsali sa room
    if (msg.startsWith('join|')) {
      const parts = msg.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      if (!/^[A-Z0-9]{3,8}$/.test(code)) return;
      leave(ws);
      let room = rooms.get(code);
      if (!room) { room = new Set(); rooms.set(code, room); }
      if (room.size >= MAX_PLAYERS) { ws.send('full'); return; }
      ws.code = code;
      ws.uid = parts[2] || '';
      room.add(ws);
      ws.send('joined|' + code);
      return;
    }

    // ibang mensahe: ipasa sa ibang players sa room
    if (!ws.code) return;
    const room = rooms.get(ws.code);
    if (!room) return;
    for (const peer of room) {
      if (peer !== ws && peer.readyState === 1) peer.send(msg);
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

// Heartbeat: tanggalin ang mga patay na koneksyon (at huwag hayaang matulog ang koneksyon sa hosting)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log('Claws & Bullets server listening on port ' + PORT));
