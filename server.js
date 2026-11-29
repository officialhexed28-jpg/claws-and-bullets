// CLAWS & BULLETS - relay server (WebSocket)  v3 (low latency)
//
// Hindi nito pinapatakbo ang laro. Ipinapasa lang nito ang bawat mensahe
// sa ibang players na nasa parehong room (ang host pa rin ang may hawak ng zombies).
//
// MAHALAGA: i-deploy ito sa Render region na SINGAPORE (hindi Oregon).
//           Oregon -> Pilipinas = ~150-200 ms dahil sa layo. Singapore = mas mababa.
//
// Protocol (text):
//   unang mensahe ng client:  "join|ROOMCODE|uid"
//   "ping|oras"               -> sasagot ng "pong|oras" sa nagpadala lang (pang-sukat ng ms)
//   lahat ng sumunod:         kahit ano -> ipapasa sa ibang players sa room (hindi sa nagpadala)
//
// Mga pagbabago para sa ping:
//   - TCP_NODELAY: maliliit na packet ay ipinapadala agad (walang 40 ms na hintay ng Nagle).
//   - Walang compression (perMessageDeflate off): mas mabilis para sa maliliit na mensahe.
//   - Ipinapasa ang orihinal na data nang hindi na kino-convert (mas konting trabaho ng CPU).
//   - Kapag punô ang buffer ng isang player (mabagal ang net niya), nilalaktawan ang lumang
//     state/snapshot para hindi lumaki ang delay niya.
//
// Run:  npm install  ->  npm start

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;            // pareho sa Lobby
const MAX_MSG_BYTES = 64 * 1024;  // proteksyon laban sa sobrang laking mensahe
const SLOW_BUFFER = 64 * 1024;    // kung ganito na karami ang naka-pila sa isang player, laktawan ang p| at z|

// code -> Set ng mga socket
const rooms = new Map();

// HTTP server: para sa health check ng hosting (Render, Railway, atbp.) at Net.wakeServer()
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Claws & Bullets server OK v3 (low latency)  |  rooms: ' + rooms.size + '\n');
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_MSG_BYTES,
  perMessageDeflate: false,       // walang compression = walang dagdag na delay
});

function leave(ws) {
  if (!ws.code) return;
  const room = rooms.get(ws.code);
  if (room) {
    room.delete(ws);
    if (room.size === 0) rooms.delete(ws.code);
  }
  ws.code = null;
}

// mabilis na pag-check ng simula ng mensahe nang hindi kino-convert ang buong data
function startsWith(buf, text) {
  if (buf.length < text.length) return false;
  for (let i = 0; i < text.length; i++) {
    if (buf[i] !== text.charCodeAt(i)) return false;
  }
  return true;
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.code = null;
  ws.uid = null;

  // ipadala agad ang maliliit na packet (patayin ang Nagle)
  if (req && req.socket) req.socket.setNoDelay(true);

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;

    // ping: isauli agad sa nagpadala (para masukat ang ms)
    if (startsWith(data, 'ping|')) {
      ws.send('pong|' + data.toString('latin1', 5));
      return;
    }

    // pagsali sa room
    if (startsWith(data, 'join|')) {
      const parts = data.toString().split('|');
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

    // ibang mensahe: ipasa sa ibang players sa room (yung orihinal na data, walang conversion)
    if (!ws.code) return;
    const room = rooms.get(ws.code);
    if (!room) return;
    const droppable = startsWith(data, 'p|') || startsWith(data, 'z|');   // posisyon / zombies
    for (const peer of room) {
      if (peer === ws || peer.readyState !== 1) continue;
      if (droppable && peer.bufferedAmount > SLOW_BUFFER) continue;          // mabagal siya: huwag dagdagan ang pila
      peer.send(data, { binary: false });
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
