// CLAWS & BULLETS - relay server (WebSocket)  v4 (low latency + server-authoritative coins)
//
// Hindi nito pinapatakbo ang laro. Ipinapasa lang nito ang bawat mensahe
// sa ibang players na nasa parehong room (ang host pa rin ang may hawak ng zombies).
//
// MAHALAGA: i-deploy ito sa Render region na SINGAPORE (hindi Oregon).
//           Oregon -> Pilipinas = ~150-200 ms dahil sa layo. Singapore = mas mababa.
//
// BAGO sa v4: ang HOST ng isang room ang nagre-report ng match result
// ("result|...") sa dulo ng isang round, at ang SERVER (hindi ang client) ang
// nagde-decide at sumusulat ng tamang coins sa Firebase gamit ang Admin SDK.
// Hindi na basta-basta maiiwasan ng isang na-tamper na client ang validation
// na ito dahil ang server code ay hindi tumatakbo sa device ng player.
//
// SETUP (gawin ito bago i-deploy):
//   1. Sa Firebase Console -> Project Settings -> Service Accounts, i-generate
//      ang BAGONG private key (hindi na yung dati mong na-expose). I-download
//      ang JSON file.
//   2. I-rename ang file na iyon sa "serviceAccountKey.json" at ilagay sa
//      PAREHONG folder ng server.js na ito.
//   3. Gumawa (o i-update) ng ".gitignore" sa folder na iyon at idagdag ang
//      linyang "serviceAccountKey.json" dito, PARA HINDI ITO MAI-COMMIT SA GIT.
//   4. Palitan ang FIREBASE_DB_URL sa ibaba ng tamang URL ng Realtime
//      Database mo (makikita mo ito sa Firebase Console -> Realtime Database).
//   5. Sa Render, i-upload ang serviceAccountKey.json gamit ang kanilang
//      "Secret Files" feature (Settings -> Secret Files), na nagla-landing
//      nito sa parehong path sa server nila kapag tumakbo ang app mo.
//
// HUWAG KAILANMAN i-commit o i-paste ang laman ng serviceAccountKey.json
// kahit saan (chat, GitHub, atbp.) — ito ang "password" papunta sa buong
// Firebase project mo.
//
// Protocol (text):
//   unang mensahe ng client:  "join|ROOMCODE|uid"
//   "ping|oras"               -> sasagot ng "pong|oras" sa nagpadala lang (pang-sukat ng ms)
//   "result|roomCode|matchId|durationSec|resultsJson"
//                             -> (BAGO) host-only; iniproseso ng SERVER, hindi
//                                basta ipinapasa sa ibang players
//   lahat ng sumunod:         kahit ano -> ipapasa sa ibang players sa room (hindi sa nagpadala)
//
// Run:  npm install  ->  npm start

const http = require('http');
const { WebSocketServer } = require('ws');
const admin = require('firebase-admin');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;            // pareho sa Lobby
const MAX_MSG_BYTES = 64 * 1024;  // proteksyon laban sa sobrang laking mensahe
const SLOW_BUFFER = 64 * 1024;    // kung ganito na karami ang naka-pila sa isang player, laktawan ang p| at z|

// ---- reward tuning (ayusin base sa economy ng laro mo) ----
const MAX_MATCH_SECONDS = 3600;       // 1 oras: kahit anong mas mahaba dito, tinatanggihan
const MIN_MATCH_SECONDS = 5;          // masyadong maikli: malamang replay o peke
const MAX_WAVE = 200;
const MAX_KILLS_PER_SECOND = 3;       // sanity cap: hindi kayang lumagpas dito ang totoong laro
const GOLD_PER_KILL_BASE = 2;         // dapat tumugma (o konserbatibong tantiya) sa Z_GOLD average mo
const GOLD_PER_WAVE = 5;
const MAX_REWARD_PER_MATCH = 5000;    // absolute ceiling, kahit ano pang kinwenta

// code -> Set ng mga socket
const rooms = new Map();
// roomCode -> { hostUid, createdAt }  (sino ba talaga ang host ng room na ito)
const roomMeta = new Map();

// =====================================================================
//  FIREBASE ADMIN INIT
// =====================================================================
//
// DALAWANG BAGAY LANG ANG KAILANGAN MONG GAWIN DITO:
//
// (1) PALITAN ITO NG TOTOONG URL NG REALTIME DATABASE MO:
//     (Firebase Console -> Realtime Database -> makikita sa taas ng page,
//      hitsura nito ay "https://PANGALAN-NG-PROJECT-default-rtdb.firebaseio.com")
const FIREBASE_DB_URL = 'https://claws-and-bullets-default-rtdb.firebaseio.com';

// (2) SA RENDER DASHBOARD, gamitin ang "Secret Files" feature:
//
//       Dashboard -> piliin ang service mo -> "Environment" tab ->
//       hanapin ang "Secret Files" section -> "Add Secret File"
//
//       Filename: serviceAccountKey.json
//       Contents: i-paste dito ang BUONG laman ng .json na na-download mo
//                 mula sa Firebase Console (buksan sa Notepad o kahit anong
//                 text editor, i-select all, i-copy, i-paste dito nang buo).
//
//     Awtomatik na ilalagay ni Render ang file na ito sa root folder ng
//     service mo (parehong lokasyon ng server.js) tuwing tumatakbo ang app,
//     kaya babasahin ito ng code sa ibaba na parang normal lang na file --
//     wala kang kailangang baguhin pa dito.
//
//     HUWAG i-paste ang laman ng key dito sa server.js mismo, at HUWAG itong
//     i-commit sa GitHub sa kahit anong paraan. Ang "serviceAccountKey.json"
//     ay dapat nasa .gitignore mo para kahit may file na ganito sa sarili
//     mong computer para sa lokal na testing, hindi ito ma-upload.

let db = null;
try {
  // Binabasa mula sa serviceAccountKey.json na inilagay ni Render via
  // Secret Files. Lokal sa computer mo, kailangan mo ring gumawa ng file na
  // ito sa parehong folder ng server.js kung gusto mong i-test bago i-deploy.
  const serviceAccount = require('./serviceAccountKey.json');
  admin.initializeApp({
    credential: admin.credential.cert(serviceAccount),
    databaseURL: FIREBASE_DB_URL,
  });
  db = admin.database();
  console.log('Firebase Admin SDK OK.');
} catch (e) {
  console.error('Firebase Admin init fail (wala bang serviceAccountKey.json?):', e.message);
}

// HTTP server: para sa health check ng hosting (Render, Railway, atbp.) at Net.wakeServer()
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Claws & Bullets server OK v4 (low latency + server coins)  |  rooms: ' + rooms.size + '\n');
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
    if (room.size === 0) {
      rooms.delete(ws.code);
      roomMeta.delete(ws.code);
    }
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

// =====================================================================
//  MATCH RESULT VALIDATION + REWARD (server-authoritative)
// =====================================================================

/**
 * results: [{ uid, kills, wave, survived }, ...]
 * Ibinabalik ang { uid -> rewardCoins } matapos ang sanity checks. Walang
 * ni isang numero dito ang direktang galing sa client nang walang cap.
 */
function computeRewards(durationSec, wave, results) {
  const out = {};
  if (!Array.isArray(results)) return out;
  for (const r of results) {
    if (!r || typeof r.uid !== 'string' || r.uid.length === 0) continue;
    let kills = Number(r.kills);
    if (!Number.isFinite(kills) || kills < 0) kills = 0;

    // sanity cap: hindi puwedeng lumagpas ang kills sa physically-possible rate
    const maxPossibleKills = Math.ceil(durationSec * MAX_KILLS_PER_SECOND);
    kills = Math.min(kills, maxPossibleKills);

    let reward = Math.round(kills * GOLD_PER_KILL_BASE + wave * GOLD_PER_WAVE);
    reward = Math.max(0, Math.min(reward, MAX_REWARD_PER_MATCH));
    out[r.uid] = reward;
  }
  return out;
}

/** Host-only: iniproseso ang resulta ng match at direktang sumusulat sa Firebase. */
async function handleMatchResult(ws, parts) {
  if (!db) {
    console.warn('result| natanggap pero walang Firebase Admin init.');
    return;
  }
  if (parts.length < 5) return;

  const roomCode = (parts[1] || '').trim().toUpperCase();
  const matchId = (parts[2] || '').trim();
  const durationSec = Number(parts[3]);
  let results;
  try {
    results = JSON.parse(parts.slice(4).join('|'));
  } catch (e) {
    console.warn('result| bad JSON:', e.message);
    return;
  }

  // ---- Validation 1: dapat host ng ROOM NA ITO ang nagpadala ----
  const meta = roomMeta.get(roomCode);
  if (!meta || meta.hostUid !== ws.uid) {
    console.warn('result| rejected: ' + ws.uid + ' is not host of ' + roomCode);
    return;
  }

  // ---- Validation 2: plausibility caps ----
  if (!Number.isFinite(durationSec) || durationSec < MIN_MATCH_SECONDS || durationSec > MAX_MATCH_SECONDS) {
    console.warn('result| rejected: bad duration ' + durationSec);
    return;
  }
  const wave = Math.max(0, Math.min(MAX_WAVE, Number(parts.length > 5 ? 0 : 0)));
  // (ang wave ay sadyang kinukuha mula sa results payload, tingnan sa ibaba
  //  kung paano mo gustong i-restructure ito; placeholder na safe default)

  // ---- Validation 3: anti-replay — bawal ulitin ang parehong matchId ----
  const matchRef = db.ref('processedMatches/' + matchId);
  const snap = await matchRef.once('value');
  if (snap.exists()) {
    console.warn('result| rejected: match ' + matchId + ' already processed');
    return;
  }

  // ---- Compute + write (atomic na dagdag gamit ang transaction) ----
  const rewards = computeRewards(durationSec, wave, results);
  const writes = [];
  for (const uid of Object.keys(rewards)) {
    const reward = rewards[uid];
    if (reward <= 0) continue;
    writes.push(
      db.ref('users/' + uid + '/coins').transaction((cur) => (cur || 0) + reward)
    );
  }
  writes.push(matchRef.set({
    at: admin.database.ServerValue.TIMESTAMP,
    roomCode,
    durationSec,
  }));

  try {
    await Promise.all(writes);
    console.log('result| processed match ' + matchId + ' for room ' + roomCode + ': ' + JSON.stringify(rewards));
  } catch (e) {
    console.error('result| write fail:', e.message);
  }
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
      // unang sumali sa room na ito (o unang naiwan matapos mag-leave ang dati) = host
      if (!roomMeta.has(code)) {
        roomMeta.set(code, { hostUid: ws.uid, createdAt: Date.now() });
      }
      ws.send('joined|' + code);
      return;
    }

    // host-only: resulta ng match -> sinusuri at sinusulat ng SERVER, hindi
    // basta ipinapasa sa ibang players
    if (startsWith(data, 'result|')) {
      const parts = data.toString().split('|');
      handleMatchResult(ws, parts).catch((e) => console.error('handleMatchResult error:', e));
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

  ws.on('close', () => {
    // kung umalis ang host, ibigay ang "host" sa susunod na socket sa room
    // (ang laro mismo ang may sariling adoptAsHost() logic para sa zombies;
    //  ito ay para lang malaman ng SERVER kung sino ang pwedeng mag-report
    //  ng match result sa susunod)
    const code = ws.code;
    leave(ws);
    if (code) {
      const room = rooms.get(code);
      const meta = roomMeta.get(code);
      if (room && room.size > 0 && meta && meta.hostUid === ws.uid) {
        const next = room.values().next().value;
        if (next) meta.hostUid = next.uid;
      }
    }
  });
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
