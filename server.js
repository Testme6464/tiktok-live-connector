// TikTok Live connector server
// Reads TikTok LIVE events (chat, gift, like, follow, share, join, viewer count)
// for a room via tiktok-live-connector + Euler Stream signing,
// and forwards them as JSON over WebSocket to browser pages (e.g. the Mahabote Live Screen).
//
// The host usually opens the page BEFORE going live, so when the room is not
// live yet the server keeps waiting and retries automatically until the
// broadcast starts (status 'waiting'), instead of failing.
//
// Usage:
//   EULER_API_KEY=<key> PORT=3000 node server.js
// Browser client:
//   wss://<host>/ws?room=@username
// Server -> client messages (JSON):
//   {type:'status', state:'connecting'|'waiting'|'connected'|'disconnected'|'error'|'ended', room, message?}
//   {type:'chat', user, nickname, comment}
//   {type:'gift', user, nickname, giftName, giftId, repeatCount, repeatEnd, diamonds}
//   {type:'like', user, nickname, likeCount, totalLikeCount}
//   {type:'follow'|'share'|'join', user, nickname}
//   {type:'viewers', viewerCount}

const http = require('http');
const { WebSocketServer } = require('ws');
const { TikTokLiveConnection, WebcastEvent } = require('tiktok-live-connector');

const PORT = process.env.PORT || 3000;
const EULER_API_KEY = process.env.EULER_API_KEY || '';
const RETRY_OFFLINE_MS = 20000; // room not live yet -> check again soon
const RETRY_ERROR_MS = 60000;   // other errors -> slower retry

if (!EULER_API_KEY) {
  console.error('EULER_API_KEY env var is required');
  process.exit(1);
}

const rooms = new Map(); // roomKey -> { conn, clients:Set, state, retryTimer, stopped }

function broadcast(room, obj) {
  const msg = JSON.stringify(obj);
  for (const ws of room.clients) {
    if (ws.readyState === ws.OPEN) ws.send(msg);
  }
}

function userFields(d) {
  return {
    user: d.user && (d.user.uniqueId || d.user.username) || d.uniqueId || '',
    nickname: d.user && d.user.nickname || d.nickname || '',
  };
}

function scheduleRetry(room, uniqueId, delay) {
  if (room.stopped || room.clients.size === 0) return;
  clearTimeout(room.retryTimer);
  room.retryTimer = setTimeout(() => attemptConnect(room, uniqueId), delay);
}

async function attemptConnect(room, uniqueId) {
  if (room.stopped || room.clients.size === 0) return;
  if (room.conn) { try { room.conn.disconnect(); } catch (e) { /* ignore */ } room.conn = null; }

  const conn = new TikTokLiveConnection(uniqueId, {
    signApiKey: EULER_API_KEY,
    enableExtendedGiftInfo: true,
  });
  room.conn = conn;
  room.state = 'connecting';
  broadcast(room, { type: 'status', state: 'connecting', room: uniqueId });

  conn.on(WebcastEvent.Chat, (d) => broadcast(room, { type: 'chat', ...userFields(d), comment: d.comment || '' }));
  conn.on(WebcastEvent.Gift, (d) => broadcast(room, {
    type: 'gift',
    ...userFields(d),
    giftName: (d.extendedGiftInfo && d.extendedGiftInfo.name) || d.giftName || '',
    giftId: d.giftId || 0,
    repeatCount: d.repeatCount || 1,
    repeatEnd: !!d.repeatEnd,
    diamonds: (d.extendedGiftInfo && d.extendedGiftInfo.diamond_count) || d.diamondCount || 0,
  }));
  conn.on(WebcastEvent.Like, (d) => broadcast(room, { type: 'like', ...userFields(d), likeCount: d.likeCount || 0, totalLikeCount: d.totalLikeCount || 0 }));
  conn.on(WebcastEvent.Follow, (d) => broadcast(room, { type: 'follow', ...userFields(d) }));
  conn.on(WebcastEvent.Share, (d) => broadcast(room, { type: 'share', ...userFields(d) }));
  conn.on(WebcastEvent.Member, (d) => broadcast(room, { type: 'join', ...userFields(d) }));
  conn.on(WebcastEvent.RoomUser, (d) => broadcast(room, { type: 'viewers', viewerCount: d.viewerCount || 0 }));
  conn.on(WebcastEvent.StreamEnd, () => {
    room.state = 'waiting';
    broadcast(room, { type: 'status', state: 'ended', room: uniqueId });
    scheduleRetry(room, uniqueId, RETRY_OFFLINE_MS);
  });
  conn.on(WebcastEvent.Disconnected, () => {
    if (room.state === 'connected') {
      room.state = 'waiting';
      broadcast(room, { type: 'status', state: 'disconnected', room: uniqueId });
      scheduleRetry(room, uniqueId, RETRY_OFFLINE_MS);
    }
  });
  conn.on(WebcastEvent.Error, (err) => {
    console.error(`[${uniqueId}] connector error:`, err && err.message || err);
  });

  try {
    const state = await conn.connect();
    room.state = 'connected';
    broadcast(room, { type: 'status', state: 'connected', room: uniqueId, roomId: state && state.roomId });
    console.log(`[${uniqueId}] connected, roomId=${state && state.roomId}`);
  } catch (err) {
    const msg = String(err && err.message || err);
    const offline = /isn't online|not online|UserOffline/i.test(msg) || (err && err.name === 'UserOfflineError');
    if (offline) {
      room.state = 'waiting';
      broadcast(room, { type: 'status', state: 'waiting', room: uniqueId, message: 'Live has not started yet' });
      console.log(`[${uniqueId}] not live yet, will retry`);
      scheduleRetry(room, uniqueId, RETRY_OFFLINE_MS);
    } else {
      room.state = 'error';
      broadcast(room, { type: 'status', state: 'error', room: uniqueId, message: msg });
      console.error(`[${uniqueId}] connect failed:`, msg);
      scheduleRetry(room, uniqueId, RETRY_ERROR_MS);
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    const info = { ok: true, rooms: [...rooms.entries()].map(([k, r]) => ({ room: k, state: r.state, clients: r.clients.size })) };
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(info));
  } else {
    res.writeHead(404);
    res.end();
  }
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  let uniqueId = (url.searchParams.get('room') || '').trim();
  if (!uniqueId) {
    ws.send(JSON.stringify({ type: 'status', state: 'error', message: 'missing ?room=@username' }));
    ws.close();
    return;
  }
  if (!uniqueId.startsWith('@')) uniqueId = '@' + uniqueId;
  const roomKey = uniqueId.toLowerCase();

  let room = rooms.get(roomKey);
  if (!room) {
    room = { conn: null, clients: new Set(), state: 'idle', retryTimer: null, stopped: false };
    rooms.set(roomKey, room);
    room.clients.add(ws);
    attemptConnect(room, uniqueId);
  } else {
    room.clients.add(ws);
    ws.send(JSON.stringify({ type: 'status', state: room.state, room: uniqueId }));
  }

  ws.on('close', () => {
    room.clients.delete(ws);
    if (room.clients.size === 0) {
      room.stopped = true;
      clearTimeout(room.retryTimer);
      if (room.conn) { try { room.conn.disconnect(); } catch (e) { /* ignore */ } }
      rooms.delete(roomKey);
      console.log(`[${uniqueId}] room closed (no clients)`);
    }
  });
  ws.on('error', () => { /* close handler cleans up */ });
});

server.listen(PORT, () => console.log(`connector server listening on :${PORT}`));
