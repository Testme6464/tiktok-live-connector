// TikTok Live connector server (v2 — Euler Stream cloud WebSocket)
//
// The Mahabote Live Screen (browser page) connects to this server:
//   wss://<host>/ws?room=@username
// For each room this server opens ONE connection to Euler Stream's cloud
// WebSocket (wss://ws.eulerstream.com?uniqueId=@username&apiKey=KEY), which
// delivers the room's TikTok LIVE events as JSON. Events are re-mapped to the
// page's simple protocol and forwarded to every connected page client.
//
// Why not sign requests ourselves? TikTok's signing route on Euler now
// requires a paid Business plan; the cloud WebSocket is included in the free
// Community plan (25 websockets), so this server uses that instead.
//
// If the room is not live yet, Euler closes with code 4404 — the server then
// reports 'waiting' to the page and retries automatically until the live
// starts, so the host may connect the page before or after going live.
//
// Server -> page messages (JSON):
//   {type:'status', state:'connecting'|'waiting'|'connected'|'disconnected'|'error'|'ended', room, message?}
//   {type:'chat', user, nickname, comment}
//   {type:'gift', user, nickname, giftName, giftId, repeatCount, repeatEnd, diamonds}
//   {type:'like', user, nickname, likeCount, totalLikeCount}
//   {type:'follow'|'share'|'join', user, nickname}
//   {type:'viewers', viewerCount}

const http = require('http');
const WebSocket = require('ws');
const { WebSocketServer } = require('ws');

// Some environments (corporate/sandbox networks) require an HTTP proxy for
// outbound TLS. Node's ws does not use proxy env vars by itself, so honour
// HTTPS_PROXY when present. On Render no proxy is set and this is a no-op.
let proxyAgent = null;
const PROXY_URL = process.env.HTTPS_PROXY || process.env.https_proxy || '';
if (PROXY_URL) {
  try {
    const { HttpsProxyAgent } = require('https-proxy-agent');
    proxyAgent = new HttpsProxyAgent(PROXY_URL);
  } catch (e) { /* https-proxy-agent not installed — connect directly */ }
}

const PORT = process.env.PORT || 3000;
const EULER_API_KEY = process.env.EULER_API_KEY || '';
const RETRY_WAITING_MS = 45000; // room not live yet
const RETRY_DROP_MS = 20000;    // connection dropped mid-session
const RETRY_ERROR_MS = 120000;  // auth/other errors

if (!EULER_API_KEY) {
  console.error('EULER_API_KEY env var is required');
  process.exit(1);
}

const rooms = new Map(); // roomKey -> { eulerWs, clients:Set, state, retryTimer, stopped }

function broadcast(room, obj) {
  const msg = JSON.stringify(obj);
  for (const ws of room.clients) {
    if (ws.readyState === ws.OPEN) ws.send(msg);
  }
}

function setState(room, uniqueId, state, message) {
  room.state = state;
  broadcast(room, { type: 'status', state, room: uniqueId, ...(message ? { message } : {}) });
}

function scheduleRetry(room, uniqueId, delay) {
  if (room.stopped || room.clients.size === 0) return;
  clearTimeout(room.retryTimer);
  room.retryTimer = setTimeout(() => attemptConnect(room, uniqueId), delay);
}

function avatarUrl(u) {
  const pp = u.profilePicture || u.profile_picture || null;
  if (pp && Array.isArray(pp.urls) && pp.urls.length) return pp.urls[0];
  if (typeof u.profilePictureUrl === 'string' && u.profilePictureUrl) return u.profilePictureUrl;
  const at = u.avatarThumb || u.avatarMedium || u.avatar_thumb || null;
  if (at && Array.isArray(at.urls) && at.urls.length) return at.urls[0];
  return '';
}

function followFields(u, d) {
  // Follower status, read defensively from wherever TikTok/Euler puts it.
  // isFollower: true = follows the host, false = does not, null = unknown
  // (the event carried no follow info at all).
  const fi = u.followInfo || u.follow_info || {};
  const role = (typeof u.followRole === 'number') ? u.followRole
    : (typeof d.followRole === 'number') ? d.followRole : null;
  const status = (typeof fi.followStatus === 'number') ? fi.followStatus
    : (typeof fi.follow_status === 'number') ? fi.follow_status
    : (typeof u.followStatus === 'number') ? u.followStatus : null;
  const flag = (typeof u.isFollower === 'boolean') ? u.isFollower
    : (typeof d.isFollower === 'boolean') ? d.isFollower : null;
  const known = role !== null || status !== null || flag !== null;
  const isFollower = known
    ? ((role !== null && role > 0) || (status !== null && status > 0) || flag === true)
    : null;
  return { isFollower, followRole: role, followStatus: status };
}

function userFields(d) {
  const u = (d && (d.user || d.fromUser)) || {};
  return {
    user: u.uniqueId || u.displayId || '',
    nickname: u.nickname || '',
    avatar: avatarUrl(u),
    ...followFields(u, d || {}),
  };
}

function forwardEvent(room, ev) {
  if (!ev || typeof ev.type !== 'string') return;
  const d = ev.data || {};
  switch (ev.type) {
    case 'WebcastChatMessage':
      broadcast(room, { type: 'chat', ...userFields(d), comment: d.comment ?? d.content ?? '' });
      break;
    case 'WebcastGiftMessage':
      broadcast(room, {
        type: 'gift',
        ...userFields(d),
        giftName: (d.gift && d.gift.name) || (d.extendedGiftInfo && d.extendedGiftInfo.name) || '',
        giftId: d.giftId || (d.gift && d.gift.id) || 0,
        repeatCount: d.repeatCount ?? 1,
        repeatEnd: !!d.repeatEnd,
        diamonds: (d.gift && d.gift.diamondCount) ?? (d.extendedGiftInfo && d.extendedGiftInfo.diamond_count) ?? 0,
      });
      break;
    case 'WebcastLikeMessage':
      broadcast(room, { type: 'like', ...userFields(d), likeCount: d.likeCount ?? 0, totalLikeCount: d.totalLikeCount ?? 0 });
      break;
    case 'WebcastSocialMessage':
      if (d.action === 1) broadcast(room, { type: 'follow', ...userFields(d) });
      else if (d.action === 3) broadcast(room, { type: 'share', ...userFields(d) });
      break;
    case 'WebcastMemberMessage':
      broadcast(room, { type: 'join', ...userFields(d) });
      break;
    case 'WebcastRoomUserSeqMessage': {
      const v = d.viewerCount ?? d.totalUserCount;
      if (typeof v === 'number') broadcast(room, { type: 'viewers', viewerCount: v });
      break;
    }
    default:
      break; // ignore everything else (workerInfo, roomInfo, etc.)
  }
}

function attemptConnect(room, uniqueId) {
  if (room.stopped || room.clients.size === 0) return;
  if (room.eulerWs) { try { room.eulerWs.close(); } catch (e) { /* ignore */ } room.eulerWs = null; }

  setState(room, uniqueId, 'connecting');
  const url = `wss://ws.eulerstream.com?uniqueId=${encodeURIComponent(uniqueId)}&apiKey=${encodeURIComponent(EULER_API_KEY)}`;
  const ews = proxyAgent ? new WebSocket(url, { agent: proxyAgent }) : new WebSocket(url);
  room.eulerWs = ews;
  let opened = false;

  ews.on('open', () => { opened = true; });

  ews.on('message', (raw) => {
    let frame;
    try { frame = JSON.parse(raw.toString()); } catch (e) { return; }
    const events = Array.isArray(frame.messages) ? frame.messages : [frame];
    for (const ev of events) {
      if (ev && ev.type === 'room.status' && ev.data) {
        const st = ev.data.state;
        if (st === 'connected') setState(room, uniqueId, 'connected');
        else if (st === 'offline') setState(room, uniqueId, 'waiting');
        else if (st === 'ended') { setState(room, uniqueId, 'ended'); scheduleRetry(room, uniqueId, RETRY_WAITING_MS); }
        else if (st === 'error') setState(room, uniqueId, 'error', ev.data.message || '');
        continue;
      }
      forwardEvent(room, ev);
    }
  });

  ews.on('error', (err) => {
    console.error(`[${uniqueId}] euler ws error:`, err && err.message || err);
  });

  ews.on('close', (code, reasonBuf) => {
    const reason = (reasonBuf && reasonBuf.toString()) || '';
    if (room.eulerWs === ews) room.eulerWs = null;
    if (room.stopped || room.clients.size === 0) return;
    if (code === 4404 || /not currently live/i.test(reason)) {
      // Room is not live (yet) — wait and retry.
      setState(room, uniqueId, 'waiting');
      console.log(`[${uniqueId}] not live yet (close ${code}), will retry`);
      scheduleRetry(room, uniqueId, RETRY_WAITING_MS);
    } else if (code === 4401 || code === 4403) {
      setState(room, uniqueId, 'error', `Euler auth error (${code})`);
      scheduleRetry(room, uniqueId, RETRY_ERROR_MS);
    } else if (opened) {
      setState(room, uniqueId, 'disconnected');
      scheduleRetry(room, uniqueId, RETRY_DROP_MS);
    } else {
      setState(room, uniqueId, 'error', `Euler connection closed (${code}) ${reason}`.trim());
      scheduleRetry(room, uniqueId, 30000);
    }
  });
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
    room = { eulerWs: null, clients: new Set(), state: 'idle', retryTimer: null, stopped: false };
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
      if (room.eulerWs) { try { room.eulerWs.close(); } catch (e) { /* ignore */ } }
      rooms.delete(roomKey);
      console.log(`[${uniqueId}] room closed (no clients)`);
    }
  });
  ws.on('error', () => { /* close handler cleans up */ });
});

server.listen(PORT, () => console.log(`connector server listening on :${PORT}`));
