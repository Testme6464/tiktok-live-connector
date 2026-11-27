// One-off smoke test client: node test-client.js @username [seconds]
const WebSocket = require('ws');
const room = process.argv[2] || '@atuung3';
const secs = parseInt(process.argv[3] || '25', 10);
const ws = new WebSocket(`ws://localhost:3000/ws?room=${encodeURIComponent(room)}`);
let count = 0;
ws.on('message', (m) => {
  count++;
  const s = m.toString();
  console.log(s.length > 300 ? s.slice(0, 300) + '…' : s);
});
ws.on('error', (e) => console.log('WS error:', e.message));
setTimeout(() => { console.log(`done, ${count} messages`); process.exit(0); }, secs * 1000);
