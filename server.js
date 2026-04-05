const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));

const users = new Map();
const queue = [];
const pairs = new Map(); // odakle odakle odakle partnerId

function send(ws, msg) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

function tryMatch() {
  while (queue.length >= 2) {
    const id1 = queue.shift();
    const id2 = queue.shift();
    const u1 = users.get(id1);
    const u2 = users.get(id2);

    if (!u1 || u1.ws.readyState !== WebSocket.OPEN || u1.paired) {
      if (u2 && u2.ws.readyState === WebSocket.OPEN && !u2.paired) queue.unshift(id2);
      continue;
    }
    if (!u2 || u2.ws.readyState !== WebSocket.OPEN || u2.paired) {
      queue.unshift(id1);
      continue;
    }

    u1.paired = true; u1.partnerId = id2;
    u2.paired = true; u2.partnerId = id1;
    pairs.set(id1, id2);
    pairs.set(id2, id1);

    send(u1.ws, { type: 'matched', partnerId: id2, isInitiator: true });
    send(u2.ws, { type: 'matched', partnerId: id1, isInitiator: false });
  }
}

function disconnect(userId) {
  const user = users.get(userId);
  if (!user) return;

  // remove from queue
  const qi = queue.indexOf(userId);
  if (qi !== -1) queue.splice(qi, 1);

  // notify partner
  const partnerId = pairs.get(userId);
  if (partnerId) {
    const partner = users.get(partnerId);
    if (partner) {
      partner.paired = false;
      partner.partnerId = null;
      send(partner.ws, { type: 'partner-left' });
    }
    pairs.delete(userId);
    pairs.delete(partnerId);
  }

  users.delete(userId);
}

wss.on('connection', (ws) => {
  const userId = 'u_' + Math.random().toString(36).slice(2, 8);
  users.set(userId, { ws, paired: false, partnerId: null });
  send(ws, { type: 'welcome', userId, online: users.size });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case 'find-match':
        const user = users.get(userId);
        if (!user || user.paired) return;
        if (!queue.includes(userId)) queue.push(userId);
        send(ws, { type: 'queued', position: queue.length });
        tryMatch();
        break;

      case 'cancel':
        const idx = queue.indexOf(userId);
        if (idx !== -1) queue.splice(idx, 1);
        send(ws, { type: 'cancelled' });
        break;

      case 'hang-up':
        const pid = pairs.get(userId);
        if (pid) {
          const partner = users.get(pid);
          if (partner) {
            partner.paired = false;
            partner.partnerId = null;
            send(partner.ws, { type: 'partner-left' });
          }
          const me = users.get(userId);
          if (me) { me.paired = false; me.partnerId = null; }
          pairs.delete(userId);
          pairs.delete(pid);
        }
        send(ws, { type: 'call-ended' });
        break;

      case 'offer':
      case 'answer':
      case 'ice-candidate':
        const target = users.get(msg.targetId);
        if (target) send(target.ws, { ...msg, fromId: userId });
        break;
    }
  });

  ws.on('close', () => disconnect(userId));
});

// broadcast online count
setInterval(() => {
  const count = users.size;
  const inQueue = queue.length;
  for (const [, u] of users) {
    send(u.ws, { type: 'stats', online: count, waiting: inQueue });
  }
}, 3000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`\n🎙  語音配對伺服器啟動！`);
  console.log(`   開啟瀏覽器前往: http://localhost:${PORT}\n`);
});
