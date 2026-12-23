const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: process.env.PORT || 10000 });

const rooms = {};
let nextId = 1;

wss.on('connection', (ws) => {
  ws.id = String(nextId++);
  ws.roomId = null;
  ws.role = null;
  ws.name = null;

  console.log(`[CONNECT] id=${ws.id}`);

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg.type) return;

    console.log(`[MSG] id=${ws.id} room=${ws.roomId} type=${msg.type}`);

    if (msg.type === 'join') {
      ws.roomId = msg.roomId;
      ws.role   = msg.role;
      ws.name   = msg.name;

      if (!rooms[ws.roomId]) rooms[ws.roomId] = {};
      rooms[ws.roomId][ws.id] = { ws, role: ws.role, name: ws.name };

      console.log(`[JOIN] id=${ws.id} name=${ws.name} role=${ws.role} room=${ws.roomId} -> total=${Object.keys(rooms[ws.roomId]).length}`);

      const peers = Object.entries(rooms[ws.roomId])
        .filter(([id]) => id !== ws.id)
        .map(([id, p]) => ({ peerId: id, name: p.name, role: p.role }));

      ws.send(JSON.stringify({ type: 'room-joined', peerId: ws.id, peers }));

      Object.values(rooms[ws.roomId]).forEach(p => {
        if (p.ws !== ws) {
          p.ws.send(JSON.stringify({
            type: 'peer-joined',
            peerId: ws.id,
            name: ws.name,
            role: ws.role
          }));
        }
      });
    }

    if (msg.type === 'signal') {
      const target = rooms[ws.roomId]?.[msg.targetId];
      if (target) {
        target.ws.send(JSON.stringify({
          type: 'signal',
          fromId: ws.id,
          fromName: ws.name,
          payload: msg.payload
        }));
      } else {
        console.warn(`[SIGNAL] Cible introuvable: ${msg.targetId}`);
      }
    }

    if (msg.type === 'kick' && ws.role === 'teacher') {
      const target = rooms[ws.roomId]?.[msg.targetId];
      if (target) {
        target.ws.send(JSON.stringify({ type: 'kicked' }));
        target.ws.close();
        delete rooms[ws.roomId][msg.targetId];
      }
    }

    if (msg.type === 'mute-all' && ws.role === 'teacher') {
      Object.values(rooms[ws.roomId] || {}).forEach(p => {
        if (p.role === 'student') {
          p.ws.send(JSON.stringify({ type: 'force-mute' }));
        }
      });
    }
  });

  ws.on('close', () => {
    console.log(`[CLOSE] id=${ws.id} room=${ws.roomId}`);
    if (ws.roomId && rooms[ws.roomId]?.[ws.id]) {
      delete rooms[ws.roomId][ws.id];
      Object.values(rooms[ws.roomId] || {}).forEach(p => {
        p.ws.send(JSON.stringify({ type: 'peer-left', peerId: ws.id, name: ws.name }));
      });
      if (Object.keys(rooms[ws.roomId]).length === 0) delete rooms[ws.roomId];
    }
  });
});

console.log('Signaling server running on port', process.env.PORT || 10000);
