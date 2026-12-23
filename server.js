const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: process.env.PORT || 10000 });

const rooms = {};

wss.on('connection', (ws) => {
  ws.roomId = null;
  ws.role = null;
  ws.name = null;

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg.type) return;

    if (msg.type === 'join') {
      ws.roomId = msg.roomId;
      ws.role = msg.role;
      ws.name = msg.name;

      if (!rooms[ws.roomId]) rooms[ws.roomId] = {};
      rooms[ws.roomId][ws.id] = { ws, role: ws.role, name: ws.name };

      // Notifier les autres dans la salle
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

      // Envoyer la liste des pairs au nouvel arrivant
      const peers = Object.entries(rooms[ws.roomId])
        .filter(([id]) => id !== String(ws.id))
        .map(([id, p]) => ({ peerId: id, name: p.name, role: p.role }));

      ws.send(JSON.stringify({ type: 'room-joined', peerId: ws.id, peers }));
    }

    if (msg.type === 'signal') {
      const target = rooms[ws.roomId]?.[msg.targetId];
      if (target) {
        target.ws.send(JSON.stringify({
          type: 'signal',
          fromId: ws.id,
          payload: msg.payload
        }));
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
    if (ws.roomId && rooms[ws.roomId]?.[ws.id]) {
      delete rooms[ws.roomId][ws.id];
      Object.values(rooms[ws.roomId] || {}).forEach(p => {
        p.ws.send(JSON.stringify({ type: 'peer-left', peerId: ws.id }));
      });
    }
  });
});

// Générer un id unique pour chaque ws
wss.on('connection', (ws) => {
  ws.id = Math.random().toString(36).slice(2, 10);
});
