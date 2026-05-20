const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));

const rooms = new Map();

wss.on('connection', (ws) => {
  let currentRoom = null;
  let role = null;

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message.toString());
      handleMessage(ws, data);
    } catch (e) {
      console.error('消息解析错误:', e);
    }
  });

  ws.on('close', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      const room = rooms.get(currentRoom);
      if (role === 'host') {
        room.viewers.forEach((viewer) => {
          if (viewer.readyState === WebSocket.OPEN) {
            viewer.send(JSON.stringify({ type: 'host-disconnected' }));
          }
        });
        rooms.delete(currentRoom);
      } else if (role === 'viewer') {
        room.viewers = room.viewers.filter((v) => v !== ws);
        if (room.host && room.host.readyState === WebSocket.OPEN) {
          room.host.send(JSON.stringify({ type: 'viewer-disconnected', viewerId: ws.id }));
        }
      }
    }
  });

  function handleMessage(ws, data) {
    switch (data.type) {
      case 'create-room':
        createRoom(ws, data.roomId);
        break;
      case 'join-room':
        joinRoom(ws, data.roomId);
        break;
      case 'offer':
      case 'answer':
      case 'ice-candidate':
        relayToHost(ws, data);
        break;
      case 'offer-to-viewer':
      case 'answer-to-host':
      case 'ice-candidate-to-viewer':
        relayToViewer(ws, data);
        break;
      case 'input-event':
        relayToHost(ws, data);
        break;
      case 'screen-config':
        broadcastToViewers(ws, data);
        break;
      case 'pli-request':
        relayToHost(ws, data);
        break;
      case 'pli-response':
        relayToViewer(ws, data);
        break;
      default:
        console.log('未知消息类型:', data.type);
    }
  }

  function createRoom(ws, roomId) {
    if (rooms.has(roomId)) {
      ws.send(JSON.stringify({ type: 'error', message: '房间已存在' }));
      return;
    }
    rooms.set(roomId, { host: ws, viewers: [] });
    currentRoom = roomId;
    role = 'host';
    ws.id = 'host';
    ws.send(JSON.stringify({ type: 'room-created', roomId }));
    console.log(`房间 ${roomId} 已创建`);
  }

  function joinRoom(ws, roomId) {
    if (!rooms.has(roomId)) {
      ws.send(JSON.stringify({ type: 'error', message: '房间不存在' }));
      return;
    }
    const room = rooms.get(roomId);
    const viewerId = 'viewer_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
    ws.id = viewerId;
    room.viewers.push(ws);
    currentRoom = roomId;
    role = 'viewer';
    ws.send(JSON.stringify({ type: 'joined-room', roomId, viewerId }));
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      room.host.send(JSON.stringify({ type: 'viewer-joined', viewerId }));
    }
    console.log(`用户 ${viewerId} 加入房间 ${roomId}`);
  }

  function relayToHost(ws, data) {
    if (!currentRoom || !rooms.has(currentRoom)) return;
    const room = rooms.get(currentRoom);
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      data.viewerId = ws.id;
      room.host.send(JSON.stringify(data));
    }
  }

  function relayToViewer(ws, data) {
    if (!currentRoom || !rooms.has(currentRoom)) return;
    const room = rooms.get(currentRoom);
    const viewer = room.viewers.find((v) => v.id === data.viewerId);
    if (viewer && viewer.readyState === WebSocket.OPEN) {
      delete data.viewerId;
      viewer.send(JSON.stringify(data));
    }
  }

  function broadcastToViewers(ws, data) {
    if (!currentRoom || !rooms.has(currentRoom)) return;
    const room = rooms.get(currentRoom);
    room.viewers.forEach((viewer) => {
      if (viewer.readyState === WebSocket.OPEN) {
        viewer.send(JSON.stringify(data));
      }
    });
  }
});

server.listen(PORT, () => {
  console.log(`服务器运行在 http://localhost:${PORT}`);
  console.log(`Host 端: http://localhost:${PORT}/host.html`);
  console.log(`Viewer 端: http://localhost:${PORT}/viewer.html`);
});
