'use strict';

const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const express = require('express');
const { Server } = require('socket.io');
const { JSDOM, VirtualConsole } = require('jsdom');

const PORT = Number(process.env.PORT) || 3000;
const app = express();
const server = http.createServer(app);
const io = new Server(server);
const rooms = new Map();
const socketRoom = new Map();
const engineHtml = fs.readFileSync(path.join(__dirname, 'game-engine.html'), 'utf8');

app.disable('x-powered-by');
app.get('/healthz', (_req, res) => res.status(200).send('ok'));
app.use(express.static(path.join(__dirname, 'public')));

function safeName(value) {
  const name = String(value || '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 16);
  return name || 'プレイヤー';
}

function makeRoomCode() {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 5 }, () => alphabet[Math.floor(Math.random() * alphabet.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function participantBySeat(room, seat) {
  return room.participants.find((p) => p.seat === seat) || null;
}

function connectedParticipants(room) {
  return room.participants.filter((p) => p.connected && p.socketId);
}

function roomInfoFor(room, participant) {
  return {
    code: room.code,
    started: room.started,
    hostSeat: room.hostSeat,
    yourSeat: participant ? participant.seat : null,
    players: room.participants
      .slice()
      .sort((a, b) => a.seat - b.seat)
      .map((p) => ({ seat: p.seat, name: p.name, connected: p.connected, host: p.seat === room.hostSeat })),
  };
}

function broadcastRoom(room) {
  for (const participant of connectedParticipants(room)) {
    const socket = io.sockets.sockets.get(participant.socketId);
    if (socket) socket.emit('room-info', roomInfoFor(room, participant));
  }
}

function engineSnapshotBundle(room) {
  if (!room.engineApi || !room.started) return null;
  const seats = [0, 1, 2, 3];
  return seats.map((seat) => room.engineApi.snapshot(seat));
}

function broadcastGameStates(room) {
  if (!room.started || !room.engineApi) return;
  for (const participant of connectedParticipants(room)) {
    const socket = io.sockets.sockets.get(participant.socketId);
    if (!socket) continue;
    try {
      const snapshot = room.engineApi.snapshot(participant.seat);
      socket.emit('game-state', { ...snapshot, roomCode: room.code });
    } catch (error) {
      console.error(`[room ${room.code}] 状態送信エラー:`, error);
      socket.emit('notice', { type: 'error', message: '盤面の送信中にエラーが発生しました。ルームを作り直してください。' });
    }
  }
}

function makeEngine(room) {
  const virtualConsole = new VirtualConsole();
  virtualConsole.on('jsdomError', (error) => {
    console.error(`[room ${room.code}] game engine:`, error.message);
  });

  const dom = new JSDOM(engineHtml, {
    url: `http://localhost:${PORT}/engine/${room.code}`,
    runScripts: 'dangerously',
    pretendToBeVisual: true,
    virtualConsole,
    beforeParse(window) {
      window.__QG_NETWORK_MODE__ = true;
    },
  });
  const api = dom.window.__qgOnline;
  if (!api) {
    dom.window.close();
    throw new Error('ゲームエンジンのオンラインAPIを読み込めませんでした。');
  }
  const seats = room.participants.filter((p) => p.connected).map((p) => p.seat);
  const names = {};
  for (let seat = 0; seat < 4; seat += 1) {
    const participant = participantBySeat(room, seat);
    names[seat] = participant && participant.connected ? participant.name : `CPU ${seat + 1}`;
  }
  api.configure({ seats, names });
  return { dom, api };
}

function startRoom(room, requester) {
  if (!requester || requester.seat !== room.hostSeat) {
    requester?.socket?.emit('notice', { type: 'error', message: '対戦を開始できるのはホストだけです。' });
    return;
  }
  if (room.started) return;
  if (connectedParticipants(room).length < 1) return;

  try {
    const { dom, api } = makeEngine(room);
    room.engineDom = dom;
    room.engineApi = api;
    room.started = true;
    room.engineApi.start();
    room.lastSignature = '';
    broadcastRoom(room);
    broadcastGameStates(room);
    room.poller = setInterval(() => {
      if (!room.started || !room.engineApi) return;
      try {
        const snapshots = engineSnapshotBundle(room);
        const signature = JSON.stringify(snapshots);
        if (signature !== room.lastSignature) {
          room.lastSignature = signature;
          broadcastGameStates(room);
        }
      } catch (error) {
        console.error(`[room ${room.code}] state poll error:`, error);
      }
    }, 300);
    room.poller.unref?.();
    io.to(room.code).emit('notice', { type: 'success', message: '対戦を開始しました。' });
  } catch (error) {
    console.error(`[room ${room.code}] start error:`, error);
    requester.socket.emit('notice', { type: 'error', message: 'ゲーム開始に失敗しました。サーバーのログを確認してください。' });
  }
}

function addParticipant(socket, name, room, seat) {
  const participant = { socketId: socket.id, seat, name: safeName(name), connected: true };
  room.participants.push(participant);
  socketRoom.set(socket.id, room.code);
  socket.join(room.code);
  return participant;
}

function leaveSocket(socket, options = {}) {
  const roomCode = socketRoom.get(socket.id);
  if (!roomCode) return;
  socketRoom.delete(socket.id);
  const room = rooms.get(roomCode);
  if (!room) return;
  const participant = room.participants.find((p) => p.socketId === socket.id && p.connected);
  if (!participant) return;
  participant.connected = false;
  participant.socketId = null;
  socket.leave(roomCode);

  if (room.started && room.engineApi) {
    participant.name = `CPU ${participant.seat + 1}`;
    try { room.engineApi.disconnectSeat(participant.seat); } catch (error) {
      console.error(`[room ${room.code}] disconnect handoff error:`, error);
    }
  } else {
    room.participants = room.participants.filter((p) => p !== participant);
    if (room.hostSeat === participant.seat) {
      room.hostSeat = room.participants[0]?.seat ?? null;
    }
  }

  if (!room.started && room.participants.length === 0) {
    disposeRoom(room);
    return;
  }
  if (room.started && connectedParticipants(room).length === 0 && !options.keepEmpty) {
    disposeRoom(room);
    return;
  }
  broadcastRoom(room);
  if (room.started) broadcastGameStates(room);
}

function disposeRoom(room) {
  if (room.poller) clearInterval(room.poller);
  if (room.engineDom) room.engineDom.window.close();
  rooms.delete(room.code);
}

io.on('connection', (socket) => {
  socket.emit('server-status', { online: true });

  socket.on('create-room', (payload = {}) => {
    leaveSocket(socket);
    const code = makeRoomCode();
    const room = { code, hostSeat: 0, participants: [], started: false, engineDom: null, engineApi: null, poller: null, lastSignature: '' };
    rooms.set(code, room);
    const participant = addParticipant(socket, payload.name, room, 0);
    broadcastRoom(room);
    socket.emit('notice', { type: 'success', message: `ルーム ${code} を作成しました。参加コードを友人に共有してください。` });
    socket.emit('room-info', roomInfoFor(room, participant));
  });

  socket.on('join-room', (payload = {}) => {
    leaveSocket(socket);
    const code = String(payload.code || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
    const room = rooms.get(code);
    if (!room) {
      socket.emit('notice', { type: 'error', message: 'そのルームコードは見つかりません。コードを確認してください。' });
      return;
    }
    if (room.started) {
      socket.emit('notice', { type: 'error', message: 'この対戦はすでに始まっています。進行中の対戦には参加できません。' });
      return;
    }
    if (connectedParticipants(room).length >= 4) {
      socket.emit('notice', { type: 'error', message: 'このルームは満員です。' });
      return;
    }
    const occupied = new Set(room.participants.filter((p) => p.connected).map((p) => p.seat));
    let seat = [0, 1, 2, 3].find((candidate) => !occupied.has(candidate));
    if (seat === undefined) {
      socket.emit('notice', { type: 'error', message: '空いている席がありません。' });
      return;
    }
    const participant = addParticipant(socket, payload.name, room, seat);
    broadcastRoom(room);
    socket.emit('room-info', roomInfoFor(room, participant));
    socket.emit('notice', { type: 'success', message: `ルーム ${code} に参加しました。` });
  });

  socket.on('start-game', () => {
    const code = socketRoom.get(socket.id);
    const room = code ? rooms.get(code) : null;
    const participant = room?.participants.find((p) => p.socketId === socket.id && p.connected);
    if (!room || !participant) {
      socket.emit('notice', { type: 'error', message: '先にルームを作成するか、ルームに参加してください。' });
      return;
    }
    startRoom(room, { ...participant, socket });
  });

  socket.on('game-action', (action = {}) => {
    const code = socketRoom.get(socket.id);
    const room = code ? rooms.get(code) : null;
    const participant = room?.participants.find((p) => p.socketId === socket.id && p.connected);
    if (!room || !room.started || !room.engineApi || !participant) {
      socket.emit('notice', { type: 'error', message: '対戦中のルームがありません。' });
      return;
    }
    let state;
    try { state = room.engineApi.snapshot(participant.seat); } catch { state = null; }
    if (!state || state.over) return;
    if (state.turn !== participant.seat) {
      socket.emit('notice', { type: 'error', message: '現在はあなたの手番ではありません。' });
      return;
    }
    try {
      if (action.type === 'cell') {
        const r = Number(action.r); const c = Number(action.c);
        if (!Number.isInteger(r) || !Number.isInteger(c) || r < 0 || r > 6 || c < 0 || c > 6) return;
        room.engineApi.clickCell(r, c);
      } else if (action.type === 'card') {
        if (typeof action.uid !== 'string' || action.uid.length > 80) return;
        const ownCard = state.hand.some((card) => card.uid === action.uid);
        if (!ownCard) {
          socket.emit('notice', { type: 'error', message: 'そのカードはあなたの手札にありません。' });
          return;
        }
        room.engineApi.selectCard(action.uid);
      } else if (action.type === 'skip') {
        if (!state.canSkip) {
          socket.emit('notice', { type: 'error', message: '現在のフェイズはスキップできません。' });
          return;
        }
        room.engineApi.skip();
      } else {
        socket.emit('notice', { type: 'error', message: '不明な操作です。' });
        return;
      }
      broadcastGameStates(room);
    } catch (error) {
      console.error(`[room ${room.code}] action error:`, error);
      socket.emit('notice', { type: 'error', message: '操作の処理に失敗しました。もう一度お試しください。' });
    }
  });

  socket.on('leave-room', () => leaveSocket(socket));
  socket.on('disconnect', () => leaveSocket(socket));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`クイーンズゴーレム オンライン版: http://localhost:${PORT}`);
});
