/**
 * StreetRoots - WebRTC Signaling Server
 * Deploy this on Render.com (free tier)
 * 
 * How it works:
 * 1. Users connect via Socket.io
 * 2. When A calls B, server forwards the "offer" to B
 * 3. B sends back an "answer" → server forwards to A
 * 4. ICE candidates are exchanged via server
 * 5. Once connected, audio/video flows DIRECTLY between users (peer-to-peer)
 *    The server is no longer involved in the media stream.
 */

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: '*', // In production: replace with your frontend URL
    methods: ['GET', 'POST']
  }
});

app.use(cors());
app.use(express.json());

// Track online users: { username -> socketId }
const onlineUsers = {};
// Track active rooms: { roomId -> [username, username] }
const activeRooms = {};

app.get('/', (req, res) => {
  res.json({
    status: 'StreetRoots Signaling Server is running 🔥',
    onlineUsers: Object.keys(onlineUsers),
    activeRooms: Object.keys(activeRooms).length
  });
});

io.on('connection', (socket) => {
  console.log('Socket connected:', socket.id);

  // ── USER REGISTERS (logs in) ──────────────────────────────
  socket.on('register', (username) => {
    onlineUsers[username] = socket.id;
    socket.username = username;
    console.log(`✅ ${username} is online`);

    // Tell everyone who is online
    io.emit('online-users', Object.keys(onlineUsers));
  });

  // ── CALL INITIATION ───────────────────────────────────────
  // Caller sends an "offer" to callee
  socket.on('call-user', ({ targetUsername, offer, callType, callerUsername }) => {
    const targetSocket = onlineUsers[targetUsername];
    if (!targetSocket) {
      socket.emit('call-failed', { reason: `${targetUsername} is offline` });
      return;
    }

    console.log(`📞 ${callerUsername} calling ${targetUsername} [${callType}]`);

    // Create a room for this call
    const roomId = `${callerUsername}-${targetUsername}-${Date.now()}`;
    activeRooms[roomId] = [callerUsername, targetUsername];

    // Forward the call to the target user
    io.to(targetSocket).emit('incoming-call', {
      callerUsername,
      offer,
      callType,
      roomId
    });

    socket.emit('call-sent', { roomId });
  });

  // ── CALL ACCEPTED ─────────────────────────────────────────
  socket.on('answer-call', ({ callerUsername, answer, roomId }) => {
    const callerSocket = onlineUsers[callerUsername];
    if (!callerSocket) return;

    console.log(`✅ ${socket.username} accepted call from ${callerUsername}`);
    io.to(callerSocket).emit('call-answered', { answer, roomId });
  });

  // ── CALL REJECTED / ENDED ─────────────────────────────────
  socket.on('reject-call', ({ callerUsername, roomId }) => {
    const callerSocket = onlineUsers[callerUsername];
    if (callerSocket) io.to(callerSocket).emit('call-rejected', { roomId });
    if (activeRooms[roomId]) delete activeRooms[roomId];
  });

  socket.on('end-call', ({ targetUsername, roomId }) => {
    const targetSocket = onlineUsers[targetUsername];
    if (targetSocket) io.to(targetSocket).emit('call-ended', { roomId });
    if (activeRooms[roomId]) delete activeRooms[roomId];
    console.log(`📵 Call ended: ${roomId}`);
  });

  // ── ICE CANDIDATES (routing info to punch through firewalls) ─
  socket.on('ice-candidate', ({ targetUsername, candidate }) => {
    const targetSocket = onlineUsers[targetUsername];
    if (targetSocket) {
      io.to(targetSocket).emit('ice-candidate', {
        candidate,
        fromUsername: socket.username
      });
    }
  });

  // ── CONFERENCE CALLS ──────────────────────────────────────
  socket.on('start-conference', ({ roomId, members }) => {
    members.forEach(memberUsername => {
      const memberSocket = onlineUsers[memberUsername];
      if (memberSocket) {
        io.to(memberSocket).emit('conference-invite', {
          roomId,
          hostUsername: socket.username,
          members
        });
      }
    });
    console.log(`👥 Conference started by ${socket.username}: ${roomId}`);
  });

  // ── DISCONNECT ────────────────────────────────────────────
  socket.on('disconnect', () => {
    if (socket.username) {
      delete onlineUsers[socket.username];
      console.log(`❌ ${socket.username} went offline`);

      // Notify everyone of updated online list
      io.emit('online-users', Object.keys(onlineUsers));

      // Clean up any rooms they were in
      for (const [roomId, members] of Object.entries(activeRooms)) {
        if (members.includes(socket.username)) {
          const other = members.find(m => m !== socket.username);
          const otherSocket = onlineUsers[other];
          if (otherSocket) io.to(otherSocket).emit('call-ended', { roomId });
          delete activeRooms[roomId];
        }
      }
    }
  });
});

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`🔥 StreetRoots signaling server running on port ${PORT}`);
});
