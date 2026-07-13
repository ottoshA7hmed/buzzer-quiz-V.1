const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, 'public')));

const POINTS = { easy: 5, medium: 10, hard: 20 };
const DEFAULT_BUZZ_MS = 20000;
const DEFAULT_ANSWER_MS = 15000;
const DEFAULT_TARGET_SCORE = 100;
const MIN_TARGET_SCORE = 50;
const MAX_TARGET_SCORE = 100;
const GOLDEN_CHANCE = 0.15; // ~15% of questions become a Golden Chair (double points)
const FREEZE_MS = 5000;

// Preloaded question bank (with answers), shipped with the app.
let PRELOADED = { easy: [], medium: [], hard: [] };
try {
  const raw = fs.readFileSync(path.join(__dirname, 'questions.json'), 'utf-8');
  PRELOADED = JSON.parse(raw);
} catch (e) {
  console.warn('Could not load questions.json, starting with an empty bank.', e.message);
}

const rooms = {};

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 4 }, () => chars[Math.floor(Math.random() * chars.length)]).join('');
  } while (rooms[code]);
  return code;
}

function makeBankFromPreloaded() {
  const bank = { easy: [], medium: [], hard: [] };
  for (const diff of ['easy', 'medium', 'hard']) {
    (PRELOADED[diff] || []).forEach((item) => {
      bank[diff].push({
        id: Math.random().toString(36).slice(2) + Date.now().toString(36) + Math.random().toString(36).slice(2),
        text: item.q,
        answer: item.a,
        used: false,
      });
    });
  }
  return bank;
}

function newRoom(mode) {
  return {
    mode, // 'teams' | 'individual'
    hostToken: Math.random().toString(36).slice(2) + Date.now().toString(36),
    hostClientId: null,
    hostSocketId: null,
    hostConnected: false,
    teams: {
      A: { name: null, members: {}, score: 0, setsWon: 0, joker: { used: false, type: null } },
      B: { name: null, members: {}, score: 0, setsWon: 0, joker: { used: false, type: null } },
    },
    players: {}, // clientId -> { name, score, setsWon }
    bank: makeBankFromPreloaded(),
    currentQuestion: null, // { difficulty, points, text, answer, id, isGolden }
    phase: 'lobby', // lobby | ready | buzzOpen | buzzed | judged | setEnded
    buzzWindowMs: DEFAULT_BUZZ_MS,
    answerWindowMs: DEFAULT_ANSWER_MS,
    targetScore: DEFAULT_TARGET_SCORE,
    buzzWindowEndsAt: null,
    answerWindowEndsAt: null,
    buzzWinner: null, // { clientId, name, teamId, nsElapsed }
    buzzStartHr: null, // bigint hrtime at moment buzz window opened
    buzzTimer: null,
    freezeUntil: {}, // teamId -> timestamp ms (or 'PENDING' before buzz starts)
    pendingDoubleTeam: null, // teamId that activated the "double points" joker for the current question
    lastResult: null, // transient: { result, points, name, teamId, clientId, isGolden }
    log: [], // question history for the whole night
    setLog: [], // question history for the current set only
    setEndedInfo: null,
    createdAt: Date.now(),
  };
}

function publicState(room) {
  const showQuestionText = room.currentQuestion && ['buzzOpen', 'buzzed', 'judged'].includes(room.phase);
  return {
    mode: room.mode,
    hostConnected: room.hostConnected,
    teams: room.mode === 'teams' ? {
      A: { name: room.teams.A.name, count: Object.keys(room.teams.A.members).length, score: room.teams.A.score, setsWon: room.teams.A.setsWon, jokerUsed: room.teams.A.joker.used },
      B: { name: room.teams.B.name, count: Object.keys(room.teams.B.members).length, score: room.teams.B.score, setsWon: room.teams.B.setsWon, jokerUsed: room.teams.B.joker.used },
    } : null,
    players: room.mode === 'individual' ? Object.entries(room.players).map(([clientId, p]) => ({
      clientId, name: p.name, score: p.score, setsWon: p.setsWon || 0,
    })).sort((a, b) => b.score - a.score) : null,
    bank: {
      easy: { total: room.bank.easy.length, used: room.bank.easy.filter(q => q.used).length },
      medium: { total: room.bank.medium.length, used: room.bank.medium.filter(q => q.used).length },
      hard: { total: room.bank.hard.length, used: room.bank.hard.filter(q => q.used).length },
    },
    currentQuestion: room.currentQuestion ? {
      difficulty: room.currentQuestion.difficulty,
      points: room.currentQuestion.points,
      isGolden: room.currentQuestion.isGolden,
      text: showQuestionText ? room.currentQuestion.text : null, // players only see it once buzzing opens
    } : null,
    phase: room.phase,
    buzzWindowMs: room.buzzWindowMs,
    answerWindowMs: room.answerWindowMs,
    targetScore: room.targetScore,
    buzzWindowEndsAt: room.buzzWindowEndsAt,
    answerWindowEndsAt: room.answerWindowEndsAt,
    buzzWinner: room.buzzWinner,
    lastResult: room.lastResult,
    setEndedInfo: room.setEndedInfo,
    setLog: room.setLog,
    fullLog: room.log,
  };
}

function broadcast(code) {
  const room = rooms[code];
  if (!room) return;
  io.to(code).emit('state', publicState(room));
}

function sendHostPreview(code) {
  const room = rooms[code];
  if (!room || !room.hostSocketId || !room.currentQuestion) return;
  io.to(room.hostSocketId).emit('hostQuestionPreview', {
    text: room.currentQuestion.text,
    answer: room.currentQuestion.answer,
    difficulty: room.currentQuestion.difficulty,
    points: room.currentQuestion.points,
    isGolden: room.currentQuestion.isGolden,
  });
}

function clearBuzzTimer(room) {
  if (room.buzzTimer) {
    clearTimeout(room.buzzTimer);
    room.buzzTimer = null;
  }
}

function pickRandomQuestion(room, difficulty) {
  const pool = room.bank[difficulty].filter(q => !q.used);
  if (pool.length === 0) return null;
  const idx = Math.floor(Math.random() * pool.length);
  return pool[idx];
}

io.on('connection', (socket) => {
  socket.on('createRoom', ({ mode, clientId }, ack) => {
    if (mode !== 'teams' && mode !== 'individual') return ack({ ok: false, error: 'وضع غير صالح' });
    const code = makeCode();
    const room = newRoom(mode);
    room.hostClientId = clientId;
    room.hostSocketId = socket.id;
    room.hostConnected = true;
    rooms[code] = room;
    socket.join(code);
    socket.data = { code, role: 'host', clientId };
    ack({ ok: true, code, hostToken: room.hostToken });
    broadcast(code);
  });

  socket.on('reclaimHost', ({ code, hostToken, clientId }, ack) => {
    const room = rooms[code];
    if (!room) return ack({ ok: false, error: 'الغرفة غير موجودة' });
    if (room.hostToken !== hostToken || room.hostClientId !== clientId) return ack({ ok: false, error: 'بيانات المضيف غير صحيحة' });
    room.hostSocketId = socket.id;
    room.hostConnected = true;
    socket.join(code);
    socket.data = { code, role: 'host', clientId };
    clearBuzzTimer(room);
    ack({ ok: true, mode: room.mode });
    if (room.currentQuestion) sendHostPreview(code);
    broadcast(code);
  });

  socket.on('joinTeam', ({ code, teamId, teamName, playerName, clientId }, ack) => {
    const room = rooms[code];
    if (!room) return ack({ ok: false, error: 'كود الغرفة غير صحيح' });
    if (room.mode !== 'teams') return ack({ ok: false, error: 'هذه الغرفة ليست بنظام الفرق' });
    if (teamId !== 'A' && teamId !== 'B') return ack({ ok: false, error: 'اختر فريق أ أو ب' });
    const team = room.teams[teamId];
    if (!team.name) team.name = (teamName || '').trim().slice(0, 30) || (teamId === 'A' ? 'الفريق الأول' : 'الفريق الثاني');
    team.members[clientId] = (playerName || '').trim().slice(0, 20) || 'لاعب';
    socket.join(code);
    socket.data = { code, role: 'team', clientId, teamId };
    ack({ ok: true, teamId, teamName: team.name });
    broadcast(code);
  });

  socket.on('joinIndividual', ({ code, playerName, clientId }, ack) => {
    const room = rooms[code];
    if (!room) return ack({ ok: false, error: 'كود الغرفة غير صحيح' });
    if (room.mode !== 'individual') return ack({ ok: false, error: 'هذه الغرفة بنظام الفرق فقط' });
    if (!room.players[clientId]) {
      room.players[clientId] = { name: (playerName || '').trim().slice(0, 20) || 'لاعب', score: 0, setsWon: 0 };
    }
    socket.join(code);
    socket.data = { code, role: 'individual', clientId };
    ack({ ok: true, name: room.players[clientId].name });
    broadcast(code);
  });

  // ---- Host: settings (timer durations) ----
  socket.on('hostUpdateSettings', ({ code, hostToken, buzzSeconds, answerSeconds, targetScore }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    const b = Number(buzzSeconds), a = Number(answerSeconds), t = Number(targetScore);
    if (b >= 3 && b <= 120) room.buzzWindowMs = b * 1000;
    if (a >= 3 && a <= 120) room.answerWindowMs = a * 1000;
    if (t >= MIN_TARGET_SCORE && t <= MAX_TARGET_SCORE) room.targetScore = t;
    ack({ ok: true });
    broadcast(code);
  });

  // ---- Host: add single question ----
  socket.on('hostAddQuestion', ({ code, hostToken, difficulty, text, answer }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    if (!POINTS[difficulty]) return ack({ ok: false, error: 'مستوى صعوبة غير صالح' });
    const cleanQ = (text || '').trim();
    if (!cleanQ) return ack({ ok: false, error: 'اكتب نص السؤال' });
    room.bank[difficulty].push({
      id: Math.random().toString(36).slice(2) + Date.now().toString(36),
      text: cleanQ,
      answer: (answer || '').trim(),
      used: false,
    });
    ack({ ok: true });
    broadcast(code);
  });

  // ---- Host: bulk import "difficulty|question|answer" per line ----
  socket.on('hostBulkImport', ({ code, hostToken, raw }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    const lines = (raw || '').split('\n').map(l => l.trim()).filter(Boolean);
    let added = 0, skipped = 0;
    for (const line of lines) {
      const parts = line.split('|').map(p => p.trim());
      if (parts.length < 2) { skipped++; continue; }
      const [diffRaw, q, a] = parts;
      const diff = diffRaw.toLowerCase();
      const mapAr = { 'سهل': 'easy', 'متوسط': 'medium', 'صعب': 'hard' };
      const difficulty = POINTS[diff] ? diff : mapAr[diffRaw];
      if (!difficulty || !q) { skipped++; continue; }
      room.bank[difficulty].push({
        id: Math.random().toString(36).slice(2) + Date.now().toString(36),
        text: q,
        answer: a || '',
        used: false,
      });
      added++;
    }
    ack({ ok: true, added, skipped });
    broadcast(code);
  });

  // ---- Host: pick a random unused question of a difficulty ----
  socket.on('hostSelectQuestion', ({ code, hostToken, difficulty }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    const next = pickRandomQuestion(room, difficulty);
    if (!next) return ack({ ok: false, error: 'لا يوجد أسئلة متبقية في هذا المستوى' });

    clearBuzzTimer(room);
    const isGolden = Math.random() < GOLDEN_CHANCE;
    room.currentQuestion = {
      difficulty,
      points: POINTS[difficulty] * (isGolden ? 2 : 1),
      text: next.text,
      answer: next.answer,
      id: next.id,
      isGolden,
    };
    room.phase = 'ready';
    room.buzzWindowEndsAt = null;
    room.answerWindowEndsAt = null;
    room.buzzWinner = null;
    room.lastResult = null;
    room.pendingDoubleTeam = null;
    ack({ ok: true });
    sendHostPreview(code);
    broadcast(code);
  });

  // ---- Team: activate joker before the buzz window starts ----
  socket.on('teamUseJoker', ({ code, teamId, jokerType }, ack) => {
    const room = rooms[code];
    if (!room) return ack({ ok: false, error: 'الغرفة غير موجودة' });
    if (room.mode !== 'teams') return ack({ ok: false, error: 'غير متاح' });
    if (room.phase !== 'ready') return ack({ ok: false, error: 'استخدم الجوكر قبل بدء عدّاد الضغط' });
    const team = room.teams[teamId];
    if (!team) return ack({ ok: false, error: 'فريق غير صالح' });
    if (team.joker.used) return ack({ ok: false, error: 'تم استخدام الجوكر بالفعل الليلة' });
    if (jokerType !== 'freeze' && jokerType !== 'double') return ack({ ok: false, error: 'نوع جوكر غير صالح' });

    team.joker.used = true;
    team.joker.type = jokerType;
    if (jokerType === 'double') {
      room.pendingDoubleTeam = teamId;
    } else if (jokerType === 'freeze') {
      const otherTeam = teamId === 'A' ? 'B' : 'A';
      room.freezeUntil[otherTeam] = 'PENDING';
    }
    ack({ ok: true });
    broadcast(code);
  });

  // ---- Host: start buzz window ----
  socket.on('hostStartBuzz', ({ code, hostToken }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    if (!room.currentQuestion) return ack({ ok: false, error: 'اختر سؤالاً أولاً' });

    room.phase = 'buzzOpen';
    room.buzzWindowEndsAt = Date.now() + room.buzzWindowMs;
    room.buzzWinner = null;
    room.buzzStartHr = process.hrtime.bigint();

    for (const t of Object.keys(room.freezeUntil)) {
      if (room.freezeUntil[t] === 'PENDING') room.freezeUntil[t] = Date.now() + FREEZE_MS;
    }

    clearBuzzTimer(room);
    room.buzzTimer = setTimeout(() => {
      if (room.phase === 'buzzOpen') {
        room.phase = 'ready';
        room.buzzWindowEndsAt = null;
        broadcast(code);
      }
    }, room.buzzWindowMs + 200);
    ack({ ok: true });
    broadcast(code);
  });

  // ---- Player/team buzzes ----
  socket.on('playerBuzz', ({ code }, ack) => {
    const room = rooms[code];
    if (!room) return ack && ack({ ok: false });
    if (room.phase !== 'buzzOpen') return ack && ack({ ok: false, error: 'الوقت غير مناسب للضغط الآن' });
    if (Date.now() > room.buzzWindowEndsAt) return ack && ack({ ok: false, error: 'انتهى الوقت' });

    const d = socket.data || {};
    let name = 'لاعب';
    let teamId = null;
    if (d.role === 'team') {
      teamId = d.teamId;
      const frozenUntil = room.freezeUntil[teamId];
      if (typeof frozenUntil === 'number' && Date.now() < frozenUntil) {
        return ack && ack({ ok: false, error: 'فريقك مُجمّد مؤقتاً بسبب جوكر الفريق الآخر!' });
      }
      name = room.teams[teamId].members[d.clientId] || 'لاعب';
    } else if (d.role === 'individual') {
      name = (room.players[d.clientId] || {}).name || 'لاعب';
    } else {
      return ack && ack({ ok: false, error: 'غير مصرح' });
    }

    const hrNow = process.hrtime.bigint();
    const nsElapsed = room.buzzStartHr ? (hrNow - room.buzzStartHr).toString() : null;

    clearBuzzTimer(room);
    room.phase = 'buzzed';
    room.buzzWindowEndsAt = null;
    room.buzzWinner = { clientId: d.clientId, name, teamId, nsElapsed };
    room.answerWindowEndsAt = Date.now() + room.answerWindowMs;
    ack && ack({ ok: true, won: true });
    broadcast(code);
  });

  // ---- Host judges the answer ----
  socket.on('hostJudge', ({ code, hostToken, result }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    if (room.phase !== 'buzzed' || !room.buzzWinner || !room.currentQuestion) {
      return ack({ ok: false, error: 'لا يوجد إجابة لتقييمها' });
    }
    let pts = room.currentQuestion.points;
    const winner = room.buzzWinner;
    let setEndedInfo = null;

    if (room.mode === 'teams') {
      const winTeam = winner.teamId;
      const otherTeam = winTeam === 'A' ? 'B' : 'A';
      if (result === 'correct') {
        if (room.pendingDoubleTeam === winTeam) pts *= 2;
        room.teams[winTeam].score += pts;
      } else {
        room.teams[otherTeam].score += pts;
      }
      for (const t of ['A', 'B']) {
        if (room.teams[t].score >= room.targetScore) {
          room.teams[t].setsWon += 1;
          setEndedInfo = { winnerTeam: t, winnerName: room.teams[t].name, scoreA: room.teams.A.score, scoreB: room.teams.B.score };
          room.teams.A.score = 0;
          room.teams.B.score = 0;
          break;
        }
      }
    } else {
      const p = room.players[winner.clientId];
      if (p) {
        if (result === 'correct') p.score += pts;
        else p.score -= pts;
        if (p.score >= room.targetScore) {
          p.setsWon = (p.setsWon || 0) + 1;
          setEndedInfo = { winnerPlayer: p.name };
          for (const cid of Object.keys(room.players)) room.players[cid].score = 0;
        }
      }
    }

    const bankList = room.bank[room.currentQuestion.difficulty];
    const q = bankList.find(q => q.id === room.currentQuestion.id);
    if (q) q.used = true;

    const logEntry = {
      difficulty: room.currentQuestion.difficulty,
      text: room.currentQuestion.text,
      answer: room.currentQuestion.answer,
      isGolden: room.currentQuestion.isGolden,
      points: pts,
      result,
      winnerName: winner.name,
      teamId: winner.teamId,
      time: Date.now(),
    };
    room.log.push(logEntry);
    room.setLog.push(logEntry);

    room.lastResult = { result, points: pts, name: winner.name, teamId: winner.teamId, clientId: winner.clientId, isGolden: room.currentQuestion.isGolden };
    room.pendingDoubleTeam = null;
    room.freezeUntil = {};

    if (setEndedInfo) {
      room.phase = 'setEnded';
      room.answerWindowEndsAt = null;
      room.currentQuestion = null;
      room.setEndedInfo = setEndedInfo;
      room.setLog = [];
    } else {
      room.phase = 'judged';
      room.answerWindowEndsAt = null;
    }

    ack({ ok: true, setEnded: !!setEndedInfo });
    broadcast(code);
  });

  socket.on('hostStartNextSet', ({ code, hostToken }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    if (room.phase !== 'setEnded') return ack({ ok: false, error: 'لا يوجد شوط منتهٍ حالياً' });
    room.phase = 'lobby';
    room.setEndedInfo = null;
    ack({ ok: true });
    broadcast(code);
  });

  socket.on('hostSkip', ({ code, hostToken }, ack) => {
    const room = rooms[code];
    if (!room || room.hostToken !== hostToken) return ack({ ok: false, error: 'غير مصرح' });
    clearBuzzTimer(room);
    if (room.currentQuestion) {
      const bankList = room.bank[room.currentQuestion.difficulty];
      const q = bankList.find(q => q.id === room.currentQuestion.id);
      if (q) q.used = true;
    }
    room.phase = 'lobby';
    room.currentQuestion = null;
    room.buzzWindowEndsAt = null;
    room.answerWindowEndsAt = null;
    room.buzzWinner = null;
    room.lastResult = null;
    room.pendingDoubleTeam = null;
    room.freezeUntil = {};
    ack({ ok: true });
    broadcast(code);
  });

  socket.on('disconnect', () => {
    const d = socket.data || {};
    if (!d.code) return;
    const room = rooms[d.code];
    if (!room) return;
    if (d.role === 'host' && room.hostSocketId === socket.id) {
      room.hostConnected = false;
      broadcast(d.code);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Buzzer Quiz server running on port ${PORT}`));
