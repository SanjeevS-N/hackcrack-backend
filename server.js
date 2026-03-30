/**
 * HACK & CRACK — Competition Backend Server
 * ==========================================
 * - Express REST API
 * - MongoDB (via Mongoose) — replaces SQLite from v19
 * - WebSocket for real-time leaderboard + admin live feed
 * - Serves the frontend HTML file
 * - Render + MongoDB Atlas ready
 */

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const path = require('path');
const mongoose = require('mongoose');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json());
const ROOT = path.resolve(process.cwd());
const PUBLIC_DIR = path.join(ROOT, 'public');
app.use(express.static(PUBLIC_DIR));

const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URL ||
  'mongodb+srv://Sanjev:Sanjeev123@hackandcrack.0ddndte.mongodb.net/hackandcrack?retryWrites=true&w=majority&appName=hackandcrack';

// ─────────────────────────────────────────
// MONGOOSE SCHEMAS
// ─────────────────────────────────────────

const userSchema = new mongoose.Schema({
  username:     { type: String, required: true, unique: true },
  password:     { type: String, default: 'nopassword' },
  score:        { type: Number, default: 0 },
  login_time:   { type: String, default: null },
  last_active:  { type: String, default: null },
  disqualified: { type: String, default: null },
  cheat_count:  { type: Number, default: 0 },
  cheat_reason: { type: String, default: null },
  locked:       { type: Number, default: 0 },      // 0 = unlocked, 1 = locked
  spared_once:  { type: Number, default: 0 },      // 0 = no, 1 = yes
  name:         { type: String, default: null },
  class:        { type: String, default: null },
  roll:         { type: String, default: null },
  phone:        { type: String, default: null },
  email:        { type: String, default: null }
});
const User = mongoose.model('User', userSchema);

const submissionSchema = new mongoose.Schema({
  username:     { type: String, required: true },
  question_id:  { type: String, required: true },
  answer:       { type: String, required: true },
  correct:      { type: Number, required: true },  // 0 or 1
  points:       { type: Number, default: 0 },
  submitted_at: { type: String, required: true }
});
const Submission = mongoose.model('Submission', submissionSchema);

const competitionSchema = new mongoose.Schema({
  _id:        { type: String, default: 'state' },
  started:    { type: Number, default: 0 },
  ended:      { type: Number, default: 0 },
  start_time: { type: String, default: null }
});
const Competition = mongoose.model('Competition', competitionSchema);

const activitySchema = new mongoose.Schema({
  message: { type: String, required: true },
  type:    { type: String, default: 'info' },
  ts:      { type: String, required: true }
});
const Activity = mongoose.model('Activity', activitySchema);

// ─────────────────────────────────────────
// DATABASE SETUP
// ─────────────────────────────────────────

async function initDB() {
  await mongoose.connect(MONGO_URI);
  console.log('✅ MongoDB Connected');

  // Seed competition doc if not exists
  await Competition.findOneAndUpdate(
    { _id: 'state' },
    { $setOnInsert: { started: 0, ended: 0, start_time: null } },
    { upsert: true, new: true }
  );

  // Seed 100 users if none exist
  const count = await User.countDocuments();
  if (count === 0) {
    const users = [];
    for (let i = 1; i <= 100; i++) {
      users.push({ username: `user${String(i).padStart(2, '0')}`, password: 'nopassword' });
    }
    await User.insertMany(users);
    console.log('✅ Seeded 100 users (user01–user100). No password required.');
  } else {
    // Add any missing users up to 100
    for (let i = 1; i <= 100; i++) {
      const uname = `user${String(i).padStart(2, '0')}`;
      await User.findOneAndUpdate(
        { username: uname },
        { $setOnInsert: { username: uname, password: 'nopassword' } },
        { upsert: true }
      );
    }
  }

  console.log('✅ Database ready.');
}

// ─────────────────────────────────────────
// WEBSOCKET — broadcast to all clients
// ─────────────────────────────────────────

function broadcast(event, payload) {
  const msg = JSON.stringify({ event, payload });
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) client.send(msg);
  });
}

wss.on('connection', async ws => {
  console.log('WS client connected. Total:', wss.clients.size);
  ws.send(JSON.stringify({ event: 'leaderboard', payload: await getLeaderboard() }));
  ws.send(JSON.stringify({ event: 'competition_status', payload: await getCompetitionStatus() }));
});

// ─────────────────────────────────────────
// HELPERS
// ─────────────────────────────────────────

async function getLeaderboard() {
  const users = await User.find({}).lean();
  const subs = await Submission.aggregate([
    { $match: { correct: 1 } },
    { $group: { _id: '$username', solved_count: { $sum: 1 } } }
  ]);
  const solvedMap = {};
  subs.forEach(s => { solvedMap[s._id] = s.solved_count; });

  return users
    .map(u => ({
      username:     u.username,
      score:        u.score,
      disqualified: u.disqualified,
      name:         u.name,
      class:        u.class,
      roll:         u.roll,
      login_time:   u.login_time,
      last_active:  u.last_active,
      solved_count: solvedMap[u.username] || 0
    }))
    .sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      if (a.login_time && b.login_time) return a.login_time.localeCompare(b.login_time);
      return 0;
    });
}

async function getUser(username) {
  return await User.findOne({ username }).lean();
}

async function getCompetitionStatus() {
  const state = await Competition.findById('state').lean();
  return state || { started: 0, ended: 0, start_time: null };
}

async function logActivity(message, type = 'info') {
  const ts = new Date().toISOString();
  await Activity.create({ message, type, ts });
  // Keep only last 100 entries
  const count = await Activity.countDocuments();
  if (count > 100) {
    const oldest = await Activity.find().sort({ _id: 1 }).limit(count - 100).select('_id');
    await Activity.deleteMany({ _id: { $in: oldest.map(e => e._id) } });
  }
  broadcast('activity', { message, type, ts });
}

// ─────────────────────────────────────────
// AUTH ROUTES
// ─────────────────────────────────────────

// User login
app.post('/api/login', async (req, res) => {
  const { username, password } = req.body;
  if (!username || !password)
    return res.status(400).json({ error: 'Missing credentials' });

  // Admin check
  if (username === 'admin' && password === 'adminhash@2006')
    return res.json({ success: true, role: 'admin' });

  const user = await getUser(username);
  if (!user) return res.status(401).json({ error: 'User not found' });
  if (user.locked) return res.status(403).json({ error: 'Account locked by admin' });

  const comp = await getCompetitionStatus();
  if (!comp.started) return res.status(403).json({ error: 'Competition has not started yet' });
  if (comp.ended)    return res.status(403).json({ error: 'Competition has ended' });

  if (user.disqualified === 'quit')
    return res.status(403).json({ error: 'You have already quit the competition. Your score has been saved. Please wait for the admin to reset.' });
  if (user.disqualified === 'gameover')
    return res.status(403).json({ error: 'Your session has ended (time up or 5 wrong answers). Your score has been saved. Please wait for the admin to reset.' });
  if (user.disqualified === 'pending')
    return res.status(403).json({ error: "Your account is under admin review for cheating. Please wait for the admin's decision." });
  if (user.disqualified === 'disqualified')
    return res.status(403).json({ error: 'You have been permanently disqualified for cheating. You cannot re-enter.' });

  const loginTime = new Date().toISOString();
  await User.findOneAndUpdate({ username }, { login_time: loginTime, last_active: loginTime });

  await logActivity(`🔐 ${username} logged in`, 'ok');
  broadcast('user_status', { username, status: 'online', ts: loginTime });
  broadcast('leaderboard', await getLeaderboard());

  return res.json({ success: true, role: 'user', user: await getUser(username) });
});

// ─────────────────────────────────────────
// SUBMISSION ROUTE
// ─────────────────────────────────────────

app.post('/api/submit', async (req, res) => {
  const { username, questionId, answer, correct, points } = req.body;
  if (!username || !questionId) return res.status(400).json({ error: 'Missing fields' });

  const user = await getUser(username);
  if (!user) return res.status(404).json({ error: 'User not found' });
  if (user.disqualified) return res.status(403).json({ error: 'User disqualified' });

  const now = new Date().toISOString();

  // Check if already solved correctly
  const already = await Submission.findOne({ username, question_id: questionId, correct: 1 });
  if (already) return res.json({ success: false, error: 'Already solved' });

  // Record submission
  await Submission.create({
    username,
    question_id: questionId,
    answer,
    correct: correct ? 1 : 0,
    points: correct ? points : 0,
    submitted_at: now
  });

  // Update score
  if (correct) {
    await User.findOneAndUpdate({ username }, { $inc: { score: points }, last_active: now });
  } else {
    await User.findOneAndUpdate({ username }, { last_active: now });
  }

  const emoji = correct ? '✅' : '❌';
  await logActivity(
    `${emoji} ${username} answered Q${questionId} — ${correct ? `+${points}pts` : 'wrong'}`,
    correct ? 'ok' : 'err'
  );
  broadcast('leaderboard', await getLeaderboard());

  const updatedUser = await getUser(username);
  return res.json({ success: true, newScore: updatedUser.score });
});

// ─────────────────────────────────────────
// CHEAT / DISQUALIFY ROUTE
// ─────────────────────────────────────────

app.post('/api/cheat', async (req, res) => {
  const { username, reason } = req.body;
  const user = await getUser(username);
  if (!user) return res.status(404).json({ error: 'User not found' });

  const newCount = (user.cheat_count || 0) + 1;

  if (user.spared_once) {
    // 2nd offense — auto-disqualify permanently
    await User.findOneAndUpdate({ username }, {
      disqualified: 'disqualified', locked: 1,
      cheat_count: newCount, cheat_reason: reason, score: 0
    });
    await logActivity(`🔒 2ND OFFENSE AUTO-DISQUALIFIED: ${username} — ${reason}`, 'warn');
    broadcast('user_status', { username, status: 'offline', reason: 'disqualified', ts: new Date().toISOString() });
    broadcast('leaderboard', await getLeaderboard());
    broadcast('cheat_alert', { username, reason, autoDisqualified: true });
    return res.json({ success: true, autoDisqualified: true });
  } else {
    // 1st offense — pending review
    await User.findOneAndUpdate({ username }, {
      disqualified: 'pending', locked: 1,
      cheat_count: newCount, cheat_reason: reason, score: 0
    });
    await logActivity(`🚨 CHEATING DETECTED (1st offense): ${username} — ${reason}`, 'warn');
    broadcast('user_status', { username, status: 'offline', reason: 'pending', ts: new Date().toISOString() });
    broadcast('leaderboard', await getLeaderboard());
    broadcast('cheat_alert', { username, reason, autoDisqualified: false });
    return res.json({ success: true, autoDisqualified: false });
  }
});

// Admin approve/reject cheat
app.post('/api/admin/cheat-review', async (req, res) => {
  const { username, action } = req.body;
  if (action === 'approve') {
    await User.findOneAndUpdate({ username }, { disqualified: 'disqualified', locked: 1, score: 0 });
    await logActivity(`🔒 Admin permanently disqualified ${username}`, 'warn');
    broadcast('cheat_decision', { username, decision: 'disqualified' });
  } else {
    // Restore score from correct submissions
    const subs = await Submission.find({ username, correct: 1 });
    const restoredScore = subs.reduce((sum, s) => sum + (s.points || 0), 0);
    await User.findOneAndUpdate({ username }, {
      disqualified: null, locked: 0, cheat_count: 0, cheat_reason: null,
      spared_once: 1, score: restoredScore
    });
    await logActivity(`✅ Admin spared ${username} — score restored. Next offence = auto-disqualify.`, 'ok');
    broadcast('cheat_decision', { username, decision: 'spared' });
  }
  broadcast('leaderboard', await getLeaderboard());
  return res.json({ success: true });
});

// ─────────────────────────────────────────
// ADMIN ROUTES
// ─────────────────────────────────────────

// Get all users
app.get('/api/admin/users', async (req, res) => {
  const users = await User.find({}).sort({ score: -1 }).lean();
  res.json(users);
});

// Get all submissions
app.get('/api/admin/submissions', async (req, res) => {
  const subs = await Submission.find({}).sort({ submitted_at: -1 }).limit(200).lean();
  res.json(subs);
});

// Get activity log
app.get('/api/admin/activity', async (req, res) => {
  const logs = await Activity.find({}).sort({ _id: -1 }).limit(100).lean();
  res.json(logs);
});

// Start competition
app.post('/api/admin/start', async (req, res) => {
  await Competition.findOneAndUpdate(
    { _id: 'state' },
    { started: 1, ended: 0, start_time: new Date().toISOString() }
  );
  await logActivity('🚀 Competition STARTED by admin', 'ok');
  broadcast('competition_status', await getCompetitionStatus());
  res.json({ success: true });
});

// End competition
app.post('/api/admin/end', async (req, res) => {
  await Competition.findOneAndUpdate({ _id: 'state' }, { ended: 1 });
  // Lock all users
  await User.updateMany({}, { locked: 1 });
  await logActivity('🏁 Competition ENDED by admin', 'warn');
  broadcast('competition_status', await getCompetitionStatus());
  broadcast('competition_ended', { leaderboard: await getLeaderboard() });
  res.json({ success: true });
});

// Reset all competition data
app.post('/api/admin/reset', async (req, res) => {
  await User.updateMany({}, {
    score: 0, disqualified: null, cheat_count: 0, cheat_reason: null,
    login_time: null, last_active: null, locked: 0, spared_once: 0,
    name: null, class: null, roll: null, phone: null, email: null
  });
  await Submission.deleteMany({});
  await Activity.deleteMany({});
  await Competition.findOneAndUpdate(
    { _id: 'state' },
    { started: 0, ended: 0, start_time: null }
  );
  broadcast('leaderboard', await getLeaderboard());
  broadcast('competition_status', await getCompetitionStatus());
  broadcast('force_logout', { reason: 'Competition has been reset by admin. Please wait for the next session.' });
  await logActivity('🔄 Competition FULLY RESET by admin — all users logged out, all data cleared', 'warn');
  res.json({ success: true });
});

// Unlock a specific user
app.post('/api/admin/unlock-user', async (req, res) => {
  const { username } = req.body;
  await User.findOneAndUpdate({ username }, { locked: 0, disqualified: null });
  await logActivity(`🔓 Admin unlocked ${username}`, 'ok');
  broadcast('leaderboard', await getLeaderboard());
  res.json({ success: true });
});

// Update user personal details
app.post('/api/user/details', async (req, res) => {
  const { username, name, class: cls, roll, phone, email } = req.body;
  await User.findOneAndUpdate({ username }, { name, class: cls, roll, phone, email });
  broadcast('leaderboard', await getLeaderboard());
  res.json({ success: true });
});

// Get leaderboard (public)
app.get('/api/leaderboard', async (req, res) => {
  res.json(await getLeaderboard());
});

// Get competition status (public)
app.get('/api/status', async (req, res) => {
  res.json(await getCompetitionStatus());
});

// Bulk reset passwords — 100 users, no password required
app.post('/api/admin/update-passwords', async (req, res) => {
  for (let i = 1; i <= 100; i++) {
    const uname = `user${String(i).padStart(2, '0')}`;
    await User.findOneAndUpdate({ username: uname }, { password: 'nopassword' });
  }
  await logActivity('🔑 Admin reset passwords for user01–user100 (no password mode)', 'ok');
  res.json({ success: true, updated: 100 });
});

// Reset a single user's data
app.post('/api/admin/reset-user', async (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  await User.findOneAndUpdate({ username }, {
    score: 0, disqualified: null, cheat_count: 0, cheat_reason: null,
    login_time: null, last_active: null, locked: 0, spared_once: 0
  });
  await Submission.deleteMany({ username });
  await logActivity(`↺ Admin reset user ${username} — all data cleared including cheat history`, 'warn');
  broadcast('leaderboard', await getLeaderboard());
  res.json({ success: true });
});

// Heartbeat ping — keeps last_active fresh
app.post('/api/ping', async (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  const user = await getUser(username);
  if (!user) return res.status(404).json({ error: 'User not found' });
  const now = new Date().toISOString();
  await User.findOneAndUpdate({ username }, { last_active: now });
  broadcast('user_status', { username, status: 'online', ts: now });
  return res.json({ success: true, ts: now });
});

// User quit competition
app.post('/api/quit', async (req, res) => {
  const { username, finalScore } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  const now = new Date().toISOString();
  await User.findOneAndUpdate({ username }, { disqualified: 'quit', last_active: now });
  await logActivity(`🚪 ${username} quit the competition with ${finalScore} pts`, 'warn');
  broadcast('user_status', { username, status: 'offline', reason: 'quit', ts: now });
  broadcast('leaderboard', await getLeaderboard());
  res.json({ success: true });
});

// Game over (5 wrong answers / timer ran out)
app.post('/api/gameover', async (req, res) => {
  const { username, finalScore } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  const now = new Date().toISOString();
  await User.findOneAndUpdate({ username }, { disqualified: 'gameover', last_active: now });
  await logActivity(`💀 ${username} game over — final score: ${finalScore} pts`, 'err');
  broadcast('user_status', { username, status: 'offline', reason: 'gameover', ts: now });
  broadcast('leaderboard', await getLeaderboard());
  res.json({ success: true });
});

// ─────────────────────────────────────────
// API 404 — return JSON, not HTML
// ─────────────────────────────────────────

app.use('/api', (req, res) => {
  res.status(404).json({ error: `API route not found: ${req.method} ${req.path}` });
});

// ─────────────────────────────────────────
// CATCH-ALL — serve index.html for all non-API routes
// ─────────────────────────────────────────

app.use((req, res) => {
  res.sendFile(path.join(PUBLIC_DIR, 'index.html'));
});

// ─────────────────────────────────────────
// START SERVER
// ─────────────────────────────────────────

initDB().then(() => {
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`\n🚀 HACK & CRACK Server running on http://0.0.0.0:${PORT}`);
    console.log(`📡 WebSocket active on ws://0.0.0.0:${PORT}`);
    console.log(`💾 Database: MongoDB Atlas`);
    console.log(`\n👤 Admin login: admin / adminhash@2006`);
    console.log(`👥 Users: user01–user100 (NO PASSWORD — just enter username)\n`);
  });
}).catch(err => {
  console.error('❌ Failed to connect to MongoDB:', err.message);
  process.exit(1);
});
