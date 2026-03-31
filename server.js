/**
 * HACK & CRACK — Competition Backend (MongoDB + WebSocket)
 * =========================================================
 * - Express REST API  (same routes as reference server.js)
 * - MongoDB Atlas via Mongoose  (replaces SQLite)
 * - WebSocket for real-time leaderboard + admin live feed
 */

const express   = require('express');
const http      = require('http');
const WebSocket = require('ws');
const cors      = require('cors');
const mongoose  = require('mongoose');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json());
app.use(express.static(__dirname));

const PORT      = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URL ||
  'mongodb+srv://Sanjev:Sanjeev123@hackandcrack.0ddndte.mongodb.net/hackandcrack?retryWrites=true&w=majority&appName=hackandcrack';

// ── MongoDB connection with robust options ──
mongoose.connect(MONGO_URI, {
  maxPoolSize: 20,          // up to 20 concurrent DB connections
  minPoolSize: 5,           // keep 5 warm at all times
  socketTimeoutMS: 45000,   // drop idle socket after 45s
  serverSelectionTimeoutMS: 10000, // fail fast if Atlas unreachable
  heartbeatFrequencyMS: 10000,     // check connection health every 10s
  retryWrites: true,
  retryReads: true,
})
  .then(() => console.log('✅ MongoDB Connected'))
  .catch(err => console.error('❌ MongoDB Error:', err));

// Auto-reconnect on disconnect
mongoose.connection.on('disconnected', () => {
  console.warn('⚠ MongoDB disconnected — retrying...');
  setTimeout(() => mongoose.connect(MONGO_URI).catch(() => {}), 5000);
});
mongoose.connection.on('error', err => {
  console.error('❌ MongoDB connection error:', err);
});

// ─────────────────────────────────────────
// SCHEMAS  (field names match SQLite columns so frontend code is unchanged)
// ─────────────────────────────────────────
const userSchema = new mongoose.Schema({
  username:    { type: String, required: true, unique: true },
  password:    { type: String, required: true },
  role:        { type: String, default: 'competitor' },
  score:       { type: Number, default: 0 },
  login_time:  { type: Date,   default: null },
  last_active: { type: Date,   default: null },
  disqualified:{ type: String, default: null },
  cheat_count: { type: Number, default: 0 },
  cheat_reason:{ type: String, default: null },
  cheat_flag:  { type: Object, default: null },
  locked:      { type: Number, default: 0 },      // 0/1 like SQLite
  spared_once: { type: Number, default: 0 },      // 0/1 like SQLite
  name:        { type: String, default: null },
  class:       { type: String, default: null },
  roll:        { type: String, default: null },
  phone:       { type: String, default: null },
  email:       { type: String, default: null },
  // Extra fields for progress persistence
  assignedQuestions: { type: Object, default: {} },
  solved:            { type: Object, default: {} },
  wrongAnswers:      { type: Number, default: 0 },
  sparedOnce:        { type: Boolean, default: false }
});

const submissionSchema = new mongoose.Schema({
  username:     String,
  question_id:  String,
  answer:       String,
  correct:      Number,   // 0/1
  points:       { type: Number, default: 0 },
  submitted_at: { type: Date, default: Date.now }
});

const compSchema = new mongoose.Schema({
  key:        { type: String, default: 'state' },
  started:    { type: Number, default: 0 },  // 0/1
  ended:      { type: Number, default: 0 },  // 0/1
  start_time: { type: Date,   default: null }
});

const activitySchema = new mongoose.Schema({
  message: String,
  type:    { type: String, default: 'info' },
  ts:      { type: Date, default: Date.now }
});

const User       = mongoose.model('User',       userSchema);
const Submission = mongoose.model('Submission', submissionSchema);
const CompState  = mongoose.model('CompState',  compSchema);
const Activity   = mongoose.model('Activity',   activitySchema);

// ── Ensure indexes exist on startup ──
async function ensureIndexes() {
  try {
    await User.collection.createIndex({ username: 1 }, { unique: true });
    await User.collection.createIndex({ role: 1, score: -1 });
    await Submission.collection.createIndex({ username: 1, question_id: 1 });
    await Submission.collection.createIndex({ correct: 1, username: 1 });
    await Activity.collection.createIndex({ ts: -1 });
    await CompState.collection.createIndex({ key: 1 }, { unique: true });
    console.log('✅ MongoDB indexes ensured');
  } catch(e) { console.warn('Index creation skipped:', e.message); }
}
mongoose.connection.once('open', ensureIndexes);

// ─────────────────────────────────────────
// WEBSOCKET
// ─────────────────────────────────────────
function broadcast(event, payload) {
  const msg = JSON.stringify({ event, payload });
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(msg); });
}

// Ping every 30s to detect dead connections and clean them up
const WS_PING_INTERVAL = setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) { ws.terminate(); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);
wss.on('close', () => clearInterval(WS_PING_INTERVAL));

wss.on('connection', async ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; }); // client responded — still alive
  console.log('WS client connected. Total:', wss.clients.size);
  try {
    ws.send(JSON.stringify({ event: 'leaderboard',         payload: await getLeaderboard() }));
    ws.send(JSON.stringify({ event: 'competition_status',  payload: await getCompStatus() }));
    const logs = await Activity.find().sort({ ts: -1 }).limit(50).lean();
    ws.send(JSON.stringify({ event: 'activity_log',        payload: logs.reverse() }));
  } catch(e) {}
});

// ─────────────────────────────────────────
// HELPERS
// ─────────────────────────────────────────
async function getLeaderboard() {
  const users = await User.find({ role: 'competitor' })
    .sort({ score: -1, login_time: 1, last_active: 1 })
    .lean();  // plain JS objects — 40% faster than full Mongoose docs

  const subCounts = await Submission.aggregate([
    { $match: { correct: 1 } },
    { $group: { _id: '$username', solved_count: { $sum: 1 } } }
  ]);
  const countMap = {};
  subCounts.forEach(s => { countMap[s._id] = s.solved_count; });

  return users.map(u => ({
    username:     u.username,
    score:        u.score,
    disqualified: u.disqualified,
    name:         u.name,
    class:        u.class,
    roll:         u.roll,
    login_time:   u.login_time,
    last_active:  u.last_active,
    solved_count: countMap[u.username] || 0
  }));
}

async function getCompStatus() {
  let s = await CompState.findOne({ key: 'state' }).lean();
  if (!s) s = await CompState.create({ key: 'state', started: 0, ended: 0 });
  return { started: s.started, ended: s.ended, start_time: s.start_time };
}

async function logActivity(message, type = 'info') {
  try {
    const entry = await Activity.create({ message, type });
    broadcast('activity', { message, type, ts: entry.ts });
    const count = await Activity.countDocuments();
    if (count > 200) {
      const oldest = await Activity.find().sort({ ts: 1 }).limit(count - 200);
      await Activity.deleteMany({ _id: { $in: oldest.map(e => e._id) } });
    }
  } catch(e) {}
}

function userToRow(u) {
  return {
    username:     u.username,
    password:     u.password,
    score:        u.score,
    login_time:   u.login_time,
    last_active:  u.last_active,
    disqualified: u.disqualified,
    cheat_count:  u.cheat_count,
    cheat_reason: u.cheat_reason,
    cheat_flag:   u.cheat_flag,
    locked:       u.locked,
    spared_once:  u.spared_once,
    name:         u.name,
    class:        u.class,
    roll:         u.roll,
    phone:        u.phone,
    email:        u.email,
    assignedQuestions: u.assignedQuestions,
    solved:       u.solved,
    wrongAnswers: u.wrongAnswers,
    sparedOnce:   u.sparedOnce,
    personalDetails: (u.name ? { name: u.name, class: u.class, roll: u.roll, phone: u.phone, email: u.email } : null),
    loginTime:    u.login_time
  };
}

// ─────────────────────────────────────────
// SEED / RESET
// ─────────────────────────────────────────
app.get('/', (req, res) => res.send('HACK & CRACK Backend is running 🚀'));

app.get('/add-users', async (req, res) => {
  try {
    await User.deleteMany();
    await Submission.deleteMany();
    await Activity.deleteMany();
    await CompState.deleteMany();

    const users = [];
    for (let i = 1; i <= 100; i++) {
      const num = String(i).padStart(2, '0');
      users.push({ username: `user${num}`, password: 'nopassword', role: 'competitor' });
    }
    users.push({ username: 'admin', password: 'adminhash@2006', role: 'admin' });
    await User.insertMany(users);
    await CompState.create({ key: 'state', started: 0, ended: 0 });

    broadcast('competition_status', { started: 0, ended: 0 });
    broadcast('leaderboard', []);
    res.json({ success: true, message: '101 users inserted and competition reset!' });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ─────────────────────────────────────────
// LOGIN
// ─────────────────────────────────────────
app.post('/api/login', async (req, res) => {
  const { username, password } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });

  // Admin — still requires password
  if (username === 'admin') {
    if (password === 'adminhash@2006')
      return res.json({ success: true, role: 'admin' });
    return res.status(401).json({ error: 'Invalid admin credentials' });
  }

  try {
    // Competitors — look up by username only (no password required)
    const user = await User.findOne({ username, role: 'competitor' });
    if (!user) return res.status(401).json({ error: 'User not found. Check your username.' });
    if (user.locked) return res.status(403).json({ error: 'Account locked by admin' });

    const comp = await getCompStatus();
    if (!comp.started) return res.status(403).json({ error: 'Competition has not started yet' });
    if (comp.ended)    return res.status(403).json({ error: 'Competition has ended' });

    if (user.disqualified === 'quit')
      return res.status(403).json({ error: 'You have already quit the competition. Your score has been saved. Please wait for the admin to reset.' });
    if (user.disqualified === 'gameover')
      return res.status(403).json({ error: 'Your session has ended (time up or 5 wrong answers). Your score has been saved. Please wait for the admin to reset.' });
    if (user.disqualified === 'pending')
      return res.status(403).json({ error: "Your account is under admin review for cheating. Please wait for the admin's decision." });
    if (user.disqualified === 'disqualified' || user.disqualified === 'permanent')
      return res.status(403).json({ error: 'You have been permanently disqualified for cheating. You cannot re-enter.' });

    const now = new Date();
    const update = { last_active: now };
    if (!user.login_time) update.login_time = now;
    await User.findOneAndUpdate({ username }, update);

    await logActivity(`🔐 ${username} logged in`, 'ok');
    broadcast('user_status', { username, status: 'online', ts: now.toISOString() });
    broadcast('leaderboard', await getLeaderboard());

    const fresh = await User.findOne({ username });
    return res.json({ success: true, role: 'user', user: userToRow(fresh) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ─────────────────────────────────────────
// SUBMISSION
// ─────────────────────────────────────────
app.post('/api/submit', async (req, res) => {
  const { username, questionId, answer, correct, points } = req.body;
  if (!username || !questionId) return res.status(400).json({ error: 'Missing fields' });
  try {
    const user = await User.findOne({ username });
    if (!user) return res.status(404).json({ error: 'User not found' });
    if (user.disqualified && user.disqualified !== 'gameover')
      return res.status(403).json({ error: 'User disqualified' });

    const already = await Submission.findOne({ username, question_id: questionId, correct: 1 });
    if (already) return res.json({ success: false, error: 'Already solved' });

    const now = new Date();
    await Submission.create({ username, question_id: questionId, answer, correct: correct ? 1 : 0, points: correct ? points : 0, submitted_at: now });

    const update = { last_active: now };
    if (correct) update.score = (user.score || 0) + points;
    await User.findOneAndUpdate({ username }, update);

    const emoji = correct ? '✅' : '❌';
    await logActivity(`${emoji} ${username} answered Q${questionId} — ${correct ? `+${points}pts` : 'wrong'}`, correct ? 'ok' : 'err');
    broadcast('leaderboard', await getLeaderboard());

    const fresh = await User.findOne({ username });
    return res.json({ success: true, newScore: fresh.score });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ─────────────────────────────────────────
// CHEAT
// ─────────────────────────────────────────
app.post('/api/cheat', async (req, res) => {
  const { username, reason } = req.body;
  try {
    const user = await User.findOne({ username });
    if (!user) return res.status(404).json({ error: 'User not found' });
    const newCount = (user.cheat_count || 0) + 1;

    if (user.spared_once) {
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
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// Admin cheat review
app.post('/api/admin/cheat-review', async (req, res) => {
  const { username, action } = req.body;
  try {
    if (action === 'approve') {
      await User.findOneAndUpdate({ username }, { disqualified: 'disqualified', locked: 1, score: 0 });
      await logActivity(`🔒 Admin permanently disqualified ${username}`, 'warn');
      broadcast('cheat_decision', { username, decision: 'disqualified' });
    } else {
      const subs = await Submission.find({ username, correct: 1 });
      const restoredScore = subs.reduce((s, x) => s + (x.points || 0), 0);
      await User.findOneAndUpdate({ username }, {
        disqualified: null, locked: 0,
        cheat_count: 0, cheat_reason: null, cheat_flag: null,
        spared_once: 1, sparedOnce: true, score: restoredScore
      });
      await logActivity(`✅ Admin spared ${username} — score restored to ${restoredScore}pts. Next offence = auto-disqualify.`, 'ok');
      broadcast('cheat_decision', { username, decision: 'spared' });
    }
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ─────────────────────────────────────────
// ADMIN ROUTES
// ─────────────────────────────────────────
app.get('/api/admin/users', async (req, res) => {
  try {
    const users = await User.find({ role: 'competitor' }).sort({ score: -1 }).lean();
    res.json(users.map(userToRow));
  } catch (err) { res.json([]); }
});

app.get('/api/admin/submissions', async (req, res) => {
  try {
    const subs = await Submission.find().sort({ submitted_at: -1 }).limit(200).lean();
    res.json(subs.map(s => ({
      id: s._id, username: s.username, question_id: s.question_id,
      answer: s.answer, correct: s.correct, points: s.points, submitted_at: s.submitted_at
    })));
  } catch (err) { res.json([]); }
});

app.get('/api/admin/activity', async (req, res) => {
  try {
    const logs = await Activity.find().sort({ ts: -1 }).limit(100).lean();
    res.json(logs.map(l => ({ message: l.message, type: l.type, ts: l.ts })));
  } catch (err) { res.json([]); }
});

app.post('/api/admin/start', async (req, res) => {
  try {
    await CompState.findOneAndUpdate({ key: 'state' }, { started: 1, ended: 0, start_time: new Date() }, { upsert: true });
    await logActivity('🚀 Competition STARTED by admin', 'ok');
    broadcast('competition_status', await getCompStatus());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/admin/end', async (req, res) => {
  try {
    await CompState.findOneAndUpdate({ key: 'state' }, { ended: 1 });
    await User.updateMany({ role: 'competitor' }, { locked: 1 });
    await logActivity('🏁 Competition ENDED by admin', 'warn');
    broadcast('competition_status', await getCompStatus());
    broadcast('competition_ended', { leaderboard: await getLeaderboard() });
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/admin/reset', async (req, res) => {
  try {
    await User.updateMany({ role: 'competitor' }, {
      score: 0, disqualified: null, cheat_count: 0, cheat_reason: null, cheat_flag: null,
      login_time: null, last_active: null, locked: 0, spared_once: 0, sparedOnce: false,
      name: null, class: null, roll: null, phone: null, email: null,
      assignedQuestions: {}, solved: {}, wrongAnswers: 0
    });
    await Submission.deleteMany();
    await Activity.deleteMany();
    await CompState.findOneAndUpdate({ key: 'state' }, { started: 0, ended: 0, start_time: null }, { upsert: true });
    broadcast('leaderboard', await getLeaderboard());
    broadcast('competition_status', { started: 0, ended: 0 });
    broadcast('force_logout', { reason: 'Competition has been reset by admin. Please wait for the next session.' });
    await logActivity('🔄 Competition FULLY RESET by admin — all users logged out, all data cleared', 'warn');
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/admin/unlock-user', async (req, res) => {
  const { username } = req.body;
  try {
    await User.findOneAndUpdate({ username }, { locked: 0, disqualified: null });
    await logActivity(`🔓 Admin unlocked ${username}`, 'ok');
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/admin/reset-user', async (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  try {
    await User.findOneAndUpdate({ username }, {
      score: 0, disqualified: null, cheat_count: 0, cheat_reason: null, cheat_flag: null,
      login_time: null, last_active: null, locked: 0, spared_once: 0, sparedOnce: false,
      assignedQuestions: {}, solved: {}, wrongAnswers: 0
    });
    await Submission.deleteMany({ username });
    await logActivity(`↺ Admin reset user ${username} — all data cleared including cheat history`, 'warn');
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/admin/update-passwords', async (req, res) => {
  // No-op for MongoDB version — passwords are set on /add-users
  await logActivity('🔑 Password update called (no-op in MongoDB mode)', 'ok');
  res.json({ success: true, updated: 100 });
});

// ─────────────────────────────────────────
// PUBLIC ROUTES
// ─────────────────────────────────────────
app.get('/api/leaderboard', async (req, res) => {
  try { res.json(await getLeaderboard()); }
  catch (err) { res.json([]); }
});

app.get('/api/status', async (req, res) => {
  try { res.json(await getCompStatus()); }
  catch (err) { res.json({ started: 0, ended: 0 }); }
});

// ─────────────────────────────────────────
// USER ROUTES
// ─────────────────────────────────────────
app.post('/api/user/details', async (req, res) => {
  const { username, name, class: cls, roll, phone, email } = req.body;
  try {
    await User.findOneAndUpdate({ username }, { name, class: cls, roll, phone, email });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/quit', async (req, res) => {
  const { username, finalScore } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  try {
    const now = new Date();
    await User.findOneAndUpdate({ username }, { disqualified: 'quit', last_active: now });
    await logActivity(`🚪 ${username} quit the competition with ${finalScore} pts`, 'warn');
    broadcast('user_status', { username, status: 'offline', reason: 'quit', ts: now.toISOString() });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/gameover', async (req, res) => {
  const { username, finalScore } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  try {
    const now = new Date();
    await User.findOneAndUpdate({ username }, { disqualified: 'gameover', last_active: now });
    await logActivity(`💀 ${username} game over — final score: ${finalScore} pts`, 'err');
    broadcast('user_status', { username, status: 'offline', reason: 'gameover', ts: now.toISOString() });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.post('/api/ping', async (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Missing username' });
  try {
    const now = new Date();
    await User.findOneAndUpdate({ username }, { last_active: now });
    broadcast('user_status', { username, status: 'online', ts: now.toISOString() });
    return res.json({ success: true, ts: now.toISOString() });
  } catch (err) { res.json({ success: false }); }
});

// Save progress (assignedQuestions, solved, wrongAnswers)
app.post('/save-progress', async (req, res) => {
  const { username, assignedQuestions, solved, score, wrongAnswers, disqualified, locked, sparedOnce } = req.body;
  try {
    const update = {};
    if (assignedQuestions !== undefined) update.assignedQuestions = assignedQuestions;
    if (solved !== undefined) update.solved = solved;
    if (score !== undefined) update.score = score;
    if (wrongAnswers !== undefined) update.wrongAnswers = wrongAnswers;
    if (disqualified !== undefined) update.disqualified = disqualified;
    if (locked !== undefined) update.locked = locked ? 1 : 0;
    if (sparedOnce !== undefined) { update.sparedOnce = sparedOnce; update.spared_once = sparedOnce ? 1 : 0; }
    await User.findOneAndUpdate({ username }, update);
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

app.get('/all-users', async (req, res) => {
  try {
    const users = await User.find({ role: 'competitor' }).lean();
    res.json({ success: true, users: users.map(userToRow) });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

// Legacy compatibility
app.get('/comp-state', async (req, res) => {
  try { const s = await getCompStatus(); res.json({ started: !!s.started, ended: !!s.ended }); }
  catch (err) { res.json({ started: false, ended: false }); }
});

app.post('/comp-state', async (req, res) => {
  const { started, ended } = req.body;
  try {
    await CompState.findOneAndUpdate({ key: 'state' }, { started: started ? 1 : 0, ended: ended ? 1 : 0 }, { upsert: true });
    broadcast('competition_status', await getCompStatus());
    res.json({ success: true });
  } catch (err) { res.json({ success: false, error: err.message }); }
});

// ─────────────────────────────────────────
// API 404
// ─────────────────────────────────────────
app.use('/api', (req, res) => {
  res.status(404).json({ error: `API route not found: ${req.method} ${req.path}` });
});

// ─────────────────────────────────────────
// START
// ─────────────────────────────────────────
server.listen(PORT, '0.0.0.0', () => {
  console.log(`\n🚀 HACK & CRACK Server running on http://0.0.0.0:${PORT}`);
  console.log(`📡 WebSocket active on ws://0.0.0.0:${PORT}`);
  console.log(`\n👤 Admin login: admin / adminhash@2006`);
  console.log(`👥 Users: user01–user100  (NO PASSWORD — username only)\n`);
});
