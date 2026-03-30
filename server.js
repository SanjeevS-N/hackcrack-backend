const express = require("express");
const cors = require("cors");
const mongoose = require("mongoose");
const http = require("http");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// ── MIDDLEWARE ──
app.use(cors());
app.use(express.json());
app.use(express.static(__dirname));

// ── MONGODB CONNECTION ──
const MONGO_URI = process.env.MONGO_URL || "mongodb+srv://Sanjev:Sanjeev123@hackandcrack.0ddndte.mongodb.net/hackandcrack?retryWrites=true&w=majority&appName=hackandcrack";

mongoose.connect(MONGO_URI)
  .then(() => console.log("✅ MongoDB Connected"))
  .catch((err) => console.error("❌ MongoDB Error:", err));

// ── USER MODEL ──
const userSchema = new mongoose.Schema({
  username: String,
  password: String,
  role: String,
  assignedQuestions: { type: Object, default: {} },
  solved: { type: Object, default: {} },
  score: { type: Number, default: 0 },
  locked: { type: Boolean, default: false },
  disqualified: { type: String, default: null },
  cheatCount: { type: Number, default: 0 },
  cheatFlag: { type: Object, default: null },
  sparedOnce: { type: Boolean, default: false },
  lastActive: { type: Date, default: null },
  personalDetails: { type: Object, default: null },
  wrongAnswers: { type: Number, default: 0 },
  loginTime: { type: Date, default: null }
});
const User = mongoose.model("User", userSchema);

// ── SUBMISSION MODEL ──
const submissionSchema = new mongoose.Schema({
  username: String,
  questionId: String,
  answer: String,
  correct: Boolean,
  points: { type: Number, default: 0 },
  submittedAt: { type: Date, default: Date.now }
});
const Submission = mongoose.model("Submission", submissionSchema);

// ── COMPETITION STATE MODEL ──
const compStateSchema = new mongoose.Schema({
  key: { type: String, default: 'state' },
  started: { type: Boolean, default: false },
  ended: { type: Boolean, default: false }
});
const CompState = mongoose.model("CompState", compStateSchema);

// ── LIVE FEED MODEL ──
const liveFeedSchema = new mongoose.Schema({
  msg: String,
  type: String,
  time: { type: Date, default: Date.now }
});
const LiveFeed = mongoose.model("LiveFeed", liveFeedSchema);

// ── WEBSOCKET — broadcast to all clients ──
function broadcast(event, payload) {
  const msg = JSON.stringify({ event, payload });
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) client.send(msg);
  });
}

wss.on('connection', async (ws) => {
  console.log('WS client connected. Total:', wss.clients.size);
  try {
    // Send current state on connect
    const state = await CompState.findOne({ key: 'state' });
    ws.send(JSON.stringify({ event: 'competition_status', payload: state || { started: false, ended: false } }));
    const lb = await getLeaderboard();
    ws.send(JSON.stringify({ event: 'leaderboard', payload: lb }));
    const feed = await LiveFeed.find().sort({ time: -1 }).limit(50);
    ws.send(JSON.stringify({ event: 'live_feed', payload: feed }));
  } catch(e) {}
});

// ── HELPERS ──
async function getLeaderboard() {
  const users = await User.find({ role: "competitor" })
    .select("username score solved assignedQuestions disqualified locked lastActive personalDetails sparedOnce cheatCount cheatFlag -_id")
    .sort({ score: -1 });
  return users;
}

async function logActivity(msg, type = 'info') {
  try {
    await LiveFeed.create({ msg, type });
    const count = await LiveFeed.countDocuments();
    if (count > 100) {
      const oldest = await LiveFeed.find().sort({ time: 1 }).limit(count - 100);
      await LiveFeed.deleteMany({ _id: { $in: oldest.map(e => e._id) } });
    }
    broadcast('activity', { msg, type, time: new Date() });
  } catch(e) {}
}

// ── ACTIVE SESSIONS ──
const activeSessions = new Map();

// ── TEST ROUTE ──
app.get("/", (req, res) => {
  res.send("HACK & CRACK Backend is running 🚀");
});

// ── ADD/RESET USERS ROUTE ──
app.get("/add-users", async (req, res) => {
  try {
    await User.deleteMany();
    await Submission.deleteMany();
    await LiveFeed.deleteMany();

    const users = [];
    for (let i = 1; i <= 70; i++) {
      const num = String(i).padStart(2, "0");
      users.push({
        username: `user${num}`,
        password: `pass${num}`,
        role: "competitor",
        assignedQuestions: {}, solved: {}, score: 0,
        locked: false, disqualified: null,
        cheatCount: 0, cheatFlag: null, sparedOnce: false,
        lastActive: null, personalDetails: null,
        wrongAnswers: 0, loginTime: null
      });
    }
    users.push({ username: "admin", password: "adminhash@2006", role: "admin" });
    await User.insertMany(users);

    await CompState.deleteMany();
    await CompState.create({ key: 'state', started: false, ended: false });

    broadcast('competition_status', { started: false, ended: false });
    broadcast('leaderboard', []);

    res.json({ success: true, message: "71 users inserted and competition reset!" });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── LOGIN ROUTE ──
app.post("/api/login", async (req, res) => {
  const { username, password } = req.body;
  if (!username || !password)
    return res.status(400).json({ error: 'Missing credentials' });

  try {
    // Admin check
    if (username === 'admin' && password === 'adminhash@2006') {
      return res.json({ success: true, role: 'admin' });
    }

    const user = await User.findOne({ username, password });
    if (!user) return res.status(401).json({ success: false, error: 'Invalid credentials' });
    if (user.locked) return res.status(403).json({ success: false, error: 'Your account is locked. Contact admin.' });

    const state = await CompState.findOne({ key: 'state' });
    if (!state || !state.started) return res.status(403).json({ success: false, error: 'Competition has not started yet. Please wait for admin to start.' });
    if (state.ended) return res.status(403).json({ success: false, error: 'Competition has ended. No further logins allowed.' });

    if (user.disqualified === 'quit')
      return res.status(403).json({ success: false, error: 'You have quit the competition. Your score has been saved.' });
    if (user.disqualified === 'gameover')
      return res.status(403).json({ success: false, error: 'Your session has ended. Your score has been saved.' });
    if (user.disqualified === 'pending')
      return res.status(403).json({ success: false, error: 'Your account is under admin review for cheating.' });
    if (user.disqualified === 'permanent')
      return res.status(403).json({ success: false, error: 'You have been permanently disqualified.' });

    const now = new Date();
    // Only set loginTime if not already set (preserve original for timer resume)
    const updateFields = { lastActive: now };
    if (!user.loginTime) updateFields.loginTime = now;
    await User.findOneAndUpdate({ username }, updateFields);
    activeSessions.set(username, Date.now());

    await logActivity(`🔐 ${username} logged in`, 'ok');
    broadcast('user_status', { username, status: 'online', ts: now });
    broadcast('leaderboard', await getLeaderboard());

    return res.json({ success: true, role: 'competitor', user: {
      username: user.username,
      score: user.score,
      solved: user.solved,
      assignedQuestions: user.assignedQuestions,
      disqualified: user.disqualified,
      personalDetails: user.personalDetails,
      sparedOnce: user.sparedOnce,
      wrongAnswers: user.wrongAnswers || 0,
      loginTime: user.loginTime || null
    }});
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// ── SAVE PROGRESS ROUTE ──
app.post("/save-progress", async (req, res) => {
  const { username, assignedQuestions, solved, score, disqualified, locked, cheatCount, cheatFlag, lastActive, sparedOnce, wrongAnswers } = req.body;
  try {
    const update = { assignedQuestions, solved, score };
    if (disqualified !== undefined) update.disqualified = disqualified;
    if (locked !== undefined) update.locked = locked;
    if (cheatCount !== undefined) update.cheatCount = cheatCount;
    if (cheatFlag !== undefined) update.cheatFlag = cheatFlag;
    if (lastActive !== undefined) update.lastActive = lastActive;
    if (sparedOnce !== undefined) update.sparedOnce = sparedOnce;
    if (wrongAnswers !== undefined) update.wrongAnswers = wrongAnswers;
    await User.findOneAndUpdate({ username }, update, { returnDocument: 'after' });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── GET PROGRESS ROUTE ──
app.get("/get-progress", async (req, res) => {
  const { username } = req.query;
  try {
    const user = await User.findOne({ username });
    if (user) {
      return res.json({
        success: true,
        assignedQuestions: user.assignedQuestions || {},
        solved: user.solved || {},
        score: user.score || 0,
        sparedOnce: user.sparedOnce || false,
        wrongAnswers: user.wrongAnswers || 0,
        loginTime: user.loginTime || null
      });
    }
    res.json({ success: false });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── SUBMIT ANSWER ROUTE ──
app.post("/api/submit", async (req, res) => {
  const { username, questionId, answer, correct, points } = req.body;
  if (!username || !questionId) return res.status(400).json({ error: 'Missing fields' });
  try {
    const user = await User.findOne({ username });
    if (!user) return res.status(404).json({ error: 'User not found' });
    if (user.disqualified) return res.status(403).json({ error: 'User disqualified' });

    // Check if already solved correctly
    const already = await Submission.findOne({ username, questionId, correct: true });
    if (already) return res.json({ success: false, error: 'Already solved' });

    // Save submission
    await Submission.create({ username, questionId, answer, correct, points: correct ? points : 0 });

    const emoji = correct ? '✅' : '❌';
    await logActivity(`${emoji} ${username} answered Q${questionId} — ${correct ? `+${points}pts` : 'wrong'}`, correct ? 'ok' : 'err');
    broadcast('leaderboard', await getLeaderboard());

    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── CHEAT ROUTE ──
app.post("/api/cheat", async (req, res) => {
  const { username, reason } = req.body;
  try {
    const user = await User.findOne({ username });
    if (!user) return res.status(404).json({ error: 'User not found' });

    const newCount = (user.cheatCount || 0) + 1;

    if (user.sparedOnce) {
      // 2nd offense — auto-disqualify permanently
      await User.findOneAndUpdate({ username }, {
        disqualified: 'permanent', locked: true,
        cheatCount: newCount, score: 0,
        cheatFlag: { reason, time: new Date(), spare: false }
      });
      await logActivity(`🔒 2ND OFFENSE AUTO-DISQUALIFIED: ${username} — ${reason}`, 'warn');
      broadcast('cheat_alert', { username, reason, autoDisqualified: true });
      broadcast('leaderboard', await getLeaderboard());
      broadcast('user_status', { username, status: 'offline', reason: 'permanent' });
      return res.json({ success: true, autoDisqualified: true });
    } else {
      // 1st offense — pending review
      await User.findOneAndUpdate({ username }, {
        disqualified: 'pending', locked: true,
        cheatCount: newCount, score: 0,
        cheatFlag: { reason, time: new Date(), spare: null }
      });
      await logActivity(`🚨 CHEATING DETECTED (1st offense): ${username} — ${reason}`, 'warn');
      broadcast('cheat_alert', { username, reason, autoDisqualified: false });
      broadcast('leaderboard', await getLeaderboard());
      broadcast('user_status', { username, status: 'offline', reason: 'pending' });
      return res.json({ success: true, autoDisqualified: false });
    }
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── CHEAT REVIEW ROUTE ──
app.post("/api/admin/cheat-review", async (req, res) => {
  const { username, action } = req.body;
  try {
    if (action === 'approve') {
      // Permanently disqualify
      await User.findOneAndUpdate({ username }, {
        disqualified: 'permanent', locked: true, score: 0
      });
      await logActivity(`🔒 Admin permanently disqualified ${username}`, 'warn');
      broadcast('cheat_decision', { username, decision: 'disqualified' });
    } else {
      // Spare — restore score from correct submissions
      const subs = await Submission.find({ username, correct: true });
      const restoredScore = subs.reduce((sum, s) => sum + (s.points || 0), 0);
      await User.findOneAndUpdate({ username }, {
        disqualified: null, locked: false,
        cheatCount: 0, cheatFlag: null,
        sparedOnce: true, score: restoredScore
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

// ── QUIT ROUTE ──
app.post("/api/quit", async (req, res) => {
  const { username, finalScore } = req.body;
  try {
    const now = new Date();
    await User.findOneAndUpdate({ username }, { disqualified: 'quit', lastActive: now });
    activeSessions.delete(username);
    await logActivity(`🚪 ${username} quit the competition with ${finalScore} pts`, 'warn');
    broadcast('user_status', { username, status: 'offline', reason: 'quit' });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── GAME OVER ROUTE ──
app.post("/api/gameover", async (req, res) => {
  const { username, finalScore } = req.body;
  try {
    const now = new Date();
    await User.findOneAndUpdate({ username }, { disqualified: 'gameover', lastActive: now });
    activeSessions.delete(username);
    await logActivity(`💀 ${username} game over — final score: ${finalScore} pts`, 'err');
    broadcast('user_status', { username, status: 'offline', reason: 'gameover' });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── LEADERBOARD ROUTE ──
app.get("/api/leaderboard", async (req, res) => {
  try {
    res.json(await getLeaderboard());
  } catch (err) {
    res.json([]);
  }
});

// ── COMPETITION STATE ROUTES ──
app.get("/comp-state", async (req, res) => {
  try {
    let state = await CompState.findOne({ key: 'state' });
    if (!state) state = await CompState.create({ key: 'state', started: false, ended: false });
    res.json({ started: state.started, ended: state.ended });
  } catch (err) {
    res.json({ started: false, ended: false });
  }
});

app.post("/comp-state", async (req, res) => {
  const { started, ended } = req.body;
  try {
    await CompState.findOneAndUpdate({ key: 'state' }, { started, ended }, { upsert: true });
    broadcast('competition_status', { started, ended });
    if (started && !ended) await logActivity('🚀 Competition STARTED by admin', 'ok');
    if (ended) {
      await logActivity('🏁 Competition ENDED by admin', 'warn');
      broadcast('competition_ended', { leaderboard: await getLeaderboard() });
    }
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── GET ALL USERS (admin) ──
app.get("/all-users", async (req, res) => {
  try {
    const users = await User.find({ role: "competitor" })
      .select("username score solved assignedQuestions disqualified locked lastActive cheatCount cheatFlag sparedOnce personalDetails -_id");
    res.json({ success: true, users });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── GET ALL SUBMISSIONS (admin) ──
app.get("/api/admin/submissions", async (req, res) => {
  try {
    const subs = await Submission.find().sort({ submittedAt: -1 }).limit(200);
    res.json(subs);
  } catch (err) {
    res.json([]);
  }
});

// ── LIVE FEED ROUTES ──
app.post("/live-feed", async (req, res) => {
  const { msg, type } = req.body;
  try {
    await logActivity(msg, type);
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false });
  }
});

app.get("/live-feed", async (req, res) => {
  try {
    const entries = await LiveFeed.find().sort({ time: -1 }).limit(50);
    res.json(entries);
  } catch (err) {
    res.json([]);
  }
});

// ── HEARTBEAT ROUTE ──
app.post("/heartbeat", async (req, res) => {
  const { username } = req.body;
  try {
    await User.findOneAndUpdate({ username }, { lastActive: new Date() });
    activeSessions.set(username, Date.now());
    broadcast('user_status', { username, status: 'online', ts: new Date() });
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false });
  }
});

// ── SESSION ROUTES ──
app.post("/session/start", (req, res) => {
  const { username } = req.body;
  activeSessions.set(username, Date.now());
  res.json({ success: true });
});

app.post("/session/end", (req, res) => {
  const { username } = req.body;
  activeSessions.delete(username);
  res.json({ success: true });
});

app.get("/session/check", (req, res) => {
  const { username } = req.query;
  const lastSeen = activeSessions.get(username);
  const isActive = lastSeen && (Date.now() - lastSeen) < 15000;
  res.json({ active: !!isActive });
});

// ── RESET SINGLE USER ──
app.post("/api/admin/reset-user", async (req, res) => {
  const { username } = req.body;
  try {
    await User.findOneAndUpdate({ username }, {
      score: 0, disqualified: null, cheatCount: 0,
      cheatFlag: null, locked: false, sparedOnce: false,
      lastActive: null, assignedQuestions: {}, solved: {},
      wrongAnswers: 0, loginTime: null
    });
    await Submission.deleteMany({ username });
    await logActivity(`↺ Admin reset user ${username}`, 'warn');
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── PERSONAL DETAILS ──
app.post("/api/user/details", async (req, res) => {
  const { username, name, class: cls, roll, phone, email } = req.body;
  try {
    await User.findOneAndUpdate({ username }, { personalDetails: { name, class: cls, roll, phone, email } });
    broadcast('leaderboard', await getLeaderboard());
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── START SERVER ──
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🚀 HACK & CRACK Server running on port ${PORT}`);
  console.log(`📡 WebSocket active`);
});
