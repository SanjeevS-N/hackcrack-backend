const express = require("express");
const cors = require("cors");
const mongoose = require("mongoose");

const app = express();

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
  lastActive: { type: Date, default: null }
});
const User = mongoose.model("User", userSchema);

// ── COMPETITION STATE MODEL ──
const compStateSchema = new mongoose.Schema({
  key: { type: String, default: 'state' },
  started: { type: Boolean, default: false },
  ended: { type: Boolean, default: false }
});
const CompState = mongoose.model("CompState", compStateSchema);

// ── TEST ROUTE ──
app.get("/", (req, res) => {
  res.send("Backend is running 🚀");
});

// ── ADD USERS ROUTE (run once) ──
app.get("/add-users", async (req, res) => {
  try {
    await User.deleteMany();
    const users = [];
    for (let i = 1; i <= 50; i++) {
      const num = String(i).padStart(2, "0");
      users.push({ username: `user${num}`, password: `pass${num}`, role: "competitor", assignedQuestions: {}, solved: {}, score: 0, locked: false, disqualified: null });
    }
    users.push({ username: "admin", password: "admin123", role: "admin", assignedQuestions: {}, solved: {}, score: 0 });
    await User.insertMany(users);

    // Reset competition state
    await CompState.deleteMany();
    await CompState.create({ key: 'state', started: false, ended: false });

    res.json({ success: true, message: "51 users inserted and competition reset!" });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── LOGIN ROUTE ──
app.post("/login", async (req, res) => {
  const { username, password } = req.body;
  try {
    const user = await User.findOne({ username, password });
    if (user) return res.json({ success: true, role: user.role });
    res.json({ success: false });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── SAVE PROGRESS ROUTE ──
app.post("/save-progress", async (req, res) => {
  const { username, assignedQuestions, solved, score, disqualified, locked, cheatCount, cheatFlag, lastActive } = req.body;
  try {
    const update = { assignedQuestions, solved, score };
    if (disqualified !== undefined) update.disqualified = disqualified;
    if (locked !== undefined) update.locked = locked;
    if (cheatCount !== undefined) update.cheatCount = cheatCount;
    if (cheatFlag !== undefined) update.cheatFlag = cheatFlag;
    if (lastActive !== undefined) update.lastActive = lastActive;
    await User.findOneAndUpdate(
      { username },
      update,
      { returnDocument: 'after' }
    );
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
        score: user.score || 0
      });
    }
    res.json({ success: false });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── LEADERBOARD ROUTE ──
app.get("/leaderboard", async (req, res) => {
  try {
    const users = await User.find({ role: "competitor" })
      .select("username score solved assignedQuestions -_id")
      .sort({ score: -1 });
    res.json(users);
  } catch (err) {
    res.json([]);
  }
});

// ── GET COMPETITION STATE ──
app.get("/comp-state", async (req, res) => {
  try {
    let state = await CompState.findOne({ key: 'state' });
    if (!state) state = await CompState.create({ key: 'state', started: false, ended: false });
    res.json({ started: state.started, ended: state.ended });
  } catch (err) {
    res.json({ started: false, ended: false });
  }
});

// ── SET COMPETITION STATE (admin only) ──
app.post("/comp-state", async (req, res) => {
  const { started, ended } = req.body;
  try {
    await CompState.findOneAndUpdate(
      { key: 'state' },
      { started, ended },
      { upsert: true, returnDocument: 'after' }
    );
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── GET ALL USERS (for admin dashboard) ──
app.get("/all-users", async (req, res) => {
  try {
    const users = await User.find({ role: "competitor" })
      .select("username score solved assignedQuestions disqualified locked lastActive cheatCount cheatFlag -_id");
    res.json({ success: true, users });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── LIVE FEED MODEL ──
const liveFeedSchema = new mongoose.Schema({
  msg: String,
  type: String,
  time: { type: Date, default: Date.now }
});
const LiveFeed = mongoose.model("LiveFeed", liveFeedSchema);

// ── ADD LIVE FEED ENTRY ──
app.post("/live-feed", async (req, res) => {
  const { msg, type } = req.body;
  try {
    await LiveFeed.create({ msg, type });
    // Keep only last 100 entries
    const count = await LiveFeed.countDocuments();
    if (count > 100) {
      const oldest = await LiveFeed.find().sort({ time: 1 }).limit(count - 100);
      await LiveFeed.deleteMany({ _id: { $in: oldest.map(e => e._id) } });
    }
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false });
  }
});

// ── GET LIVE FEED ──
app.get("/live-feed", async (req, res) => {
  try {
    const entries = await LiveFeed.find().sort({ time: -1 }).limit(50);
    res.json(entries);
  } catch (err) {
    res.json([]);
  }
});

// ── HEARTBEAT ROUTE (competitor sends ping every 30s) ──
app.post("/heartbeat", async (req, res) => {
  const { username } = req.body;
  try {
    await User.findOneAndUpdate(
      { username },
      { lastActive: new Date() }
    );
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false });
  }
});

// ── ACTIVE SESSIONS (prevent double login) ──
const activeSessions = new Map(); // username -> timestamp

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
  // Consider session active if pinged within last 60 seconds
  const isActive = lastSeen && (Date.now() - lastSeen) < 60000;
  res.json({ active: !!isActive });
});

// ── START SERVER ──
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
