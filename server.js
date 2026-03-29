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
  disqualified: { type: String, default: null }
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
  const { username, assignedQuestions, solved, score, disqualified, locked } = req.body;
  try {
    const update = { assignedQuestions, solved, score };
    if (disqualified !== undefined) update.disqualified = disqualified;
    if (locked !== undefined) update.locked = locked;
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
      .select("username score solved assignedQuestions disqualified locked lastActive -_id");
    res.json({ success: true, users });
  } catch (err) {
    res.json({ success: false, error: err.message });
  }
});

// ── START SERVER ──
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
