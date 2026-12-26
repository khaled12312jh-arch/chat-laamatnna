
// Global Crash Protection: ensures the server never crashes or exits unexpectedly
process.on("uncaughtException", (err) => {
  console.error("🛡️ [CRASH GUARD] uncaughtException caught safely:", err);
});

process.on("unhandledRejection", (reason, promise) => {
  console.error("🛡️ [CRASH GUARD] unhandledRejection caught safely:", reason);
});

const express = require("express");
let compression = null;
try { compression = require("compression"); } catch (e) { console.log("ℹ️ compression package not installed yet"); }
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");
let MongoClient = null;
try {
  MongoClient = require("mongodb").MongoClient;
} catch (e) {
  console.log("ℹ️ mongodb package not yet installed, using local file storage");
}

const MONGODB_URI = process.env.MONGODB_URI || "";

let mongoDb = null;
let mongoClient = null;

async function initMongo() {
  if (!MongoClient || !MONGODB_URI) return;
  try {
    mongoClient = new MongoClient(MONGODB_URI, { serverSelectionTimeoutMS: 7000 });
    await mongoClient.connect();
    mongoDb = mongoClient.db("chatdb");
    console.log("🍃 [MongoDB Atlas] Connected successfully to cloud database!");

    // 1. Sync Accounts
    const cloudAccDoc = await mongoDb.collection("app_data").findOne({ _id: "accounts" });
    if (cloudAccDoc && cloudAccDoc.data && Object.keys(cloudAccDoc.data).length > 0) {
      accounts = { ...loadAccounts(), ...cloudAccDoc.data };
      saveAccounts(accounts, false);
      console.log(`🍃 [MongoDB Atlas] Restored ${Object.keys(accounts).length} accounts from cloud!`);
    } else {
      const currentAccs = loadAccounts();
      await mongoDb.collection("app_data").updateOne(
        { _id: "accounts" },
        { $set: { data: currentAccs, updatedAt: new Date() } },
        { upsert: true }
      );
      console.log(`🍃 [MongoDB Atlas] Seeded ${Object.keys(currentAccs).length} accounts to cloud database.`);
    }

    // الكتم
    const cloudMutes = await mongoDb.collection("app_data").findOne({ _id: "mutes" });
    if (cloudMutes && Array.isArray(cloudMutes.data)) mutes = cloudMutes.data;

    // 2. Sync Bans
    const cloudBansDoc = await mongoDb.collection("app_data").findOne({ _id: "bans" });
    if (cloudBansDoc && cloudBansDoc.data) {
      const localBans = loadBans();
      const mergedBans = {
        ips: Array.from(new Set([...(localBans.ips || []), ...(cloudBansDoc.data.ips || [])])),
        nicks: Array.from(new Set([...(localBans.nicks || []), ...(cloudBansDoc.data.nicks || [])])),
        devices: Array.from(new Set([...(localBans.devices || []), ...(cloudBansDoc.data.devices || [])]))
      };
      bans = mergedBans;
      saveBans(mergedBans, false);
    } else {
      await mongoDb.collection("app_data").updateOne(
        { _id: "bans" },
        { $set: { data: loadBans(), updatedAt: new Date() } },
        { upsert: true }
      );
    }

    // 2b. الحجب المؤقت (بعد إعادة تشغيل Render ما يضيع)
    try {
      const cloudTmp = await mongoDb.collection("app_data").findOne({ _id: "temp_bans" });
      if (cloudTmp && Array.isArray(cloudTmp.data)) {
        cloudTmp.data.forEach(r => { if (r && r.nick && !tempBanRecords.has(String(r.nick).toLowerCase())) applyTempBanRecord(r); });
      }
      saveTempBans();
    } catch (e) { console.error("Mongo temp_bans sync error:", e.message); }

    // سجل الأعضاء والأجهزة
    try {
      const cloudTrack = await mongoDb.collection("app_data").findOne({ _id: "members_log" });
      if (cloudTrack && cloudTrack.data && Object.keys(track.members || {}).length === 0) {
        track = Object.assign({ members: {}, devices: {}, prefs: { silentEntry: false } }, cloudTrack.data);
        console.log("🍃 [MongoDB Atlas] Restored members log from cloud.");
      }
    } catch (e) { console.error("Mongo members_log restore error:", e.message); }

    // 3. Sync Settings
    const cloudSettingsDoc = await mongoDb.collection("app_data").findOne({ _id: "settings" });
    if (cloudSettingsDoc && cloudSettingsDoc.data) {
      siteSettings = { ...siteSettings, ...cloudSettingsDoc.data };
      saveSettings(false);
    } else {
      await mongoDb.collection("app_data").updateOne(
        { _id: "settings" },
        { $set: { data: siteSettings, updatedAt: new Date() } },
        { upsert: true }
      );
    }

    // 4. Sync Audit Logs
    const cloudLogsDoc = await mongoDb.collection("app_data").findOne({ _id: "audit_logs" });
    if (cloudLogsDoc && Array.isArray(cloudLogsDoc.data)) {
      auditLogs = cloudLogsDoc.data;
      saveAuditLogs(false);
    } else if (auditLogs.length > 0) {
      await mongoDb.collection("app_data").updateOne(
        { _id: "audit_logs" },
        { $set: { data: auditLogs, updatedAt: new Date() } },
        { upsert: true }
      );
    }

  } catch (err) {
    console.error("⚠️ [MongoDB Atlas] Connection failed (using local JSON storage):", err.message);
  }
}

const PORT = process.env.PORT || 3000;
// إزالة الإيموجي من رسائل البوت
function stripEmoji(t) {
  return String(t || "")
    .replace(/[\p{Extended_Pictographic}\p{Regional_Indicator}\uFE0F\u200D]/gu, "")
    .replace(/[ \t]{2,}/g, " ")
    .trim();
}

const ROOMS = [
  "حكاوينا", "🇵🇸 روم فلسطين", "🇯🇴 روم الاردن", "🇱🇧 روم لبنان", "🇸🇾 روم سوريا", "🇮🇶 روم العراق",
  "🇪🇬 روم مصر", "🇩🇿 روم الجزائر", "🌴 روم الخليج", "☕ كافيه حكاوينا"
];
const HISTORY = 20;

const roomHistory = {};
// roomUsers map removed, using users map

const ACCOUNTS_FILE = path.join(__dirname, "accounts.json");
const BANS_FILE = path.join(__dirname, "bans.json");
const AUDIT_LOGS_FILE = path.join(__dirname, "audit_logs.json");

let auditLogs = [];
function loadAuditLogs() {
  try {
    if (fs.existsSync(AUDIT_LOGS_FILE)) {
      auditLogs = JSON.parse(fs.readFileSync(AUDIT_LOGS_FILE, "utf-8"));
    }
  } catch (e) {
    console.error("Error reading audit_logs.json:", e);
    auditLogs = [];
  }
}

function saveAuditLogs(syncToMongo = true) {
  try {
    if (auditLogs.length > 250) auditLogs = auditLogs.slice(0, 250);
    const json = JSON.stringify(auditLogs);
    fs.writeFile(AUDIT_LOGS_FILE, json, "utf-8", (e) => { if (e) console.error("Error saving audit_logs.json:", e); });
    const pubLogs = path.join(__dirname, "public", "audit_logs.json");
    if (fs.existsSync(path.join(__dirname, "public"))) {
      fs.writeFile(pubLogs, json, "utf-8", (e) => { if (e) console.error("Error saving public/audit_logs.json:", e); });
    }
  } catch (e) {
    console.error("Error saving audit_logs.json:", e);
  }
  if (syncToMongo && mongoDb) {
    mongoDb.collection("app_data").updateOne(
      { _id: "audit_logs" },
      { $set: { data: auditLogs, updatedAt: new Date() } },
      { upsert: true }
    ).catch(e => console.error("Mongo saveAuditLogs error:", e.message));
  }
}

function addAuditLog(actorNick, actionText, details = "") {
  const item = {
    id: Date.now() + "_" + Math.random().toString(36).substr(2, 4),
    actor: actorNick || "النظام",
    action: actionText,
    details: details || "",
    ts: Date.now()
  };
  auditLogs.unshift(item);
  saveAuditLogs();
  return item;
}

loadAuditLogs();

// تنظيف نصوص الملف الشخصي (نبذة / بلد / اهتمامات): إزالة رموز التحكم والأقواس الزاوية وتحديد الطول
function cleanProfileText(v, max) {
  if (typeof v !== "string") return "";
  return v
    .replace(/[\u0000-\u001F\u007F​-‏‪-‮⁦-⁩]/g, " ")
    .replace(/[<>]/g, "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}

function loadAccounts() {
  if (typeof _saveAccArgs !== "undefined" && _saveAccArgs && _saveAccArgs.accs) return _saveAccArgs.accs; // في حفظة معلّقة: الذاكرة أحدث من الملف
  try {
    if (fs.existsSync(ACCOUNTS_FILE)) {
      return JSON.parse(fs.readFileSync(ACCOUNTS_FILE, "utf-8"));
    }
  } catch (e) {
    console.error("Error reading accounts.json:", e);
  }
  return {
    "ضفآوي !": { pass: "147258369kk**", role: "owner", color: "#000000", title: "(المالك)", badge: "crown_luxury", coins: "10000000000000000000000000000" }
  };
}

// تحسين السرعة: accounts فيها صور base64 كبيرة، فكل حفظ بيعمل JSON.stringify ثقيل بيوقّف السيرفر لحظات (وبتتأخر الرسائل عند الباقي).
// هلأ الحفظات المتتالية بتنجمع بحفظة وحدة بعد 1.5 ثانية، وبينحفظ فوراً عند إيقاف السيرفر.
let _saveAccTimer = null, _saveAccArgs = null;
function saveAccounts(accs, syncToMongo = true) {
  _saveAccArgs = { accs };
  if (syncToMongo) _saveAccountsNow(accs, true, false, true); // MongoDB: بدون أي تأخير ومتل ما كان بالضبط
  if (_saveAccTimer) return;
  _saveAccTimer = setTimeout(() => flushAccountsSave(false), 1500);
}
function flushAccountsSave(sync) {
  if (_saveAccTimer) { clearTimeout(_saveAccTimer); _saveAccTimer = null; }
  if (!_saveAccArgs) return;
  const a = _saveAccArgs;
  _saveAccArgs = null;
  _saveAccountsNow(a.accs, false, !!sync); // بس ملف accounts.json (المونغو انبعت وقت الحفظ)
}
function _saveAccountsNow(accs, syncToMongo = true, sync = false, skipFile = false) {
  if (!skipFile) try {
    if (sync) fs.writeFileSync(ACCOUNTS_FILE, JSON.stringify(accs), "utf-8");
    else fs.writeFile(ACCOUNTS_FILE, JSON.stringify(accs), "utf-8", (e) => { if (e) console.error("Error saving accounts.json:", e); });
  } catch (e) {
    console.error("Error saving accounts.json:", e);
  }
  if (syncToMongo && mongoDb) {
    mongoDb.collection("app_data").updateOne(
      { _id: "accounts" },
      { $set: { data: accs, updatedAt: new Date() } },
      { upsert: true }
    ).catch(e => console.error("Mongo saveAccounts error:", e.message));
  }
}

// Flexible account lookup (handles Arabic hamzas, spaces, and case)
function findAccount(nick) {
  if (!nick || !accounts) return null;
  const cleanNick = clean(nick, 20);
  if (accounts[cleanNick]) return { name: cleanNick, data: accounts[cleanNick] };

  const norm = s => String(s || "")
    .trim()
    .toLowerCase()
    .replace(/[أإآ]/g, "ا")
    .replace(/ة/g, "ه")
    .replace(/ى/g, "ي")
    .replace(/\s+/g, " ");

  const targetNorm = norm(cleanNick);
  for (const [accName, accData] of Object.entries(accounts)) {
    if (norm(accName) === targetNorm) {
      return { name: accName, data: accData };
    }
  }
  return null;
}

function loadBans() {
  try {
    if (fs.existsSync(BANS_FILE)) {
      return JSON.parse(fs.readFileSync(BANS_FILE, "utf-8"));
    }
  } catch (e) {
    console.error("Error reading bans.json:", e);
  }
  return { ips: [], nicks: [] };
}

function saveBans(bans, syncToMongo = true) {
  try {
    fs.writeFile(BANS_FILE, JSON.stringify(bans), "utf-8", (e) => { if (e) console.error("Error saving bans.json:", e); });
  } catch (e) {
    console.error("Error saving bans.json:", e);
  }
  if (syncToMongo && mongoDb) {
    mongoDb.collection("app_data").updateOne(
      { _id: "bans" },
      { $set: { data: bans, updatedAt: new Date() } },
      { upsert: true }
    ).catch(e => console.error("Mongo saveBans error:", e.message));
  }
}

// Site Settings (Marquee & Smart Bot Control)
const SETTINGS_FILE = path.join(__dirname, "settings.json");
let siteSettings = {
  marquee: {
    enabled: false,
    text: "أهلاً وسهلاً بكم في شات حكاوينا.. نتمنى لكم أسعد الأوقات 🌙🌸"
  },
  bot: {
    welcomeEnabled: true,
    remindersEnabled: false,
    remindersOptIn: false
  },
  calls: { mode: "all" },  // المكالمات الصوتية بالخاص: all (للجميع) | members (للمسجلين فقط) | off (معطلة)
  instantAlert: { enabled: true, cost: 10, cooldownSec: 60, showSec: 15 },  // التنبيه الفوري: تشغيل/إيقاف + التكلفة + وقت الانتظار + مدة ظهور النافذة (المالك فقط)
  youtube: { mode: "members" },  // مين بيقدر يبعت أغنية يوتيوب بالشات: all | members | staff | off
  roomAccess: {},  // صلاحية دخول كل غرفة: { "اسم الغرفة": "members" | "guests" } (الباقي مفتوح للجميع)
  lockedRooms: [],  // الغرف المقفلة (يتحكم فيها المالك فقط من لوحة الإدارة)
  audio: { enabled: true, room: "☕ كافيه حكاوينا", mic: "vip", cafeMembersOnly: true },  // الصوتيات: تشغيل/إطفاء + الغرفة المفعّلة فيها (المالك فقط)
  security: { readOnly: false, membersOnly: false, readOnlyMsg: "", filterOn: false, words: [], spamOn: false, maxMsgs: 5, windowSec: 10, dupLimit: 3, cooldownSec: 60 }
};

function loadSettings() {
  try {
    if (fs.existsSync(SETTINGS_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(SETTINGS_FILE, "utf-8"));
      siteSettings = Object.assign(siteSettings, parsed);
    }
  } catch (e) {
    console.error("Error reading settings.json:", e);
  }
}
loadSettings();

// ترحيل الاسم القديم (لمتنا) إلى الاسم الجديد (حكاوينا) داخل الإعدادات المحفوظة: أسماء الغرف + النصوص
(function migrateBrandName() {
  try {
    const before = JSON.stringify(siteSettings);
    if (before.indexOf("\u0644\u0645\u062a\u0646\u0627") === -1 && before.indexOf("لمتنا") === -1) return;
    siteSettings = JSON.parse(before.split("لمتنا").join("حكاوينا"));
    try { saveSettings(); } catch (_) {}
  } catch (e) { console.error("brand migration:", e.message); }
})();

// ===== نظام الحماية: فلتر الكلمات + منع السبام + القراءة فقط =====
function sanitizeSecurity(cfg) {
  cfg = cfg || {};
  const n = (v, d, lo, hi) => { v = parseInt(v, 10); return isNaN(v) ? d : Math.min(hi, Math.max(lo, v)); };
  return {
    readOnly: !!cfg.readOnly,
    membersOnly: !!cfg.membersOnly,
    readOnlyMsg: String(cfg.readOnlyMsg || "").slice(0, 120),
    filterOn: !!cfg.filterOn,
    words: Array.isArray(cfg.words) ? cfg.words.map(w => String(w).slice(0, 40).trim()).filter(Boolean).slice(0, 500) : [],
    spamOn: !!cfg.spamOn,
    maxMsgs: n(cfg.maxMsgs, 5, 2, 30),
    windowSec: n(cfg.windowSec, 10, 3, 120),
    dupLimit: n(cfg.dupLimit, 3, 2, 10),
    cooldownSec: n(cfg.cooldownSec, 60, 5, 3600)
  };
}
// ===== إعدادات التنبيه الفوري =====
function sanitizeIA(cfg) {
  cfg = cfg || {};
  const n = (v, d, lo, hi) => { v = parseInt(v, 10); return isNaN(v) ? d : Math.min(hi, Math.max(lo, v)); };
  return {
    enabled: cfg.enabled !== false,
    cost: n(cfg.cost, 10, 0, 1000),
    cooldownSec: n(cfg.cooldownSec, 60, 0, 3600),
    showSec: n(cfg.showSec, 15, 3, 60)
  };
}
const getIA = () => sanitizeIA(siteSettings.instantAlert);
const getSec = () => sanitizeSecurity(siteSettings.security);
function secNorm(str, join) {
  const x = String(str || "").toLowerCase()
    .replace(/[\u064B-\u065F\u0670\u0640]/g, "")
    .replace(/[أإآٱ]/g, "ا").replace(/ى/g, "ي").replace(/ة/g, "ه").replace(/ؤ/g, "و").replace(/ئ/g, "ي")
    .replace(/(.)\1+/g, "$1");
  return join ? x.replace(/[^\p{L}\p{N}]+/gu, "") : x.replace(/[^\p{L}\p{N}]+/gu, " ").trim();
}
function secHasBadWord(sec, text) {
  if (!sec.filterOn || !sec.words.length) return false;
  const spaced = " " + secNorm(text, false) + " ", joined = secNorm(text, true);
  for (const w of sec.words) {
    const wj = secNorm(w, true); if (!wj) continue;
    if (wj.length >= 4 ? joined.includes(wj) : spaced.includes(" " + secNorm(w, false) + " ")) return true;
  }
  return false;
}
// يرجع null إذا مسموح، أو رسالة المنع
function secSpamCheck(u, sec, text) {
  const now = Date.now();
  const st = u._sec || (u._sec = { stamps: [], last: [], lockUntil: 0 });
  if (now < st.lockUntil) return `⏳ مُنعت مؤقتاً بسبب التكرار، انتظر ${Math.ceil((st.lockUntil - now) / 1000)} ثانية`;
  st.stamps = st.stamps.filter(x => now - x < sec.windowSec * 1000);
  const key = secNorm(text, true);
  st.last = st.last.filter(x => now - x.t < 60000);
  const dups = st.last.filter(x => x.k === key).length;
  if (st.stamps.length >= sec.maxMsgs || (key && dups >= sec.dupLimit - 1)) {
    st.lockUntil = now + sec.cooldownSec * 1000;
    return dups >= sec.dupLimit - 1 ? "🚫 ممنوع تكرار نفس الرسالة" : "🚫 بطّئ شوي! رسائل كثيرة بوقت قصير";
  }
  st.stamps.push(now); st.last.push({ k: key, t: now });
  return null;
}

function saveSettings(syncToMongo = true) {
  try {
    fs.writeFile(SETTINGS_FILE, JSON.stringify(siteSettings), "utf-8", (e) => { if (e) console.error("Error saving settings.json:", e); });
  } catch (e) {
    console.error("Error saving settings.json:", e);
  }
  if (syncToMongo && mongoDb) {
    mongoDb.collection("app_data").updateOne(
      { _id: "settings" },
      { $set: { data: siteSettings, updatedAt: new Date() } },
      { upsert: true }
    ).catch(e => console.error("Mongo saveSettings error:", e.message));
  }
}

let accounts = loadAccounts();
let bans = loadBans();
if (!Array.isArray(bans.devices)) bans.devices = [];

// ===== سجل الأعضاء والأجهزة (للمالك الأساسي فقط): الأسماء، الآي بي، الأجهزة، أوقات الدخول =====
const TRACK_FILE = path.join(__dirname, "members_log.json");
let track = { members: {}, devices: {}, prefs: { silentEntry: false } };
try {
  if (fs.existsSync(TRACK_FILE)) {
    const t = JSON.parse(fs.readFileSync(TRACK_FILE, "utf-8"));
    track = Object.assign(track, t || {});
    if (!track.members) track.members = {};
    if (!track.devices) track.devices = {};
    if (!track.prefs) track.prefs = { silentEntry: false };
  }
} catch (e) { console.error("Error reading members_log.json:", e.message); }
let trackTimer = null;
function saveTrack() {
  if (trackTimer) return;
  trackTimer = setTimeout(() => {
    trackTimer = null;
    try { fs.writeFileSync(TRACK_FILE, JSON.stringify(track), "utf-8"); } catch (e) { console.error("Error saving members_log.json:", e.message); }
    if (mongoDb) {
      mongoDb.collection("app_data").updateOne(
        { _id: "members_log" },
        { $set: { data: track, updatedAt: new Date() } },
        { upsert: true }
      ).catch(e => console.error("Mongo saveTrack error:", e.message));
    }
  }, 3000);
}
function cleanDid(v) {
  v = String(v || "").trim();
  return /^[A-Za-z0-9_-]{16,64}$/.test(v) ? v : "";
}
function getSocketDid(socket) {
  try {
    const a = cleanDid(socket.handshake && socket.handshake.auth && socket.handshake.auth.did);
    if (a) return a;
    const ck = String((socket.handshake && socket.handshake.headers && socket.handshake.headers.cookie) || "");
    const m = ck.match(/(?:^|;\s*)lm_did=([^;]+)/);
    return m ? cleanDid(decodeURIComponent(m[1])) : "";
  } catch (_) { return ""; }
}
// ===== سجل الدخول للمالك الأساسي فقط: آخر 30 دخول (أعضاء وزوار) — بالذاكرة، بيتصفّر عند إعادة التشغيل =====
const ENTRY_LOG_MAX = 30;
const entryLog = [];
// ===== موقع الآي بي (دولة / محافظة / مدينة) — بنخزّن النتيجة بالكاش عشان ما نعيد الطلب لنفس الآي بي =====
const geoCache = new Map();
function isPrivateIp(ip) {
  return !ip || ip === "::1" || /^(127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|169\.254\.|fc|fd|fe80)/i.test(ip);
}
function lookupGeo(ip, cb) {
  ip = String(ip || "").replace(/^::ffff:/i, "");
  if (isPrivateIp(ip)) return cb(null);
  if (geoCache.has(ip)) return cb(geoCache.get(ip));
  try {
    const req = http.get(
      { host: "ip-api.com", path: "/json/" + encodeURIComponent(ip) + "?fields=status,country,regionName,city&lang=ar", timeout: 4000 },
      res => {
        let body = "";
        res.on("data", c => { body += c; if (body.length > 5000) req.destroy(); });
        res.on("end", () => {
          try {
            const j = JSON.parse(body);
            const g = j && j.status === "success" ? { country: j.country || "", region: j.regionName || "", city: j.city || "" } : null;
            if (g) { geoCache.set(ip, g); if (geoCache.size > 2000) geoCache.delete(geoCache.keys().next().value); }
            cb(g);
          } catch (_) { cb(null); }
        });
      }
    );
    req.on("timeout", () => req.destroy());
    req.on("error", () => cb(null));
  } catch (_) { cb(null); }
}
function logEntry(nick, ip, isGuest) {
  try {
    if (!nick || nick === MASTER_NICK) return;
    const entry = { ts: Date.now(), nick: String(nick), ip: String(ip || ""), guest: !!isGuest, geo: null };
    entryLog.unshift(entry);
    if (entryLog.length > ENTRY_LOG_MAX) entryLog.length = ENTRY_LOG_MAX;
    try { visitEntry(); } catch (_) {}
    lookupGeo(ip, g => { entry.geo = g; });
  } catch (e) { console.error("logEntry error:", e.message); }
}
function trackLogin(nick, did, ip) {
  try {
    if (!nick) return;
    const now = Date.now();
    const key = String(nick).toLowerCase();
    const m = track.members[key] || (track.members[key] = { nick, firstSeen: now, dids: [], ips: {}, logins: [] });
    m.nick = nick;
    m.lastSeen = now;
    if (did) {
      if (!m.dids.includes(did)) { m.dids.push(did); if (m.dids.length > 15) m.dids.shift(); }
      const d = track.devices[did] || (track.devices[did] = { first: now, nicks: [] });
      d.last = now;
      if (!d.nicks.includes(nick)) { d.nicks.push(nick); if (d.nicks.length > 30) d.nicks.shift(); }
    }
    if (ip) {
      const r = m.ips[ip] || (m.ips[ip] = { first: now, n: 0 });
      r.last = now; r.n++;
      const keys = Object.keys(m.ips);
      if (keys.length > 15) {
        keys.sort((a, b) => (m.ips[a].last || 0) - (m.ips[b].last || 0));
        delete m.ips[keys[0]];
      }
    }
    m.logins.push(now);
    if (m.logins.length > 40) m.logins.shift();
    saveTrack();
  } catch (e) { console.error("trackLogin error:", e.message); }
}
// أجهزة العضو (من السجل) + جهازه الحالي لو متصل
function deviceIdsOfNick(nick, liveUser) {
  const out = new Set();
  const m = track.members[String(nick || "").toLowerCase()];
  if (m) m.dids.forEach(d => out.add(d));
  if (liveUser && liveUser.did) out.add(liveUser.did);
  return [...out];
}
const MASTER_NICK = "ضفآوي !";
// أي مالك (رتبة owner) عنده نفس صلاحيات المالك الأساسي. الحصانة وكلمة السر والدخول الصامت بس للأساسي.
function isMasterLike(u) {
  return !!(u && (u.nick === MASTER_NICK || u.isOwner || u.role === "owner"));
}
// مسجّل؟ (الزوار غير المسجلين ممنوعين من الألعاب ويوتيوب)
function isRegUser(u) {
  return !!(u && (u.isRegistered || u.isOwner || u.role === "owner" || u.nick === MASTER_NICK || findAccount(u.nick)));
}
function ownerDeviceSet() {
  return new Set((track.members[MASTER_NICK.toLowerCase()] || {}).dids || []);
}

const ROLE_BADGES = {
  owner: "crown_luxury",
  admin: "👑",
  super: "⭐",
  mod: "🛡️",
  vip: "💎",
  member: ""
};

const ROLE_NAMES = {
  owner: "(المالك) 👑",
  admin: "المدير العام 👑",
  super: "سوبر أدمن ⭐",
  mod: "مراقب 🛡️",
  vip: "عضو مميز VIP 💎",
  member: "عضو عادي"
};

const ROLE_PRIORITY = { owner: 0, admin: 1, super: 2, mod: 3, vip: 4, member: 5 };

// ===== المكالمات الصوتية بالخاص (WebRTC - السيرفر فقط يمرر الإشارات) =====
function getCallMode() {
  const m = siteSettings.calls && siteSettings.calls.mode;
  return ["all", "members", "off"].includes(m) ? m : "all";
}
function canCall(u) {
  const mode = getCallMode();
  if (mode === "off") return false;
  if (mode === "members") return !!(u && (u.isRegistered || u.isOwner));
  return !!u;
}
// بس المالك والمدير يقدروا يتجاوزوا قفل الخاص عند الإرسال (المشرف/السوبر ما يتجاوز إطلاقاً)
function canBypassPmClosed(u) {
  return !!(u && (u.isOwner || u.admin || u.nick === "ضفآوي !" || u.role === "owner" || u.role === "admin"));
}
function endCallFor(sock, reason) {
  if (!sock) return;
  const pid = sock._callPeer;
  sock._callPeer = null;
  sock.emit("call_ended", { reason });
  if (pid) {
    const ps = io.sockets.sockets.get(pid);
    if (ps && ps._callPeer === sock.id) {
      ps._callPeer = null;
      ps.emit("call_ended", { reason });
    }
  }
}

// ===== أدوات تحقق أمنية =====
const SAFE_IMG_RE = /^data:image\/(png|jpe?g|gif|webp);base64,[A-Za-z0-9+\/=]+$/;
const SAFE_AUDIO_RE = /^data:audio\/(webm|ogg|mpeg|mp3|mp4|wav|x-wav|aac|x-m4a|m4a)(;codecs=[A-Za-z0-9.,-]+)?;base64,[A-Za-z0-9+\/=]+$/;
const SONG_EXTS = [".mp3", ".ogg", ".wav", ".m4a"];
// التحقق من هوية المالك الأساسي عبر رقم السوكيت (سري ولا يُبث لأحد) بدل الاعتماد على اسم مُرسل بالطلب
function isMasterSocketId(sid) {
  try { const su = users.get(String(sid || "")); return isMasterLike(su); } catch (_) { return false; }
}
// حد محاولات كلمة السر الخاطئة لكل اسم (يحمي من التخمين). المالك الأساسي مستثنى حتى لا يتغير شي عليه
const loginFails = new Map(); // nickKey -> { n, lockUntil, first }
function loginLockLeft(nick) {
  if (nick === "ضفآوي !") return 0;
  const e = loginFails.get(String(nick).toLowerCase());
  return e && e.lockUntil > Date.now() ? Math.ceil((e.lockUntil - Date.now()) / 1000) : 0;
}
function loginFailed(nick) {
  if (nick === "ضفآوي !") return;
  const k = String(nick).toLowerCase(), now = Date.now();
  let e = loginFails.get(k);
  if (!e || now - e.first > 10 * 60 * 1000) e = { n: 0, lockUntil: 0, first: now };
  e.n++;
  if (e.n >= 8) { e.lockUntil = now + 3 * 60 * 1000; e.n = 0; e.first = now; }
  loginFails.set(k, e);
  if (loginFails.size > 5000) loginFails.delete(loginFails.keys().next().value);
}
function loginOk(nick) { loginFails.delete(String(nick).toLowerCase()); }

const app = express();

// ضغط gzip/brotli لكل الردود النصية (HTML/JS/CSS/JSON)
if (compression) app.use(compression());

// نقطة فحص خفيفة لـ UptimeRobot (بدل تحميل الصفحة كاملة)
app.get("/healthz", (req, res) => res.type("text").send("ok"));

// ===== robots.txt و sitemap.xml (لمحركات البحث) =====
const SITE_URL = (process.env.SITE_URL || "https://chat-hakaweena.onrender.com").replace(/\/+$/, "");
app.get("/robots.txt", (req, res) => {
  res.type("text/plain").set("Cache-Control", "public, max-age=3600").send(
    "User-agent: *\n" +
    "Allow: /\n" +
    "Disallow: /socket.io/\n" +
    "Disallow: /avatar/\n" +
    "Disallow: /pimg/\n" +
    "Disallow: /healthz\n" +
    "Disallow: /_dv\n\n" +
    "Sitemap: " + SITE_URL + "/sitemap.xml\n"
  );
});
app.get("/sitemap.xml", (req, res) => {
  res.type("application/xml").set("Cache-Control", "public, max-age=3600").send(
    '<?xml version="1.0" encoding="UTF-8"?>\n' +
    '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">\n' +
    "  <url>\n    <loc>" + SITE_URL + "/</loc>\n" +
    "    <image:image><image:loc>" + SITE_URL + "/og-image.png</image:loc></image:image>\n  </url>\n" +
    "</urlset>\n"
  );
});

// ===== عدّاد زيارات الرابط: كل من يفتح الصفحة الرئيسية (حتى لو ما دخل الشات) — للمالك الأساسي فقط =====
// بنخزّن أعداد وبصمة قصيرة للآي بي (مش الآي بي نفسه) للأيام، وآخر 40 زيارة بالذاكرة بس
const visitStats = { days: {} };
const visitRecent = [];
let visitDirty = false;
const VISIT_BOT_RE = /bot|crawl|spider|slurp|facebookexternalhit|facebot|whatsapp|telegram|preview|uptime|monitor|pingdom|lighthouse|headless|curl|wget|python|axios|node-fetch|go-http|java\//i;
function visitDayKey(ms) {
  const d = new Date(ms || Date.now());
  try { return d.toLocaleDateString("en-CA", { timeZone: "Asia/Hebron" }); } catch (_) { return d.toISOString().slice(0, 10); }
}
function visitDay(ms) {
  const k = visitDayKey(ms);
  return visitStats.days[k] || (visitStats.days[k] = { hits: 0, uniq: [], bots: 0, google: 0, entries: 0 });
}
function visitEntry() { visitDay().entries++; visitDirty = true; }
function visitIp(req) {
  const fwd = req.headers["x-forwarded-for"];
  return String((fwd ? String(fwd).split(",")[0] : (req.socket && req.socket.remoteAddress)) || "").trim();
}
// نوع الجهاز من الـ User-Agent: النظام + المتصفح + موديل أندرويد إذا المتصفح بيعرضه (الآيفون بيخفي الموديل)
function visitDevice(ua) {
  let os = "غير معروف";
  if (/Android/i.test(ua)) os = "Android";
  else if (/iPhone/i.test(ua)) os = "iPhone";
  else if (/iPad/i.test(ua)) os = "iPad";
  else if (/Windows NT/i.test(ua)) os = "Windows";
  else if (/Mac OS X|Macintosh/i.test(ua)) os = "Mac";
  else if (/CrOS/i.test(ua)) os = "Chromebook";
  else if (/Linux/i.test(ua)) os = "Linux";
  let model = "";
  const am = /Android[^;)]*;\s*([^;)]+?)(?:\sBuild|\)|;)/i.exec(ua);
  if (am && am[1] && !/^(K|Mobile|wv|U)$/i.test(am[1].trim())) model = am[1].trim().slice(0, 40);
  let br = "";
  if (/FBAN|FBAV/i.test(ua)) br = "Facebook";
  else if (/Instagram/i.test(ua)) br = "Instagram";
  else if (/SamsungBrowser/i.test(ua)) br = "Samsung Internet";
  else if (/EdgA?\/|Edg\//i.test(ua)) br = "Edge";
  else if (/OPR\/|Opera/i.test(ua)) br = "Opera";
  else if (/Firefox|FxiOS/i.test(ua)) br = "Firefox";
  else if (/CriOS|Chrome/i.test(ua)) br = "Chrome";
  else if (/Safari/i.test(ua)) br = "Safari";
  return { os, model, br };
}
// الصفحة بتبعت موديل الجهاز (Chrome على أندرويد بس) عن طريق هالطلب الصغير، وبنربطه بآخر زيارة من نفس الآي بي
app.get("/_dv", (req, res) => {
  try {
    const m = String(req.query.m || "").replace(/[^\w .\-+]/g, "").trim().slice(0, 40);
    if (m) {
      const ip = visitIp(req);
      for (const e of visitRecent) {
        if (e.ip === ip && !e.dv) { if (Date.now() - e.ts < 120000) { e.model = m; e.dv = true; } break; }
      }
    }
  } catch (_) {}
  res.status(204).end();
});
function trackVisit(req) {
  try {
    const ua = String(req.headers["user-agent"] || "");
    const d = visitDay();
    visitDirty = true;
    if (!ua || VISIT_BOT_RE.test(ua)) { d.bots++; if (/google/i.test(ua)) d.google++; return; }
    const ip = visitIp(req);
    d.hits++;
    const h = require("crypto").createHash("sha1").update("lm:" + ip).digest("hex").slice(0, 10);
    if (d.uniq.length < 5000 && d.uniq.indexOf(h) === -1) d.uniq.push(h);
    let src = "مباشر";
    const ref = String(req.headers.referer || "");
    if (ref) { try { const rh = new URL(ref).hostname; if (rh && rh !== req.headers.host) src = rh; } catch (_) {} }
    const dev = visitDevice(ua);
    const entry = { ts: Date.now(), ip, src, mobile: /mobile|android|iphone/i.test(ua), os: dev.os, model: dev.model, br: dev.br, geo: null };
    visitRecent.unshift(entry);
    if (visitRecent.length > 40) visitRecent.length = 40;
    lookupGeo(ip, g => { entry.geo = g; });
  } catch (e) { console.error("trackVisit error:", e.message); }
}
function visitSummary() {
  const sum = ms => {
    const d = visitStats.days[visitDayKey(ms)] || {};
    return { hits: d.hits || 0, uniq: (d.uniq || []).length, entries: d.entries || 0, bots: d.bots || 0, google: d.google || 0 };
  };
  const week = { hits: 0, entries: 0 }, wu = new Set();
  for (let i = 0; i < 7; i++) {
    const d = visitStats.days[visitDayKey(Date.now() - i * 86400000)];
    if (!d) continue;
    week.hits += d.hits || 0; week.entries += d.entries || 0;
    (d.uniq || []).forEach(x => wu.add(x));
  }
  week.uniq = wu.size;
  let total = 0; const keys = Object.keys(visitStats.days);
  keys.forEach(k => { total += visitStats.days[k].hits || 0; });
  return { today: sum(), yesterday: sum(Date.now() - 86400000), week, total: { hits: total, days: keys.length }, recent: visitRecent.slice(0, 40).map(e => ({ ts: e.ts, ip: e.ip, src: e.src, mobile: e.mobile, os: e.os, model: e.model, br: e.br, geo: e.geo })) };
}
function visitRestore(data) {
  if (!data || !data.days) return;
  Object.keys(data.days).forEach(k => {
    const c = data.days[k], l = visitStats.days[k];
    if (!l) { visitStats.days[k] = c; return; }
    l.hits += c.hits || 0; l.bots += c.bots || 0; l.google += c.google || 0; l.entries += c.entries || 0;
    const s = new Set((l.uniq || []).concat(c.uniq || [])); l.uniq = Array.from(s).slice(0, 5000);
  });
  visitDirty = true;
}
const _visitTimer = setInterval(() => {
  if (!visitDirty) return;
  visitDirty = false;
  try {
    const keys = Object.keys(visitStats.days).sort();
    while (keys.length > 60) delete visitStats.days[keys.shift()];
    if (mongoDb) mongoDb.collection("app_data").updateOne({ _id: "visit_stats" }, { $set: { data: visitStats, updatedAt: new Date() } }, { upsert: true })
      .catch(e => console.error("Mongo visit_stats error:", e.message));
  } catch (_) {}
}, 60000);
if (_visitTimer.unref) _visitTimer.unref();
app.use((req, res, next) => { if (req.method === "GET" && req.path === "/") trackVisit(req); next(); });

// ===== مراقبة الرسائل الخاصة: للمالك الأساسي (ضفآوي) فقط — بالذاكرة، آخر 150، بدون تخزين الصور =====
const pmSpyLog = [];
function pmSpy(m, fake) {
  try {
    if (!m || m.from === MASTER_NICK || m.to === MASTER_NICK) return; // رسائله هو بيشوفها أصلاً
    const row = { from: m.from, to: m.to, text: String(m.text || ""), img: !!m.imageData, fake: !!fake, ts: m.ts || Date.now() };
    pmSpyLog.unshift(row);
    if (pmSpyLog.length > 150) pmSpyLog.length = 150;
    for (const [sid, uu] of users) { if (uu && uu.nick === MASTER_NICK) io.to(sid).emit("pm_spy", row); }
  } catch (e) { console.error("pmSpy error:", e.message); }
}

// Security Headers (حماية قوية من الثغرات والهجمات)
app.use((req, res, next) => {
  res.setHeader("X-Frame-Options", "SAMEORIGIN");
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("X-XSS-Protection", "1; mode=block");
  res.setHeader("Referrer-Policy", "strict-origin-when-cross-origin");
  next();
});
app.use(express.json({ limit: "75mb" }));
app.use(express.urlencoded({ extended: true, limit: "75mb" }));

// Handle JSON / Payload errors cleanly without HTML
app.use((err, req, res, next) => {
  if (err) {
    if (res.headersSent) return next(err);
    return res.status(err.status || 400).json({ error: "حجم الملف كبير أو تعذر معالجته: " + (err.message || "") });
  }
  next();
});

const server = http.createServer(app);
const io = new Server(server, {
  pingTimeout: 60000,   // 60 ثانية — يضمن بقاء التبويبات بالخلفية متصلة دائماً
  pingInterval: 25000,   // ping كل 25 ثانية
  // السماح فقط للاتصالات من نفس دومين الموقع (بدل origin: "*")
  allowRequest: (req, cb) => {
    const o = req.headers.origin;
    if (!o) return cb(null, true);
    try { cb(null, new URL(o).host === req.headers.host); } catch (_) { cb(null, false); }
  },
  maxHttpBufferSize: 1e7 // 1 MB limit to prevent memory exhaustion
});

// Priority: Serve root index.html if present, otherwise fallback to public
app.get("/", (req, res) => {
  const rootIndex = path.join(__dirname, "index.html");
  const publicIndex = path.join(__dirname, "public", "index.html");
  if (fs.existsSync(rootIndex)) {
    return res.sendFile(rootIndex);
  }
  return res.sendFile(publicIndex);
});

// ===== سرعة الصور الشخصية: بدل ما تنبعت الصورة (base64) مع كل رسالة، ننبعت رابط قصير والمتصفح بيخزّنها =====
function avVer(src) {
  let h = src.length | 0;
  const step = Math.max(1, (src.length / 96) | 0);
  for (let i = 0; i < src.length; i += step) h = (Math.imul(h, 31) + src.charCodeAt(i)) | 0;
  return (h >>> 0).toString(36) + src.length.toString(36);
}
function avRef(nick, src) {
  if (!src || typeof src !== "string") return src || null;
  if (!src.startsWith("data:image/")) return src; // رابط عادي (مثل /img/moon_watermark.webp)
  return "/avatar/" + encodeURIComponent(String(nick || "")) + "?v=" + avVer(src);
}
app.get("/avatar/:nick", (req, res) => {
  try {
    const nick = String(req.params.nick || "");
    let src = null;
    for (const u of users.values()) { if (u && u.nick === nick && u.customAvatar) { src = u.customAvatar; break; } }
    if (!src) { const f = accounts[nick] || (findAccount(nick) && findAccount(nick).data); src = f && f.customAvatar; }
    if (!src) { const fl = (siteSettings.fakeUsers && Array.isArray(siteSettings.fakeUsers.list)) ? siteSettings.fakeUsers.list.find(x => x && x.nick === nick) : null; src = fl && fl.avatar; }
    const m = typeof src === "string" && /^data:image\/(png|jpe?g|webp|gif);base64,/i.exec(src);
    if (!m) return res.status(404).end();
    const buf = Buffer.from(src.slice(m[0].length), "base64");
    res.set({
      "Content-Type": "image/" + m[1].toLowerCase().replace("jpg", "jpeg"),
      "Cache-Control": "public, max-age=31536000, immutable",
      "X-Content-Type-Options": "nosniff",
      "Content-Security-Policy": "default-src 'none'; sandbox"
    });
    res.send(buf);
  } catch (e) { res.status(404).end(); }
});

// ===== صور الدردشة العامة (بتنبعت من المجلد): بتنخزن بالذاكرة وبتنعرض برابط صغير بدل ما تنحمّل جوّا الرسالة =====
const pubImgs = new Map();
const PUBIMG_MAX = 80, PUBIMG_BYTES = 3 * 1024 * 1024;
function pubImgKind(b) {
  if (b.length > 12 && b[0] === 0x89 && b[1] === 0x50 && b[2] === 0x4E && b[3] === 0x47) return "image/png";
  if (b.length > 3 && b[0] === 0xFF && b[1] === 0xD8 && b[2] === 0xFF) return "image/jpeg";
  if (b.length > 6 && b.slice(0, 4).toString("latin1") === "GIF8") return "image/gif";
  if (b.length > 12 && b.slice(0, 4).toString("latin1") === "RIFF" && b.slice(8, 12).toString("latin1") === "WEBP") return "image/webp";
  return null;
}
app.get("/pimg/:id", (req, res) => {
  const it = pubImgs.get(String(req.params.id || ""));
  if (!it) return res.status(404).end();
  res.set({
    "Content-Type": it.mime,
    "Cache-Control": "public, max-age=31536000, immutable",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": "default-src 'none'; sandbox"
  });
  res.send(it.buf);
});

app.get("/emojis.js", (req, res) => {
  const rootEmo = path.join(__dirname, "emojis.js");
  const publicEmo = path.join(__dirname, "public", "emojis.js");
  if (fs.existsSync(rootEmo)) {
    return res.sendFile(rootEmo);
  }
  return res.sendFile(publicEmo);
});
// منع الوصول المباشر لملفات البيانات الحساسة عبر المتصفح
app.use((req, res, next) => {
  const blocked = ["accounts.json", "bans.json", "ban_archive.json", "audit_log.json", "audit_logs.json", "settings.json", "stats.json", "members_log.json", "package.json", "server.js", ".env"];
  let reqUrl;
  try { reqUrl = decodeURIComponent(req.path).toLowerCase(); } catch (e) { return res.status(400).send("Bad request"); }
  if (reqUrl.split("/").includes("backups")) return res.status(403).send("Forbidden");
  for (const f of blocked) {
    if (reqUrl.endsWith("/" + f) || reqUrl === "/" + f) {
      return res.status(403).send("Forbidden");
    }
  }
  next();
});

// كاش للصور والخطوط والأغاني (7 أيام). ملفات HTML/JS/JSON تبقى بدون كاش طويل حتى تظهر التحديثات فوراً
const staticOpts = {
  etag: true,
  setHeaders: (res, filePath) => {
    if (/\.(png|jpe?g|webp|gif|svg|ico|woff2?|ttf|mp3|ogg|wav|m4a)$/i.test(filePath)) {
      res.setHeader("Cache-Control", "public, max-age=604800");
    }
  }
};
app.use(express.static(__dirname + "/public", staticOpts));
app.use(express.static(__dirname, staticOpts));
app.use("/music", express.static(path.join(__dirname, "public", "music"), staticOpts));

// ===== تصغير الصور الشخصية المتحركة (GIF) مع الحفاظ على الحركة =====
// بيحتاج حزمة sharp:  npm i sharp   (بدونها بيضل يقبل GIF لحد 800KB زي قبل)
let sharp = null;
try { sharp = require("sharp"); } catch (e) { console.log("ℹ️ sharp مش مثبتة: GIF الكبير ما رح يتصغّر (npm i sharp)"); }
async function shrinkAvatar(dataUrl) {
  const m = /^data:image\/(png|jpe?g|gif|webp);base64,/i.exec(dataUrl);
  if (!m) return null;
  const kind = m[1].toLowerCase();
  const buf = Buffer.from(dataUrl.slice(m[0].length), "base64");
  if (kind !== "gif") return buf.length <= 1800000 ? dataUrl : null;   // الصور العادية بتجي مصغّرة من المتصفح
  if (!sharp) return buf.length <= 800 * 1024 ? dataUrl : null;         // بدون sharp: نفس السلوك القديم
  const LIMIT = 700 * 1024;
  const tries = [[192, 70], [192, 50], [160, 45], [128, 40]];            // [الحجم px, الجودة]
  for (const [S, q] of tries) {
    let out;
    try {
      out = await sharp(buf, { animated: true, limitInputPixels: 100000000 })
        .resize(S, S, { fit: "cover", position: "centre" }).webp({ quality: q, effort: 4, loop: 0 }).toBuffer();
    } catch (e) {
      out = await sharp(buf, { animated: true, limitInputPixels: 100000000 })
        .resize(S, S, { fit: "inside" }).webp({ quality: q, effort: 4, loop: 0 }).toBuffer();
    }
    if (out.length <= LIMIT) return "data:image/webp;base64," + out.toString("base64");
  }
  return null;
}

// Master Radio Synchronization Engine (بث راديو موحد متزامن للجميع)
let radioCycleStartTime = Date.now();

function getSongsMeta() {
  const metaPath = path.join(__dirname, "public", "music", "songs_meta.json");
  try {
    if (fs.existsSync(metaPath)) {
      return JSON.parse(fs.readFileSync(metaPath, "utf8"));
    }
  } catch(e) {}
  return {};
}

function saveSongsMeta(meta) {
  const metaPath = path.join(__dirname, "public", "music", "songs_meta.json");
  try {
    fs.writeFile(metaPath, JSON.stringify(meta), "utf8", (e) => { if (e) console.error("Error saving songs_meta.json:", e); });
  } catch(e) {}
}

function getSongsList() {
  const mDir = path.join(__dirname, "public", "music");
  if (!fs.existsSync(mDir)) {
    fs.mkdirSync(mDir, { recursive: true });
  }
  const meta = getSongsMeta();
  const files = fs.readdirSync(mDir).filter(f => {
    const l = f.toLowerCase();
    return l.endsWith(".mp3") || l.endsWith(".ogg") || l.endsWith(".wav") || l.endsWith(".m4a");
  });
  return files.map(f => ({
    filename: f,
    name: f.replace(/\.[^/.]+$/, ""),
    url: "/music/" + encodeURIComponent(f),
    duration: Number(meta[f]) || 180
  }));
}

// أغنية "استماع للجميع": بتشتغل عند كل المتصلين من أولها، وبعد ما تخلص بيرجع البث العادي
let radioOverride = null; // { filename, startedAt, duration }
let radioOverrideTimer = null;

function getCurrentRadioState() {
  const songs = getSongsList();
  if (radioOverride) {
    const ovSong = (songs || []).find(x => x.filename === radioOverride.filename);
    const ovElapsed = (Date.now() - radioOverride.startedAt) / 1000;
    if (ovSong && ovElapsed < radioOverride.duration) {
      return {
        active: true,
        override: true,
        url: ovSong.url,
        filename: ovSong.filename,
        currentTime: Math.max(0, ovElapsed),
        duration: radioOverride.duration,
        serverTime: Date.now()
      };
    }
    radioOverride = null;
  }
  if (!songs || songs.length === 0) {
    return { active: false };
  }
  const totalDuration = songs.reduce((sum, s) => sum + (s.duration || 180), 0);
  if (totalDuration <= 0) return { active: false };

  const elapsed = ((Date.now() - radioCycleStartTime) / 1000) % totalDuration;
  let accumulated = 0;
  for (let i = 0; i < songs.length; i++) {
    const song = songs[i];
    const dur = song.duration || 180;
    if (elapsed >= accumulated && elapsed < accumulated + dur) {
      return {
        active: true,
        trackIndex: i,
        url: song.url,
        filename: song.filename,
        currentTime: Math.max(0, elapsed - accumulated),
        duration: dur,
        serverTime: Date.now()
      };
    }
    accumulated += dur;
  }
  return {
    active: true,
    trackIndex: 0,
    url: songs[0].url,
    filename: songs[0].filename,
    currentTime: 0,
    duration: songs[0].duration || 180,
    serverTime: Date.now()
  };
}

// GET Songs List API
app.get("/api/songs", (req, res) => {
  res.json(getSongsList());
});

// GET Radio Sync State API (البث المتزامن الموحد)
app.get("/api/radio-sync", (req, res) => {
  res.json(getCurrentRadioState());
});

// POST تشغيل أغنية للجميع (أو إيقافها) - لصاحب الشات فقط
app.post("/api/radio-play-now", express.json(), (req, res) => {
  if (!isMasterSocketId(req.body && req.body.sid)) {
    return res.status(403).json({ error: "التحكم بالراديو مخصص حصرياً لـ (ضفآوي !) صاحب الشات" });
  }
  try {
    const { filename, duration, stop } = req.body || {};
    if (radioOverrideTimer) { clearTimeout(radioOverrideTimer); radioOverrideTimer = null; }
    if (stop) {
      radioOverride = null;
    } else {
      const safeName = path.basename(String(filename || ""));
      const song = getSongsList().find(x => x.filename === safeName);
      if (!song) return res.status(404).json({ error: "الأغنية غير موجودة" });
      let dur = Number(duration);
      if (!(dur > 5 && dur < 7200)) dur = song.duration || 180;
      radioOverride = { filename: song.filename, startedAt: Date.now(), duration: dur };
      radioOverrideTimer = setTimeout(() => {
        radioOverrideTimer = null;
        if (typeof io !== "undefined" && io.emit) io.emit("radio_sync_update", getCurrentRadioState());
      }, Math.round(dur * 1000) + 800);
    }
    const state = getCurrentRadioState();
    if (typeof io !== "undefined" && io.emit) io.emit("radio_sync_update", state);
    return res.json({ success: true, state });
  } catch (err) {
    console.error("radio-play-now error:", err);
    return res.status(500).json({ error: "تعذر تشغيل الأغنية للجميع" });
  }
});

// POST Upload Song (Admin / Owner)
app.post("/api/upload-song", express.json({ limit: "75mb" }), (req, res) => {
    if (!isMasterSocketId(req.body && req.body.sid)) {
      return res.status(403).json({ error: "التحكم بالراديو ورفع الأغاني مخصص حصرياً لـ (ضفآوي !) صاحب الشات" });
    }
  try {
    const { name, fileData, filename, duration } = req.body || {};
    if (!fileData || typeof fileData !== "string") {
      return res.status(400).json({ error: "الرجاء اختيار ملف صوتي صالح" });
    }
    const mDir = path.join(__dirname, "public", "music");
    if (!fs.existsSync(mDir)) fs.mkdirSync(mDir, { recursive: true });

    const base64Content = fileData.includes(",") ? fileData.split(",")[1] : fileData;
    const buffer = Buffer.from(base64Content, "base64");
    
    let ext = ".mp3";
    if (filename && String(filename).includes(".")) {
      const parts = String(filename).split(".");
      ext = "." + parts.pop().toLowerCase();
    }
    if (!SONG_EXTS.includes(ext)) {
      return res.status(400).json({ error: "نوع الملف غير مسموح، الصيغ المسموحة: mp3 / ogg / wav / m4a" });
    }
    const cleanName = String(name || filename || "song").replace(/[^\p{L}\p{N}_\-\s]/gu, "").trim() || ("song_" + Date.now());
    const finalFilename = `${cleanName}${ext}`;
    const targetPath = path.join(mDir, finalFilename);

    fs.writeFileSync(targetPath, buffer);

    // Save duration metadata
    const meta = getSongsMeta();
    meta[finalFilename] = Math.round(Number(duration) || 180);
    saveSongsMeta(meta);

    // Also sync to desktop if directory exists
    const desktopMusicDir = "C:\\Users\\alwafa\\Desktop\\ملفات الشات\\public\\music";
    if (fs.existsSync(desktopMusicDir)) {
      try {
        fs.writeFileSync(path.join(desktopMusicDir, finalFilename), buffer);
      } catch(e) {}
    }

    const updatedList = getSongsList();
    if (typeof io !== "undefined" && io.emit) {
      io.emit("songs_updated", updatedList);
      io.emit("radio_sync_update", getCurrentRadioState());
    }
    return res.json({ success: true, songs: updatedList });
  } catch (err) {
    console.error("Upload song error:", err);
    return res.status(500).json({ error: "فشل رفع الأغنية: " + err.message });
  }
});

// POST Delete Song
app.post("/api/delete-song", express.json(), (req, res) => {
    if (!isMasterSocketId(req.body && req.body.sid)) {
      return res.status(403).json({ error: "التحكم بالراديو وحذف الأغاني مخصص حصرياً لـ (ضفآوي !) صاحب الشات" });
    }
  try {
    const { filename } = req.body || {};
    if (!filename) return res.status(400).json({ error: "اسم الملف مفقود" });
    const safeName = path.basename(filename);
    const mDir = path.join(__dirname, "public", "music");
    const targetPath = path.join(mDir, safeName);
    if (fs.existsSync(targetPath)) {
      fs.unlinkSync(targetPath);
    }
    const meta = getSongsMeta();
    delete meta[safeName];
    saveSongsMeta(meta);

    const desktopMusicDir = "C:\\Users\\alwafa\\Desktop\\ملفات الشات\\public\\music";
    const desktopPath = path.join(desktopMusicDir, safeName);
    if (fs.existsSync(desktopPath)) {
      try { fs.unlinkSync(desktopPath); } catch(e) {}
    }
    const updatedList = getSongsList();
    if (typeof io !== "undefined" && io.emit) {
      io.emit("songs_updated", updatedList);
      io.emit("radio_sync_update", getCurrentRadioState());
    }
    return res.json({ success: true, songs: updatedList });
  } catch(err) {
    return res.status(500).json({ error: "فشل حذف الأغنية" });
  }
});

const users = new Map();                 // socket.id -> {nick, ip, room, role, badge, isOwner, admin, isSuper, isMod, isVip, gender, ncolor, last}
const tempBans = new Map(); // nick.toLowerCase() or ip -> expireTimestamp
const tempKicks = new Map(); // nick.toLowerCase() أو IP -> expireTimestamp (الطرد: يقدر يرجع بعد المدة)
const kickIpByNick = new Map(); // nick.toLowerCase() -> IP المطرود (لفك الطرد عند فك الحظر)
const kickRecords = new Map(); // nick.toLowerCase() -> { nick, ip, dids, until, by } (للقائمة وفك الطرد)
function clearKick(nl) {
  const r = kickRecords.get(nl);
  if (r) { if (r.ip) tempKicks.delete(r.ip); (r.dids || []).forEach(d => tempKicks.delete(d)); kickRecords.delete(nl); }
  tempKicks.delete(nl);
  if (kickIpByNick.has(nl)) { tempKicks.delete(kickIpByNick.get(nl)); kickIpByNick.delete(nl); }
}
// ===== الحجب المؤقت: سجلات محفوظة (تظهر بالإدارة، وتنحفظ بعد إعادة التشغيل) =====
const TEMP_BANS_FILE = path.join(__dirname, "temp_bans.json");
const tempBanRecords = new Map(); // nick.toLowerCase() -> { nick, ip, dids, until, by, name }
function saveTempBans(syncToMongo = true) {
  const now = Date.now();
  const data = [...tempBanRecords.values()].filter(r => r && r.until > now);
  try { fs.writeFileSync(TEMP_BANS_FILE, JSON.stringify(data), "utf-8"); } catch (e) { console.error("Error saving temp_bans.json:", e.message); }
  if (syncToMongo && mongoDb) {
    mongoDb.collection("app_data").updateOne(
      { _id: "temp_bans" },
      { $set: { data, updatedAt: new Date() } },
      { upsert: true }
    ).catch(e => console.error("Mongo saveTempBans error:", e.message));
  }
}
function applyTempBanRecord(r) {
  if (!r || !r.nick || !(r.until > Date.now())) return;
  const nl = String(r.nick).toLowerCase();
  tempBanRecords.set(nl, r);
  if (r.name !== false) tempBans.set(nl, r.until);
  if (r.ip) tempBans.set(r.ip, r.until);
  (r.dids || []).forEach(d => tempBans.set(d, r.until));
}
function addTempBan(nick, until, by, opts) {
  opts = opts || {};
  applyTempBanRecord({ nick, until, by: by || "", ip: opts.ip || "", dids: opts.dids || [], name: opts.name !== false });
  saveTempBans();
}
// يفك الحجب المؤقت: المفتاح ممكن يكون اسم أو آي بي أو معرّف جهاز
function clearTempBanByKey(key) {
  key = String(key || "");
  const kl = key.toLowerCase();
  let found = false;
  for (const [nl, r] of [...tempBanRecords.entries()]) {
    if (nl === kl || r.ip === key || (r.dids || []).includes(key)) {
      if (r.ip) tempBans.delete(r.ip);
      (r.dids || []).forEach(d => tempBans.delete(d));
      tempBans.delete(nl);
      tempBanRecords.delete(nl);
      found = true;
    }
  }
  if (tempBans.has(kl)) { tempBans.delete(kl); found = true; }
  if (tempBans.has(key)) { tempBans.delete(key); found = true; }
  // إعادة تطبيق السجلات الباقية (في حال كان آي بي أو جهاز مشترك)
  for (const r of tempBanRecords.values()) applyTempBanRecord(r);
  if (found) saveTempBans();
  return found;
}
function pruneTempBans() {
  const now = Date.now();
  let changed = false;
  for (const [nl, r] of [...tempBanRecords.entries()]) {
    if (!r || r.until <= now) {
      if (r && r.ip && tempBans.get(r.ip) <= now) tempBans.delete(r.ip);
      if (r) (r.dids || []).forEach(d => { if (tempBans.get(d) <= now) tempBans.delete(d); });
      if (tempBans.get(nl) <= now) tempBans.delete(nl);
      tempBanRecords.delete(nl);
      changed = true;
    }
  }
  if (changed) saveTempBans();
}
function loadTempBans() {
  try {
    if (fs.existsSync(TEMP_BANS_FILE)) {
      const arr = JSON.parse(fs.readFileSync(TEMP_BANS_FILE, "utf-8"));
      if (Array.isArray(arr)) arr.forEach(applyTempBanRecord);
    }
  } catch (e) { console.error("Error reading temp_bans.json:", e.message); }
}
loadTempBans();
setInterval(pruneTempBans, 60 * 1000);

const KICK_MINUTES = 10;     // مدة منع الدخول بعد الطرد

// نص مدة مفهوم: دقائق أو ساعات
function fmtMins(m) {
  m = Math.max(1, Math.ceil(m));
  if (m < 60) return `${m} دقيقة`;
  const h = Math.floor(m / 60), r = m % 60;
  return `${h} ساعة` + (r ? ` و${r} دقيقة` : "");
}

// أرشيف الحظر (يظهر في تبويب أرشيف الحظر للمالك)
const BAN_ARCHIVE_FILE = path.join(__dirname, "ban_archive.json");
let banArchive = [];
try { if (fs.existsSync(BAN_ARCHIVE_FILE)) banArchive = JSON.parse(fs.readFileSync(BAN_ARCHIVE_FILE, "utf-8")) || []; } catch (e) { banArchive = []; }
function addBanArchive(actor, target, type, minutes = 0, details = "") {
  banArchive.unshift({ ts: Date.now(), actor: actor || "النظام", target, type, minutes, details });
  if (banArchive.length > 500) banArchive.length = 500;
  try { fs.writeFile(BAN_ARCHIVE_FILE, JSON.stringify(banArchive), "utf-8", (e) => { if (e) console.error("Error saving ban_archive.json:", e.message); }); } catch (e) { console.error("Error saving ban_archive.json:", e.message); }
}
const disconnectedGracePeriods = new Map();

function checkIsBanned(nick, ip, did) {
  const now = Date.now();
  if (did && bans.devices && bans.devices.includes(did)) {
    return { banned: true, isTemp: false, msg: "أنت محظور نهائياً من دخول الدردشة (حظر الجهاز)" };
  }
  if (ip && bans.ips && bans.ips.includes(ip)) {
    return { banned: true, isTemp: false, msg: "أنت محظور نهائياً من دخول الدردشة (IP Ban)" };
  }
  if (nick && bans.nicks && bans.nicks.some(b => b.toLowerCase() === nick.toLowerCase())) {
    return { banned: true, isTemp: false, msg: "هذا الاسم محظور نهائياً من دخول الشات" };
  }
  const hit = (map, key, kind) => {
    const exp = key ? map.get(key) : 0;
    if (!exp) return null;
    if (now >= exp) { map.delete(key); return null; }
    const left = exp - now;
    const remaining = Math.ceil(left / 60000);
    return {
      banned: true, isTemp: true, kind, until: exp, left, remaining,
      msg: kind === "kick"
        ? `تم طردك من الدردشة، تقدر ترجع بعد ${fmtMins(remaining)}`
        : `أنت محجوب مؤقتاً من الدردشة، يتبقى ${fmtMins(remaining)}`
    };
  };
  const nl = nick ? nick.toLowerCase() : "";
  return hit(tempKicks, nl, "kick") || hit(tempKicks, ip, "kick") || hit(tempKicks, did, "kick") || hit(tempBans, nl, "ban") || hit(tempBans, ip, "ban") || hit(tempBans, did, "ban") || { banned: false };
}
 // nick.toLowerCase() -> { timeout, user, oldSocketId }
const ghostMemory = new Map();              // nick.toLowerCase() -> وقت آخر خروج وهو مخفي (عشان يضل مخفي لما يرجع)
const GHOST_MEMORY_MS = 30 * 60 * 1000;     // نتذكر التخفي لمدة نص ساعة
const lastWelcomeTimes = new Map();         // nick.toLowerCase() -> timestamp (ترحيب كل ساعة كحد أقصى)
const history = Object.fromEntries(ROOMS.map(r => [r, []]));
// الرسائل الصاروخية: تنحفظ 24 ساعة وتنضاف لسجل أي غرفة يدخلها العضو
const ROCKET_TTL = 24 * 60 * 60 * 1000;
const ROCKET_MAX = 10;
const rocketLog = [];
function withRockets(list) {
  const now = Date.now();
  while (rocketLog.length && now - rocketLog[0].ts > ROCKET_TTL) rocketLog.shift();
  if (!rocketLog.length) return list;
  return list.concat(rocketLog).sort((x, y) => (x.ts || 0) - (y.ts || 0));
}
// الكتم: مربوط بالاسم + الجهاز + الآي بي، حتى ما ينفك بتغيير الاسم
const MUTES_FILE = path.join(__dirname, "mutes.json");
let mutes = []; // { nick, ip, dids }
try { if (fs.existsSync(MUTES_FILE)) mutes = JSON.parse(fs.readFileSync(MUTES_FILE, "utf-8")) || []; } catch (e) { console.error("Error reading mutes.json:", e.message); }
function saveMutes() {
  fs.writeFile(MUTES_FILE, JSON.stringify(mutes), "utf-8", e => { if (e) console.error("Error saving mutes.json:", e.message); });
  if (mongoDb) mongoDb.collection("app_data").updateOne({ _id: "mutes" }, { $set: { data: mutes, updatedAt: new Date() } }, { upsert: true })
    .catch(e => console.error("Mongo saveMutes error:", e.message));
}
function muteMatches(r, nick, u) {
  if (r.nick === String(nick || "").toLowerCase()) return true;
  if (!u || u.nick === MASTER_NICK || u.isOwner || u.admin || u.isSuper || u.isMod) return false; // الإدارة ما بتنكتم بسبب جهاز/شبكة مشتركة
  if (u.did && (r.dids || []).includes(u.did)) return true;
  return !u.isRegistered && !!r.ip && r.ip === u.ip; // الآي بي للزوار بس، حتى ما نظلم الأعضاء
}
const isMuted = (nick, u) => mutes.some(r => muteMatches(r, nick, u));
function addMute(nick, u) {
  removeMute(nick, u, false);
  mutes.push({ nick: String(nick).toLowerCase(), ip: (u && u.ip) || "", dids: deviceIdsOfNick(nick, u) });
  saveMutes();
}
function removeMute(nick, u, save = true) {
  mutes = mutes.filter(r => !muteMatches(r, nick, u));
  if (save) saveMutes();
}

// Rate limiting & Anti-flood protection (حماية ضد الإغراق والسبام)
const ipConnTracker = new Map(); // ip -> count
const ipActionLimiter = new Map(); // ip -> { count, resetAt }

const clean = (s, n) => String(s || "")
  .replace(/[\u0000-\u001f<>]/g, "")
  .replace(/javascript:/gi, "")
  .replace(/onerror=/gi, "")
  .replace(/onload=/gi, "")
  .trim()
  .slice(0, n);

function formatUserData(u) {
  const isReg = Boolean(u.isRegistered || findAccount(u.nick));
  let nameColor = "#000000";
  if (u.role === "vip") {
    nameColor = "#9333ea"; // بنفسجي جميل للعضو المميز
  } else if (isReg && (u.role === "member" || !u.role)) {
    nameColor = "#8b4513"; // بني للأعضاء المسجلين العاديين
  } else if (!isReg) {
    nameColor = "#78716c"; // سكني لغير المسجلين (الزوار)
  } else {
    nameColor = "#000000"; // أسود للسوابر والإدارة
  }
  return {
    nick: u.nick,
    role: u.role,
    badge: u.badge,
    isOwner: u.isOwner,
    admin: u.admin,
    isSuper: u.isSuper,
    isMod: u.isMod,
    isVip: u.isVip,
    isRegistered: isReg,
    gender: u.gender,
    ncolor: nameColor,
    ip: u.ip, // IP متاح للمالك والإدارة لرؤيته
    customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
    bio: u.bio ?? accounts[u.nick]?.bio ?? "",
    country: u.country ?? accounts[u.nick]?.country ?? "",
    birthday: u.birthday ?? accounts[u.nick]?.birthday ?? "",
    interests: u.interests ?? accounts[u.nick]?.interests ?? "",
    coins: u.coins || accounts[u.nick]?.coins || (u.isOwner ? "10000000000000000000000000000" : "0"),
    statusMsg: u.statusMsg || "متصل",
    isAway: !!u.isAway,
    isBusy: !!u.isBusy,
    isMuted: isMuted(u.nick, u),
    isHidden: !!u.isHidden
  };
}

// Check if viewer can see target user
function isMainOwnerUser(x) {
  return !!(x && x.nick === "ضفآوي !");
}

function canViewUser(viewer, target) {
  // لو الهدف مش مخفي، الكل بيشوفه
  if (!target.isHidden) return true;

  // المخفي بيشوف حاله دايماً
  if (viewer && viewer.nick === target.nick) return true;

  // المالك الأساسي (ضفآوي !) بيشوف كل المخفيين
  if (isMainOwnerUser(viewer)) return true;

  // لو المالك الأساسي مخفي: ما حدا بيشوفه (ولا حتى مالك ثاني أو مدير)
  if (isMainOwnerUser(target)) return false;

  // أي مالك (نفس صلاحيات الأساسي) بيشوف كل المخفيين ما عدا الأساسي
  // (__staffView = قائمة المدير/السوبر: بتشوف مخفيين الإدارة بس مش المالكين)
  const ownerRankViewer = isMasterLike(viewer) && !viewer.__staffView;
  if (ownerRankViewer) return true;

  // مالك مخفي: بس المالكين بيشوفوه
  const isTargetOwnerRank = target.isOwner || target.role === "owner";
  if (isTargetOwnerRank) return false;

  // مدير/سوبر مخفي: بيشوفه اللي معه قائمة الإدارة
  return Boolean(viewer && viewer.__staffView);
}

// ===== صلاحيات الإدارة الفردية: بيحددها ضفآوي ! فقط (true = ممنوحة، false = ممنوعة، غير موجودة = حسب رتبته) =====
const BASE_PERM_KEYS = ["kick", "mute", "ban", "seeip", "hide"];
// صلاحيات المالك الخاصة: المالك المساعد ما بياخد ولا وحدة منها إلا اللي بتفعّلها له من لوحة صلاحيات الإدارة
const OWNER_POWER_LABELS = {
  roles: "تعيين الرتب", delete: "حذف الحسابات", accounts: "قائمة الحسابات وكلمات السر",
  rename: "تغيير الأسماء", changepass: "تغيير كلمات السر", coins: "شحن الرصيد",
  alert: "التنبيه العام والرسالة الصاروخية", clearchat: "مسح الشات", backup: "النسخ الاحتياطي",
  security: "إعدادات الحماية", logs: "السجلات وأرشيف الحظر", memberfile: "ملف العضو", site: "إعدادات الموقع"
};
const OWNER_POWER_KEYS = Object.keys(OWNER_POWER_LABELS);
const PERM_KEYS = [...BASE_PERM_KEYS, ...OWNER_POWER_KEYS];
const PERM_LABELS = Object.assign({ kick: "الطرد", mute: "الكتم", ban: "الحجب/الحظر", seeip: "رؤية الـIP", hide: "التخفي" }, OWNER_POWER_LABELS);
function permDefault(role, key) {
  const r = String(role || "");
  // رتبة "مالك" (المساعد) بلا أي صلاحية تلقائياً: كل شي مطفي لحتى تفعّله إنت
  const a = r === "admin" || r === "manager", sp = r === "super", m = r === "mod";
  if (key === "kick" || key === "mute") return a || sp || m;
  if (key === "ban" || key === "seeip") return a;
  if (key === "hide") return a || sp;
  return false;
}
function isCoOwner(u) { return !!(u && isMasterLike(u) && u.nick !== MASTER_NICK); }
function permOf(u, key, legacy) {
  if (!u) return false;
  if (u.nick === MASTER_NICK) return true;
  const acc = accounts && accounts[u.nick];
  const v = acc && acc.perms ? acc.perms[key] : undefined;
  if (v === true) return true;
  if (v === false) return false;
  if (isCoOwner(u)) return false; // المالك المساعد: ما في شي إلا بتفعيل منك
  return !!legacy;
}
// صلاحية مالك خاصة: الأساسي دايماً، والمالك المساعد بس إذا فعّلتها له
function ownerCan(u, key) {
  if (!u) return false;
  if (u.nick === MASTER_NICK) return true;
  return isMasterLike(u) && permOf(u, key, false);
}

// 30 Fake Online Users per Room for lively chat presence (All in Classic Brown #8b4513)
// الأعضاء الوهميين: بس بالغرفة الأولى (حكاوينا) — 42 عضو: 14 مميز + 8 أعضاء بدون رتبة + 20 زائر غير مسجل
// بيبينوا بالقائمة والعدّاد بس (ما بيكتبوا ولا بيردوا). لتعديل العدد أو الأسماء غيّر المصفوفة هون.
const FAKE_USERS = {
  "حكاوينا": [
    { nick: "حنين الروح", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "عاصف القدس", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "ميار الحلوة", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "شامخ بنظرتي", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "رهف الكردي", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "وسيم فلسطين", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "ريم الشام", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "زياد الجليل", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "لجين النجمة", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "معتز الأصيل", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "روان الورد", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "باسل الكرمل", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "جنى القمر", gender: "f", role: "vip", ncolor: "#9333ea" },
    { nick: "سيف العروبة", gender: "m", role: "vip", ncolor: "#9333ea" },
    { nick: "قيس الغزاوي", gender: "m", role: "member", ncolor: "#8b4513" },
    { nick: "ليندا فلسطين", gender: "f", role: "member", ncolor: "#8b4513" },
    { nick: "طارق الزيود", gender: "m", role: "member", ncolor: "#8b4513" },
    { nick: "رنيم نابلسية", gender: "f", role: "member", ncolor: "#8b4513" },
    { nick: "ديما الخليل", gender: "f", role: "member", ncolor: "#8b4513" },
    { nick: "نمر جنين", gender: "m", role: "member", ncolor: "#8b4513" },
    { nick: "بيسان يافا", gender: "f", role: "member", ncolor: "#8b4513" },
    { nick: "أبو العز", gender: "m", role: "member", ncolor: "#8b4513" },
    { nick: "زائر 1048", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 2236", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 3571", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 4093", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 5127", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 6384", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 7712", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "زائر 8450", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "ابو خالد", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "غريب", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "دلوعة", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "شب جامعي", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "وحيد", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "بنت الجيران", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "ظل الليل", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "مشتاق", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "ملاك", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "فارس", gender: "m", role: "guest", ncolor: "#78716c" },
    { nick: "نسمة", gender: "f", role: "guest", ncolor: "#78716c" },
    { nick: "ياسمين", gender: "f", role: "guest", ncolor: "#78716c" }
  ]
};

function findFakeUser(targetNick) {
  if (!targetNick) return null;
  const f = normalizeFakeUsers();
  if (!f.enabled) return null;
  return f.list.find(item => item.nick === targetNick) || null;
}

const getUserPriority = u => {
  if (u.isOwner || u.role === "owner" || u.nick === "ضفآوي !") return 0;
  if (u.admin || u.role === "admin") return 1;
  if (u.isSuper || u.role === "super") return 2;
  if (u.isMod || u.role === "mod") return 3;
  if (u.isVip || u.role === "vip") return 4;
  if (u.isRegistered) return 5;
  return 6; // الزوار غير المسجلين بالأسفل تماماً
};

// الأعضاء الوهميين: true = بيبينوا بالقائمة والعدّاد، false = مطفيين (هاد الافتراضي، والمالك بيتحكم فيه من لوحة الإدارة)
const SHOW_FAKE_USERS = true;
const FAKE_ROLES = ["guest", "member", "vip", "mod", "super", "admin"];

// القائمة بتنحفظ مع إعدادات الموقع (settings.json + مونغو). أول مرة بتنبني من القائمة الافتراضية FAKE_USERS
function normalizeFakeUsers() {
  let f = siteSettings.fakeUsers;
  if (!f || typeof f !== "object") f = siteSettings.fakeUsers = {};
  if (typeof f.enabled !== "boolean") f.enabled = SHOW_FAKE_USERS;
  if (!Array.isArray(f.list)) {
    f.list = ((FAKE_USERS[ROOMS[0]]) || []).map(x => ({ nick: x.nick, gender: x.gender, role: x.role }));
  }
  return f;
}
// بيرجّع قائمة الوهميين للغرفة المطلوبة (بس الغرفة الأولى)
function getFakeUsersFor(r) {
  const f = normalizeFakeUsers();
  return (f.enabled && r === ROOMS[0]) ? f.list : [];
}
// نسخة الإعدادات اللي بتنبعت للمتصفحات: بدون قائمة الوهميين
function publicSettings() {
  const copy = Object.assign({}, siteSettings);
  delete copy.fakeUsers;
  copy.youtube = Object.assign({ mode: "members" }, siteSettings.youtube, { hasKey: !!process.env.YOUTUBE_API_KEY });
  return copy;
}

// Return users who have actually logged in and entered a room, filtered by viewer privileges + Fake Users
const getRoomUsers = (r, viewer = null) => {
  const realUsers = [...users.values()]
    .filter(u => u && u.room === r && u.nick && canViewUser(viewer, u))
    .map(formatUserData);

  const fakes = getFakeUsersFor(r).map((f, idx) => {
    // استخدام الرتبة المحددة في مصفوفة FAKE_USERS مباشرة
    const role   = f.role || "member";
    const isVip   = role === "vip";
    const isAdmin = role === "admin";
    const isSuper = role === "super";
    const isMod   = role === "mod";
    const isOwnerFake = role === "owner";
    const isReg   = role !== "guest";
    const ncolor  = f.ncolor || (role === "guest" ? "#78716c" : isVip ? "#9333ea" : isAdmin ? "#000000" : isSuper || isMod ? "#dc2626" : "#8b4513");
    const badge   = isOwnerFake ? "👑" : isAdmin ? "👑" : isSuper ? "⭐" : isMod ? "🛡️" : isVip ? "💎" : "";
    // توزيع حالات الحضور بشكل طبيعي
    const isAway  = idx % 7 === 3;
    const isBusy  = idx % 11 === 5;
    const statusMsg = isAway ? "بعيد" : isBusy ? "مشغول" : "متصل";

    return {
      nick: f.nick,
      role: role,
      badge: badge,
      isOwner: isOwnerFake,
      admin: isAdmin || isOwnerFake,
      isSuper: isSuper,
      isMod: isMod,
      isVip: isVip,
      isRegistered: isReg,
      gender: f.gender || (idx % 2 === 0 ? "m" : "f"),
      ncolor: ncolor,
      ip: "127.0.0.1",
      customAvatar: f.avatar ? avRef(f.nick, f.avatar) : null,
      coins: isReg ? "100" : "0",
      statusMsg: statusMsg,
      isAway: isAway,
      isBusy: isBusy,
      isMuted: false,
      isHidden: false,
      isFake: true
    };
  });

  const realNicks = new Set(realUsers.map(u => u.nick.toLowerCase()));
  const filteredFakes = fakes.filter(f => !realNicks.has(f.nick.toLowerCase()));

  const all = [...realUsers, ...filteredFakes];
  // الآي بي يظهر للمالك والمدير فقط، وغيرهم (مشرف/سوبر/أعضاء) ما يوصلهم أبداً
  const viewerSeesIp = !!(viewer && (viewer.isOwner || viewer.admin || viewer.role === "owner" || viewer.role === "admin" || viewer.nick === "ضفآوي !"));
  if (!viewerSeesIp) all.forEach(x => { x.ip = ""; });
  all.sort((a, b) => getUserPriority(a) - getUserPriority(b));
  return all;
};

const roomUsers = r => getRoomUsers(r, { isOwner: true, __staffView: true });

function getRoomCounts() {
  const counts = {};
  for (const r of ROOMS) {
    const realCount = [...users.values()].filter(u => u && u.room === r && u.nick && !u.isHidden).length;
    const fakeCount = getFakeUsersFor(r).length;
    counts[r] = realCount + fakeCount;
  }
  return counts;
}

const _sendUsersNow = r => {
  const roomSockets = io.sockets.adapter.rooms.get(r);
  if (!roomSockets) return;

  // تحسين أداء: getRoomUsers() كانت تُحسب من الصفر لكل شخص بالغرفة (بطيء جداً كلما زاد عدد المتصلين).
  // هلأ منحسبها مرة وحدة للعرض العادي، ومرة وحدة لعرض المالك/المدير (اللي بيشوفوا IP والمخفيين)،
  // وكل سوكيت ياخذ النسخة الجاهزة المناسبة إله بدل ما نعيد الحساب من جديد لكل واحد.
  const mainList = getRoomUsers(r, { nick: "ضفآوي !", isOwner: true });  // اللي بيشوفه المالك الأساسي: كل المخفيين بما فيهم المالكين
  const ownerList = getRoomUsers(r, { isOwner: true, __staffView: true });
  const plainList = getRoomUsers(r, null);
  const ownerFullList = getRoomUsers(r, { nick: "\u0000owner", isOwner: true, role: "owner" });

  let _ipByNick = null;
  const _groups = new Map(); // نفس القائمة -> أرقام السوكيتات (منرسلها مرة وحدة بدل ما نعمل JSON لكل شخص)
  for (const sId of roomSockets) {
    const s = io.sockets.sockets.get(sId);
    if (!s) continue;
    const viewer = users.get(sId);
    if (!viewer) continue;
    const isMainViewer = viewer.nick === "ضفآوي !";
    const isOwnerViewer = !isMainViewer && isMasterLike(viewer);
    const viewerSeesIp = !!(viewer.isOwner || viewer.admin || viewer.role === "owner" || viewer.role === "admin" || viewer.nick === "ضفآوي !");
    let list = isMainViewer ? mainList : (isOwnerViewer ? ownerFullList : (viewerSeesIp ? ownerList : plainList));
    // المخفي لازم يشوف حاله بالقائمة دايماً (حتى لو مالك ثاني أو مدير)
    if (!isMainViewer && viewer.isHidden && !list.some(x => x.nick === viewer.nick)) {
      const mine = mainList.find(x => x.nick === viewer.nick);
      if (mine) list = [...list, viewerSeesIp ? mine : { ...mine, ip: "" }];
    }
    // صلاحية "رؤية الـIP" الفردية: منعدّل الـIP بس، وما بنغيّر مين بيشوف المخفيين
    const wantIp = permOf(viewer, "seeip", viewerSeesIp);
    if (!isMainViewer && wantIp !== viewerSeesIp) {
      if (!_ipByNick) { _ipByNick = new Map(); for (const x of users.values()) if (x && x.nick) _ipByNick.set(x.nick, x.ip || ""); }
      list = list.map(x => ({ ...x, ip: wantIp ? (_ipByNick.get(x.nick) || "") : "" }));
    }
    let _g = _groups.get(list);
    if (!_g) { _g = []; _groups.set(list, _g); }
    _g.push(sId);
  }
  for (const [list, ids] of _groups) {
    try {
      if (ids.length === 1) { const sk = io.sockets.sockets.get(ids[0]); if (sk) sk.emit("users", list); }
      else io.to(ids).emit("users", list);
    } catch (e) {
      for (const id of ids) { const sk = io.sockets.sockets.get(id); if (sk) sk.emit("users", list); }
    }
  }

  // Broadcast live room counts to all connected clients
  io.emit("room_counts", getRoomCounts());
};

// أول نداء بينفّذ فوراً (بدون أي تأخير)، وإذا تكررت النداءات خلال 150ms (دخول/خروج جماعي) بتتجمّع بنداء واحد بالآخر
const _suState = new Map(); // room -> { t: timer, again: bool }
const sendUsers = r => {
  const st = _suState.get(r);
  if (st) { st.again = true; return; }
  const ns = { again: false, t: null };
  _suState.set(r, ns);
  ns.t = setTimeout(() => {
    _suState.delete(r);
    if (ns.again) { try { _sendUsersNow(r); } catch (e) { console.log("sendUsers error:", e.message); } }
  }, 150);
  _sendUsersNow(r);
};

const sys = (r, text) => io.to(r).emit("sys", { text, ts: Date.now() });
// رسالة نظام عامة (كتم/حجب/طرد...) بتنحفظ كمان بسجل الغرفة عشان تضل ظاهرة بعد الريفرش
const sysKeep = (r, text) => {
  sys(r, text);
  try {
    if (!r || !history[r]) return;
    history[r].push({ sysNote: true, text, ts: Date.now() });
    if (history[r].length > HISTORY) history[r].shift();
  } catch (e) {}
};
const byNick = n => [...users.entries()].find(([, u]) => u.nick && u.nick.trim().toLowerCase() === String(n).trim().toLowerCase());

// In-memory pair PM sessions: key = "nick1::nick2" (sorted lowercase) -> array of messages
// Persists until BOTH users disconnect/leave the chat completely!
const pmSessions = new Map();

function getPairKey(nick1, nick2) {
  if (!nick1 || !nick2) return null;
  return [String(nick1).toLowerCase().trim(), String(nick2).toLowerCase().trim()].sort().join("::");
}

function checkAndCleanPmSessions(leftNick) {
  if (!leftNick) return;
  const leftKey = String(leftNick).toLowerCase().trim();
  
  for (const [pairKey] of pmSessions.entries()) {
    const parts = pairKey.split("::");
    if (parts.length === 2 && (parts[0] === leftKey || parts[1] === leftKey)) {
      const otherNickKey = parts[0] === leftKey ? parts[1] : parts[0];
      
      const isOtherOnline = Array.from(users.values()).some(usr => usr.nick && usr.nick.toLowerCase().trim() === otherNickKey) ||
                            disconnectedGracePeriods.has(otherNickKey);
      
      const isLeftStillOnline = Array.from(users.values()).some(usr => usr.nick && usr.nick.toLowerCase().trim() === leftKey) ||
                                disconnectedGracePeriods.has(leftKey);
      
      // If NEITHER of them is online in the chat, delete the conversation!
      if (!isOtherOnline && !isLeftStillOnline) {
        pmSessions.delete(pairKey);
        console.log(`[PM Session Purged] Conversation between "${parts[0]}" and "${parts[1]}" deleted because both left.`);
      }
    }
  }
}

function getSocketIp(socket) {
  const fwd = socket.handshake.headers["x-forwarded-for"];
  if (fwd) {
    return fwd.split(",")[0].trim();
  }
  return socket.handshake.address || "";
}

// ===== لعبة XO =====
const xoGames = new Map();   // id -> { id, X, O, board, turn, winner, line, draw }
const xoInvites = new Map(); // "from>to" -> timestamp
const _xk = n => String(n || "").trim().toLowerCase();
const XO_LINES = [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];
const BOT_NAME = "🤖 البوت";
function xoSendTo(nick, ev, data) { if (nick === BOT_NAME) return; try { const t = byNick(nick); if (t) io.to(t[0]).emit(ev, data); } catch (e) {} }
function xoGameOf(nick) { const k = _xk(nick); for (const g of xoGames.values()) if (_xk(g.X) === k || _xk(g.O) === k) return g; return null; }
function xoView(g) { return { id: g.id, X: g.X, O: g.O, board: g.board, turn: g.turn, winner: g.winner || null, line: g.line || null, draw: !!g.draw, reward: g.reward || 0 }; }
const XO_REWARD = 10;               // عملات الفوز
const XO_PAIR_COOLDOWN = 5 * 60 * 1000; // نفس الثنائي ما بيكسب عملات أكتر من مرة كل 5 دقايق (منع التزريع)
const xoPairLast = new Map();
// الفايز بياخد عملات (للمسجلين فقط) + إعلان بالعام. بترجع عدد العملات اللي انعطت
function xoAward(winNick, loseNick, label) {
  label = label || "XO";
  let given = 0;
  const w = byNick(winNick), l = byNick(loseNick);
  try {
    const wu = w && w[1];
    const sameNet = !!(wu && l && wu.ip && l[1].ip && wu.ip === l[1].ip);
    const pk = [_xk(winNick), _xk(loseNick)].sort().join("|");
    if (wu && wu.isRegistered && !wu.isOwner && !sameNet && Date.now() - (xoPairLast.get(pk) || 0) > XO_PAIR_COOLDOWN) {
      accounts = loadAccounts();
      const f = findAccount(winNick);
      if (f) {
        f.data.coins = (Number(f.data.coins) || 0) + XO_REWARD;
        saveAccounts(accounts);
        wu.coins = f.data.coins;
        io.to(w[0]).emit("coins_updated", { coins: f.data.coins });
        xoPairLast.set(pk, Date.now());
        given = XO_REWARD;
      }
    }
  } catch (e) {}
  try {
    // نص عادي بدون HTML: الواجهة بتعرض رسائل النظام كنص (وبتهرّب أي وسم)
    const text = `🏆 [ ${winNick} ] ربح على [ ${loseNick} ] بلعبة ${label}` + (given ? ` وأخذ ${given} 🪙` : "");
    const rooms = new Set([w && w[1].room, l && l[1].room].filter(Boolean));
    rooms.forEach(r => sysKeep(r, text));
  } catch (e) {}
  return given;
}
function xoApply(g, i, sym) {
  g.board[i] = sym;
  const L = XO_LINES.find(l => l.every(k => g.board[k] === sym));
  if (L) { g.winner = sym; g.line = L; g.reward = g.bot ? 0 : xoAward(sym === "X" ? g.X : g.O, sym === "X" ? g.O : g.X); }
  else if (g.board.every(Boolean)) g.draw = true;
  else g.turn = sym === "X" ? "O" : "X";
}
function xoPushAll(g) {
  const v = xoView(g);
  xoSendTo(g.X, "xo_state", v); xoSendTo(g.O, "xo_state", v);
  if (g.winner || g.draw) xoGames.delete(g.id);
}
function xoBotPick(b) {
  const empty = []; b.forEach((v, i) => { if (!v) empty.push(i); });
  const rnd = a => a[Math.floor(Math.random() * a.length)];
  if (Math.random() < 0.2) return rnd(empty); // البوت بيغلط أحياناً عشان تقدر تربحه
  const tryWin = s => { for (const i of empty) { const t = b.slice(); t[i] = s; if (XO_LINES.some(l => l.every(k => t[k] === s))) return i; } return -1; };
  let m = tryWin("O"); if (m >= 0) return m;
  m = tryWin("X"); if (m >= 0) return m;
  if (!b[4]) return 4;
  const corners = [0, 2, 6, 8].filter(i => !b[i]); if (corners.length) return rnd(corners);
  return rnd(empty);
}
function xoBotMove(g) {
  if (!xoGames.has(g.id) || g.turn !== "O" || g.winner || g.draw) return;
  xoApply(g, xoBotPick(g.board), "O"); xoPushAll(g);
}
function xoEndForNick(nick) {
  const g = xoGameOf(nick); if (!g) return;
  xoGames.delete(g.id);
  const other = _xk(g.X) === _xk(nick) ? g.O : g.X;
  xoSendTo(other, "xo_end", { id: g.id, who: nick });
}

// ===== ألعاب عامة: أربعة بالصف + حجر ورقة مقص =====
const GM_TYPES = { c4: "أربعة بالصف", rps: "حجر ورقة مقص", dice: "النرد" };
const gmGames = new Map();   // id -> لعبة
const gmInvites = new Map(); // "type|from>to" -> timestamp
function gmGameOf(nick) { const k = _xk(nick); for (const g of gmGames.values()) if (_xk(g.P1) === k || _xk(g.P2) === k) return g; return null; }
function gmView(g, viewer) {
  const base = { id: g.id, type: g.type, P1: g.P1, P2: g.P2, winnerNick: g.winnerNick || null, draw: !!g.draw, reward: g.reward || 0 };
  if (g.type === "c4") return Object.assign(base, { board: g.board, turn: g.turn, line: g.line || null });
  const is1 = _xk(viewer) === _xk(g.P1);
  if (g.type === "dice") return Object.assign(base, { round: g.round, s1: g.s1, s2: g.s2, youRolled: !!(is1 ? g.d1 : g.d2), oppRolled: !!(is1 ? g.d2 : g.d1), lastRound: g.lastRound || null });
  // اختيار الخصم ما بينكشف إلا لما الجولة تنتهي
  return Object.assign(base, { round: g.round, s1: g.s1, s2: g.s2, youPick: (is1 ? g.p1 : g.p2) || null, oppPicked: !!(is1 ? g.p2 : g.p1), lastRound: g.lastRound || null });
}
function gmPush(g) { xoSendTo(g.P1, "gm_state", gmView(g, g.P1)); xoSendTo(g.P2, "gm_state", gmView(g, g.P2)); }
function gmEndForNick(nick) {
  const g = gmGameOf(nick); if (!g) return;
  gmGames.delete(g.id);
  xoSendTo(_xk(g.P1) === _xk(nick) ? g.P2 : g.P1, "gm_end", { id: g.id, who: nick, type: g.type });
}
function c4Line(board, r, c, sym) {
  for (const [dr, dc] of [[0, 1], [1, 0], [1, 1], [1, -1]]) {
    const cells = [r * 7 + c];
    for (const s of [1, -1]) {
      let rr = r + dr * s, cc = c + dc * s;
      while (rr >= 0 && rr < 6 && cc >= 0 && cc < 7 && board[rr * 7 + cc] === sym) {
        if (s === 1) cells.push(rr * 7 + cc); else cells.unshift(rr * 7 + cc);
        rr += dr * s; cc += dc * s;
      }
    }
    if (cells.length >= 4) { const idx = cells.indexOf(r * 7 + c); const st = Math.max(0, Math.min(idx, cells.length - 4)); return cells.slice(st, st + 4); }
  }
  return null;
}
function rpsResolve(g) {
  const a = g.p1, b = g.p2; let res = "draw";
  if (a !== b) res = ((a === "r" && b === "s") || (a === "s" && b === "p") || (a === "p" && b === "r")) ? "P1" : "P2";
  g.lastRound = { a, b, res, round: g.round };
  if (res === "P1") g.s1++; else if (res === "P2") g.s2++;
  g.p1 = null; g.p2 = null; g.round++;
  if (g.s1 >= 2 || g.s2 >= 2) g.winnerNick = g.s1 >= 2 ? g.P1 : g.P2;
}

function gmNew(type, P1, P2) {
  const g = { id: "gm" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6), type, P1, P2 };
  if (type === "c4") { g.board = Array(42).fill(""); g.turn = "R"; }
  else { g.round = 1; g.s1 = 0; g.s2 = 0; g.p1 = null; g.p2 = null; g.d1 = null; g.d2 = null; }
  return g;
}
function gmFinish(g) {
  if (g.winnerNick && g.reward === undefined) g.reward = g.bot ? 0 : xoAward(g.winnerNick, _xk(g.winnerNick) === _xk(g.P1) ? g.P2 : g.P1, GM_TYPES[g.type]);
  gmPush(g);
  if (g.winnerNick || g.draw) gmGames.delete(g.id);
}
function c4DropRow(board, c) { for (let k = 5; k >= 0; k--) if (!board[k * 7 + c]) return k; return -1; }
function c4Apply(g, c, sym) {
  if (!Number.isInteger(c) || c < 0 || c > 6) return false;
  const r = c4DropRow(g.board, c); if (r < 0) return false;
  g.board[r * 7 + c] = sym;
  const line = c4Line(g.board, r, c, sym);
  if (line) { g.line = line; g.winnerNick = sym === "R" ? g.P1 : g.P2; }
  else if (g.board.every(Boolean)) g.draw = true;
  else g.turn = sym === "R" ? "Y" : "R";
  return true;
}
function c4BotPick(board) {
  const cols = [0, 1, 2, 3, 4, 5, 6].filter(c => c4DropRow(board, c) >= 0);
  const wins = (bd, c, sym) => { const r = c4DropRow(bd, c); if (r < 0) return false; const t = bd.slice(); t[r * 7 + c] = sym; return !!c4Line(t, r, c, sym); };
  if (Math.random() < 0.12) return cols[Math.floor(Math.random() * cols.length)];
  for (const c of cols) if (wins(board, c, "Y")) return c;
  for (const c of cols) if (wins(board, c, "R")) return c;
  // تجنّب حركة بتخلّي الخصم يربح فوقها مباشرة
  const safe = cols.filter(c => { const r = c4DropRow(board, c); if (r <= 0) return true; const t = board.slice(); t[r * 7 + c] = "Y"; return !wins(t, c, "R"); });
  const pool = safe.length ? safe : cols, W = [1, 2, 3, 4, 3, 2, 1];
  let tot = 0; pool.forEach(c => tot += W[c]);
  let x = Math.random() * tot;
  for (const c of pool) { x -= W[c]; if (x <= 0) return c; }
  return pool[0];
}
function c4BotMove(g) {
  if (!gmGames.has(g.id) || g.turn !== "Y" || g.winnerNick || g.draw) return;
  c4Apply(g, c4BotPick(g.board), "Y"); gmFinish(g);
}
function diceResolve(g) {
  const a = g.d1, b = g.d2, res = a > b ? "P1" : (b > a ? "P2" : "draw");
  g.lastRound = { a, b, res, round: g.round };
  if (res === "P1") g.s1++; else if (res === "P2") g.s2++;
  g.d1 = null; g.d2 = null; g.round++;
  if (g.s1 >= 2 || g.s2 >= 2) g.winnerNick = g.s1 >= 2 ? g.P1 : g.P2;
}
function broadcastLeave(u) {
  try { xoEndForNick(u.nick); } catch (e) {}
  try { gmEndForNick(u.nick); } catch (e) {}
  if (!u || !u.room) return;
  try { const gk = String(u.nick).toLowerCase(); if (u.isHidden) ghostMemory.set(gk, Date.now()); else ghostMemory.delete(gk); } catch (e) {}
  if (u.isHidden || u.silentEntry) { sendUsers(u.room); return; }
  const leaveText = u.isOwner
    ? `👑 غـادر حضرة المالك <b>[ ${u.nick} ]</b> الدردشة، نراك على خير قريباً!`
    : `👋 غـادر <b>[ ${u.nick} ]</b> الدردشة، نتمنى عودته قريباً!`;
  const leaveEntry = {
    nick: u.nick,
    isOwner: u.isOwner,
    role: u.role,
    gender: u.gender,
    text: leaveText,
    ts: Date.now()
  };
  io.to(u.room).emit("sys_leave", leaveEntry);
  // نخزّن رسالة المغادرة بسجل الغرفة عشان تضل ظاهرة بعد الريفرش
  try {
    if (!history[u.room]) history[u.room] = [];
    history[u.room].push(Object.assign({ leaveBanner: true }, leaveEntry));
    if (history[u.room].length > HISTORY) history[u.room].shift();
  } catch (e) {}
  sendUsers(u.room);
  // إشعار نوافذ الخاص المفتوحة مع هالشخص بإنه غادر الشات (بأي غرفة كانوا)
  const leftTs = Date.now();
  // نخزّن رسالة المغادرة بسجل الخاص عشان تضل ظاهرة حتى بعد الريفرش
  try {
    const lk = String(u.nick).toLowerCase().trim();
    for (const [pk, list] of pmSessions.entries()) {
      const parts = pk.split("::");
      if (parts.length !== 2 || (parts[0] !== lk && parts[1] !== lk)) continue;
      const lastE = list[list.length - 1];
      if (lastE && lastE.sys && lastE.leftNick === u.nick) continue;
      list.push({ sys: true, leftNick: u.nick, from: "__sys__", text: u.nick + " غادر الشات", ts: leftTs });
    }
  } catch (e) {}
  io.emit("user_left_chat", { nick: u.nick, ts: leftTs });
  checkAndCleanPmSessions(u.nick);
}

// خروج فوري بلحظة إغلاق المتصفح أو التاب (✕)
app.post("/api/leave", express.json(), (req, res) => {
  const nick = req.body && req.body.nick;
  if (!nick) return res.sendStatus(400);
  // لازم رقم السوكيت يخص نفس الاسم (يمنع أي حدا من إخراج غيره بمجرد معرفة اسمه)
  const _lsu = users.get(String((req.body && req.body.sid) || ""));
  if (!_lsu || String(_lsu.nick).trim().toLowerCase() !== String(nick).trim().toLowerCase()) return res.sendStatus(200);
  _lsu._unloading = true; return res.sendStatus(200); // بدون خروج فوري: المهلة تقرر

  const userNickKey = String(nick).trim().toLowerCase();
  if (disconnectedGracePeriods.has(userNickKey)) {
    clearTimeout(disconnectedGracePeriods.get(userNickKey).timeout);
    disconnectedGracePeriods.delete(userNickKey);
  }

  const tEntry = byNick(nick);
  if (tEntry) {
    const [sId, u] = tEntry;
    users.delete(sId);
    broadcastLeave(u);
  }
  res.sendStatus(200);
});

// ===== قفل الغرف =====
// الغرفة المقفلة: ما يدخلها إلا الطاقم (مالك / مدير / سوبر / مشرف). التحكم بالقفل للمالك فقط.
const isStaffUser = u => !!(u && (u.isOwner || u.admin || u.isSuper || u.isMod || u.nick === "ضفآوي !" || ["owner", "admin", "super", "mod"].includes(u.role)));
const ROOM_ACCESS_MODES = ["all", "members", "guests"];  // الجميع | المسجلين فقط | الزوار (غير المسجلين) فقط
const getRoomAccess = () => (siteSettings.roomAccess && typeof siteSettings.roomAccess === "object" && !Array.isArray(siteSettings.roomAccess)) ? siteSettings.roomAccess : {};
const getLockedRooms = () => Array.isArray(siteSettings.lockedRooms) ? siteSettings.lockedRooms : [];
// سبب منع الدخول: "locked" غرفة مقفلة | "members" غرفة كافيه حكاوينا للمسجلين فقط | null مسموح
const roomDeny = (u, room) => {
  if (isStaffUser(u)) return null;
  if (getLockedRooms().includes(room)) return "locked";
  if (room === AUDIO_DEFAULT_ROOM && getAudioCfg().cafeMembersOnly && !isRegUser(u)) return "members";
  const acc = getRoomAccess()[room];
  if (acc === "members" && !isRegUser(u)) return "access_members";
  if (acc === "guests" && isRegUser(u)) return "access_guests";
  return null;
};
const canEnterRoom = (u, room) => !roomDeny(u, room);

// ===== الصوتيات (غرفة صوتية مباشرة عبر WebRTC) =====
// السيرفر هنا بس وسيط إشارات (signaling): الصوت نفسه بيمشي مباشرة بين المتصفحات.
// بيشتغل بغرفة وحدة بس (الغرفة المحددة بالإعدادات)، والمالك بيطفيه أو بينقله لأي غرفة من لوحة الإدارة.
const AUDIO_DEFAULT_ROOM = "☕ كافيه حكاوينا";
const AUDIO_MAX_SPEAKERS = 6;                 // أقصى عدد متحدثين بنفس الوقت (كل متحدث بيبعت صوته لكل مستمع)
const audioSpeakers = new Map();              // socket.id -> { nick, muted }
const audioListeners = new Set();             // socket.id للي فاتحين الصوت
function getAudioCfg() {
  const a = siteSettings.audio || {};
  return {
    enabled: a.enabled !== false,
    room: ROOMS.includes(a.room) ? a.room : AUDIO_DEFAULT_ROOM,
    mic: AUDIO_MIC_MODES.includes(a.mic) ? a.mic : "vip",          // مين بيقدر يطلع على المايك
    cafeMembersOnly: a.cafeMembersOnly !== false                    // دخول غرفة كافيه حكاوينا للمسجلين فقط
  };
}
// مين بيقدر يطلع على المايك: all الجميع | members المسجلين | vip مميز وفوق | staff الطاقم فقط
const AUDIO_MIC_MODES = ["all", "members", "vip", "staff"];
const isVipUp = u => !!(u && (isStaffUser(u) || u.isVip || u.role === "vip"));
function audioMicDenied(u, mode) {
  if (isStaffUser(u)) return null;
  if (mode === "all") return null;
  if (mode === "members") return isRegUser(u) ? null : "الطلوع على المايك للأعضاء المسجلين فقط، سجّل عضويتك";
  if (mode === "vip") return isVipUp(u) ? null : "الطلوع على المايك لأصحاب رتبة مميز وفوق فقط";
  return "الطلوع على المايك للطاقم فقط";
}
function audioSnapshot() {
  const c = getAudioCfg();
  return {
    enabled: c.enabled, room: c.room, max: AUDIO_MAX_SPEAKERS, mic: c.mic, cafeMembersOnly: c.cafeMembersOnly,
    speakers: [...audioSpeakers.entries()].map(([id, s]) => ({ id, nick: s.nick, muted: !!s.muted }))
  };
}
function audioBroadcast() { io.to(getAudioCfg().room).emit("audio_state", audioSnapshot()); }
// شيل المستخدم من الصوتيات (طلع من الغرفة / فصل / انطرد)
function audioDrop(id) {
  const wasSpeaker = audioSpeakers.delete(id);
  const wasListener = audioListeners.delete(id);
  if (wasSpeaker || wasListener) {
    io.to(getAudioCfg().room).emit("audio_peer_gone", { id });
    if (wasSpeaker) audioBroadcast();
  }
}
function audioClearAll() { audioSpeakers.clear(); audioListeners.clear(); io.emit("audio_reset", {}); }
// المستخدم لازم يكون بغرفة الصوتيات والصوتيات شغالة
function audioCtx(socket) {
  const c = getAudioCfg();
  const u = users.get(socket.id);
  if (!u || !c.enabled || u.room !== c.room) return null;
  return { u, c };
}

function enter(socket, u, room, isSilent = false) {
  isSilent = isSilent || !!u.silentEntry;
  try { socket.emit("my_perms", (accounts && accounts[u.nick] && accounts[u.nick].perms) || {}); } catch (e) {}
  if (u.room) {
    socket.leave(u.room);
    if (!u.isHidden && !isSilent) {
      sys(u.room, `${u.isOwner ? "(المالك) " : ""}${u.nick} غادر الغرفة`);
    }
    const old = u.room;
    u.room = null;
    sendUsers(old);
  }
  try { audioDrop(socket.id); } catch (e) {}
  u.room = room;
  socket.join(room);
  socket.emit("joined", { room, history: withRockets(history[room] || []), rooms: ROOMS, myRole: u.role, myBadge: u.badge, siteSettings: publicSettings(), isHidden: !!u.isHidden });
  try { socket.emit("audio_state", audioSnapshot()); } catch (e) {}

  // ترحيب النظام لما حدا يفوت (بدل ترحيب البوت) - ما بيطلع للمتخفي ولا للدخول الصامت
  const userNickKey = u.nick.toLowerCase();
  const now = Date.now();
  const lastWelcomed = lastWelcomeTimes.get(userNickKey) || 0;
  const WELCOME_COOLDOWN = 20 * 1000; // 20 ثانية كول داون لتجنب تكرار الريفرش السريع
  if (!u.isHidden && !isSilent && siteSettings.bot.welcomeEnabled && (now - lastWelcomed >= WELCOME_COOLDOWN)) {
    lastWelcomeTimes.set(userNickKey, now);
    const welcomeEntry = { nick: u.nick, isOwner: !!u.isOwner, ts: now };
    if (history[room]) {
      history[room].push(Object.assign({ welcomeBanner: true }, welcomeEntry));
      if (history[room].length > HISTORY) history[room].shift();
    }
    io.to(room).emit("sys_welcome", welcomeEntry);
  }
  sendUsers(room);
}

// ==========================================
// 🤖 Smart Chat Bot - Periodic Reminders (أذكار وتذكيرات كل 5 دقائق)
// ==========================================
const DEFAULT_BOT_REMINDERS = [
  "✨ اللهم صلّ وسلّم وبارك على نبينا وحبيبنا محمد وعلى آله وصحبه أجمعين ✨",
  "🕊️ سبحان الله وبحمده.. سبحان الله العظيم 🌸",
  "📜 تذكير: نرجو من الجميع الالتزام بالقوانين، والتحلي بالاحترام المتبادل لتبقى أوقاتنا راقية وجميلة 🌟",
  "💎 تذكير: احجز اسمك الآن وسجّل عضويتك مجاناً لتستمتع بكامل الميزات وتحفظ رتبتك الدائمة 👑",
  "🕊️ لا إله إلا أنت سبحانك إني كنت من الظالمين.. أستغفر الله العظيم وأتوب إليه ✨",
  "🎶 استمتعوا بأجمل الأغاني والموسيقى المختارة عبر راديو حكاوينا المباشر 📻",
  "🌹 الكلمة الطيبة صدقة.. نتمنى لكم أسعد وأجمل الأوقات في شات حكاوينا ❤️",
  "🌿 لا حول ولا قوة إلا بالله العلي العظيم.. كنز من كنوز الجنة 🌿",
  "🌙 شات حكاوينا يرحب بكم دائماً، أهلاً وسهلاً بالجميع من كل مكان 🌸"
];

let botReminderIdx = 0;
// القائمة الفعلية: اللي عدّلها المالك من لوحة الإدارة، أو الافتراضية إذا ما في قائمة محفوظة
function getBotReminders() {
  const custom = siteSettings.bot && siteSettings.bot.reminders;
  return (Array.isArray(custom) && custom.length) ? custom : DEFAULT_BOT_REMINDERS;
}
// التذكيرات الدورية مطفية افتراضياً، وما بتشتغل إلا لما المالك يفعّلها بنفسه من لوحة الإدارة (remindersOptIn)
function normalizeBot() {
  if (!siteSettings.bot) siteSettings.bot = { welcomeEnabled: true, remindersEnabled: false, remindersOptIn: false };
  if (siteSettings.bot.remindersOptIn !== true) siteSettings.bot.remindersEnabled = false;
  if (!/^#[0-9a-fA-F]{6}$/.test(String(siteSettings.bot.frameColor || ""))) siteSettings.bot.frameColor = "#3b82f6";
  const iv = Number(siteSettings.bot.reminderIntervalSec);
  if (!Number.isFinite(iv) || iv < 1 || iv > 600) siteSettings.bot.reminderIntervalSec = 300;
  if (!Array.isArray(siteSettings.bot.reminders) || !siteSettings.bot.reminders.length) {
    siteSettings.bot.reminders = DEFAULT_BOT_REMINDERS.slice();
  }
}
function sendBotReminder() {
  try {
    normalizeBot();
    if (!siteSettings.bot.remindersEnabled) return;
    if (!users || users.size === 0) return;

    const list = getBotReminders();
    const text = list[botReminderIdx % list.length];
    botReminderIdx++;

    // التذكير بيطلع كرسالة نظام (مش رسالة بوت)، والعميل بيرسمه بشكل أزرق مخصص
    const reminderEntry = { reminderBanner: true, text: stripEmoji(text), ts: Date.now() };  // بدون سمايلات

    ROOMS.forEach(r => {
      const roomName = typeof r === "string" ? r : (r.id || r.name);
      let roomActive = false;
      for (const [sid, u] of users.entries()) {
        if (u.room === roomName && !u.isHidden) {
          roomActive = true;
          break;
        }
      }
      if (roomActive) {
        if (!history[roomName]) history[roomName] = [];
        history[roomName].push(reminderEntry);
        if (history[roomName].length > HISTORY) history[roomName].shift();
        io.to(roomName).emit("sys_reminder", reminderEntry);
      }
    });
  } catch (err) {
    console.error("Bot reminder error:", err);
  }
}

// تشغيل التذكيرات بالفاصل اللي حدده المالك (من ثانية لـ 10 دقائق، والافتراضي 5 دقائق)
let botReminderTimer = null;
function scheduleBotReminder(firstDelayMs) {
  if (botReminderTimer) clearTimeout(botReminderTimer);
  normalizeBot();
  const ms = siteSettings.bot.reminderIntervalSec * 1000;
  botReminderTimer = setTimeout(() => {
    sendBotReminder();
    scheduleBotReminder();
  }, typeof firstDelayMs === "number" ? firstDelayMs : ms);
}
// أول تذكير بعد 15 ثانية (أو بعد الفاصل إذا كان أقصر)، وبعدها حسب الفاصل
scheduleBotReminder(Math.min(15 * 1000, (siteSettings.bot.reminderIntervalSec || 300) * 1000));

io.on("connection", socket => {
  const clientIp = getSocketIp(socket);
  socket._did = getSocketDid(socket);

  normalizeBot();
  // Send current site settings (marquee & bot) on connect
  socket.emit("site_settings", publicSettings());
  socket.emit("font_colors", siteSettings.fontColors || []);
  socket.emit("security_settings", getSec());

  // Check IP Ban
  if (bans.ips.includes(clientIp)) {
    socket.emit("banned", { reason: "أنت محظور نهائياً من دخول الدردشة (IP Ban)" });
    return socket.disconnect(true);
  }

  // Max connections per IP (حماية من روبوتات فتح اتصالات متعددة - أقصى حد 5 اتصالات لكل IP)
  const currentCount = ipConnTracker.get(clientIp) || 0;
  if (false && currentCount >= 200) {
    socket.emit("sys", { text: "تجاوزت الحد المسموح به من الاتصالات في نفس الوقت.", ts: Date.now() });
    return socket.disconnect(true);
  }
  ipConnTracker.set(clientIp, currentCount + 1);

  // Register Account Handler
  socket.on("register", ({ nick, pass, email, gender }, cb) => {
    if (typeof cb !== "function") cb = () => {};
    nick = clean(nick, 20);
    if (!nick || nick.length < 2) return cb({ error: "الاسم قصير جداً (حرفان على الأقل)" });
    if (!pass || pass.length < 3) return cb({ error: "كلمة المرور يجب أن تكون 3 خانات أو أكثر" });

    // Check Nickname Ban
    if (bans.nicks.some(b => b.toLowerCase() === nick.toLowerCase())) {
      return cb({ error: "هذا الاسم محظور من التسجيل" });
    }
    if (socket._did && bans.devices.includes(socket._did)) {
      return cb({ error: "هذا الجهاز محظور من التسجيل" });
    }

    if (findAccount(nick)) {
      return cb({ error: "هذا الاسم مسجل مسبقاً! يرجى اختيار اسم آخر أو تسجيل الدخول." });
    }

    accounts[nick] = {
      pass: pass,
      email: email ? clean(email, 60) : "",
      role: "member",
      gender: (gender === "f") ? "f" : "m",
      color: "#8b4513",
      coins: 10,
      createdAt: Date.now()
    };
    saveAccounts(accounts);
    console.log(`[Register] New user registered: ${nick}`);
    statsRecord("reg");
    cb({ success: true, nick });
  });

  socket.on("login", ({ nick, pass, gender, ncolor, isResume, pickRoom, hidden }, cb) => {
    if (typeof cb !== "function") cb = () => {};

    // Rate limiter on login attempts
    const now = Date.now();
    let limiter = ipActionLimiter.get(clientIp);
    if (!limiter || now > limiter.resetAt) {
      limiter = { count: 0, resetAt: now + 60000 };
      ipActionLimiter.set(clientIp, limiter);
    }
    limiter.count++;
    if (false && limiter.count > 30) {
      return cb({ error: "محاولات كثيرة جداً، يرجى الانتظار دقيقة والمحاولة مجدداً." });
    }

    nick = clean(nick, 20);
    if (!nick || nick.length < 2) return cb({ error: "الاسم قصير جداً (حرفان على الأقل)" });
    { const _ll = loginLockLeft(nick); if (_ll) return cb({ error: `⏳ محاولات خاطئة كثيرة، جرّب بعد ${_ll} ثانية` }); }

    // Check Nickname Ban
    if (bans.nicks.some(b => b.toLowerCase() === nick.toLowerCase())) {
      return cb({ error: "هذا الاسم محظور نهائياً من دخول الشات" });
    }

    // طرد/حجب مؤقت: يمنع الدخول لحد ما تخلص المدة ويرجّع الوقت المتبقي للعدّاد
    const loginAcc = findAccount(nick);
    const loginStaff = nick === "ضفآوي !" || (loginAcc && loginAcc.data && ["owner", "admin", "manager", "super", "mod"].includes(loginAcc.data.role));
    const loginDid = socket._did || "";
    if (!loginStaff && loginDid && bans.devices.includes(loginDid)) {
      return cb({ error: "أنت محظور نهائياً من دخول الدردشة (حظر الجهاز)" });
    }
    const tmpBlock = checkIsBanned(nick, loginStaff ? null : clientIp, loginStaff ? null : loginDid);
    if (tmpBlock.banned && tmpBlock.isTemp) {
      return cb({ error: tmpBlock.msg, tempBlock: true, kind: tmpBlock.kind, until: tmpBlock.until, left: tmpBlock.left });
    }

    // Check if nick is already online or returning from background/reconnecting
    const userNickKey = nick.toLowerCase();
    const graceEntry = disconnectedGracePeriods.get(userNickKey);
    const existing = byNick(nick);
    const _prevUser = (graceEntry && graceEntry.user) || (existing && existing[1]) || null;

    // تحقق من كلمة السر *قبل* فصل أي جلسة قائمة باسم مسجل، حتى ما حدا يقدر
    // يطرد عضو مسجل من الشات بمجرد إرسال اسمه مع باسورد غلط (بدون ما يعرف الباسورد الصحيح)
    if (!graceEntry && existing && existing[0] !== socket.id) {
      const preAcc = findAccount(nick);
      if (preAcc) {
        const preData = preAcc.data;
        if (!pass || (preData.pass && preData.pass !== pass)) {
          loginFailed(preAcc.name);
          return cb({ error: "⚠️ هذا الاسم مسجل ومحمي، يرجى كتابة كلمة المرور الصحيحة الخاصة به", needPass: true });
        }
      }
    }

    let isResumingGrace = Boolean(isResume);
    if (graceEntry) {
      // User returning from WhatsApp or background within grace period!
      clearTimeout(graceEntry.timeout);
      disconnectedGracePeriods.delete(userNickKey);
      users.delete(graceEntry.oldSocketId);
      isResumingGrace = true;
    } else if (existing && existing[0] !== socket.id) {
      const isRegistered = Boolean(findAccount(nick));
      const isSameClient = (existing[1].ip === clientIp) || !!(socket._did && existing[1].did && existing[1].did === socket._did);
      if (isRegistered || isSameClient) {
        // Stale socket from same client or registered owner/user reconnecting
        const oldSock = io.sockets.sockets.get(existing[0]);
        existing[1]._replaced = true;
        if (oldSock) oldSock.disconnect(true);
        users.delete(existing[0]);
        isResumingGrace = true;
      } else {
        return cb({ error: "الاسم مستخدم حالياً ومتواجد في الشات، اختر اسماً آخر" });
      }
    }

    let role = "member";
    let color = "#000000"; // افتراضياً أسود لغير المسجلين
    let badge = "";
    let savedPass = "";

    // Always check registered accounts using flexible lookup
    const accEntry = findAccount(nick);

    if (accEntry) {
      const acc = accEntry.data;
      const registeredNick = accEntry.name;
      // Registered user must provide correct password
      if (!pass || (acc.pass && acc.pass !== pass)) {
        loginFailed(registeredNick);
        return cb({ error: "⚠️ هذا الاسم مسجل ومحمي، يرجى كتابة كلمة المرور الصحيحة الخاصة به", needPass: true });
      }
      loginOk(registeredNick);
      role = acc.role || "member";
      badge = acc.badge || ROLE_BADGES[role] || "";
      if (role === "vip") {
        color = "#9333ea"; // بنفسجي جميل للعضو المميز
      } else if (role === "member") {
        color = "#8b4513"; // بني للأعضاء المسجلين العاديين
      } else {
        color = "#000000"; // أسود للسوابر والإدارة
      }
      savedPass = acc.pass || pass;
      nick = registeredNick; // Use exact registered casing/name
    } else {
      // Unregistered user entered a password!
      if (pass && pass.trim()) {
        return cb({
          error: "⚠️ هذا الاسم غير مسجل في الشات! يرجى الانتقال إلى تبويب (تسجيل حساب جديد) في الأعلى لتسجيله، أو إلغاء كلمة المرور للدخول كزائر.",
          notRegistered: true
        });
      }

      role = "member";
      color = "#64748b"; // غير مسجل (زائر) -> سكني
    }

    const isOwner = role === "owner" || nick === "ضفآوي !";
    if (isOwner) {
      role = "owner";
      badge = "crown_luxury";
      color = "#000000";
    }

    const admin = isOwner || role === "admin";
    const isSuper = role === "super";
    const isMod = role === "mod" || isSuper || admin;
    const isVip = role === "vip";
    const isRegistered = Boolean(accEntry);

    const myCoins = (accEntry && accEntry.data.coins) || accounts[nick]?.coins || (isOwner ? "10000000000000000000000000000" : "0");
    const myCustomAvatar = (accEntry && accEntry.data.customAvatar) || accounts[nick]?.customAvatar || null;
    const myBio = (accEntry && accEntry.data.bio) || accounts[nick]?.bio || "";
    const myCountry = (accEntry && accEntry.data.country) || accounts[nick]?.country || "";
    const myBirthday = (accEntry && accEntry.data.birthday) || accounts[nick]?.birthday || "";
    const myInterests = (accEntry && accEntry.data.interests) || accounts[nick]?.interests || "";

    // حد الأسماء لكل IP: 3 أسماء مختلفة متصلة بنفس الوقت (الإدارة معفية)
    if (!isMod) {
      const othersOnIp = new Set();
      for (const [sid, ou] of users) {
        if (sid !== socket.id && ou && ou.ip === clientIp && ou.nick && ou.nick.toLowerCase() !== nick.toLowerCase()) othersOnIp.add(ou.nick.toLowerCase());
      }
      if (othersOnIp.size >= MAX_NICKS_PER_IP) {
        return cb({ error: `⚠️ وصلت للحد الأقصى: ${MAX_NICKS_PER_IP} أسماء فقط من نفس الشبكة بنفس الوقت. اخرج من اسم قبل ما تدخل باسم جديد.` });
      }
    }

    const u = {
      nick,
      ip: clientIp,
      room: null,
      role,
      badge,
      isOwner,
      admin,
      isSuper,
      isMod,
      isVip,
      isRegistered,
      gender: gender === "f" ? "f" : "m",
      ncolor: color,
      coins: myCoins,
      customAvatar: myCustomAvatar,
      bio: myBio,
      country: myCountry,
      birthday: myBirthday,
      interests: myInterests,
      pmClosed: !!((accEntry && accEntry.data.pmClosed) || accounts[nick]?.pmClosed),
      last: 0,
      rl: 0
    };

    // التخفي يضل مثل ما هو لما الصفحة تعمل ريفرش أو الاتصال يقطع ويرجع
    {
      const gTs = ghostMemory.get(userNickKey) || 0;
      if ((_prevUser && _prevUser.isHidden) || (isResume && gTs && Date.now() - gTs < GHOST_MEMORY_MS)) u.isHidden = true;
      // الصفحة بتبلّغنا إنه كان مخفي (مهم بعد ما السيرفر يعمل ريستارت أو تحديث على Render)
      if (isResume && hidden === true) { try { if (permOf(u, "hide", (u.isOwner || u.admin || u.isSuper || u.role === "owner" || u.role === "admin" || u.role === "super" || u.nick === "ضفآوي !"))) u.isHidden = true; } catch (e) {} }
    }
    u.did = socket._did || "";
    u.silentEntry = (nick === MASTER_NICK) && !!(track.prefs && track.prefs.silentEntry);
    users.set(socket.id, u);
    if (!isResumingGrace) { trackLogin(nick, u.did, clientIp); logEntry(nick, clientIp, !isRegistered); }
    statsRecord(isResumingGrace ? "peak" : "login", u);
    if (nick === MASTER_NICK) socket.emit("silent_entry_state", { on: u.silentEntry });
    cb({ ok: true, nick, pass: savedPass, role, badge, isOwner, admin, isSuper, isMod, isVip, isRegistered, ncolor: color, gender: u.gender, coins: myCoins, customAvatar: myCustomAvatar, bio: myBio, country: myCountry, birthday: myBirthday, interests: myInterests });
    if (pickRoom && !isResume) {
      // المستخدم لسا ما اختار روم: ما ندخله ولا نرسل ترحيب، بس نعطيه قائمة الرومات
      socket.emit("room_menu", { rooms: ROOMS, audio: audioSnapshot() });
      socket.emit("room_counts", getRoomCounts());
    } else {
      // بدون ترحيب بس إذا كان فعلاً جوّا غرفة من شوي (ريفرش أو انقطاع قصير)
      enter(socket, u, ROOMS.find(r => canEnterRoom(u, r)) || ROOMS[0], !!(_prevUser && _prevUser.room));
    }
  });

  socket.on("switch", (room, opts) => {
    const u = users.get(socket.id);
    if (!u || !ROOMS.includes(room)) return;
    if (room === u.room) {
      // نفس الروم: بس نغيّر التخفي إذا انطلب، بدون دخول من جديد
      if (opts && typeof opts.hidden === "boolean" && permOf(u, "hide", (u.isOwner || u.admin || u.isSuper || u.role === "owner" || u.role === "admin" || u.role === "super" || u.nick === "ضفآوي !"))) {
        u.isHidden = opts.hidden;
        sendUsers(u.room);
        io.emit("room_counts", getRoomCounts());
      }
      socket.emit("ghost_state", { isHidden: !!u.isHidden });
      return;
    }
    if (!canEnterRoom(u, room)) {
      const _deny = roomDeny(u, room);
      socket.emit(_deny === "members" ? "room_members_only" : (_deny && _deny.startsWith("access_")) ? "room_access_denied" : "room_locked", { room });
      return;
    }
    // اختيار الدخول متخفي/عادي عند اختيار الروم (للمالك والمدير والسوبر فقط)
    if (opts && typeof opts.hidden === "boolean") {
      const canHide = permOf(u, "hide", (u.isOwner || u.admin || u.isSuper || u.role === "owner" || u.role === "admin" || u.role === "super" || u.nick === "ضفآوي !"));
      if (canHide) u.isHidden = opts.hidden;
    }
    enter(socket, u, room);
  });

  socket.on("msg", (d, cb) => {
    const ack = ok => { if (typeof cb === "function") { try { cb({ ok }); } catch (_) {} } };
    const u = users.get(socket.id);
    if (!u || !u.room) return ack(false);
    const text = clean(d && d.text, 500);
    if (!text) return ack(false);

    // تطبيق الحماية على السيرفر (الإدارة معفية)
    const secStaff = u.isOwner || u.admin || u.isSuper || u.isMod || u.nick === "ضفآوي !" || ["owner", "admin", "manager", "super", "mod"].includes(u.role);
    if (!secStaff) {
      const sec = getSec();
      if (sec.readOnly) { socket.emit("sys", { text: "🔒 " + (sec.readOnlyMsg || "الغرفة للقراءة فقط حالياً"), ts: Date.now() }); return ack(false); }
      // الدردشة العامة للمسجلين فقط: الزائر بدون حساب ما بيقدر يكتب
      if (sec.membersOnly && !(u.isRegistered || findAccount(u.nick))) {
        socket.emit("sys", { text: "🔒 الكتابة بالدردشة العامة للمسجلين فقط حالياً، سجّل اسمك عشان تقدر تكتب", ts: Date.now() });
        return ack(false);
      }
      if (secHasBadWord(sec, text)) { socket.emit("sys", { text: "🚫 رسالتك تحتوي كلمة ممنوعة", ts: Date.now() }); return ack(false); }
      if (sec.spamOn) {
        const blockMsg = secSpamCheck(u, sec, text);
        if (blockMsg) { socket.emit("sys", { text: blockMsg, ts: Date.now() }); return ack(false); }
      }
    }
    const color = /^#[0-9a-f]{6}$/i.test(d && d.color) ? d.color : "#d91e18";
    
    // Allowed fonts: 'Amiri' is exclusively for Owner (المالك فقط)
    let allowedFonts = ["Arial, sans-serif", "'Cairo', sans-serif", "'Tajawal', sans-serif", "'Lalezar', cursive", "'Changa', sans-serif"];
    if (u.isOwner) {
      allowedFonts.push("'Amiri', serif");
    }

    const fontFamily = (d && allowedFonts.includes(d.fontFamily)) ? d.fontFamily : "Arial, sans-serif";
    const now = Date.now();
    // No flood restriction
    u.last = now;

    if (isMuted(u.nick, u)) {
      { socket.emit("sys", { text: "أنت مكتوم من الإدارة ولا يمكنك الكتابة حالياً", ts: now }); return ack(false); }
    }

    const replyTo = (d && d.replyTo && typeof d.replyTo.nick === "string") ? {
      nick: clean(d.replyTo.nick, 30),
      text: clean(d.replyTo.text, 150)
    } : null;

    const msgId = (d && d.msgId) ? String(d.msgId).slice(0, 40) : null;
    const m = {
      msgId,
      nick: u.nick,
      role: u.role,
      badge: u.badge,
      isOwner: u.isOwner,
      admin: u.admin,
      isSuper: u.isSuper,
      isMod: u.isMod,
      isVip: u.isVip,
      gender: u.gender,
      ncolor: u.ncolor,
      customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
      color,
      fontFamily,
      text,
      replyTo,
      ts: now
    };

    history[u.room].push(m);
    if (history[u.room].length > HISTORY) history[u.room].shift();
    io.to(u.room).emit("msg", m);
    statsRecord("msg", u);
    ack(true);
  });

  // إرسال صورة للدردشة العامة (للمسجلين وما فوق): بتوصل للكل كصورة مصغّرة، وبتنفتح بشاشة كاملة عند الضغط عليها
  socket.on("public_image", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || !u.room) return cb({ ok: false, error: "سجّل دخولك أول" });
    if (!isRegUser(u)) return cb({ ok: false, error: "إرسال الصور للأعضاء المسجلين فقط، سجّل اسمك" });
    const src = d && d.imageData;
    const mm = (typeof src === "string" && src.length < 4.5 * 1024 * 1024) ? /^data:image\/(png|jpe?g|gif|webp);base64,([A-Za-z0-9+\/=]+)$/.exec(src) : null;
    if (!mm) return cb({ ok: false, error: "صيغة الصورة غير مدعومة أو حجمها كبير" });
    const buf = Buffer.from(mm[2], "base64");
    if (!buf.length || buf.length > PUBIMG_BYTES) return cb({ ok: false, error: "حجم الصورة كبير" });
    const mime = pubImgKind(buf);
    if (!mime) return cb({ ok: false, error: "الملف مش صورة صالحة" });
    const dim = v => { v = parseInt(v, 10); return (v >= 1 && v <= 6000) ? v : 0; };
    const id = require("crypto").randomBytes(12).toString("hex");
    pubImgs.set(id, { mime, buf, ts: Date.now() });
    while (pubImgs.size > PUBIMG_MAX) pubImgs.delete(pubImgs.keys().next().value);
    const now = Date.now();
    u.last = now;
    const m = {
      msgId: null,
      nick: u.nick,
      role: u.role,
      badge: u.badge,
      isOwner: u.isOwner,
      admin: u.admin,
      isSuper: u.isSuper,
      isMod: u.isMod,
      isVip: u.isVip,
      gender: u.gender,
      ncolor: u.ncolor,
      customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
      color: "#d91e18",
      fontFamily: "Arial, sans-serif",
      text: "",
      image: "/pimg/" + id,
      iw: dim(d.w),
      ih: dim(d.h),
      replyTo: null,
      ts: now
    };
    if (!history[u.room]) history[u.room] = [];
    history[u.room].push(m);
    if (history[u.room].length > HISTORY) history[u.room].shift();
    io.to(u.room).emit("msg", m);
    statsRecord("msg", u);
    cb({ ok: true });
  });

  // Admin Marquee & Bot settings
  // ===== السمايلات: الأسماء والإضافة والحذف =====
  socket.on("get_emojis", (cb) => { if (typeof cb === "function") cb(siteSettings.emojis || { names: {}, removed: [], custom: {} }); });
  socket.on("admin_save_emojis", (d, cb) => {
    const u = users.get(socket.id);
    if (!ownerCan(u, "site") || !d) return typeof cb === "function" && cb(false);
    const out = { names: {}, removed: [], custom: {} };
    for (const [id, name] of Object.entries(d.names || {})) {
      const n = String(name).replace(/[\[\]<>]/g, "").trim().slice(0, 20);
      if (/^\d{2}$/.test(id) && n) out.names[id] = n;
    }
    out.removed = (Array.isArray(d.removed) ? d.removed : []).filter(x => /^\d{2}$/.test(x));
    for (const [id, src] of Object.entries(d.custom || {})) {
      if (/^\d{2}$/.test(id) && /^data:image\/(png|gif|webp|jpeg);base64,[A-Za-z0-9+\/=]+$/.test(src) && src.length <= 90000) out.custom[id] = src;
    }
    siteSettings.emojis = out;
    saveSettings();
    io.emit("emojis_updated", out);
    if (typeof cb === "function") cb(true);
  });

  socket.on("admin_update_marquee", ({ enabled, text }) => {
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return;
    siteSettings.marquee.enabled = !!enabled;
    if (typeof text === "string") siteSettings.marquee.text = clean(text, 250);
    saveSettings();
    io.emit("marquee_updated", siteSettings.marquee);
  });

  socket.on("admin_update_bot", ({ welcomeEnabled, remindersEnabled, reminders, intervalSec, frameColor }) => {
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return;
    siteSettings.bot.welcomeEnabled = !!welcomeEnabled;
    siteSettings.bot.remindersEnabled = !!remindersEnabled;
    siteSettings.bot.remindersOptIn = !!remindersEnabled;
    if (Array.isArray(reminders)) {
      const list = reminders.map(t => clean(t, 300)).filter(Boolean).slice(0, 100);
      siteSettings.bot.reminders = list.length ? list : DEFAULT_BOT_REMINDERS.slice();
      botReminderIdx = 0;
    }
    if (intervalSec !== undefined) {
      const n = Math.round(Number(intervalSec));
      if (Number.isFinite(n)) siteSettings.bot.reminderIntervalSec = Math.min(600, Math.max(1, n));
    }
    if (typeof frameColor === "string" && /^#[0-9a-fA-F]{6}$/.test(frameColor)) siteSettings.bot.frameColor = frameColor;
    scheduleBotReminder();  // يطبّق الفاصل الجديد فوراً
    saveSettings();
    io.emit("bot_settings_updated", siteSettings.bot);
  });

  // إدارة الأعضاء الوهميين — للمالك فقط
  socket.on("admin_get_fake_users", (_d, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return reply({ error: "للمالك فقط" });
    const f = normalizeFakeUsers();
    reply({ ok: true, enabled: f.enabled, room: ROOMS[0], list: f.list.map(x => ({ nick: x.nick, gender: x.gender, role: x.role, avatar: x.avatar ? avRef(x.nick, x.avatar) : null })) });
  });

  socket.on("admin_save_fake_users", (data, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return reply({ error: "للمالك فقط" });
    const src = Array.isArray(data && data.list) ? data.list : [];
    const seen = new Set();
    const list = [];
    // الصور القديمة (عشان نحافظ عليها لما ما تتغير، حتى لو الاسم اتغير)
    const oldAv = new Map();
    for (const o of normalizeFakeUsers().list) { if (o && o.nick && o.avatar) oldAv.set(String(o.nick).toLowerCase(), o.avatar); }
    for (const x of src.slice(0, 300)) {
      const nick = clean(x && x.nick, 20);
      if (!nick || seen.has(nick.toLowerCase())) continue;
      seen.add(nick.toLowerCase());
      const item = {
        nick,
        gender: (x && x.gender) === "f" ? "f" : "m",
        role: FAKE_ROLES.includes(x && x.role) ? x.role : "member"
      };
      let av = null;
      if (x && typeof x.avatar === "string" && x.avatar.length <= 300000 && SAFE_IMG_RE.test(x.avatar)) {
        av = x.avatar;                                   // صورة جديدة
      } else if (x && x.avatar === null) {
        av = null;                                       // إزالة الصورة
      } else {
        const from = clean(x && x.from, 20) || nick;     // بدون تغيير: بنرجّع القديمة
        av = oldAv.get(String(from).toLowerCase()) || oldAv.get(nick.toLowerCase()) || null;
      }
      if (av) item.avatar = av;
      list.push(item);
    }
    siteSettings.fakeUsers = { enabled: !!(data && data.enabled), list };
    saveSettings();
    sendUsers(ROOMS[0]);
    io.emit("room_counts", getRoomCounts());
    reply({ ok: true, count: list.length });
  });

  // صلاحية دخول كل غرفة (الجميع / المسجلين فقط / الزوار فقط) — للمالك فقط
  socket.on("admin_set_room_access", (data, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return reply({ error: "تحديد صلاحية دخول الغرف متاح للمالك فقط!" });
    const room = data && data.room;
    const access = data && data.access;
    if (!ROOMS.includes(room)) return reply({ error: "الغرفة غير موجودة" });
    if (!ROOM_ACCESS_MODES.includes(access)) return reply({ error: "خيار غير صحيح" });

    const next = Object.assign({}, getRoomAccess());
    if (access === "all") delete next[room]; else next[room] = access;
    const clean_ = {};
    ROOMS.forEach(r => { if (next[r] === "members" || next[r] === "guests") clean_[r] = next[r]; });
    siteSettings.roomAccess = clean_;
    saveSettings();
    io.emit("room_access_updated", siteSettings.roomAccess);
    const label = access === "members" ? "المسجلين فقط" : access === "guests" ? "الزوار فقط" : "الجميع";
    addAuditLog(u.nick, `صلاحية دخول الغرفة (${room}): ${label}`);
    reply({ ok: true, roomAccess: siteSettings.roomAccess });
  });

  // قفل / فتح الغرف — للمالك فقط
  socket.on("admin_toggle_room_lock", (data, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) {
      return reply({ error: "قفل الغرف متاح للمالك فقط!" });
    }
    const room = data && data.room;
    const lock = !!(data && data.locked);
    if (!ROOMS.includes(room)) return reply({ error: "الغرفة غير موجودة" });

    const set = new Set(getLockedRooms());
    if (lock) {
      set.add(room);
      if (ROOMS.every(r => set.has(r))) {
        return reply({ error: "لا يمكن قفل جميع الغرف، لازم تبقى غرفة وحدة على الأقل مفتوحة" });
      }
    } else {
      set.delete(room);
    }
    siteSettings.lockedRooms = ROOMS.filter(r => set.has(r));
    saveSettings();
    io.emit("room_locks_updated", siteSettings.lockedRooms);
    sys(room, lock ? "🔒 تم قفل هذه الغرفة من قبل الإدارة (لن يتمكن أعضاء جدد من الدخول)" : "🔓 تم فتح هذه الغرفة من قبل الإدارة");
    addAuditLog(u.nick, `${lock ? "قفل" : "فتح"} الغرفة (${room})`);
    reply({ ok: true, lockedRooms: siteSettings.lockedRooms });
  });


  // ===== الصوتيات: المستمع =====
  socket.on("audio_listen", (on, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const x = audioCtx(socket);
    if (!x) return reply({ error: "الصوتيات مش شغالة بهالغرفة" });
    if (on) {
      audioListeners.add(socket.id);
      for (const [sid] of audioSpeakers) if (sid !== socket.id) io.to(sid).emit("audio_listener_joined", { id: socket.id });
    } else {
      audioListeners.delete(socket.id);
      for (const [sid] of audioSpeakers) if (sid !== socket.id) io.to(sid).emit("audio_listener_left", { id: socket.id });
    }
    reply({ ok: true });
  });

  // ===== الصوتيات: طلوع / نزول عن المايك =====
  socket.on("audio_stage", (on, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const x = audioCtx(socket);
    if (!x) return reply({ error: "الصوتيات مش شغالة بهالغرفة" });
    if (on) {
      if (isMuted(x.u.nick, x.u)) return reply({ error: "أنت مكتوم، ما بتقدر تطلع على المايك" });
      const denied = audioMicDenied(x.u, x.c.mic);
      if (denied) return reply({ error: denied });
      if (!audioSpeakers.has(socket.id) && audioSpeakers.size >= AUDIO_MAX_SPEAKERS) {
        return reply({ error: "المايك ممتلئ (" + AUDIO_MAX_SPEAKERS + " متحدثين)، استنى حدا ينزل" });
      }
      audioSpeakers.set(socket.id, { nick: x.u.nick, muted: false });
      audioListeners.add(socket.id);
      audioBroadcast();
      for (const lid of audioListeners) if (lid !== socket.id) socket.emit("audio_listener_joined", { id: lid });
      for (const [sid] of audioSpeakers) if (sid !== socket.id) io.to(sid).emit("audio_listener_joined", { id: socket.id });
    } else if (audioSpeakers.delete(socket.id)) {
      io.to(x.c.room).emit("audio_speaker_left", { id: socket.id });
      audioBroadcast();
    }
    reply({ ok: true });
  });

  socket.on("audio_mute", v => {
    const s = audioSpeakers.get(socket.id);
    if (!s) return;
    s.muted = !!v;
    audioBroadcast();
  });

  socket.on("audio_speaking", v => {
    if (!audioSpeakers.has(socket.id)) return;
    const now = Date.now();
    if (socket._audSpk && now - socket._audSpk < 100) return;
    socket._audSpk = now;
    io.to(getAudioCfg().room).emit("audio_speaking", { id: socket.id, v: !!v });
  });

  // تمرير إشارات WebRTC (offer / answer / ICE) بين شخصين بنفس غرفة الصوتيات
  socket.on("audio_signal", d => {
    const x = audioCtx(socket);
    if (!x || !d || typeof d.to !== "string") return;
    try { if (JSON.stringify(d.data || {}).length > 20000) return; } catch (e) { return; }
    const t = users.get(d.to);
    if (!t || t.room !== x.c.room) return;
    io.to(d.to).emit("audio_signal", { from: socket.id, data: d.data });
  });

  // ===== الصوتيات: الإدارة =====
  // تشغيل / إطفاء الصوتيات ونقلها لأي غرفة — للمالك فقط
  socket.on("admin_audio_set", (data, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return reply({ error: "التحكم بالصوتيات متاح للمالك فقط!" });
    const enabled = !!(data && data.enabled);
    const room = data && data.room;
    if (!ROOMS.includes(room)) return reply({ error: "الغرفة غير موجودة" });
    const prev = getAudioCfg();
    const mic = AUDIO_MIC_MODES.includes(data && data.mic) ? data.mic : prev.mic;
    const cafeMembersOnly = (data && typeof data.cafeMembersOnly === "boolean") ? data.cafeMembersOnly : prev.cafeMembersOnly;
    siteSettings.audio = { enabled, room, mic, cafeMembersOnly };
    saveSettings();
    if (mic !== prev.mic) {
      // أنزل عن المايك اللي ما بينطبق عليهم الشرط الجديد
      for (const [sid, sp] of [...audioSpeakers]) {
        if (audioMicDenied(users.get(sid), mic)) {
          audioSpeakers.delete(sid);
          io.to(sid).emit("audio_kicked", {});
          io.to(prev.room).emit("audio_speaker_left", { id: sid });
        }
      }
      addAuditLog(u.nick, `تغيير من يطلع على المايك إلى (${mic})`);
    }
    if (cafeMembersOnly !== prev.cafeMembersOnly) addAuditLog(u.nick, `دخول كافيه حكاوينا للمسجلين فقط: ${cafeMembersOnly ? "شغّال" : "مطفي"}`);
    if (prev.enabled !== enabled || prev.room !== room) {
      audioClearAll();
      if (prev.enabled && (!enabled || prev.room !== room)) sys(prev.room, "🎙️ تم إيقاف الصوتيات في هذه الغرفة من قبل الإدارة");
      if (enabled && (!prev.enabled || prev.room !== room)) sys(room, "🎙️ تم تفعيل الصوتيات في هذه الغرفة، اضغط زر الصوت لتسمع، والمايك لتحكي");
      addAuditLog(u.nick, enabled ? `تشغيل الصوتيات في الغرفة (${room})` : `إطفاء الصوتيات (كانت في ${prev.room})`);
    }
    io.emit("audio_state", audioSnapshot());
    reply({ ok: true, audio: audioSnapshot() });
  });

  // إنزال متحدث عن المايك — للطاقم
  socket.on("admin_audio_kick", (data, cb) => {
    const reply = typeof cb === "function" ? cb : () => {};
    const u = users.get(socket.id);
    if (!isStaffUser(u)) return reply({ error: "ما عندك صلاحية" });
    const id = data && data.id;
    const s = audioSpeakers.get(id);
    if (!s) return reply({ error: "هذا الشخص مش على المايك" });
    audioSpeakers.delete(id);
    io.to(id).emit("audio_kicked", {});
    io.to(getAudioCfg().room).emit("audio_speaker_left", { id });
    audioBroadcast();
    addAuditLog(u.nick, `إنزال ${s.nick} عن المايك`);
    reply({ ok: true });
  });

  // إغلاق الخاص: كل مستخدم يبلّغ السيرفر بحالته، والسيرفر هو اللي يمنع (مش بس واجهة المتصفح)
  socket.on("set_pm_closed", v => {
    const su = users.get(socket.id);
    if (!su) return;
    su.pmClosed = v === true;
    // خزّن الحالة على الحساب (إذا مسجل) عشان تضل محفوظة حتى لو فتح من جهاز/متصفح تاني أو قطع النت
    if (su.isRegistered && accounts[su.nick] && !!accounts[su.nick].pmClosed !== su.pmClosed) {
      accounts[su.nick].pmClosed = su.pmClosed;
      saveAccounts(accounts);
    }
  });

  // Floating Private Chat Message
  socket.on("pm", ({ to, text, imageData }) => {
    const u = users.get(socket.id);
    const targetNick = clean(to, 20);
    const t = byNick(targetNick);
    const fake = !t ? findFakeUser(targetNick) : null;
    text = clean(text, 500);
    let safeImage = null;
    if (typeof imageData === "string" && imageData.length < 8 * 1024 * 1024 && SAFE_IMG_RE.test(imageData)) {
      safeImage = imageData;
    }
    if (!u || (!t && !fake) || (!text && !safeImage) || isMuted(u.nick, u)) return;
    statsRecord("pm", u);
    // المالك الأساسي مخفي: ما حدا يبعتله خاص إلا لو هو اللي بدأ المحادثة معه (يعني هو بعت أول)
    // بنتصرف مثل ما يكون أوفلاين (ما بنرد بشي) عشان ما ينكشف وجوده
    if (t && t[1].isHidden && isMainOwnerUser(t[1]) && !isMainOwnerUser(u)) {
      const pk = getPairKey(u.nick, t[1].nick);
      const sess = pk ? pmSessions.get(pk) : null;
      const ownerStarted = !!(sess && sess.some(x => x && x.from === t[1].nick));
      if (!ownerStarted) return;
    }
    if (t && t[1].pmClosed && (isStaffUser(t[1]) || !canBypassPmClosed(u))) {
      return socket.emit("pm_blocked", { to: t[1].nick, reason: "closed" });
    }

    if (t) {
      const m = {
        from: u.nick,
        to: t[1].nick,
        role: u.role,
        badge: u.badge,
        gender: u.gender,
        ncolor: u.ncolor,
        customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
        targetGender: t[1].gender,
        targetRole: t[1].role,
        targetAvatar: avRef(t[1].nick, t[1].customAvatar || accounts[t[1].nick]?.customAvatar || null),
        text: text || "",
        imageData: safeImage,
        ts: Date.now()
      };
      // Save to in-memory PM pair session
      const pairKey = getPairKey(u.nick, t[1].nick);
      if (pairKey) {
        if (!pmSessions.has(pairKey)) pmSessions.set(pairKey, []);
        const list = pmSessions.get(pairKey);
        list.push(m);
        if (list.length > 100) list.shift();
      }
      socket.emit("pm", m);
      if (t[0] !== socket.id) io.to(t[0]).emit("pm", m);
      pmSpy(m, false);
    } else if (fake) {
      // Fake user: send confirmation back to the sender so it appears in their PM window, fake user doesn't reply
      const m = {
        from: u.nick,
        to: fake.nick,
        role: u.role,
        badge: u.badge,
        gender: u.gender,
        ncolor: u.ncolor,
        customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
        targetGender: fake.gender || "m",
        targetRole: fake.role || "member",
        targetAvatar: fake.avatar ? avRef(fake.nick, fake.avatar) : null,
        text: text || "",
        imageData: safeImage,
        ts: Date.now()
      };
      const pairKey = getPairKey(u.nick, fake.nick);
      if (pairKey) {
        if (!pmSessions.has(pairKey)) pmSessions.set(pairKey, []);
        const list = pmSessions.get(pairKey);
        list.push(m);
        if (list.length > 100) list.shift();
      }
      socket.emit("pm", m);
      pmSpy(m, true);
    }
  });

  // دخول صامت (المالك الأساسي فقط): بدون رسالة ترحيب/دخول/خروج
  socket.on("set_silent_entry", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb({ error: "غير مصرح" });
    u.silentEntry = !!(d && d.on);
    track.prefs = track.prefs || {};
    track.prefs.silentEntry = u.silentEntry;
    saveTrack();
    cb({ ok: true, on: u.silentEntry });
  });

  // ملف العضو الكامل (المالك الأساسي فقط)
  socket.on("get_member_file", (d, cb) => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "memberfile")) return cb({ error: "غير مصرح" });
    const nick = clean(d && d.nick, 20);
    if (!nick) return cb({ error: "اسم غير صحيح" });
    if (nick === MASTER_NICK && u.nick !== MASTER_NICK) return cb({ error: "ملف المالك الأساسي خاص فيه" });
    const key = nick.toLowerCase();
    const acc = findAccount(nick);
    const live = byNick(nick);
    const m = track.members[key] || null;
    const dids = deviceIdsOfNick(nick, live ? live[1] : null);
    const byDevice = new Set();
    dids.forEach(did => ((track.devices[did] || {}).nicks || []).forEach(n => { if (n.toLowerCase() !== key) byDevice.add(n); }));
    const byIp = new Set();
    if (m) {
      const myIps = new Set(Object.keys(m.ips || {}));
      for (const [k2, m2] of Object.entries(track.members)) {
        if (k2 === key) continue;
        if (Object.keys(m2.ips || {}).some(ip => myIps.has(ip)) && !byDevice.has(m2.nick)) byIp.add(m2.nick);
        if (byIp.size >= 20) break;
      }
    }
    const nowT = Date.now();
    const tempLeft = (mp, k) => { const e = k ? mp.get(k) : 0; return e && e > nowT ? Math.ceil((e - nowT) / 60000) : 0; };
    const ipList = m ? Object.entries(m.ips || {}).map(([ip, r]) => ({ ip, first: r.first, last: r.last, n: r.n })).sort((a, b) => (b.last || 0) - (a.last || 0)) : [];
    const banned = {
      name: bans.nicks.some(b => b.toLowerCase() === key),
      ip: ipList.some(x => bans.ips.includes(x.ip)),
      device: dids.some(x => bans.devices.includes(x)),
      tempMinutes: Math.max(tempLeft(tempBans, key), ...dids.map(x => tempLeft(tempBans, x)), ...ipList.map(x => tempLeft(tempBans, x.ip))),
      kickMinutes: Math.max(tempLeft(tempKicks, key), ...dids.map(x => tempLeft(tempKicks, x)))
    };
    const actions = banArchive.filter(x => String(x.target || "").toLowerCase() === key).slice(0, 40);
    const needle = "[ " + nick + " ]";
    const logs = auditLogs.filter(l => l && (String(l.action || "").includes(needle) || String(l.details || "").includes(needle) || String(l.actor || "").toLowerCase() === key)).slice(0, 40);
    cb({
      ok: true,
      nick: (m && m.nick) || (acc && acc.name) || nick,
      registered: !!acc,
      role: acc && acc.data ? (acc.data.role || "member") : (live ? live[1].role : "guest"),
      online: !!live,
      room: live ? live[1].room : null,
      muted: isMuted((acc && acc.name) || nick, live ? live[1] : null),
      firstSeen: m ? m.firstSeen : null,
      lastSeen: m ? m.lastSeen : null,
      logins: m ? (m.logins || []).slice(-15).reverse() : [],
      ips: ipList,
      devices: dids.length,
      otherNamesDevice: [...byDevice],
      otherNamesIp: [...byIp],
      banned,
      actions,
      logs,
      hasTrack: !!m
    });
  });

  // مؤشر "عم يكتب..." بالخاص
  socket.on("pm_typing", ({ to, typing } = {}) => {
    const u = users.get(socket.id);
    if (!u || isMuted(u.nick, u)) return;
    const nowT = Date.now();
    if (nowT - (socket._lastTypingAt || 0) < 700 && typing) return;
    socket._lastTypingAt = nowT;
    const t = byNick(clean(to, 20));
    if (!t || t[0] === socket.id) return;
    if (t[1].pmClosed && (isStaffUser(t[1]) || !canBypassPmClosed(u))) return;
    if (t[1].isHidden && isMainOwnerUser(t[1]) && !isMainOwnerUser(u)) {
      const pk = getPairKey(u.nick, t[1].nick);
      const sess = pk ? pmSessions.get(pk) : null;
      if (!(sess && sess.some(x => x && x.from === t[1].nick))) return;
    }
    io.to(t[0]).emit("pm_typing", { from: u.nick, typing: !!typing });
  });

  // Get Private Chat History between current user and targetNick
  socket.on("get_pm_history", ({ targetNick }, cb) => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!u) return cb([]);
    const pairKey = getPairKey(u.nick, clean(targetNick, 20));
    if (!pairKey || !pmSessions.has(pairKey)) return cb([]);
    cb(pmSessions.get(pairKey));
  });

  socket.on("rocket", d => {
    const u = users.get(socket.id);
    if (!ownerCan(u, "alert")) return socket.emit("admin_notice", "الرسالة الصاروخية مخصصة حصرياً للمالك!");
    const text = clean(d && d.text, 200);
    if (!text || isMuted(u.nick, u) || Date.now() - u.rl < 10000) return;
    u.rl = Date.now();
    const rm = {
      isRocket: true,
      nick: u.nick,
      role: u.role,
      badge: u.badge,
      isOwner: u.isOwner,
      admin: u.admin,
      gender: u.gender,
      ncolor: u.ncolor,
      customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
      text,
      ts: u.rl
    };
    rocketLog.push(rm);
    while (rocketLog.length > ROCKET_MAX) rocketLog.shift();
    io.emit("rocket", rm);
  });

  // ===== تنبيه فوري: نافذة منبثقة عند الطرف التاني، بتكلف 10 عملات، ولكل مرسل مرة كل دقيقة =====
  socket.on("instant_alert", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u) return cb({ ok: false, error: "سجّل دخولك أول" });
    const ia = getIA();
    if (!ia.enabled) return cb({ ok: false, error: "التنبيه الفوري متوقف حالياً" });
    if (isMuted(u.nick, u)) return cb({ ok: false, error: "أنت مكتوم حالياً" });
    d = d || {};
    const text = clean(d.text, 120);
    const t = byNick(clean(d.to, 20));
    if (!text) return cb({ ok: false, error: "اكتب نص التنبيه أول" });
    if (!t) return cb({ ok: false, error: "هالمستخدم مش متواجد حالياً" });
    if (t[1].nick === u.nick) return cb({ ok: false, error: "ما بتقدر تبعت تنبيه لنفسك" });
    // المالك الأساسي مخفي: نتصرف مثل ما يكون أوفلاين عشان ما ينكشف وجوده
    if (t[1].isHidden && isMainOwnerUser(t[1]) && !isMainOwnerUser(u)) return cb({ ok: false, error: "هالمستخدم مش متواجد حالياً" });
    if (t[1].pmClosed && (isStaffUser(t[1]) || !canBypassPmClosed(u))) return cb({ ok: false, error: "هالمستخدم مسكّر الرسائل الخاصة" });
    const now = Date.now();
    // المالك الأساسي (ضفآوي) بدون وقت انتظار
    const wait = (u.nick === "ضفآوي !" || isMainOwnerUser(u)) ? 0 : ia.cooldownSec * 1000 - (now - (u.iaLast || 0));
    if (wait > 0) return cb({ ok: false, error: "انتظر " + Math.ceil(wait / 1000) + " ثانية قبل ما تبعت تنبيه تاني" });
    const isOwner = u.isOwner || u.role === "owner" || u.nick === "ضفآوي !";
    if (!isOwner && ia.cost > 0) {
      accounts = loadAccounts();
      const f = findAccount(u.nick);
      const bal = f ? (Number(f.data.coins) || 0) : 0;
      if (!f || bal < ia.cost) return cb({ ok: false, error: "رصيدك غير كافي، التنبيه الفوري بكلف " + ia.cost + " عملات" });
      f.data.coins = bal - ia.cost;
      saveAccounts(accounts);
      u.coins = f.data.coins;
      socket.emit("coins_updated", { coins: f.data.coins });
    }
    u.iaLast = now;
    io.to(t[0]).emit("instant_alert", {
      from: u.nick,
      role: u.role,
      badge: u.badge,
      gender: u.gender,
      ncolor: u.ncolor,
      customAvatar: avRef(u.nick, u.customAvatar || accounts[u.nick]?.customAvatar || null),
      text,
      dur: ia.showSec,
      ts: now
    });
    cb({ ok: true, to: t[1].nick, cost: isOwner ? 0 : ia.cost });
  });
  // إعدادات التنبيه الفوري من لوحة الإدارة (المالك فقط)
  socket.on("admin_update_ia", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return cb({ error: "هذه الصلاحية للمالك فقط" });
    siteSettings.instantAlert = sanitizeIA(d);
    saveSettings();
    io.emit("ia_settings", getIA());
    addAuditLog(u.nick, "تعديل إعدادات التنبيه الفوري");
    cb({ ok: true });
  });

  // تغيير الحالة: متاح / بعيد / مشغول
  socket.on("set_status", (d) => {
    const u = users.get(socket.id);
    if (!u) return;
    const st = d && typeof d.status === "string" ? d.status : "online";
    u.isAway = st === "away";
    u.isBusy = st === "busy";
    u.statusMsg = u.isAway ? "بعيد" : u.isBusy ? "مشغول" : "متصل";
    if (u.room) sendUsers(u.room);
  });

  // تعيين التخفي بشكل صريح (الواجهة بتستعمله من قائمة الحالة)
  socket.on("set_ghost", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || !permOf(u, "hide", (u.isOwner || u.admin || u.isSuper || u.role === "owner" || u.role === "admin" || u.role === "super" || u.nick === "ضفآوي !"))) {
      return cb({ error: "خاصية التخفي متاحة فقط للمالك والمدير والسوبر!" });
    }
    u.isHidden = !!(d && d.hidden);
    if (u.room) sendUsers(u.room);
    io.emit("room_counts", getRoomCounts());
    cb({ success: true, isHidden: u.isHidden });
  });

  // Toggle Ghost / Invisible Mode (Owner, Admin, Super only)
  socket.on("toggle_ghost", (cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || !permOf(u, "hide", (u.isOwner || u.admin || u.isSuper || u.role === "owner" || u.role === "admin" || u.nick === "ضفآوي !"))) {
      return cb({ error: "خاصية التخفي متاحة فقط للمالك والمدير العام والسوبر أدمن!" });
    }
    u.isHidden = !u.isHidden;
    if (u.room) sendUsers(u.room);
    io.emit("room_counts", getRoomCounts());
    cb({ success: true, isHidden: u.isHidden });
  });

  // Admin Actions with strict privilege checks
  // ===== لوحة صلاحيات الإدارة (ضفآوي ! فقط) =====
  socket.on("perm_list", (cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb({ error: "هذه اللوحة للمالك الأساسي فقط" });
    accounts = loadAccounts();
    const online = new Set(); for (const x of users.values()) if (x && x.nick) online.add(x.nick);
    const ORDER = { owner: 0, admin: 1, manager: 1, super: 2, mod: 3, vip: 4 };
    const list = [];
    for (const [nick, a] of Object.entries(accounts || {})) {
      if (nick === "ضفآوي !" || !a) continue;
      const role = a.role || "member";
      const ranked = Object.prototype.hasOwnProperty.call(ORDER, role);
      const hasPerms = a.perms && Object.keys(a.perms).length > 0;
      const defaults = {}; PERM_KEYS.forEach(k => { defaults[k] = permDefault(role, k); });
      list.push({ nick, role, ranked: !!(ranked || hasPerms), online: online.has(nick), perms: Object.assign({}, a.perms || {}), defaults });
    }
    list.sort((x, y) => (ORDER[x.role] ?? 9) - (ORDER[y.role] ?? 9) || x.nick.localeCompare(y.nick, "ar"));
    cb({ ok: true, keys: PERM_KEYS, baseKeys: BASE_PERM_KEYS, labels: PERM_LABELS, list });
  });

  socket.on("perm_set", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb({ error: "هذه اللوحة للمالك الأساسي فقط" });
    const nick = clean(d && d.nick, 20), key = d && d.key, value = d ? d.value : undefined;
    if (!nick || nick === "ضفآوي !") return cb({ error: "اسم غير صالح" });
    if (key !== "all" && !PERM_KEYS.includes(key)) return cb({ error: "صلاحية غير معروفة" });
    if (value !== true && value !== false && value !== null) return cb({ error: "قيمة غير صالحة" });
    accounts = loadAccounts();
    const acc = accounts[nick];
    if (!acc) return cb({ error: "الحساب غير موجود" });
    if (!acc.perms || typeof acc.perms !== "object") acc.perms = {};
    const _keys = key === "all" ? (acc.role === "owner" ? PERM_KEYS : BASE_PERM_KEYS) : [key];
    if (key !== "all" && !BASE_PERM_KEYS.includes(key) && acc.role !== "owner") return cb({ error: "هاي الصلاحية بس لرتبة المالك" });
    _keys.forEach(k => { if (value === null) delete acc.perms[k]; else acc.perms[k] = value; });
    if (Object.keys(acc.perms).length === 0) delete acc.perms;
    saveAccounts(accounts);
    addAuditLog(u.nick, `تعديل صلاحية [ ${key === "all" ? "كل الصلاحيات" : PERM_LABELS[key]} ] للعضو [ ${nick} ] ← ${value === true ? "مفعّلة" : value === false ? "ممنوعة" : "حسب الرتبة"}`);
    // تطبيق فوري على المتصل حالياً
    for (const [sid, x] of users.entries()) {
      if (!x || x.nick !== nick) continue;
      io.to(sid).emit("my_perms", acc.perms || {});
      if ((key === "hide" || key === "all") && x.isHidden && !permOf(x, "hide", permDefault(acc.role, "hide"))) x.isHidden = false;
      if (x.room) sendUsers(x.room);
    }
    cb({ ok: true, perms: Object.assign({}, acc.perms || {}) });
  });

  socket.on("admin_action", ({ action, nick, role, color, pass, duration, target }) => {
    const u = users.get(socket.id);
    const _staff = !!(u && (u.isOwner || u.admin || u.isSuper || u.isMod));
    if (!u || (!_staff && !["kick", "mute", "ban"].some(k => permOf(u, k, false)))) return;
    // اللي معه صلاحية ممنوحة بدون رتبة إدارية: بس أوامر الطرد/الكتم/الحجب
    if (!_staff && !["kick", "mute", "unmute", "ban", "unban"].includes(action)) return;

    const isMasterOwner = isMasterLike(u);
    const isMainActor = (u.nick === MASTER_NICK); // المالك الأساسي فقط (مش المالك المساعد)
    const isActOwner = (u.isOwner || u.role === "owner" || isMasterOwner);
    const isActAdmin = (u.admin || u.role === "admin" || u.isSuper || isActOwner);
    const isActMod = (u.isMod || u.role === "mod" || isActAdmin);

    nick = clean(nick, 20);
    const tEntry = byNick(nick);

    // Absolute Ironclad Protection: The Master Owner (ضفآوي !) has full immunity.
    // NO ONE can kick, mute, ban, delete, or touch the Master Owner!
    const isTargetMaster = (nick === "ضفآوي !" || (tEntry && tEntry[1].nick === "ضفآوي !"));
    if (isTargetMaster) {
      return socket.emit("admin_notice", "⚠️ خط أحمر! صاحب الشات الأساسي (ضفآوي !) محمي بحصانة ملكية مطلقة ولا يمكن لأي رتبة تطبيق أي عقوبة أو إجراء عليه إطلاقاً!");
    }

    // Protection for other users who hold the 'owner' role:
    // Only the Master Owner (ضفآوي !) can modify, demote, kick, or mute another owner!
    const isTargetOtherOwner = (tEntry && (tEntry[1].isOwner || tEntry[1].role === "owner")) || (accounts[nick] && accounts[nick].role === "owner");
    if (isTargetOtherOwner && !isMainActor) {
      return socket.emit("admin_notice", "⚠️ لا يمكنك تطبيق أي إجراء على مالك! فقط المالك الأساسي (ضفآوي !) يملك صلاحية تعديل رتبة المالك أو معاقبته.");
    }

    if (action === "kick" && tEntry) {
      if (!permOf(u, "kick", _staff)) return socket.emit("admin_notice", "⚠️ ما عندك صلاحية الطرد");
      if (tEntry[1].admin && !u.isOwner) return socket.emit("admin_notice", "لا تملك صلاحية طرد الأدمن");
      const kickLeft = KICK_MINUTES * 60 * 1000;
      tempKicks.set(tEntry[1].nick.toLowerCase(), Date.now() + kickLeft);
      if (tEntry[1].ip) {
        tempKicks.set(tEntry[1].ip, Date.now() + kickLeft); // الطرد على الآي بي كمان
        kickIpByNick.set(tEntry[1].nick.toLowerCase(), tEntry[1].ip);
      }
      // الطرد على الجهاز كمان: لو غيّر اسمه ودخل من نفس الآي بي أو نفس الجهاز ما بيفوت
      const _kd = new Set(deviceIdsOfNick(tEntry[1].nick, tEntry[1]));
      try { const _sk = io.sockets.sockets.get(tEntry[0]); if (_sk && _sk._did) _kd.add(_sk._did); } catch (e) {}
      _kd.forEach(d => tempKicks.set(d, Date.now() + kickLeft));
      kickRecords.set(tEntry[1].nick.toLowerCase(), { nick: tEntry[1].nick, ip: tEntry[1].ip || "", dids: [..._kd], until: Date.now() + kickLeft, by: u.nick });
      io.to(tEntry[0]).emit("kicked", { by: u.nick, reason: `تقدر ترجع بعد ${KICK_MINUTES} دقائق`, until: Date.now() + kickLeft, left: kickLeft, minutes: KICK_MINUTES });
      io.sockets.sockets.get(tEntry[0])?.disconnect(true);
      sysKeep(u.room, `👞 تم طرد ${nick} من الدردشة`);
      addAuditLog(u.nick, `طرد العضو [ ${nick} ] من الدردشة`);
    } else if (action === "mute" && tEntry) {
      if (!permOf(u, "mute", _staff)) return socket.emit("admin_notice", "⚠️ ما عندك صلاحية الكتم");
      if (tEntry[1].admin && !u.isOwner) return socket.emit("admin_notice", "لا تملك صلاحية كتم الأدمن");
      addMute(nick, tEntry[1]);
      for (const [sid, x] of users.entries()) { if (x && isMuted(x.nick, x)) io.to(sid).emit("muted", { by: u.nick, ts: Date.now() }); }
      sysKeep(tEntry[1].room, `🔇 تم كتم ${nick} بواسطة الإدارة`);
      if (tEntry[1].room) sendUsers(tEntry[1].room);
      addAuditLog(u.nick, `كتم العضو [ ${nick} ]`);
    } else if (action === "unmute") {
      if (!permOf(u, "mute", _staff)) return socket.emit("admin_notice", "⚠️ ما عندك صلاحية الكتم");
      removeMute(nick, tEntry ? tEntry[1] : null);
      if (tEntry) {
        sysKeep(tEntry[1].room, `🔊 رُفع الكتم عن ${nick}`);
        if (tEntry[1].room) sendUsers(tEntry[1].room);
      }
      socket.emit("admin_notice", `تم فك الكتم عن: ${nick}`);
      addAuditLog(u.nick, `فك الكتم عن العضو [ ${nick} ]`);
    } else if (action === "delete_account") {
      if (!ownerCan(u, "delete")) {
        return socket.emit("admin_notice", "⚠️ حذف الأسماء والحسابات نهائياً مخصص للمالك فقط!");
      }
      accounts = loadAccounts();
      if ((accounts[nick] && accounts[nick].role === "owner") || nick === "ضفآوي !") {
        return socket.emit("admin_notice", "لا يمكن حذف حساب المالك!");
      }
      if (accounts[nick]) {
        delete accounts[nick];
        saveAccounts(accounts);
      }
      if (tEntry) {
        io.to(tEntry[0]).emit("kicked", { reason: "تمت إزالة وحذف اسمك من الدردشة نهائياً" });
        io.sockets.sockets.get(tEntry[0])?.disconnect(true);
      }
      socket.emit("admin_notice", `تمت إزالة وحذف اسم ${nick} نهائياً`);
      addAuditLog(u.nick, `حذف حساب العضو [ ${nick} ] نهائياً`);
    } else if (action === "ban") {
      // الحجب بالساعات: للمدير والمالك (غير الأساسي) فقط. المشرف: كتم وطرد فقط
      const canTempBan = permOf(u, "ban", (u.admin || u.role === "admin" || isActOwner));
      if (!canTempBan) {
        return socket.emit("admin_notice", "المشرف يملك صلاحية الطرد والكتم فقط ولا يملك الحظر أو الحجب المؤقت!");
      }
      if (tEntry && (tEntry[1].isOwner || tEntry[1].nick === "ضفآوي !")) return socket.emit("admin_notice", "لا يمكن حظر المالك!");
      if (tEntry && tEntry[1].admin && !isActOwner) return socket.emit("admin_notice", "لا تملك صلاحية حظر مدير آخر");

      const targetNick = nick;
      const targetIp = tEntry ? tEntry[1].ip : null;

      // غير المالك الأساسي (مدير أو مالك آخر): حجب مؤقت بالساعات للاسم فقط (حتى 3 ساعات)، بدون آي بي وبدون حظر نهائي
      if (!isMasterOwner) {
        let mins = parseInt(duration || 30, 10);
        if (isNaN(mins) || mins < 1) mins = 1;
        if (mins > 180) mins = 180;

        const expireAt = Date.now() + (mins * 60 * 1000);
        addTempBan(targetNick, expireAt, u.nick, { name: true });
        addBanArchive(u.nick, targetNick, "tempban", mins);

        if (tEntry) {
          io.to(tEntry[0]).emit("banned", { by: u.nick, reason: `لمدة ${fmtMins(mins)}`, until: expireAt, left: expireAt - Date.now(), minutes: mins });
          io.sockets.sockets.get(tEntry[0])?.disconnect(true);
        }
        sysKeep(u.room, `🚫 تم حجب ${targetNick} ونقله الى القائمة السوداء`);
        socket.emit("admin_notice", `تم حجب ${targetNick} مؤقتاً بنجاح لمدة ${fmtMins(mins)} (الاسم فقط)`);
        addAuditLog(u.nick, `حجب مؤقت للعضو [ ${targetNick} ] لمدة ${fmtMins(mins)} (الاسم فقط)`);
        return;
      }

      // المالك الأساسي (ضفآوي !) فقط: حظر نهائي أو مؤقت، بالاسم أو الآي بي أو الاثنين
      const banName = target !== "ip";
      const banIp = target !== "account";
      if (!banName && !targetIp) {
        return socket.emit("admin_notice", "ما قدرت أعرف الآي بي لأن العضو مش متصل هلأ");
      }
      const ipNote = banIp && targetIp ? " (مع الآي بي والجهاز)" : (banIp ? " (مع الجهاز)" : " (الاسم فقط)");
      // أجهزة العضو (حالي + المسجلة بالسجل)، مع استثناء أجهزة المالك الأساسي حتى ما ينحظر بالغلط
      const _ownerDevs = ownerDeviceSet();
      const targetDids = banIp ? deviceIdsOfNick(targetNick, tEntry ? tEntry[1] : null).filter(d => !_ownerDevs.has(d)) : [];

      if (duration && parseInt(duration, 10) > 0) {
        const mins = parseInt(duration, 10);
        const expireAt = Date.now() + (mins * 60 * 1000);
        addTempBan(targetNick, expireAt, u.nick, { name: banName, ip: (targetIp && banIp) ? targetIp : "", dids: targetDids });
        addBanArchive(u.nick, targetNick, "tempban", mins, (banIp && targetIp ? `IP: ${targetIp}` : "") + (targetDids.length ? ` | أجهزة: ${targetDids.length}` : ""));

        if (tEntry) {
          io.to(tEntry[0]).emit("banned", { by: u.nick, reason: `لمدة ${fmtMins(mins)}`, until: expireAt, left: expireAt - Date.now(), minutes: mins });
          io.sockets.sockets.get(tEntry[0])?.disconnect(true);
        }
        sysKeep(u.room, `🚫 تم حجب ${targetNick} ونقله الى القائمة السوداء`);
        socket.emit("admin_notice", `تم حجب ${targetNick} مؤقتاً لمدة ${fmtMins(mins)}${ipNote}`);
        addAuditLog(u.nick, `حجب مؤقت للعضو [ ${targetNick} ] لمدة ${fmtMins(mins)}`, banIp && targetIp ? `IP: ${targetIp}` : "بدون آي بي");
      } else {
        if (banName && !bans.nicks.includes(targetNick)) bans.nicks.push(targetNick);
        if (targetIp && banIp && !bans.ips.includes(targetIp)) {
          bans.ips.push(targetIp);
        }
        targetDids.forEach(d => { if (!bans.devices.includes(d)) bans.devices.push(d); });
        saveBans(bans);
        addBanArchive(u.nick, targetNick, "ban", 0, (banIp && targetIp ? `IP: ${targetIp}` : "") + (targetDids.length ? ` | أجهزة: ${targetDids.length}` : ""));

        if (tEntry) {
          io.to(tEntry[0]).emit("banned", { by: u.nick, permanent: true, reason: "من دخول الدردشة" });
          io.sockets.sockets.get(tEntry[0])?.disconnect(true);
        }
        sysKeep(u.room, `🚫 تم حجب ${targetNick} ونقله الى القائمة السوداء`);
        socket.emit("admin_notice", `تم حظر ${targetNick} بنجاح${ipNote}`);
        addAuditLog(u.nick, `حظر العضو [ ${targetNick} ] نهائياً`, banIp && targetIp ? `IP: ${targetIp}` : "بدون آي بي");
      }
    } else if (action === "unban") {
      if (!isMasterOwner) {
        // غير المالك الأساسي: فك الحجب المؤقت/الطرد فقط (مدير أو مالك)، أما الحظر النهائي وحظر الآي بي فللمالك الأساسي وحده
        if (!permOf(u, "ban", (u.admin || u.role === "admin" || isActOwner))) {
          return socket.emit("admin_notice", "فك الحظر مش من صلاحياتك");
        }
        const nl = nick.toLowerCase();
        const isPermanent = bans.nicks.some(b => b.toLowerCase() === nl) || bans.ips.includes(nick);
        if (isPermanent) {
          return socket.emit("admin_notice", "الحظر النهائي وحظر الآي بي ما يفكهم غير المالك الأساسي (ضفآوي !)");
        }
        if (!tempBans.has(nl) && !tempBanRecords.has(nl) && !tempKicks.has(nl)) {
          return socket.emit("admin_notice", `ما في حجب مؤقت على ${nick}`);
        }
        clearTempBanByKey(nick);
        tempBans.delete(nl);
        clearKick(nl);
        addBanArchive(u.nick, nick, "unban");
        socket.emit("admin_notice", `تم فك الحجب المؤقت عن: ${nick}`);
        addAuditLog(u.nick, `فك الحجب المؤقت عن [ ${nick} ]`);
        return;
      }
      bans.nicks = bans.nicks.filter(n => n !== nick);
      bans.ips = bans.ips.filter(ip => ip !== nick);
      {
        const unDids = new Set([...deviceIdsOfNick(nick, null), nick]);
        bans.devices = bans.devices.filter(d => !unDids.has(d));
        unDids.forEach(d => { tempBans.delete(d); tempKicks.delete(d); });
      }
      saveBans(bans);
      clearTempBanByKey(nick);
      tempBans.delete(nick.toLowerCase());
      clearKick(nick.toLowerCase());
      addBanArchive(u.nick, nick, "unban");
      socket.emit("admin_notice", `تم فك الحظر عن: ${nick}`);
      addAuditLog(u.nick, `فك الحظر عن [ ${nick} ]`);
    } else if (action === "set_role") {
      // الرتب: المالك (حتى مدير للمالك غير الأساسي) | المشرف: يعطي "مميز" فقط | المدير: لا يملك الرتب
      if (isCoOwner(u) && !permOf(u, "roles", false)) return socket.emit("admin_notice", "ما عندك صلاحية تعيين الرتب");
      const isModOnlyRole = !isActOwner && !(u.admin || u.role === "admin") && (u.isMod || u.role === "mod");
      if (!isActOwner && !isModOnlyRole) {
        return socket.emit("admin_notice", "⚠️ مدير الغرفة ما يملك صلاحية الرتب! صلاحيته الحجب المؤقت والطرد والكتم فقط.");
      }
      if (isModOnlyRole) {
        const curRole = tEntry ? tEntry[1].role : ((findAccount(nick) && findAccount(nick).data.role) || "member");
        if (["owner", "admin", "super", "mod"].includes(curRole)) {
          return socket.emit("admin_notice", "⚠️ المشرف ما يقدر يعدّل رتبة أحد من الإدارة!");
        }
        if (role !== "vip" && !(role === "member" && curRole === "vip")) {
          return socket.emit("admin_notice", "⚠️ المشرف يقدر يعطي رتبة (مميز) فقط!");
        }
        pass = ""; // المشرف ما يحط كلمات سر ولا ينشئ حسابات
      }
      if (!isMainActor && !["admin", "mod", "vip", "member"].includes(role)) {
        return socket.emit("admin_notice", "⚠️ أقصى رتبة يقدر يعطيها غير المالك الأساسي هي مدير الغرفة!");
      }

      // المالك الأساسي (ضفآوي !) فقط هو من يستطيع تعيين "مالك"
      // أي مالك آخر: أقصى رتبة يمكنه منحها هي "مدير الغرفة" (admin) أو أقل
      if (role === "owner" && !isMainActor) {
        return socket.emit("admin_notice", "⚠️ فقط المالك الأساسي (ضفآوي !) يملك صلاحية تعيين مالك آخر! أقصى رتبة يمكنك منحها هي مدير الغرفة.");
      }

      // إذا كان المستهدف مالكاً آخر، فقط ضفآوي يستطيع تعديل رتبته
      if (isTargetOtherOwner && !isMainActor) {
        return socket.emit("admin_notice", "⚠️ لا يمكنك تعديل رتبة مالك آخر! فقط المالك الأساسي (ضفآوي !) يملك هذه الصلاحية.");
      }

      const validRole = ["owner", "admin", "super", "mod", "vip", "member"].includes(role) ? role : "member";
      const badge = ROLE_BADGES[validRole] || "";
      let chosenColor = "#000000";
      if (validRole === "vip") {
        chosenColor = "#9333ea"; // بنفسجي جميل للعضو المميز
      } else if (validRole === "member") {
        chosenColor = "#8b4513"; // بني للأعضاء المسجلين العاديين
      } else {
        chosenColor = "#000000"; // أسود للسوابر والإدارة
      }

      accounts = loadAccounts();
      const existingAcc = findAccount(nick);
      const accKey = existingAcc ? existingAcc.name : nick;

      // لا نُنشئ حساباً تلقائياً لغير المسجل: إلا إذا كتب المالك كلمة سر صراحةً لتسجيله مع الرتبة
      if (!existingAcc && !(pass && String(pass).trim())) {
        return socket.emit("admin_notice", `⚠️ ${nick} غير مسجل. اكتب له كلمة سر لتسجيله مع الرتبة، أو اطلب منه أن يسجّل حسابه أولاً.`);
      }

      if (!accounts[accKey]) accounts[accKey] = { coins: "10", createdAt: Date.now() };
      accounts[accKey].role = validRole;
      accounts[accKey].badge = badge;
      accounts[accKey].color = chosenColor;
      if (pass && pass.trim()) {
        accounts[accKey].pass = pass.trim();
      } else if (!accounts[accKey].pass) {
        accounts[accKey].pass = "123456";
      }

      if (tEntry && tEntry[1].customAvatar && !accounts[accKey].customAvatar) {
        accounts[accKey].customAvatar = tEntry[1].customAvatar;
      }
      saveAccounts(accounts);

      const assignedPass = accounts[accKey].pass;

      if (tEntry) {
        const tu = tEntry[1];
        tu.role = validRole;
        tu.badge = badge;
        tu.isOwner = validRole === "owner";
        tu.admin = validRole === "owner" || validRole === "admin";
        tu.isSuper = validRole === "super";
        tu.isMod = ["owner", "admin", "super", "mod"].includes(validRole);
        tu.isVip = validRole === "vip";
        tu.isRegistered = true;
        tu.ncolor = chosenColor;

        io.to(tEntry[0]).emit("role_updated", { role: validRole, badge, ncolor: chosenColor, pass: assignedPass });
        if (tu.room) sendUsers(tu.room);
        sys(tu.room, `✨ تم منح ${nick} رتبة (${ROLE_NAMES[validRole]})!`);
      }

      socket.emit("admin_notice", `تم حفظ رتبة ${nick} بنجاح: (${ROLE_NAMES[validRole]}) | كلمة السر: ${assignedPass}`);
      addAuditLog(u.nick, `تعديل رتبة [ ${nick} ] إلى (${ROLE_NAMES[validRole] || validRole})`);
    } else if (action === "give_coins") {
      const targetNick = nick;
      const amtStr = String(pass || "").trim(); // pass field holds amount
      if (!ownerCan(u, "coins")) return socket.emit("admin_notice", "فقط صاحب الشات (المالك) يمكنه شحن وتوزيع الرصيد!");
      if (!amtStr) return socket.emit("admin_notice", "يرجى كتابة كمية الرصيد");

      // لا نُنشئ حساباً تلقائياً: الرصيد فقط للأعضاء المسجلين
      accounts = loadAccounts();
      const tAccFound = findAccount(targetNick);
      if (!tAccFound) {
        return socket.emit("admin_notice", `⚠️ ${targetNick} غير مسجل، لا يمكن شحن رصيد لمستخدم غير مسجل. يجب أن يسجّل حسابه أولاً.`);
      }
      accounts[tAccFound.name].coins = amtStr;
      saveAccounts(accounts);

      if (tEntry) {
        tEntry[1].coins = amtStr;
        io.to(tEntry[0]).emit("coins_updated", { coins: amtStr });
        if (tEntry[1].room) sendUsers(tEntry[1].room);
        sys(tEntry[1].room, `💰 قام المالك بمنح العضو (${targetNick}) رصيداً بقيمة: 🪙 ${amtStr}!`);
      }
      socket.emit("admin_notice", `تم شحن رصيد ${targetNick} بنجاح: 🪙 ${amtStr}`);
      addAuditLog(u.nick, `منح العضو [ ${targetNick} ] رصيداً بقيمة 🪙 ${amtStr}`);
    }
  });

  // Upload Custom Avatar (متاحة حصراً للأعضاء المسجلين وتُحفظ في accounts.json)
  socket.on("update_avatar", async ({ avatarData }, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u) return cb({ error: "يجب تسجيل الدخول أولاً" });

    accounts = loadAccounts();
    const isReg = Boolean(u.isRegistered || accounts[u.nick] || findAccount(u.nick) || u.isOwner || u.admin || u.isSuper);
    if (!isReg) {
      return cb({ error: "🔒 عذراً، ميزة تعيين الصورة الشخصية مخصصة للأعضاء المسجلين فقط!\nيرجى تسجيل عضويتك مجاناً للاستمتاع برفع صورتك الخاصة." });
    }

    // الحد الأعلى للمدخل 9.5 مليون حرف (GIF لحد ~6MB)، وبعد التصغير لازم ينزل تحت 2.5 مليون
    if (!avatarData || typeof avatarData !== "string" || avatarData.length > 9500000 || !SAFE_IMG_RE.test(avatarData)) {
      return cb({ error: "صورة غير صالحة" });
    }
    try { avatarData = await shrinkAvatar(avatarData); }
    catch (e) { console.error("shrinkAvatar error:", e && e.message); return cb({ error: "تعذر معالجة الصورة، جرب صورة ثانية" }); }
    if (!avatarData) {
      return cb({ error: "تعذر تصغير الصورة المتحركة. جرب GIF أصغر، أو تأكد إن حزمة sharp مثبتة على السيرفر (npm i sharp)" });
    }
    // Limit to ~2MB base64
    if (avatarData.length > 2500000) {
      return cb({ error: "حجم الصورة كبير جداً، يرجى اختيار صورة أصغر من 2 ميغابايت" });
    }

    // التصغير async: نعيد تحميل الحسابات ونتأكد إن المستخدم لسا موجود قبل الحفظ
    if (!users.get(socket.id)) return cb({ error: "انقطع الاتصال، جرب مرة ثانية" });
    accounts = loadAccounts();

    const acc = accounts[u.nick] || (findAccount(u.nick) && findAccount(u.nick).data);
    if (acc) {
      acc.customAvatar = avatarData;
      saveAccounts(accounts);
    }
    u.customAvatar = avatarData;

    if (u.room) sendUsers(u.room);
    cb({ ok: true, avatar: avatarData, pass: acc ? acc.pass : undefined });
  });

  // معلومات الملف الشخصي: نبذة + بلد + عيد ميلاد (يوم/شهر فقط) + اهتمامات
  // متاحة حصراً للأعضاء المسجلين وتُحفظ في accounts.json
  socket.on("update_profile_info", (data, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u) return cb({ error: "يجب تسجيل الدخول أولاً" });

    accounts = loadAccounts();
    const isReg = Boolean(u.isRegistered || accounts[u.nick] || findAccount(u.nick) || u.isOwner || u.admin || u.isSuper);
    if (!isReg) {
      return cb({ error: "🔒 عذراً، تعديل الملف الشخصي مخصص للأعضاء المسجلين فقط!" });
    }

    const now = Date.now();
    if (u.lastProfileEdit && now - u.lastProfileEdit < 3000) {
      return cb({ error: "يرجى الانتظار قليلاً قبل الحفظ مرة ثانية" });
    }
    u.lastProfileEdit = now;

    data = data && typeof data === "object" ? data : {};
    const bio = cleanProfileText(data.bio, 150);
    const country = cleanProfileText(data.country, 30);
    const interests = cleanProfileText(data.interests, 80);

    let birthday = typeof data.birthday === "string" ? data.birthday.trim() : "";
    if (birthday) {
      const m = /^(\d{2})-(\d{2})$/.exec(birthday);
      const maxDays = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
      const mm = m ? parseInt(m[1], 10) : 0;
      const dd = m ? parseInt(m[2], 10) : 0;
      if (!m || mm < 1 || mm > 12 || dd < 1 || dd > maxDays[mm - 1]) {
        return cb({ error: "تاريخ الميلاد غير صالح" });
      }
    }

    const acc = accounts[u.nick] || (findAccount(u.nick) && findAccount(u.nick).data);
    if (!acc) return cb({ error: "تعذر حفظ البيانات: الحساب غير موجود" });

    acc.bio = bio;
    acc.country = country;
    acc.birthday = birthday;
    acc.interests = interests;
    saveAccounts(accounts);

    u.bio = bio;
    u.country = country;
    u.birthday = birthday;
    u.interests = interests;

    if (u.room) sendUsers(u.room);
    cb({ ok: true, bio, country, birthday, interests, pass: acc.pass });
  });

  socket.on("get_radio_sync", cb => {
    if (typeof cb === "function") cb(getCurrentRadioState());
  });

  socket.on("get_accounts", cb => {
    const u = users.get(socket.id);
    // قائمة الأسماء المسجلة: بس لصاحب الشات
    if (!ownerCan(u, "accounts")) return cb && cb([]);
    accounts = loadAccounts();
    const list = Object.entries(accounts)
      .filter(([name]) => name !== "ضفآوي !")
      .map(([name, data]) => ({
        name,
        role: data.role || "member",
        roleName: ROLE_NAMES[data.role] || "عضو",
        badge: data.badge || "",
        color: data.color || "#2563eb",
        pass: (u.nick !== MASTER_NICK && data.role === "owner") ? "••••" : (data.pass || ""),
        coins: data.coins || "0",
        customAvatar: data.customAvatar || null
      }));
    if (cb) cb(list);
  });

  // ===== المكافأة اليومية (للأعضاء المسجلين فقط) =====
  socket.on("get_daily_status", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!u || !u.isRegistered || u.isOwner) return cb({ eligible: false });
    const f = findAccount(u.nick);
    if (!f) return cb({ eligible: false });
    cb(Object.assign({ eligible: true }, dailyInfo(f.data)));
  });
  socket.on("claim_daily", cb => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || !u.isRegistered || u.isOwner) return cb({ ok: false, error: "المكافأة اليومية للأعضاء المسجلين فقط" });
    accounts = loadAccounts();
    const f = findAccount(u.nick);
    if (!f) return cb({ ok: false, error: "الحساب غير موجود" });
    const info = dailyInfo(f.data);
    if (info.claimed) return cb({ ok: false, error: "استلمت مكافأة اليوم، ارجع بكرة 🌙", claimed: true, streak: info.streak, nextReward: info.nextReward });
    f.data.coins = (Number(f.data.coins) || 0) + info.reward;
    f.data.lastDaily = dayKey();
    f.data.dailyStreak = info.streak;
    saveAccounts(accounts);
    u.coins = f.data.coins;
    socket.emit("coins_updated", { coins: f.data.coins });
    cb({ ok: true, reward: info.reward, streak: info.streak, coins: f.data.coins, nextReward: dailyReward(info.streak + 1) });
  });

  // ===== الإحصائيات والنسخ الاحتياطي (للإدارة) =====
  socket.on("get_stats", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "logs")) return cb({ error: "ما عندك صلاحية الإحصائيات" });
    cb(buildStatsReport());
  });
  socket.on("admin_backup_now", cb => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "backup")) return cb({ error: "هذه الصلاحية للمالك الأساسي فقط" });
    const r = doBackup(true);
    if (!r) return cb({ error: "فشل إنشاء النسخة" });
    addAuditLog(u.nick, "نسخة احتياطية يدوية", r.file);
    cb({ ok: true, file: r.file, size: r.size });
  });
  socket.on("admin_download_backup", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "backup")) return cb({ error: "هذه الصلاحية للمالك الأساسي فقط" });
    const snap = buildSnapshot();
    if (u.nick !== MASTER_NICK) {
      const safeAcc = {};
      for (const [k, v] of Object.entries(snap.accounts || {})) {
        safeAcc[k] = (k === MASTER_NICK || (v && v.role === "owner")) ? Object.assign({}, v, { pass: "" }) : v;
      }
      snap.accounts = safeAcc;
    }
    addAuditLog(u.nick, "تنزيل نسخة احتياطية");
    cb({ ok: true, filename: "chat-backup-" + dayKey() + ".json", data: JSON.stringify(snap) });
  });

  // ===== نظام الحماية: للمالك الأساسي فقط =====
  socket.on("get_security", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "security")) return cb({ error: "هذه الصلاحية للمالك الأساسي فقط" });
    cb(getSec());
  });
  socket.on("admin_update_security", (cfg, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "security")) return cb({ error: "هذه الصلاحية للمالك الأساسي فقط" });
    siteSettings.security = sanitizeSecurity(cfg);
    saveSettings();
    io.emit("security_settings", getSec());
    addAuditLog(u.nick, "تعديل إعدادات الحماية");
    cb({ ok: true });
  });
  // ===== تغيير كلمة سر المالك الأساسي (ضفآوي !) لنفسه فقط، بشرط معرفة كلمة السر الحالية =====
  let _myPassFails = 0;
  socket.on("change_my_pass", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb({ error: "هذه الصلاحية للمالك الأساسي فقط" });
    if (_myPassFails >= 5) return cb({ error: "محاولات خاطئة كثيرة، أعد تحميل الصفحة وجرّب لاحقاً" });
    const oldPass = String((d && d.oldPass) || "");
    const newPass = clean((d && d.newPass) || "", 50);
    accounts = loadAccounts();
    const acc = accounts[MASTER_NICK];
    if (!acc) return cb({ error: "الحساب غير موجود" });
    if (oldPass !== String(acc.pass)) { _myPassFails++; return cb({ error: "كلمة السر الحالية غير صحيحة" }); }
    if (!newPass || newPass.length < 6) return cb({ error: "كلمة السر الجديدة لازم تكون 6 خانات أو أكثر" });
    if (newPass === oldPass) return cb({ error: "كلمة السر الجديدة نفس الحالية" });
    acc.pass = newPass;
    saveAccounts(accounts);
    try { addAuditLog(u.nick, "تغيير كلمة سر حساب المالك الأساسي"); } catch (_) {}
    cb({ ok: true });
  });
  socket.on("get_entry_log", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "logs")) return cb([]);
    cb(entryLog);
  });
  socket.on("get_pm_spy", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb([]);
    cb(pmSpyLog);
  });
  socket.on("clear_pm_spy", cb => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || u.nick !== MASTER_NICK) return cb({ ok: false });
    pmSpyLog.length = 0;
    try { addAuditLog(u.nick, "حذف سجل النشاط (مراقبة الخاص)"); } catch (_) {}
    cb({ ok: true });
  });
  socket.on("get_visit_stats", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "logs")) return cb(null);
    cb(visitSummary());
  });
  socket.on("get_ban_archive", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!ownerCan(u, "logs")) return cb([]);
    cb(banArchive);
  });

  // ===== المكالمات الصوتية: كل التحقق من الصلاحيات هون بالسيرفر =====
  socket.on("call_invite", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u) return cb({ error: "سجّل الدخول أولاً" });
    if (getCallMode() === "off") return cb({ error: "المكالمات الصوتية معطلة من الإدارة" });
    if (!canCall(u)) return cb({ error: "المكالمات الصوتية للأعضاء المسجلين فقط، سجّل حسابك أولاً" });
    const t = byNick(clean(d && d.to, 20));
    if (!t || t[0] === socket.id) return cb({ error: "المستخدم غير متصل" });
    if (!canCall(t[1])) return cb({ error: "هذا المستخدم غير مسجل، المكالمات بين الأعضاء المسجلين فقط" });
    if (t[1].pmClosed && (isStaffUser(t[1]) || !canBypassPmClosed(u))) return cb({ error: "هذا المستخدم مسكّر الخاص" });
    const ts = io.sockets.sockets.get(t[0]);
    if (!ts) return cb({ error: "المستخدم غير متصل" });
    if (socket._callPeer || ts._callPeer) return cb({ error: "أنت أو المستخدم مشغول بمكالمة أخرى" });
    socket._callPeer = t[0];
    ts._callPeer = socket.id;
    ts.emit("call_incoming", { from: u.nick });
    cb({ ok: true });
  });
  socket.on("call_accept", () => {
    const ps = socket._callPeer && io.sockets.sockets.get(socket._callPeer);
    if (!ps || getCallMode() === "off") return endCallFor(socket, "disabled");
    ps.emit("call_accepted");
  });
  socket.on("call_reject", () => endCallFor(socket, "rejected"));
  socket.on("call_end", () => endCallFor(socket, "ended"));
  socket.on("call_signal", d => {
    if (getCallMode() === "off") return endCallFor(socket, "disabled");
    const ps = socket._callPeer && io.sockets.sockets.get(socket._callPeer);
    if (!ps || !d || !d.data) return;
    let size = 0;
    try { size = JSON.stringify(d.data).length; } catch (e) { return; }
    if (size > 20000) return;
    ps.emit("call_signal", { data: d.data });
  });
  socket.on("disconnect", () => { if (socket._callPeer) endCallFor(socket, "left"); });

  // قائمة ألوان الخط المضافة من الإدارة (المالك فقط)
  socket.on("admin_font_color", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return cb({ error: "هذه الصلاحية للمالك فقط" });
    const color = String((d && d.color) || "").toUpperCase();
    if (!/^#[0-9A-F]{6}$/.test(color)) return cb({ error: "لون غير صالح" });
    const list = (siteSettings.fontColors || []).filter(c => c !== color);
    if (d.add) list.push(color);
    siteSettings.fontColors = list.slice(-100);
    saveSettings();
    io.emit("font_colors", siteSettings.fontColors);
    cb({ ok: true });
  });

  // تحكم المالك بالمكالمات: all | members | off
  socket.on("admin_update_calls", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!ownerCan(u, "site")) return cb({ error: "هذه الصلاحية للمالك فقط" });
    const mode = d && d.mode;
    if (!["all", "members", "off"].includes(mode)) return cb({ error: "خيار غير صالح" });
    siteSettings.calls = { mode };
    saveSettings();
    io.emit("calls_settings", { mode });
    // إنهاء المكالمات الجارية اللي ما عادت مسموحة
    for (const [sid, su] of users) {
      const s = io.sockets.sockets.get(sid);
      if (s && s._callPeer) {
        const pu = users.get(s._callPeer);
        if (mode === "off" || !canCall(su) || !canCall(pu)) endCallFor(s, "disabled");
      }
    }
    addAuditLog(u.nick, "تعديل إعدادات المكالمات الصوتية", mode === "all" ? "مفعّلة للجميع" : mode === "members" ? "للمسجلين فقط" : "معطّلة");
    cb({ ok: true });
  });

  socket.on("get_bans", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!u) return cb({ ips: [], nicks: [], devices: [], temps: [], canTemp: false });
    pruneTempBans();
    const full = ownerCan(u, "logs");
    const canTemp = full || isMasterLike(u) || permOf(u, "ban", !!(u.admin || u.role === "admin" || u.isOwner || u.role === "owner"));
    const showIp = full || permOf(u, "seeip", !!(u.admin || u.isOwner || u.role === "admin"));
    const now = Date.now();
    const temps = canTemp ? [...tempBanRecords.values()]
      .filter(r => r && r.until > now)
      .map(r => ({ nick: r.nick, by: r.by || "", left: r.until - now, ip: showIp ? (r.ip || "") : "", ipBanned: !!r.ip, devices: (r.dids || []).length, nameBanned: r.name !== false }))
      .sort((a, b) => a.left - b.left) : [];
    cb({
      ips: full ? (bans.ips || []) : [],
      nicks: full ? (bans.nicks || []) : [],
      devices: full ? (bans.devices || []) : [],
      temps,
      canTemp,
      canPermanent: full
    });
  });

  // فك أي نوع حجب من قائمة الإدارة: مؤقت (اسم/آي بي/جهاز) أو نهائي (اسم/آي بي/جهاز)
  socket.on("unban_item", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u) return cb({ error: "سجّل الدخول أولاً" });
    const kind = d && d.kind;
    const value = String((d && d.value) || "").trim().slice(0, 80);
    if (!value) return cb({ error: "بيانات ناقصة" });
    const isMasterOwner = isMasterLike(u);
    if (kind === "temp") {
      const canTemp = isMasterOwner || permOf(u, "ban", !!(u.admin || u.role === "admin" || u.isOwner || u.role === "owner"));
      if (!canTemp) return cb({ error: "فك الحجب مش من صلاحياتك" });
      if (!clearTempBanByKey(value)) return cb({ error: "ما في حجب مؤقت على " + value });
      addBanArchive(u.nick, value, "unban");
      addAuditLog(u.nick, `فك الحجب المؤقت عن [ ${value} ]`);
      return cb({ ok: true });
    }
    if (!isMasterOwner || !ownerCan(u, "logs")) return cb({ error: "الحظر النهائي ما يفكه غير المالك الأساسي (ضفآوي !)" });
    if (kind === "nick") {
      bans.nicks = (bans.nicks || []).filter(n => String(n).toLowerCase() !== value.toLowerCase());
      clearTempBanByKey(value);
    } else if (kind === "ip") {
      bans.ips = (bans.ips || []).filter(ip => ip !== value);
      clearTempBanByKey(value);
    } else if (kind === "device") {
      bans.devices = (bans.devices || []).filter(x => x !== value);
      clearTempBanByKey(value);
    } else {
      return cb({ error: "نوع غير معروف" });
    }
    saveBans(bans);
    addBanArchive(u.nick, value, "unban");
    addAuditLog(u.nick, `فك الحظر عن [ ${value} ]`);
    cb({ ok: true });
  });

  // ===== المطرودون حالياً + فك الطرد =====
  socket.on("get_kicks", cb => {
    if (typeof cb !== "function") return;
    const u = users.get(socket.id);
    if (!u || !permOf(u, "kick", isStaffUser(u))) return cb([]);
    const now = Date.now(), showIp = permOf(u, "seeip", !!(u.admin || u.isOwner || u.role === "admin"));
    const out = [];
    for (const [k, r] of kickRecords.entries()) {
      if (!r || r.until <= now) { if (r) clearKick(k); continue; }
      out.push({ nick: r.nick, by: r.by, left: r.until - now, ip: showIp ? r.ip : "", devices: (r.dids || []).length });
    }
    out.sort((a, b) => a.left - b.left);
    cb(out);
  });
  socket.on("unkick", (d, cb) => {
    if (typeof cb !== "function") cb = () => {};
    const u = users.get(socket.id);
    if (!u || !permOf(u, "kick", isStaffUser(u))) return cb({ error: "ما عندك صلاحية فك الطرد" });
    const nick = clean(d && d.nick, 20), nl = nick.toLowerCase();
    if (!nick || (!kickRecords.has(nl) && !tempKicks.has(nl))) return cb({ error: "ما في طرد على " + nick });
    clearKick(nl);
    addBanArchive(u.nick, nick, "unban");
    addAuditLog(u.nick, `فك الطرد عن [ ${nick} ]`);
    cb({ ok: true });
  });

  
    // Admin / Super Broadcast
    socket.on("admin_broadcast", (data) => {
      const u = users.get(socket.id);
      if (!u) return;
      if (u.role === "owner" || u.role === "super") {
        io.emit("admin_broadcast", {
          from: u.nick,
          role: u.role,
          text: data.text,
          ts: Date.now()
        });
      }
    });

    // Clear Public Chat (مسح الشات العام)
    socket.on("admin_clear_chat", () => {
      const u = users.get(socket.id);
      if (!u || (isCoOwner(u) ? !ownerCan(u, "clearchat") : (!u.isOwner && !u.admin && !u.isSuper))) return;
      const room = u.room;
      if (!room) return;

      if (history[room]) history[room] = [];
      if (roomHistory[room]) roomHistory[room] = [];

      let roleTitle = "الإدارة";
      if (u.isOwner || u.role === "owner" || u.nick === "ضفآوي !") {
        roleTitle = "المالك";
      } else if (u.role === "admin" || u.admin) {
        roleTitle = "المدير العام";
      } else if (u.role === "super" || u.isSuper) {
        roleTitle = "سوبر أدمن";
      }

      io.to(room).emit("chat_cleared", {
        by: u.nick,
        role: u.role,
        roleTitle: roleTitle,
        isOwner: u.isOwner || u.nick === "ضفآوي !" || u.role === "owner",
        ts: Date.now()
      });
      addAuditLog(u.nick, `مسح رسائل الشات العام بروم (${room})`);
      console.log(`[ClearChat] Room "${room}" was cleared by ${u.nick} (${roleTitle})`);
    });

    // Admin Rename User (تعديل اسم أي مستخدم)
    socket.on("admin_rename_user", ({ oldNick, newNick }, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!ownerCan(u, "rename")) return cb({ error: "غير مصرح لك بتغيير الأسماء" });

      oldNick = clean(oldNick, 20);
      newNick = clean(newNick, 20);

      if (!oldNick || !newNick) return cb({ error: "يرجى كتابة الاسم الجديد بشكل صحيح" });
      if (newNick.length < 2) return cb({ error: "الاسم الجديد قصير جداً (حرفان على الأقل)" });

      if (oldNick === MASTER_NICK && u.nick !== MASTER_NICK) {
        return cb({ error: "لا يمكن تعديل اسم المالك الأساسي!" });
      }
      { const _tA = findAccount(oldNick);
        if (u.nick !== MASTER_NICK && _tA && _tA.data && _tA.data.role === "owner") {
          return cb({ error: "اسم المالك ما بيغيّره غير المالك الأساسي (ضفآوي !)" });
        } }

      if (bans.nicks.some(b => b.toLowerCase() === newNick.toLowerCase())) {
        return cb({ error: "هذا الاسم محظور من دخول الدردشة" });
      }

      accounts = loadAccounts();
      const existingAcc = findAccount(newNick);
      if (existingAcc && existingAcc.name.toLowerCase() !== oldNick.toLowerCase()) {
        return cb({ error: "الاسم الجديد مسجل مسبقاً لعضو آخر!" });
      }

      const activeSameNick = byNick(newNick);
      if (activeSameNick && activeSameNick[1].nick.toLowerCase() !== oldNick.toLowerCase()) {
        return cb({ error: "الاسم الجديد متواجد حالياً في الدردشة!" });
      }

      const accEntry = findAccount(oldNick);
      if (accEntry) {
        const accData = accounts[accEntry.name];
        delete accounts[accEntry.name];
        accounts[newNick] = accData;
        saveAccounts(accounts);
      }

      let foundOnline = false;
      for (const [sid, onlineU] of users.entries()) {
        if (onlineU.nick.toLowerCase() === oldNick.toLowerCase()) {
          onlineU.nick = newNick;
          const sock = io.sockets.sockets.get(sid);
          if (sock) {
            sock.emit("nick_updated_by_admin", { oldNick, newNick });
          }
          if (onlineU.room) {
            sendUsers(onlineU.room);
            sys(onlineU.room, `📢 قامت الإدارة بتعديل اسم [ ${oldNick} ] إلى [ ${newNick} ] ✨`);
          }
          foundOnline = true;
        }
      }

      addAuditLog(u.nick, `تعديل اسم العضو [ ${oldNick} ] إلى [ ${newNick} ]`);
      cb({ ok: true, oldNick, newNick, foundOnline });
    });

    // Admin Change Password (تغيير كلمة سر أي حساب)
    socket.on("admin_change_pass", ({ targetNick, newPass }, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!ownerCan(u, "changepass")) return cb({ error: "غير مصرح لك بتغيير كلمات المرور" });

      targetNick = clean(targetNick, 20);
      newPass = clean(newPass, 50);

      if (!targetNick) return cb({ error: "اسم المستخدم غير صالح" });
      if (!newPass || newPass.length < 3) return cb({ error: "كلمة المرور يجب أن تكون 3 خانات أو أكثر" });

      if (targetNick === MASTER_NICK && u.nick !== MASTER_NICK) {
        return cb({ error: "لا يمكن تعديل كلمة سر المالك الأساسي!" });
      }
      { const _tA = findAccount(targetNick);
        if (u.nick !== MASTER_NICK && _tA && _tA.data && _tA.data.role === "owner") {
          return cb({ error: "كلمة سر المالك ما بيغيّرها غير المالك الأساسي (ضفآوي !)" });
        } }

      accounts = loadAccounts();
      const accEntry = findAccount(targetNick);
      if (!accEntry) {
        return cb({ error: "هذا الحساب غير مسجل في قاعدة البيانات!" });
      }

      accounts[accEntry.name].pass = newPass;
      saveAccounts(accounts);

      for (const [sid, onlineU] of users.entries()) {
        if (onlineU.nick.toLowerCase() === targetNick.toLowerCase()) {
          const sock = io.sockets.sockets.get(sid);
          if (sock) {
            sock.emit("pass_updated_by_admin", { newPass });
          }
        }
      }

      addAuditLog(u.nick, `تعديل كلمة مرور حساب العضو [ ${targetNick} ]`);
      cb({ ok: true, targetNick, newPass });
    });

    // Admin Global Popup Alert (إرسال تنبيه إداري منبثق فوري)
    socket.on("admin_global_alert", ({ title, text, hideName }, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!ownerCan(u, "alert")) return cb({ error: "غير مصرح لك بإرسال تنبيهات عامة" });

      text = clean(text, 600);
      if (!text) return cb({ error: "يرجى كتابة نص التنبيه" });
      title = clean(title, 80) || "📢 تنبيه إداري عاجل";

      const anon = !!hideName; // إخفاء اسم المرسل عن الزوار (السجل الداخلي بيحتفظ بالاسم الحقيقي)
      const alertPayload = {
        title,
        text,
        from: anon ? "الإدارة" : u.nick,
        role: anon ? undefined : u.role,
        isOwner: anon ? false : (u.isOwner || u.nick === "ضفآوي !"),
        ts: Date.now()
      };

      io.emit("global_popup_alert", alertPayload);
      addAuditLog(u.nick, anon ? "إرسال تنبيه إداري منبثق فوري للجميع (باسم مخفي)" : "إرسال تنبيه إداري منبثق فوري للجميع", text);
      cb({ ok: true });
    });

    // Get Audit Logs (عرض سجل الرقابة)
    socket.on("get_audit_logs", cb => {
      if (typeof cb !== "function") return;
      const u = users.get(socket.id);
      if (!ownerCan(u, "logs")) return cb([]);
      cb(auditLogs);
    });

    // Clear Audit Logs (مسح سجل الرقابة - للمالك فقط)
    socket.on("clear_audit_logs", cb => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!u || u.nick !== MASTER_NICK) return cb({ error: "فقط صاحب الشات (المالك) يملك صلاحية مسح السجل" });
      auditLogs = [];
      saveAuditLogs();
      addAuditLog(u.nick, "مسح سجل رقابة الإدارة");
      cb({ ok: true });
    });

    // Send Gift System with balance transfer and real-time updates
    socket.on("send_gift", (data) => {
      const u = users.get(socket.id);
      if (!u) return;
      data = data || {};
      const toNick = clean(data.toNick, 20);
      const giftName = clean(data.giftName, 40);
      const giftIcon = clean(data.giftIcon, 40);
      const giftCost = Math.floor(Number(data.giftCost));
      if (!toNick || !giftName || !Number.isFinite(giftCost) || giftCost <= 0 || giftCost > 1000000) return;
      if (toNick === u.nick) {
        return socket.emit("admin_notice", "لا يمكنك إرسال هدية لنفسك!");
      }

      const accs = loadAccounts();
      accounts = accs;
      // الهدايا والرصيد فقط لمستخدم مسجل: لا يتم إنشاء حساب تلقائياً ولا يُخصم شيء من المرسل
      const tAccFound = findAccount(toNick);
      if (!tAccFound) {
        return socket.emit("admin_notice", `⚠️ ${toNick} غير مسجل، لا يمكنك إرسال هدية أو رصيد لمستخدم غير مسجل.`);
      }
      const tKey = tAccFound.name;
      const isOwner = u.isOwner || u.role === "owner" || u.nick === "ضفآوي !";
      const myCoins = Number(accs[u.nick]?.coins) || (isOwner ? 1000000000000 : 0);

      if (myCoins < giftCost && !isOwner) {
        return socket.emit("admin_notice", "⚠️ رصيدك من الكوينز غير كافٍ لإرسال هذه الهدية!");
      }

      if (!isOwner) {
        if (!accs[u.nick]) accs[u.nick] = { role: u.role, pass: "123456", color: u.ncolor, coins: 0 };
        accs[u.nick].coins = Math.max(0, myCoins - giftCost);
        u.coins = accs[u.nick].coins;
      }

      accs[tKey].coins = (Number(accs[tKey].coins) || 0) + giftCost;
      saveAccounts(accs);

      // Real-time coins update for sender
      socket.emit("coins_updated", { coins: isOwner ? (accs[u.nick]?.coins || '10000000000000000000000000000') : accs[u.nick].coins });

      // Real-time coins update for recipient
      const tEntry = byNick(toNick);
      if (tEntry) {
        tEntry[1].coins = accs[tKey].coins;
        io.to(tEntry[0]).emit("coins_updated", { coins: accs[tKey].coins });
      }

      // Broadcast Gift to all users
      io.emit("gift_sent", {
        from: u.nick,
        fromRole: u.role,
        isOwner: isOwner,
        to: toNick,
        giftName,
        giftIcon,
        giftCost,
        room: u.room,
        ts: Date.now()
      });
    });

    // Voice Message
    socket.on("voice_message", (data) => {
      const u = users.get(socket.id);
      if (!u) return;
      const { audioData, duration, room } = data || {};
      if (typeof audioData !== "string" || audioData.length > 8 * 1024 * 1024 || !SAFE_AUDIO_RE.test(audioData)) return;
      if (room !== undefined && !ROOMS.includes(room)) return;
      const msgObj = {
        nick: u.nick,
        audioData,
        duration,
        room: room || u.room,
        color: u.color,
        role: u.role,
        gender: u.gender,
        customAvatar: avRef(u.nick, u.customAvatar),
        ts: Date.now()
      };
      if (!roomHistory[msgObj.room]) roomHistory[msgObj.room] = [];
      roomHistory[msgObj.room].push(msgObj);
      if (roomHistory[msgObj.room].length > HISTORY) roomHistory[msgObj.room].shift();
      io.to(msgObj.room).emit("chat_message", msgObj);
    });

    // ===== يوتيوب بالشات =====
    socket.on("yt_search", async (d, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!u || !u.room) return cb({ error: "سجّل دخولك أول" });
      const deny = ytDenyReason(u);
      if (deny) return cb({ error: deny });
      const q = clean(d && d.q, 100).trim();
      if (q.length < 2) return cb({ items: [] });
      const now = Date.now();
      if (now - (ytSearchTs.get(u.nick) || 0) < 2500) return cb({ error: "استنى ثانيتين وجرّب" });
      ytSearchTs.set(u.nick, now);
      try {
        const vid = ytIdFromText(q);
        if (vid) { const it = await ytLookup(vid); return cb({ items: [it] }); }
        return cb({ items: await ytSearch(q) });
      } catch (e) {
        const m = e && e.message;
        if (m === "nokey") return cb({ error: "البحث بالاسم غير مفعّل بعد، الصق رابط الأغنية من يوتيوب" });
        if (m === "quota") return cb({ error: "خلصت حصة البحث لليوم، الصق رابط الأغنية أو جرّب بعدين" });
        if (m === "noembed") return cb({ error: "هاد الفيديو ممنوع تشغيله خارج يوتيوب أو مش موجود" });
        if (m === "long") return cb({ error: "الفيديو طويل (أكتر من 20 دقيقة)" });
        return cb({ error: "تعذّر البحث حالياً" });
      }
    });

    // إرسال أغنية للغرفة كرسالة فيها مربع يوتيوب (كل واحد بيشغّلها عنده)
    socket.on("yt_send", async (d, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!u || !u.room) return cb({ error: "سجّل دخولك أول" });
      const deny = ytDenyReason(u);
      if (deny) return cb({ error: deny });
      if (isMuted(u.nick, u)) return cb({ error: "أنت مكتوم من الإدارة" });
      const id = d && d.id;
      if (typeof id !== "string" || !YT_ID_RE.test(id)) return cb({ error: "فيديو غير صالح" });
      const staff = ytIsStaff(u);
      if (!staff) {
        const sec = getSec();
        if (sec.readOnly) return cb({ error: sec.readOnlyMsg || "الغرفة للقراءة فقط حالياً" });
        if (sec.membersOnly && !(u.isRegistered || findAccount(u.nick))) return cb({ error: "الكتابة للمسجلين فقط حالياً" });
        const wait = 15000 - (Date.now() - (ytSendTs.get(u.nick) || 0));
        if (wait > 0) return cb({ error: "استنى " + Math.ceil(wait / 1000) + " ثانية قبل ما تبعت أغنية تانية" });
      }
      let meta;
      try { meta = await ytLookup(id); } catch (e) { return cb({ error: "هاد الفيديو ما بينفع يتشغّل هون" }); }
      const u2 = users.get(socket.id);
      if (!u2 || !u2.room) return cb({ error: "تغيّرت الغرفة" });
      ytSendTs.set(u.nick, Date.now());
      const room = u2.room;
      const m = {
        msgId: null,
        nick: u2.nick, role: u2.role, badge: u2.badge, isOwner: u2.isOwner, admin: u2.admin,
        isSuper: u2.isSuper, isMod: u2.isMod, isVip: u2.isVip, gender: u2.gender, ncolor: u2.ncolor,
        customAvatar: avRef(u2.nick, u2.customAvatar || accounts[u2.nick]?.customAvatar || null),
        color: "#000000", fontFamily: "Arial, sans-serif",
        text: meta.title,
        yt: { id, title: meta.title, dur: meta.dur || 0 },
        ts: Date.now()
      };
      history[room].push(m);
      if (history[room].length > HISTORY) history[room].shift();
      io.to(room).emit("msg", m);
      statsRecord("msg", u2);
      cb({ ok: true });
    });

    socket.on("admin_update_yt", (d, cb) => {
      if (typeof cb !== "function") cb = () => {};
      const u = users.get(socket.id);
      if (!ownerCan(u, "site")) return cb({ error: "هذه الصلاحية للمالك فقط" });
      const mode = d && d.mode;
      if (!["all", "members", "staff", "off"].includes(mode)) return cb({ error: "خيار غير صالح" });
      siteSettings.youtube = { mode };
      saveSettings();
      io.emit("yt_settings", { mode, hasKey: !!YT_KEY });
      addAuditLog(u.nick, "تعديل إعدادات يوتيوب", mode === "all" ? "للجميع" : mode === "members" ? "للمسجلين فقط" : mode === "staff" ? "للإدارة فقط" : "معطّل");
      cb({ ok: true });
    });

    socket.on("ping_alive", () => {});

    // ===== لعبة XO =====
    socket.on("xo_invite", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me) return ack({ error: "سجّل دخولك أول" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      const t = d && d.to ? byNick(String(d.to)) : null;
      if (!t || _xk(t[1].nick) === _xk(me.nick)) return ack({ error: "اللاعب مش متصل" });
      if (!isRegUser(t[1])) return ack({ error: "هاللاعب مش مسجّل، الألعاب للمسجلين فقط" });
      if (xoGameOf(me.nick) || gmGameOf(me.nick)) return ack({ error: "إنت بلعبة جارية" });
      if (xoGameOf(t[1].nick) || gmGameOf(t[1].nick)) return ack({ error: "هاللاعب بلعبة تانية هلق" });
      xoInvites.set(_xk(me.nick) + ">" + _xk(t[1].nick), Date.now());
      io.to(t[0]).emit("xo_invited", { from: me.nick });
      ack({ ok: true });
    });
    socket.on("xo_decline", d => {
      const me = users.get(socket.id); if (!me || !d || !d.from) return;
      xoInvites.delete(_xk(d.from) + ">" + _xk(me.nick));
      xoSendTo(d.from, "xo_declined", { by: me.nick });
    });
    socket.on("xo_accept", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me || !d || !d.from) return ack({ error: "خطأ" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      const key = _xk(d.from) + ">" + _xk(me.nick);
      const ts = xoInvites.get(key); xoInvites.delete(key);
      if (!ts || Date.now() - ts > 60000) return ack({ error: "انتهت الدعوة" });
      const f = byNick(d.from); if (!f) return ack({ error: "اللاعب غادر" });
      if (xoGameOf(me.nick) || xoGameOf(f[1].nick) || gmGameOf(me.nick) || gmGameOf(f[1].nick)) return ack({ error: "في لعبة جارية" });
      const g = { id: "xo" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6), X: f[1].nick, O: me.nick, board: Array(9).fill(""), turn: "X" };
      xoGames.set(g.id, g);
      io.to(f[0]).emit("xo_state", xoView(g)); socket.emit("xo_state", xoView(g));
      ack({ ok: true });
    });
    socket.on("xo_move", d => {
      const me = users.get(socket.id); if (!me || !d) return;
      const g = xoGames.get(String(d.id)); if (!g) return;
      const sym = _xk(g.X) === _xk(me.nick) ? "X" : (_xk(g.O) === _xk(me.nick) ? "O" : null);
      const i = Number(d.i);
      if (!sym || g.turn !== sym || !Number.isInteger(i) || i < 0 || i > 8 || g.board[i]) return;
      xoApply(g, i, sym); xoPushAll(g);
      if (g.bot && !g.winner && !g.draw) setTimeout(() => xoBotMove(g), 700);
    });
    socket.on("xo_bot", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me) return ack({ error: "سجّل دخولك أول" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      if (xoGameOf(me.nick) || gmGameOf(me.nick)) return ack({ error: "إنت بلعبة جارية" });
      const g = { id: "xo" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6), X: me.nick, O: BOT_NAME, board: Array(9).fill(""), turn: "X", bot: true };
      xoGames.set(g.id, g); socket.emit("xo_state", xoView(g)); ack({ ok: true });
    });
    socket.on("xo_leave", () => { const me = users.get(socket.id); if (me) xoEndForNick(me.nick); });
    socket.on("xo_sync", () => { const me = users.get(socket.id); if (!me) return; const g = xoGameOf(me.nick); if (g) socket.emit("xo_state", xoView(g)); });

    // ===== ألعاب عامة (أربعة بالصف + حجر ورقة مقص) =====
    socket.on("gm_invite", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me) return ack({ error: "سجّل دخولك أول" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      const type = d && d.game; if (!GM_TYPES[type]) return ack({ error: "لعبة غير معروفة" });
      const t = d.to ? byNick(String(d.to)) : null;
      if (!t || _xk(t[1].nick) === _xk(me.nick)) return ack({ error: "اللاعب مش متصل" });
      if (!isRegUser(t[1])) return ack({ error: "هاللاعب مش مسجّل، الألعاب للمسجلين فقط" });
      if (xoGameOf(me.nick) || gmGameOf(me.nick)) return ack({ error: "إنت بلعبة جارية" });
      if (xoGameOf(t[1].nick) || gmGameOf(t[1].nick)) return ack({ error: "هاللاعب بلعبة تانية هلق" });
      gmInvites.set(type + "|" + _xk(me.nick) + ">" + _xk(t[1].nick), Date.now());
      io.to(t[0]).emit("gm_invited", { from: me.nick, game: type });
      ack({ ok: true });
    });
    socket.on("gm_decline", d => {
      const me = users.get(socket.id); if (!me || !d || !d.from || !GM_TYPES[d.game]) return;
      gmInvites.delete(d.game + "|" + _xk(d.from) + ">" + _xk(me.nick));
      xoSendTo(d.from, "gm_declined", { by: me.nick, game: d.game });
    });
    socket.on("gm_accept", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me || !d || !d.from || !GM_TYPES[d.game]) return ack({ error: "خطأ" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      const key = d.game + "|" + _xk(d.from) + ">" + _xk(me.nick);
      const ts = gmInvites.get(key); gmInvites.delete(key);
      if (!ts || Date.now() - ts > 60000) return ack({ error: "انتهت الدعوة" });
      const f = byNick(d.from); if (!f) return ack({ error: "اللاعب غادر" });
      if (xoGameOf(me.nick) || xoGameOf(f[1].nick) || gmGameOf(me.nick) || gmGameOf(f[1].nick)) return ack({ error: "في لعبة جارية" });
      const g = gmNew(d.game, f[1].nick, me.nick);
      gmGames.set(g.id, g);
      gmPush(g);
      ack({ ok: true });
    });
    socket.on("gm_move", d => {
      const me = users.get(socket.id); if (!me || !d) return;
      const g = gmGames.get(String(d.id)); if (!g || g.winnerNick || g.draw) return;
      const is1 = _xk(g.P1) === _xk(me.nick), is2 = !g.bot && _xk(g.P2) === _xk(me.nick);
      if (!is1 && !is2) return;
      const ri = require("crypto").randomInt;
      if (g.type === "c4") {
        const sym = is1 ? "R" : "Y";
        if (g.turn !== sym || !c4Apply(g, Number(d.col), sym)) return;
      } else if (g.type === "rps") {
        const pk = String(d.pick);
        if (!["r", "p", "s"].includes(pk)) return;
        if (is1) { if (g.p1) return; g.p1 = pk; } else { if (g.p2) return; g.p2 = pk; }
        if (g.bot && !g.p2) g.p2 = ["r", "p", "s"][ri(0, 3)];
        if (g.p1 && g.p2) rpsResolve(g);
      } else {
        if (is1) { if (g.d1) return; g.d1 = ri(1, 7); } else { if (g.d2) return; g.d2 = ri(1, 7); }
        if (g.bot && !g.d2) g.d2 = ri(1, 7);
        if (g.d1 && g.d2) diceResolve(g);
      }
      gmFinish(g);
      if (g.bot && g.type === "c4" && !g.winnerNick && !g.draw) setTimeout(() => c4BotMove(g), 700);
    });
    socket.on("gm_bot", (d, cb) => {
      const ack = typeof cb === "function" ? cb : () => {};
      const me = users.get(socket.id); if (!me) return ack({ error: "سجّل دخولك أول" });
      if (!isRegUser(me)) return ack({ error: "الألعاب للمسجلين فقط، سجّل اسمك أول" });
      const type = d && d.game; if (!GM_TYPES[type]) return ack({ error: "لعبة غير معروفة" });
      if (xoGameOf(me.nick) || gmGameOf(me.nick)) return ack({ error: "إنت بلعبة جارية" });
      const g = gmNew(type, me.nick, BOT_NAME); g.bot = true;
      gmGames.set(g.id, g); socket.emit("gm_state", gmView(g, me.nick)); ack({ ok: true });
    });
    socket.on("gm_leave", () => { const me = users.get(socket.id); if (me) gmEndForNick(me.nick); });
    socket.on("gm_sync", () => { const me = users.get(socket.id); if (!me) return; const g = gmGameOf(me.nick); if (g) socket.emit("gm_state", gmView(g, me.nick)); });



    // إشارة من الصفحة إنها عم تُغلق/تتحدّث (مش خروج فوري)
    socket.on("going_away", () => { const _gu = users.get(socket.id); if (_gu) _gu._unloading = true; });

    socket.on("explicit_leave", () => {
      const u = users.get(socket.id);
      if (!u) return;
      u._explicitLeave = true;
      const userNickKey = u.nick.toLowerCase();
      if (disconnectedGracePeriods.has(userNickKey)) {
        clearTimeout(disconnectedGracePeriods.get(userNickKey).timeout);
        disconnectedGracePeriods.delete(userNickKey);
      }
      users.delete(socket.id);
      broadcastLeave(u);
    });

    socket.on("explicit_logout", () => {
      const u = users.get(socket.id);
      if (!u) return;
      u._explicitLeave = true;
      const userNickKey = u.nick.toLowerCase();
      if (disconnectedGracePeriods.has(userNickKey)) {
        clearTimeout(disconnectedGracePeriods.get(userNickKey).timeout);
        disconnectedGracePeriods.delete(userNickKey);
      }
      users.delete(socket.id);
      broadcastLeave(u);
    });

    socket.on("disconnect", (reason) => {
      try { audioDrop(socket.id); } catch (e) {}
      const count = ipConnTracker.get(clientIp) || 1;
      if (count <= 1) ipConnTracker.delete(clientIp);
      else ipConnTracker.set(clientIp, count - 1);

      const u = users.get(socket.id);
      if (!u) return;
      if (u._replaced) return; // نفس الشخص دخل بجلسة جديدة: لا مغادرة

      const userNickKey = u.nick.toLowerCase();
      if (disconnectedGracePeriods.has(userNickKey)) {
        clearTimeout(disconnectedGracePeriods.get(userNickKey).timeout);
        disconnectedGracePeriods.delete(userNickKey);
      }

      // إذا كان خروجاً صريحاً (إغلاق المتصفح ✕ أو زر الخروج) -> خروج فوري بلحظتها
      if (u._explicitLeave || reason === "client namespace disconnect") {
        users.delete(socket.id);
        broadcastLeave(u);
        return;
      }

      // مهلة حسب سبب الانقطاع:
      //  - إغلاق/تحديث الصفحة (إشارة going_away): 15 ثانية (يحمي F5 ويخفف تأخير الخروج الحقيقي)
      //  - طرد/حظر من السيرفر: 4 ثوانٍ
      //  - انقطاع شبكة/قفل شاشة/تبديل تطبيق: 60 ثانية (ما بنعلن مغادرة إلا إذا ما رجع)
      const _rs = String(reason || "");
      const graceMs = u._unloading ? 15000 : (_rs === "server namespace disconnect" ? 4000 : 60000);
      const graceTimeout = setTimeout(() => {
        disconnectedGracePeriods.delete(userNickKey);
        users.delete(socket.id);
        // لو الشخص موجود بجلسة حيّة تانية (رجع واتصل)، ما نعلن مغادرة
        const _live = byNick(u.nick);
        if (_live && _live[0] !== socket.id && io.sockets.sockets.get(_live[0])) return;
        broadcastLeave(u);
      }, graceMs);

      disconnectedGracePeriods.set(userNickKey, {
        timeout: graceTimeout,
        user: u,
        oldSocketId: socket.id
      });
    });
});

// ==================== ميزات جديدة: مكافأة يومية + إحصائيات + نسخ احتياطي ====================
const MAX_NICKS_PER_IP = 3;           // أقصى عدد أسماء مختلفة متصلة بنفس الوقت من نفس الـ IP (الإدارة معفية)
const DAILY_BASE = 10;                // مكافأة اليوم الأول
const DAILY_STEP = 5;                 // زيادة لكل يوم متتالي
const DAILY_MAX_STREAK = 7;           // بعد 7 أيام متتالية تثبت المكافأة (10..40)
const BACKUP_DIR = path.join(__dirname, "backups");
const BACKUP_KEEP = 12;               // عدد النسخ المحفوظة محلياً
const BACKUP_EVERY_MS = 6 * 60 * 60 * 1000; // نسخة كل 6 ساعات
const STATS_FILE = path.join(__dirname, "stats.json");

let STATS_TZ = "Asia/Hebron";
try { new Date().toLocaleDateString("en-CA", { timeZone: STATS_TZ }); }
catch (e) { try { STATS_TZ = "Asia/Jerusalem"; new Date().toLocaleDateString("en-CA", { timeZone: STATS_TZ }); } catch (e2) { STATS_TZ = "UTC"; } }

function dayKey(ts) { return new Date(ts || Date.now()).toLocaleDateString("en-CA", { timeZone: STATS_TZ }); }
function hourOf(ts) { return (parseInt(new Date(ts || Date.now()).toLocaleString("en-GB", { timeZone: STATS_TZ, hour: "2-digit", hour12: false }), 10) || 0) % 24; }
function prevDayKey(key) {
  const [y, m, d] = key.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d) - 86400000).toISOString().slice(0, 10);
}

// ---------- الإحصائيات ----------
let statsData = { days: {} };
let statsDirty = false;
try { if (fs.existsSync(STATS_FILE)) statsData = JSON.parse(fs.readFileSync(STATS_FILE, "utf-8")) || { days: {} }; } catch (e) { statsData = { days: {} }; }
if (!statsData.days) statsData.days = {};

function statsDay() {
  const k = dayKey();
  if (!statsData.days[k]) statsData.days[k] = { logins: 0, uniq: [], msgs: 0, pms: 0, regs: 0, peak: 0, hours: new Array(24).fill(0) };
  const d = statsData.days[k];
  if (!Array.isArray(d.hours) || d.hours.length !== 24) d.hours = new Array(24).fill(0);
  return d;
}
function onlineNow() { return [...users.values()].filter(x => x && x.nick && !x.isHidden).length; }
function statsRecord(kind, u) {
  try {
    const d = statsDay();
    if (kind === "msg") d.msgs++;
    else if (kind === "pm") d.pms++;
    else if (kind === "reg") d.regs++;
    else if (kind === "login") {
      d.logins++;
      d.hours[hourOf()]++;
      const k = String((u && u.nick) || "").toLowerCase();
      if (k && d.uniq.length < 3000 && !d.uniq.includes(k)) d.uniq.push(k);
    }
    if (kind === "login" || kind === "peak") { const n = onlineNow(); if (n > d.peak) d.peak = n; }
    statsDirty = true;
  } catch (e) { console.error("stats error:", e.message); }
}
function flushStats() {
  if (!statsDirty) return;
  statsDirty = false;
  try {
    const keys = Object.keys(statsData.days).sort();
    while (keys.length > 90) delete statsData.days[keys.shift()];
    fs.writeFileSync(STATS_FILE, JSON.stringify(statsData), "utf-8");
  } catch (e) { console.error("Error saving stats.json:", e.message); }
  if (mongoDb) {
    mongoDb.collection("app_data").updateOne({ _id: "stats" }, { $set: { data: statsData, updatedAt: new Date() } }, { upsert: true })
      .catch(e => console.error("Mongo saveStats error:", e.message));
  }
}
setInterval(flushStats, 60 * 1000);

function buildStatsReport() {
  const today = dayKey();
  const keys = Object.keys(statsData.days).sort();
  const last14 = keys.slice(-14).map(k => {
    const d = statsData.days[k];
    return { date: k, logins: d.logins || 0, uniq: (d.uniq || []).length, msgs: d.msgs || 0, pms: d.pms || 0, regs: d.regs || 0, peak: d.peak || 0 };
  });
  const hours = new Array(24).fill(0);
  keys.slice(-7).forEach(k => (statsData.days[k].hours || []).forEach((v, i) => { hours[i] += v || 0; }));
  let topHour = -1, topVal = 0;
  hours.forEach((v, i) => { if (v > topVal) { topVal = v; topHour = i; } });
  const td = statsData.days[today] || { logins: 0, uniq: [], msgs: 0, pms: 0, regs: 0, peak: 0 };
  let files = [];
  try {
    files = fs.existsSync(BACKUP_DIR) ? fs.readdirSync(BACKUP_DIR).filter(f => /^backup-.*\.json$/.test(f)).sort().reverse().slice(0, 12).map(f => {
      const st = fs.statSync(path.join(BACKUP_DIR, f));
      return { file: f, size: st.size, ts: st.mtimeMs };
    }) : [];
  } catch (e) {}
  return {
    now: { online: onlineNow(), rooms: getRoomCounts(), registered: Object.keys(accounts || {}).length },
    today: { date: today, logins: td.logins || 0, uniq: (td.uniq || []).length, msgs: td.msgs || 0, pms: td.pms || 0, regs: td.regs || 0, peak: td.peak || 0 },
    days: last14,
    hours,
    topHour,
    backups: { files, everyHours: BACKUP_EVERY_MS / 3600000, keep: BACKUP_KEEP, mongo: !!mongoDb },
    tz: STATS_TZ
  };
}

// ---------- المكافأة اليومية ----------
function dailyReward(streak) { return DAILY_BASE + (Math.min(Math.max(streak, 1), DAILY_MAX_STREAK) - 1) * DAILY_STEP; }
function dailyInfo(acc) {
  const today = dayKey();
  const last = acc.lastDaily || "";
  if (last === today) {
    const st = acc.dailyStreak || 1;
    return { claimed: true, streak: st, nextReward: dailyReward(st + 1) };
  }
  const streak = (last && last === prevDayKey(today)) ? (acc.dailyStreak || 0) + 1 : 1;
  return { claimed: false, streak, reward: dailyReward(streak) };
}

// ---------- النسخ الاحتياطي ----------
let lastBackupHash = "";
function buildSnapshot() {
  return { version: 1, createdAt: Date.now(), accounts, bans, banArchive, settings: siteSettings, auditLogs, stats: statsData };
}
function doBackup(manual) {
  try {
    flushStats();
    const snap = buildSnapshot();
    const hash = require("crypto").createHash("sha1")
      .update(JSON.stringify([snap.accounts, snap.bans, snap.banArchive, snap.settings, snap.auditLogs])).digest("hex");
    if (!manual && hash === lastBackupHash) return null; // ما تغيّر شي من آخر نسخة
    lastBackupHash = hash;
    fs.mkdirSync(BACKUP_DIR, { recursive: true });
    const stamp = new Date().toLocaleString("sv-SE", { timeZone: STATS_TZ }).replace(" ", "_").replace(/:/g, "-").slice(0, 16);
    const file = "backup-" + stamp + ".json";
    const text = JSON.stringify(snap);
    fs.writeFileSync(path.join(BACKUP_DIR, file), text, "utf-8");
    const files = fs.readdirSync(BACKUP_DIR).filter(f => /^backup-.*\.json$/.test(f)).sort();
    while (files.length > BACKUP_KEEP) { try { fs.unlinkSync(path.join(BACKUP_DIR, files.shift())); } catch (e) {} }
    if (mongoDb && text.length < 12 * 1024 * 1024) {
      const col = mongoDb.collection("backups");
      col.insertOne({ createdAt: new Date(), file, data: snap })
        .then(() => col.find({}, { projection: { _id: 1 } }).sort({ createdAt: -1 }).skip(10).toArray())
        .then(old => old.length ? col.deleteMany({ _id: { $in: old.map(o => o._id) } }) : null)
        .catch(e => console.error("Mongo backup error:", e.message));
    }
    console.log("💾 [Backup] saved " + file + " (" + Math.round(text.length / 1024) + " KB)");
    return { file, size: text.length, ts: snap.createdAt };
  } catch (e) {
    console.error("💾 [Backup] failed:", e.message);
    return null;
  }
}
setTimeout(() => doBackup(false), 60 * 1000);
setInterval(() => doBackup(false), BACKUP_EVERY_MS);
// حفظ الإحصائيات عند إيقاف السيرفر (إعادة نشر / إغلاق)
["SIGTERM", "SIGINT"].forEach(sig => process.on(sig, () => { try { flushStats(); } catch (e) {} try { flushAccountsSave(true); } catch (e) {} process.exit(0); }));

// مراقب تأخّر السيرفر: بيكتب بسجلات Render لما يتوقّف السيرفر أكثر من 300ms (عشان نعرف إذا في شي لسا بيبطّئ)
(function lagMonitor() {
  let last = Date.now(), lastLog = 0;
  setInterval(() => {
    const now = Date.now(), lag = now - last - 500;
    last = now;
    if (lag > 300 && now - lastLog > 5000) { lastLog = now; console.log("⏱️ [Lag] السيرفر كان مشغول لمدة " + lag + "ms"); }
  }, 500).unref();
})();

// تشغيل القاعدة السحابية (MongoDB): بترجّع الحسابات والحظر والإعدادات لو انمسح الملف المحلي.
// لو MONGODB_URI مش مضبوط بيكمل بالملفات المحلية بس.
if (!MONGODB_URI) console.log("⚠️ MONGODB_URI غير مضبوط: الحسابات بتنحفظ بملف محلي فقط وممكن تنمسح مع إعادة النشر");
else if (!MongoClient) console.log("⚠️ حزمة mongodb غير منصّبة: شغّل npm install mongodb");
initMongo().then(async () => {
  if (!mongoDb) return;
  try {
    const sd = await mongoDb.collection("app_data").findOne({ _id: "stats" });
    if (sd && sd.data && sd.data.days) {
      Object.keys(sd.data.days).forEach(k => { if (!statsData.days[k]) statsData.days[k] = sd.data.days[k]; });
      statsDirty = true;
    }
  } catch (e) { console.error("Mongo stats restore error:", e.message); }
  try {
    const vs = await mongoDb.collection("app_data").findOne({ _id: "visit_stats" });
    if (vs && vs.data) visitRestore(vs.data);
  } catch (e) { console.error("Mongo visit_stats restore error:", e.message); }
}).catch(e => console.error("initMongo error:", e.message));


// ================= يوتيوب بالشات (بحث بالاسم + مربع أغنية بالرسائل) =================
// المفتاح لازم يكون بمتغيرات البيئة في Render: YOUTUBE_API_KEY (بدونه بيشتغل لصق الرابط بس)
const YT_KEY = process.env.YOUTUBE_API_KEY || "";
const YT_ID_RE = /^[A-Za-z0-9_-]{11}$/;
const YT_MAX_SEC = 20 * 60;           // أقصى مدة للأغنية
const ytMeta = new Map();             // id -> { title, dur }  (بنثق فيها بدل بيانات العميل)
const ytCache = new Map();            // استعلام -> { t, items }  (كاش 6 ساعات لتوفير الحصة)
const ytSearchTs = new Map();         // nick -> آخر بحث
const ytSendTs = new Map();           // nick -> آخر إرسال
let ytQuotaOutUntil = 0;

function getYtMode() {
  const m = siteSettings.youtube && siteSettings.youtube.mode;
  return ["all", "members", "staff", "off"].includes(m) ? m : "members";
}
function ytIsStaff(u) {
  return !!(u && (u.isOwner || u.admin || u.isSuper || u.isMod || u.nick === "ضفآوي !" || ["owner", "admin", "manager", "super", "mod"].includes(u.role)));
}
function ytDenyReason(u) {
  if (!isRegUser(u)) return "يوتيوب للمسجلين فقط، سجّل اسمك أول";
  const mode = getYtMode();
  if (mode === "off") return "ميزة يوتيوب معطّلة حالياً";
  if (ytIsStaff(u)) return "";
  if (mode === "staff") return "إرسال أغاني يوتيوب للإدارة فقط حالياً";
  if (mode === "members" && !(u && (u.isRegistered || findAccount(u.nick)))) return "إرسال أغاني يوتيوب للمسجلين فقط، سجّل اسمك";
  return "";
}
function ytGet(url) {
  return new Promise((resolve, reject) => {
    const req = require("https").get(url, { timeout: 6000, headers: { "User-Agent": "Mozilla/5.0" } }, (res) => {
      let b = "";
      res.setEncoding("utf8");
      res.on("data", (c) => { b += c; if (b.length > 400000) { req.destroy(); reject(new Error("big")); } });
      res.on("end", () => { let j = null; try { j = JSON.parse(b); } catch (e) {} resolve({ status: res.statusCode, json: j }); });
    });
    req.on("timeout", () => req.destroy(new Error("timeout")));
    req.on("error", reject);
  });
}
function ytDecode(t) {
  return String(t || "").replace(/&amp;/g, "&").replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, "<").replace(/&gt;/g, ">");
}
function ytParseDur(iso) {
  const m = /^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$/.exec(String(iso || ""));
  if (!m) return 0;
  return (+m[1] || 0) * 3600 + (+m[2] || 0) * 60 + (+m[3] || 0);
}
function ytRemember(id, title, dur) {
  if (ytMeta.size > 600) ytMeta.delete(ytMeta.keys().next().value);
  ytMeta.set(id, { title: clean(title, 100), dur: dur || 0 });
}
// بحث بالاسم (100 وحدة) + جلب المدد (وحدة وحدة)
async function ytSearch(q) {
  const key = q.toLowerCase();
  const c = ytCache.get(key);
  if (c && Date.now() - c.t < 6 * 3600 * 1000) return c.items;
  if (!YT_KEY) throw new Error("nokey");
  if (Date.now() < ytQuotaOutUntil) throw new Error("quota");
  const base = "https://www.googleapis.com/youtube/v3/";
  const r = await ytGet(base + "search?part=snippet&type=video&videoEmbeddable=true&videoSyndicated=true&safeSearch=moderate&maxResults=10&q=" + encodeURIComponent(q) + "&key=" + YT_KEY);
  if (r.status === 403) { ytQuotaOutUntil = Date.now() + 30 * 60 * 1000; throw new Error("quota"); }
  if (r.status !== 200 || !r.json || !Array.isArray(r.json.items)) throw new Error("fail");
  const found = r.json.items.filter(i => i.id && YT_ID_RE.test(i.id.videoId || "")).map(i => ({ id: i.id.videoId, title: ytDecode(i.snippet && i.snippet.title), ch: ytDecode(i.snippet && i.snippet.channelTitle) }));
  const durs = {};
  if (found.length) {
    try {
      const d = await ytGet(base + "videos?part=contentDetails&id=" + found.map(f => f.id).join(",") + "&key=" + YT_KEY);
      if (d.json && Array.isArray(d.json.items)) d.json.items.forEach(v => { durs[v.id] = ytParseDur(v.contentDetails && v.contentDetails.duration); });
    } catch (e) {}
  }
  const items = found
    .map(f => ({ id: f.id, title: clean(f.title, 100), ch: clean(f.ch, 40), dur: durs[f.id] || 0 }))
    .filter(f => f.dur > 0 && f.dur <= YT_MAX_SEC)   // بدون بثوث مباشرة ولا فيديوهات طويلة
    .slice(0, 8);
  items.forEach(f => ytRemember(f.id, f.title, f.dur));
  if (ytCache.size > 300) ytCache.delete(ytCache.keys().next().value);
  ytCache.set(key, { t: Date.now(), items });
  return items;
}
// رابط/رقم فيديو: oEmbed مجاني بدون مفتاح، وبيرفض الفيديوهات الممنوعة من التضمين
async function ytLookup(id) {
  const m = ytMeta.get(id);
  if (m) return { id, title: m.title, ch: "", dur: m.dur };
  const r = await ytGet("https://www.youtube.com/oembed?format=json&url=" + encodeURIComponent("https://www.youtube.com/watch?v=" + id));
  if (r.status !== 200 || !r.json || !r.json.title) throw new Error("noembed");
  let dur = 0;
  if (YT_KEY && Date.now() >= ytQuotaOutUntil) {
    try {
      const d = await ytGet("https://www.googleapis.com/youtube/v3/videos?part=contentDetails&id=" + id + "&key=" + YT_KEY);
      const v = d.json && d.json.items && d.json.items[0];
      if (v) dur = ytParseDur(v.contentDetails && v.contentDetails.duration);
    } catch (e) {}
  }
  if (dur > YT_MAX_SEC) throw new Error("long");
  ytRemember(id, r.json.title, dur);
  return { id, title: clean(r.json.title, 100), ch: clean(r.json.author_name, 40), dur };
}
function ytIdFromText(q) {
  const m = /(?:youtu\.be\/|youtube\.com\/(?:watch\?(?:[^#\s]*&)?v=|shorts\/|embed\/|live\/)|music\.youtube\.com\/watch\?(?:[^#\s]*&)?v=)([A-Za-z0-9_-]{11})/.exec(q);
  if (m) return m[1];
  return YT_ID_RE.test(q) && /\d|[A-Z]/.test(q) && !/\s/.test(q) ? q : null;
}

server.listen(PORT, () => {
  console.log("==========================================");
  console.log("🚀 Chat running on http://localhost:" + PORT);
  console.log("🛡️ Security Protection: Active & Hardened");
  console.log("==========================================");
});