import { Database } from "bun:sqlite";
import { Pool } from "pg";
import { createHash, createHmac, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const ROOT = import.meta.dir;
const DATA_DIR = join(ROOT, "data");
const SHARED_PATH = join(DATA_DIR, "shared.json");
const SHARED_CANDIDATES = [SHARED_PATH, join(ROOT, "shared.json")];
const CONFIG_PATH = join(ROOT, "config.json");
const ADMIN_HTML_CANDIDATES = [join(ROOT, "public", "admin.html"), join(ROOT, "admin.html")];

function findExistingPath(paths: string[]): string | null {
  for (const p of paths) {
    if (existsSync(p)) return p;
  }
  return null;
}

const DB_DIR = process.env.DATA_DIR || DATA_DIR;
const DB_PATH = join(DB_DIR, "StumbleArena.db");
mkdirSync(DATA_DIR, { recursive: true });
mkdirSync(DB_DIR, { recursive: true });

type Config = {
  port: number;
  host: string;
  adminKey: string;
  defaultGems: number;
  defaultCoins: number;
  defaultCrowns: number;
  defaultTrophys: number;
  defaultExperience: number;
  allowedVersions: string[];
  maintenance: boolean;
  maintenanceMessage: string;
};

const DEFAULT_CONFIG: Config = {
  port: 3000,
  host: "127.0.0.1",
  adminKey: "arena-admin",
  defaultGems: 1500,
  defaultCoins: 1000,
  defaultCrowns: 0,
  defaultTrophys: 0,
  defaultExperience: 0,
  allowedVersions: ["v0.0.2"],
  maintenance: false,
  maintenanceMessage: "Server is Currently in Maintenance, Please Wait! Check back soon.",
};

function loadConfig(): Config {
  try {
    if (!existsSync(CONFIG_PATH)) {
      writeFileSync(CONFIG_PATH, JSON.stringify(DEFAULT_CONFIG, null, 2) + "\n", "utf8");
      return { ...DEFAULT_CONFIG };
    }
    const raw = JSON.parse(readFileSync(CONFIG_PATH, "utf8")) as Partial<Config>;
    const envPort = Number(process.env.PORT);
    const cfgPort = Number(raw.port);
    return {
      ...DEFAULT_CONFIG,
      ...raw,
      port: envPort > 0 ? envPort : cfgPort > 0 ? cfgPort : DEFAULT_CONFIG.port,
      host: process.env.HOST || (envPort > 0 ? "0.0.0.0" : raw.host || DEFAULT_CONFIG.host),
      adminKey: process.env.ADMIN_KEY || raw.adminKey || DEFAULT_CONFIG.adminKey,
      allowedVersions: Array.isArray(raw.allowedVersions) ? raw.allowedVersions.map(String) : DEFAULT_CONFIG.allowedVersions,
    };
  } catch (error) {
    console.warn("[Config] No se pudo leer config.json, usando valores por defecto:", error);
    return { ...DEFAULT_CONFIG };
  }
}

const config = loadConfig();

const DATABASE_URL = (process.env.DATABASE_URL || "").trim();
const usePostgres = DATABASE_URL.length > 0;

let localDb: Database | null = null;
let pgPool: Pool | null = null;

if (usePostgres) {
  const needsSsl =
    process.env.PGSSL === "true" ||
    /sslmode=require/i.test(DATABASE_URL) ||
    /render\.com/i.test(DATABASE_URL);
  pgPool = new Pool({
    connectionString: DATABASE_URL,
    ssl: needsSsl ? { rejectUnauthorized: false } : undefined,
    max: 5,
  });
} else {
  localDb = new Database(DB_PATH, { create: true });
}

const SCHEMA_SQLITE = [
  `CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT UNIQUE,
    username TEXT NOT NULL,
    country TEXT NOT NULL DEFAULT 'US',
    gems INTEGER NOT NULL DEFAULT 10000,
    coins INTEGER NOT NULL DEFAULT 1000,
    crowns INTEGER NOT NULL DEFAULT 0,
    trophys INTEGER NOT NULL DEFAULT 0,
    experience INTEGER NOT NULL DEFAULT 0,
    banned INTEGER NOT NULL DEFAULT 0,
    ban_reason TEXT NOT NULL DEFAULT '',
    inventory_selection TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    last_login TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS activity_reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER,
    activity_type TEXT NOT NULL,
    details TEXT NOT NULL,
    timestamp TEXT NOT NULL
  )`,
];

const SCHEMA_POSTGRES = [
  `CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    device_id TEXT UNIQUE,
    username TEXT NOT NULL,
    country TEXT NOT NULL DEFAULT 'US',
    gems INTEGER NOT NULL DEFAULT 10000,
    coins INTEGER NOT NULL DEFAULT 1000,
    crowns INTEGER NOT NULL DEFAULT 0,
    trophys INTEGER NOT NULL DEFAULT 0,
    experience INTEGER NOT NULL DEFAULT 0,
    banned INTEGER NOT NULL DEFAULT 0,
    ban_reason TEXT NOT NULL DEFAULT '',
    inventory_selection TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    last_login TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS activity_reports (
    id SERIAL PRIMARY KEY,
    user_id INTEGER,
    activity_type TEXT NOT NULL,
    details TEXT NOT NULL,
    timestamp TEXT NOT NULL
  )`,
];

type UserRow = {
  id: number;
  device_id: string;
  username: string;
  country: string;
  gems: number;
  coins: number;
  crowns: number;
  trophys: number;
  experience: number;
  banned: number;
  ban_reason: string;
  inventory_selection: string;
  created_at: string;
  last_login: string;
};

function normalizeRow<T>(row: Record<string, unknown>): T {
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(row)) {
    const value = row[key];
    out[key] = typeof value === "bigint" ? Number(value) : value;
  }
  return out as T;
}

function toPgSql(sql: string): string {
  let index = 0;
  return sql.replace(/\?/g, () => `$${++index}`);
}

async function dbGet<T>(sql: string, ...args: unknown[]): Promise<T | null> {
  if (localDb) {
    const row = localDb.query(sql).get(...(args as never[])) as Record<string, unknown> | null;
    return row ? normalizeRow<T>(row) : null;
  }
  const result = await pgPool!.query(toPgSql(sql), args);
  if (!result.rows.length) {
    return null;
  }
  return normalizeRow<T>(result.rows[0] as Record<string, unknown>);
}

async function dbAll<T>(sql: string, ...args: unknown[]): Promise<T[]> {
  if (localDb) {
    const rows = localDb.query(sql).all(...(args as never[])) as Record<string, unknown>[];
    return rows.map((row) => normalizeRow<T>(row));
  }
  const result = await pgPool!.query(toPgSql(sql), args);
  return result.rows.map((row) => normalizeRow<T>(row as Record<string, unknown>));
}

async function dbRun(sql: string, ...args: unknown[]): Promise<{ lastInsertRowid: number }> {
  if (localDb) {
    const res = localDb.query(sql).run(...(args as never[])) as { lastInsertRowid?: number | bigint };
    return { lastInsertRowid: Number(res.lastInsertRowid ?? 0) };
  }
  await pgPool!.query(toPgSql(sql), args);
  return { lastInsertRowid: 0 };
}

async function dbInsert(sql: string, ...args: unknown[]): Promise<number> {
  if (localDb) {
    const res = localDb.query(sql).run(...(args as never[])) as { lastInsertRowid?: number | bigint };
    return Number(res.lastInsertRowid ?? 0);
  }
  const result = await pgPool!.query(toPgSql(sql) + " RETURNING id", args);
  return Number(result.rows[0]?.id ?? 0);
}

async function initDb() {
  if (localDb) {
    for (const sql of SCHEMA_SQLITE) {
      localDb.exec(sql);
    }
    return;
  }
  for (const sql of SCHEMA_POSTGRES) {
    await pgPool!.query(sql);
  }
}

async function getSetting(key: string, fallback: string): Promise<string> {
  const row = await dbGet<{ value: string }>("SELECT value FROM settings WHERE key = ?", key);
  return row ? row.value : fallback;
}

async function setSetting(key: string, value: string) {
  await dbRun("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", key, value);
}

async function maintenanceEnabled(): Promise<boolean> {
  return (await getSetting("maintenance_enabled", config.maintenance ? "1" : "0")) === "1";
}

async function maintenanceMessage(): Promise<string> {
  return getSetting("maintenance_message", config.maintenanceMessage);
}

async function allowedVersions(): Promise<string[]> {
  try {
    const parsed = JSON.parse(await getSetting("allowed_versions", JSON.stringify(config.allowedVersions)));
    if (Array.isArray(parsed)) {
      return parsed.map(String);
    }
  } catch {
  }
  return [...config.allowedVersions];
}

function toInt(value: unknown, fallback: number): number {
  const n = Number(value);
  if (!Number.isFinite(n)) {
    return fallback;
  }
  return Math.trunc(n);
}

function clampInt(value: unknown, fallback: number, min = 0, max = 999999999): number {
  return Math.max(min, Math.min(max, toInt(value, fallback)));
}

function cleanUsername(value: unknown): string {
  return String(value ?? "").replace(/[\u0000-\u001F\u007F]/g, "").trim().slice(0, 24);
}

function rowToUser(row: UserRow) {
  return {
    id: Number(row.id),
    username: row.username,
    deviceId: row.device_id,
    country: row.country,
    gems: Number(row.gems),
    coins: Number(row.coins),
    crowns: Number(row.crowns),
    trophys: Number(row.trophys),
    experience: Number(row.experience),
    banned: Number(row.banned) === 1,
    bannedReason: row.ban_reason,
    reason: row.ban_reason,
    createdAt: row.created_at,
    lastLogin: row.last_login,
  };
}

async function getUserById(id: number): Promise<UserRow | null> {
  return dbGet<UserRow>("SELECT * FROM users WHERE id = ?", id);
}

async function getUserByDevice(deviceId: string): Promise<UserRow | null> {
  return dbGet<UserRow>("SELECT * FROM users WHERE device_id = ?", deviceId);
}

async function createUser(payload: Record<string, unknown>): Promise<UserRow> {
  const now = new Date().toISOString();
  const deviceId = String(payload.deviceId ?? payload.device_id ?? "").trim();
  let username = cleanUsername(payload.username);
  if (!username) {
    username = `Player${Math.floor(1000 + Math.random() * 9000)}`;
  }
  const country = String(payload.country ?? "US").trim().slice(0, 8) || "US";
  const newId = await dbInsert(
    `INSERT INTO users
     (device_id, username, country, gems, coins, crowns, trophys, experience, banned, ban_reason, inventory_selection, created_at, last_login)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)`,
    deviceId || null,
    username,
    country,
    clampInt(payload.gems, config.defaultGems),
    clampInt(payload.coins, config.defaultCoins),
    clampInt(payload.crowns, config.defaultCrowns, 0, 100000),
    clampInt(payload.trophys, config.defaultTrophys),
    clampInt(payload.experience, config.defaultExperience),
    payload.banned ? 1 : 0,
    String(payload.banReason ?? payload.reason ?? ""),
    now,
    now
  );
  const row = await getUserById(newId);
  if (!row) {
    throw new Error("No se pudo crear el usuario");
  }
  return row;
}

async function touchLogin(row: UserRow): Promise<UserRow> {
  const now = new Date().toISOString();
  await dbRun("UPDATE users SET last_login = ? WHERE id = ?", now, row.id);
  return (await getUserById(row.id)) ?? row;
}

type Json = Record<string, unknown>;

const CORS_HEADERS: Record<string, string> = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "Content-Type, x-admin-key, authorization",
  "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
};

function json(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", ...CORS_HEADERS },
  });
}

function fail(message: string, status = 400): Response {
  return json({ success: false, error: message, message }, status);
}

async function readJson(req: Request): Promise<Json> {
  try {
    const text = await req.text();
    if (!text.trim()) {
      return {};
    }
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== "object") {
      return {};
    }
    const normalized: Json = { ...(parsed as Json) };
    for (const [key, value] of Object.entries(parsed as Json)) {
      if (!key) continue;
      const camel = key.charAt(0).toLowerCase() + key.slice(1);
      if (!(camel in normalized)) {
        normalized[camel] = value;
      }
    }
    return normalized;
  } catch {
    return {};
  }
}

async function updateUserFields(row: UserRow, body: Json): Promise<UserRow> {
  const username = body.username !== undefined ? cleanUsername(body.username) : row.username;
  const country = body.country !== undefined ? String(body.country).trim().slice(0, 8) || row.country : row.country;
  const gems = body.gems !== undefined ? clampInt(body.gems, Number(row.gems)) : Number(row.gems);
  const coins = body.coins !== undefined ? clampInt(body.coins, Number(row.coins)) : Number(row.coins);
  const crowns = body.crowns !== undefined ? clampInt(body.crowns, Number(row.crowns), 0, 100000) : Number(row.crowns);
  const trophys = body.trophys !== undefined ? clampInt(body.trophys, Number(row.trophys)) : Number(row.trophys);
  const experience = body.experience !== undefined ? clampInt(body.experience, Number(row.experience)) : Number(row.experience);
  const banned = body.banned !== undefined ? (body.banned ? 1 : 0) : Number(row.banned);
  const banReason =
    body.banReason !== undefined
      ? String(body.banReason ?? "").slice(0, 300)
      : body.reason !== undefined
        ? String(body.reason ?? "").slice(0, 300)
        : row.ban_reason;
  await dbRun(
    `UPDATE users SET username = ?, country = ?, gems = ?, coins = ?, crowns = ?, trophys = ?, experience = ?, banned = ?, ban_reason = ? WHERE id = ?`,
    username,
    country,
    gems,
    coins,
    crowns,
    trophys,
    experience,
    banned,
    banReason,
    row.id
  );
  return (await getUserById(Number(row.id))) ?? row;
}

async function findUserForUpdate(body: Json): Promise<UserRow | null> {
  const id = toInt(body.id ?? body.userId ?? body.user_id, 0);
  if (id > 0) {
    return getUserById(id);
  }
  const deviceId = String(body.deviceId ?? body.device_id ?? "").trim();
  if (deviceId) {
    return getUserByDevice(deviceId);
  }
  return null;
}

function isAdmin(req: Request): boolean {
  const header = req.headers.get("x-admin-key") ?? "";
  const auth = req.headers.get("authorization") ?? "";
  const bearer = auth.toLowerCase().startsWith("bearer ") ? auth.slice(7).trim() : "";
  const query = new URL(req.url).searchParams.get("key") ?? "";
  const provided = header || bearer || query;
  return provided.length > 0 && provided === config.adminKey;
}

function adminGuard(req: Request): Response | null {
  return isAdmin(req) ? null : fail("Unauthorized", 401);
}

function sanitizeUserPayload(row: UserRow) {
  return rowToUser(row);
}

async function handleRootPost(body: Json): Promise<Response> {
  if (body.activityType !== undefined && (body.userId !== undefined || body.user_id !== undefined)) {
    const userId = toInt(body.userId ?? body.user_id, 0);
    await dbRun(
      "INSERT INTO activity_reports (user_id, activity_type, details, timestamp) VALUES (?, ?, ?, ?)",
      userId || null,
      String(body.activityType ?? "Unknown"),
      String(body.details ?? ""),
      String(body.timestamp ?? new Date().toISOString())
    );
    return json({ success: true });
  }

  if (body.userId !== undefined && body.username !== undefined && body.id === undefined && body.deviceId === undefined) {
    const userId = toInt(body.userId, 0);
    const row = await getUserById(userId);
    if (!row) {
      return json({ success: false, message: "User not found" });
    }
    const username = cleanUsername(body.username);
    if (!username) {
      return json({ success: false, message: "Invalid username" });
    }
    await dbRun("UPDATE users SET username = ? WHERE id = ?", username, userId);
    return json({ success: true, username });
  }

  if (body.id !== undefined && body.deviceId === undefined) {
    const userId = toInt(body.id, 0);
    const row = await getUserById(userId);
    if (!row) {
      return json({ success: false, message: "User not found" });
    }
    return json({ success: true, user: sanitizeUserPayload(await touchLogin(row)) });
  }

  const deviceId = String(body.deviceId ?? body.device_id ?? "").trim();
  if (deviceId) {
    const existing = await getUserByDevice(deviceId);
    const looksLikeCreate =
      body.gems !== undefined ||
      body.coins !== undefined ||
      body.crowns !== undefined ||
      body.trophys !== undefined ||
      body.experience !== undefined ||
      body.username !== undefined;
    if (existing) {
      if (looksLikeCreate) {
        return json({ success: true, user: sanitizeUserPayload(await touchLogin(existing)) });
      }
      return json({ found: true, user: sanitizeUserPayload(existing) });
    }
    if (looksLikeCreate) {
      const created = await createUser(body);
      return json({ success: true, user: sanitizeUserPayload(created) });
    }
    return json({ found: false });
  }

  return fail("Invalid request");
}

const EQUIPPED_COSMETICS = {
  skin: "SKIN1",
  color: "COLOR1",
  animation: "animation1",
  footsteps: "footsteps_smoke",
  emote1: "emote_cry",
  emote2: "emote_hi",
  emote3: "emote_gg",
  emote4: "emote_haha",
  actionEmote1: 1,
  actionEmote2: 2,
  actionEmote3: 3,
  actionEmote4: 4,
};

const FEATURE_FLAGS = [
  "ActionEmotes", "ActionEmotesCustomPartyVisibility", "age-request",
  "AssignInitialPhotonRegionBasedOnPing", "AutomatedShardSources", "AvailableCosmetics",
  "BattlePassActivationButton", "BattlePassOffer", "BattlePassPremiumPopupImprovement",
  "BattlePassSkipButtonOnSections", "BattlePassTheme", "BattlePassV2", "Consensus",
  "ConsoleFreeSpin", "CreatorCodes", "CreatorsQR", "CustomizeEmotesOnCustomPartyLobby",
  "CustomParty", "DeltaSharedConfig", "DiscoverabilityEvents", "DynamicContainer",
  "EndOfMatchRewardedVideo", "Events", "FriendsList", "GameplayAds",
  "GamePlayInGameNotifications", "GlobalLTCMetaEvent", "GraphicsQualitySettings",
  "HelpshiftConversation", "InAppMessageGifting", "LateJoinResyncSystem", "Leaderboards",
  "LocalNotifications", "LootBoxes", "MainMenuRevamp", "MatchmakingFilter",
  "MemoryFixesSections", "MergeParties", "Missions", "NewMatchmaking", "Offerwall",
  "OldPurchaserImplementation", "OneStopShop", "OneStopShop3dAnimations",
  "OneStopShop3dSkins", "OneStopShop3dTaunts", "PluginFactory", "ProjectVerano", "Pusher",
  "QuantumSystemManagement", "Ranked", "RankedPlayWithFriends", "RemoteLocalizations",
  "RoomManagement", "RoomManagementConsole", "SavePhotonRegionOnBackend", "ScopelyAccount",
  "ScopelyAccountApple", "SequentialOffers", "Shards", "ShardsDuplicateBank",
  "ShopOfferCentering", "ShopOfferPurchaseLimitIndicator", "SimulationGamePayload",
  "SpecialEmoteFilter", "StartupNewFlow", "StaticBundles", "SteamInventory",
  "TransferAppleIdAuthorization", "UsePhotonTicketsEvents", "UsePhotonTicketsTournamentsX",
  "UserConfiguration", "UserGeneratedContent", "UserTimeRecords", "WebGLRealMoneyOffers",
  "WorkshopCustomThumbnails", "XpRoad",
];

const EMOTE_LIST = [
  "emote_cry", "emote_hi", "emote_gg", "emote_haha", "emote_happy", "emote_punch",
  "emote_kick", "emote_hug", "Emote174_Invisibility", "Emote156_Taunt_VolleyBall",
  "Emote155_Taunt_Emote155", "Emote124_ChargedHug", "Emote123_WaterSlideKick",
  "Emote122_Taunt_GoldenBanana", "Emote085_FirePunch", "Emote055_Banana",
];

const BALANCE_DEFS: Array<[string, number, number, number]> = [
  ["coins", 0, 0, 0],
  ["remove_ads", 0, 0, 2],
  ["video", 50, 0, 5000],
  ["gems", 0, 0, 0],
  ["video_gems", 10, 5400, 10],
  ["video_coins", 8, 10800, 8],
  ["special_video", 3, 28800, 3],
  ["skin_charge", 0, 0, 5],
  ["skin_purchase", 7, 86400, 7],
  ["gem_charge", 0, 0, 3],
  ["gem_purchase", 1, 86400, 1],
  ["dust", 1000, 0, 0],
  ["default_free_spins", 1, 0, 1],
  ["default_free_ad_spins", 16, 0, 16],
  ["remove_interstitial_ads", 0, 0, 2],
  ["end_of_match", 0, 0, 1],
  ["end_of_match_event", 0, 0, 1],
  ["tournament_ticket_rare", 0, 0, 0],
  ["tournament_ticket_legendary", 0, 0, 0],
  ["video_coins_02", 5, 28800, 5],
  ["aes", 0, 0, 0],
  ["aec", 0, 0, 0],
  ["ranked_friend_boost", 3, 86400, 3],
  ["stumble_coins", 0, 0, 0],
  ["dust_backup", 0, 0, 0],
];

function buildGameSession(row: UserRow, version: string) {
  const user = rowToUser(row);
  const now = new Date();
  const nowIso = now.toISOString();
  const created = new Date(user.createdAt);
  const secondsSinceCreated = Number.isFinite(created.getTime())
    ? Math.max(0, Math.floor((now.getTime() - created.getTime()) / 1000))
    : 0;
  const stumbleId = createHash("md5")
    .update(`${user.deviceId || user.id}`)
    .digest("hex")
    .toUpperCase();
  const objectId = createHash("sha1").update(`arena:${user.id}:${user.deviceId}`).digest("hex").slice(0, 24);
  const balances = BALANCE_DEFS.map(([name, amount, secondsPerUnit, maxAmount]) => ({
    name,
    amount: name === "coins" ? user.coins : name === "gems" ? user.gems : amount,
    secondsSince: 0,
    secondsPerUnit,
    maxAmount,
    lastGiven: nowIso,
  }));
  const battlePassEnd = "2027-03-01T00:00:00.000Z";
  const gameUser = {
    _id: objectId,
    id: user.id,
    deviceId: user.deviceId,
    stumbleId,
    username: user.username,
    country: user.country,
    region: "EU",
    token: randomBytes(16).toString("base64url"),
    version,
    createdAt: user.createdAt,
    lastLogin: nowIso,
    newsVersion: 0,
    skillRating: user.trophys,
    experience: user.experience,
    crowns: user.crowns,
    hiddenRating: 0,
    isBanned: user.banned,
    inventory: [
      { userId: user.id, itemId: 803, itemType: "DUPLICATE_BANK", item: "CONFIG_VERSION", amount: 3 },
    ],
    skins: ["SKIN1", "SKIN2"],
    emotes: EMOTE_LIST,
    animations: ["animation1"],
    footsteps: ["footsteps_smoke"],
    hasBattlePass: false,
    passTokens: 0,
    freePassRewards: [],
    premiumPassRewards: [],
    balances,
    Rewards: [],
    availableNewsVersion: 0,
    latestNewsIdBackend: 11698,
    battlePass: {
      freePassRewards: [],
      premiumPassRewards: [],
      passTokens: 0,
      hasPurchased: false,
      passID: 1000,
      secondsToEnd: Math.max(0, Math.floor((Date.parse(battlePassEnd) - now.getTime()) / 1000)),
      experience: 0,
      slotsClaimed: [],
      hasUsedDiscount: false,
      xpBooster: 0,
      coins: 0,
      hasUsedBonusDiscount: false,
      passDateId: 0,
      endTime: battlePassEnd,
    },
    secondsSinceCreated,
    age: 0,
    kidFriendlyMode: 0,
    termsOfServiceVersion: 0,
    xpRoad: {
      userId: user.id,
      xpRoadId: 0,
      lastClaimedLevel: 1,
      isVeteran: true,
      claimedRewardsIds: [],
      hasBeenEnabled: true,
      currentLevelCap: 70,
      isOnboarding: false,
      onboardingFeaturesUnlocked: [],
    },
    userFlags: {
      hasUsedFreeNameChange: false,
      hasCoinConversionPopupShown: false,
      hasCoinConversionCompleted: false,
    },
    offerSequenceState: [],
    userProfile: {
      userId: user.id,
      userName: user.username,
      country: user.country,
      trophies: user.trophys,
      crowns: user.crowns,
      experience: user.experience,
      hiddenRating: 0,
      isOnline: true,
      lastSeenDate: nowIso,
      skin: "SKIN1",
      nativePlatformName: "android",
      ranked: {
        currentSeasonId: "LIVE_RANKED_SEASON_12",
        currentRankId: 0,
        currentTierIndex: 0,
      },
      flags: 0,
    },
    featureFlags: FEATURE_FLAGS,
    googleId: "",
    facebookId: "",
    appleId: "",
    scopelyId: "",
    steamTicket: "",
    equippedCosmetics: EQUIPPED_COSMETICS,
    banned: user.banned,
    bannedReason: user.bannedReason,
    reason: user.bannedReason,
  };
  const jwtHeader = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const nowSec = Math.floor(now.getTime() / 1000);
  const jwtPayload = Buffer.from(
    JSON.stringify({
      stumbleId,
      deviceId: user.deviceId,
      username: user.username,
      iat: nowSec,
      exp: nowSec + 2592000,
      iss: "HunLeaguePhoton",
    })
  ).toString("base64url");
  const jwtSig = createHmac("sha256", process.env.PHOTON_JWT_SECRET || "HunLeaguePhoton")
    .update(`${jwtHeader}.${jwtPayload}`)
    .digest("base64url");
  return {
    User: gameUser,
    PhotonJwt: `${jwtHeader}.${jwtPayload}.${jwtSig}`,
    equippedCosmetics: EQUIPPED_COSMETICS,
  };
}

async function handleLogin(req: Request, gameClient = false): Promise<Response> {
  const body = await readJson(req);
  const deviceId = String(body.deviceId ?? body.device_id ?? body.deviceID ?? "").trim();
  if (!deviceId) {
    console.warn("[login] Faltó deviceId. Campos recibidos:", Object.keys(body).join(", "));
    return fail("deviceId is required");
  }
  let row = await getUserByDevice(deviceId);
  if (!row) {
    row = await createUser({ ...body, deviceId });
  } else {
    row = await touchLogin(row);
  }
  if (gameClient) {
    const version = String(body.version ?? "0.56").trim() || "0.56";
    return json(buildGameSession(row, version));
  }
  const user = rowToUser(row);
  return json({ ...user, banned: user.banned, reason: user.bannedReason });
}

async function handleAdmin(req: Request, url: URL): Promise<Response> {
  const path = url.pathname;

  if (req.method === "GET" && path === "/api/admin/overview") {
    const totalRow = await dbGet<{ n: number }>("SELECT COUNT(*) AS n FROM users");
    const bannedRow = await dbGet<{ n: number }>("SELECT COUNT(*) AS n FROM users WHERE banned = 1");
    const reportsRow = await dbGet<{ n: number }>("SELECT COUNT(*) AS n FROM activity_reports");
    let sharedBytes = 0;
    let sharedUpdatedAt = "";
    let sharedFound = false;
    const sharedPath = findExistingPath(SHARED_CANDIDATES);
    if (sharedPath) {
      try {
        const st = statSync(sharedPath);
        sharedBytes = st.size;
        sharedUpdatedAt = st.mtime.toISOString();
        sharedFound = true;
      } catch {
      }
    }
    return json({
      success: true,
      totalUsers: Number(totalRow?.n ?? 0),
      bannedUsers: Number(bannedRow?.n ?? 0),
      reports: Number(reportsRow?.n ?? 0),
      maintenance: await maintenanceEnabled(),
      maintenanceMessage: await maintenanceMessage(),
      allowedVersions: await allowedVersions(),
      sharedJson: { exists: sharedFound, bytes: sharedBytes, updatedAt: sharedUpdatedAt },
    });
  }

  if (req.method === "GET" && path === "/api/admin/users") {
    const search = (url.searchParams.get("search") ?? "").trim();
    const limit = Math.max(1, Math.min(200, toInt(url.searchParams.get("limit"), 100)));
    const page = Math.max(1, toInt(url.searchParams.get("page"), 1));
    const offset = (page - 1) * limit;
    let rows: UserRow[];
    let total: number;
    if (search) {
      const like = `%${search}%`;
      const totalRow = await dbGet<{ n: number }>(
        "SELECT COUNT(*) AS n FROM users WHERE username LIKE ? OR device_id LIKE ? OR CAST(id AS TEXT) = ?",
        like,
        like,
        search
      );
      total = Number(totalRow?.n ?? 0);
      rows = await dbAll<UserRow>(
        "SELECT * FROM users WHERE username LIKE ? OR device_id LIKE ? OR CAST(id AS TEXT) = ? ORDER BY id DESC LIMIT ? OFFSET ?",
        like,
        like,
        search,
        limit,
        offset
      );
    } else {
      const totalRow = await dbGet<{ n: number }>("SELECT COUNT(*) AS n FROM users");
      total = Number(totalRow?.n ?? 0);
      rows = await dbAll<UserRow>("SELECT * FROM users ORDER BY id DESC LIMIT ? OFFSET ?", limit, offset);
    }
    return json({ success: true, users: rows.map(sanitizeUserPayload), total, page, limit });
  }

  const userMatch = path.match(/^\/api\/admin\/users\/(\d+)$/);
  if (userMatch) {
    const userId = Number(userMatch[1]);
    const row = await getUserById(userId);
    if (!row) {
      return fail("User not found", 404);
    }
    if (req.method === "POST") {
      const body = await readJson(req);
      const updated = await updateUserFields(row, body);
      return json({ success: true, user: sanitizeUserPayload(updated) });
    }
    if (req.method === "DELETE") {
      await dbRun("DELETE FROM activity_reports WHERE user_id = ?", userId);
      await dbRun("DELETE FROM users WHERE id = ?", userId);
      return json({ success: true });
    }
    return fail("Method not allowed", 405);
  }

  if (req.method === "GET" && path === "/api/admin/reports") {
    const rows = await dbAll<{
      id: number;
      user_id: number | null;
      activity_type: string;
      details: string;
      timestamp: string;
    }>("SELECT * FROM activity_reports ORDER BY id DESC LIMIT 200");
    return json({
      success: true,
      reports: rows.map((r) => ({
        id: Number(r.id),
        userId: r.user_id !== null ? Number(r.user_id) : null,
        activityType: r.activity_type,
        details: r.details,
        timestamp: r.timestamp,
      })),
    });
  }

  if (req.method === "POST" && path === "/api/admin/maintenance") {
    const body = await readJson(req);
    const enabled = Boolean(body.enabled);
    const message = String(body.message ?? config.maintenanceMessage).trim() || config.maintenanceMessage;
    await setSetting("maintenance_enabled", enabled ? "1" : "0");
    await setSetting("maintenance_message", message);
    return json({ success: true, enabled, message });
  }

  if (req.method === "POST" && path === "/api/admin/versions") {
    const body = await readJson(req);
    let versions: string[] = [];
    if (Array.isArray(body.allowedVersions)) {
      versions = body.allowedVersions.map((v) => String(v).trim()).filter(Boolean);
    } else {
      versions = String(body.allowedVersions ?? "")
        .split(",")
        .map((v) => v.trim())
        .filter(Boolean);
    }
    await setSetting("allowed_versions", JSON.stringify(versions));
    return json({ success: true, allowedVersions: versions });
  }

  if (req.method === "POST" && path === "/api/admin/shared") {
    try {
      const raw = await req.text();
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object") {
        return fail("Invalid JSON");
      }
      writeFileSync(SHARED_PATH, raw, "utf8");
      return json({ success: true, bytes: Buffer.byteLength(raw, "utf8"), persistent: false });
    } catch (error) {
      return fail("Invalid shared.json: " + String(error), 400);
    }
  }

  return fail("Not found", 404);
}

async function handleRequest(req: Request): Promise<Response> {
  if (req.method === "OPTIONS") {
    return new Response(null, { status: 204, headers: CORS_HEADERS });
  }

  const url = new URL(req.url);
  const path = url.pathname;

  if (path === "/health") {
    return json({ status: "ok" });
  }

  if (path === "/admin" || path === "/admin/") {
    const adminPath = findExistingPath(ADMIN_HTML_CANDIDATES);
    if (!adminPath) {
      return new Response("Admin panel not found", { status: 404, headers: CORS_HEADERS });
    }
    try {
      const html = readFileSync(adminPath, "utf8");
      return new Response(html, { headers: { "Content-Type": "text/html; charset=utf-8", ...CORS_HEADERS } });
    } catch {
      return new Response("Admin panel not found", { status: 404, headers: CORS_HEADERS });
    }
  }

  if (path === "/logo.png") {
    const logoPath = findExistingPath([join(ROOT, "public", "logo.png"), join(ROOT, "logo.png")]);
    if (!logoPath) {
      return fail("Logo not found", 404);
    }
    const logo = readFileSync(logoPath);
    return new Response(logo, {
      headers: { "Content-Type": "image/png", "Cache-Control": "no-cache", ...CORS_HEADERS },
    });
  }

  if (path.startsWith("/api/admin/")) {
    const guard = adminGuard(req);
    if (guard) {
      return guard;
    }
    return handleAdmin(req, url);
  }

  if (path === "/" || path === "") {
    if (req.method === "GET") {
      return json({ name: "Stumble Arena Backend", status: "online", version: "1.0.0", time: new Date().toISOString() });
    }
    if (req.method === "POST") {
      return handleRootPost(await readJson(req));
    }
    return fail("Method not allowed", 405);
  }

  if (path === "/user/login" || path === "/user/login/") {
    if (req.method === "POST") {
      return handleLogin(req, path === "/user/login");
    }
    return fail("Method not allowed", 405);
  }

  const banMatch = path.match(/^\/user\/check-ban\/(\d+)$/);
  if (banMatch) {
    const row = await getUserById(Number(banMatch[1]));
    if (!row) {
      return json({ banned: false, reason: "" });
    }
    return json({ banned: Number(row.banned) === 1, reason: row.ban_reason });
  }

  if (path === "/maintenance") {
    return json({ enabled: await maintenanceEnabled(), message: await maintenanceMessage() });
  }

  if (path === "/mod/key-check") {
    const key = (url.searchParams.get("key") ?? "").trim();
    const versions = await allowedVersions();
    const valid = versions.includes("*") || versions.includes(key);
    return json({
      valid,
      message: valid ? "" : "You need to download the newest version to log in.",
      allowedVersions: versions,
    });
  }

  if (path === "/shared.json") {
    const sharedPath = findExistingPath(SHARED_CANDIDATES);
    if (!sharedPath) {
      return fail("shared.json not found", 404);
    }
    const raw = readFileSync(sharedPath);
    return new Response(raw, {
      headers: { "Content-Type": "application/json; charset=utf-8", ...CORS_HEADERS },
    });
  }

  if (path === "/user/update" || path === "/user/updateusername") {
    if (req.method !== "POST") {
      return fail("Method not allowed", 405);
    }
    const body = await readJson(req);
    const row = await findUserForUpdate(body);
    if (!row) {
      return fail("User not found", 404);
    }
    const updated = await updateUserFields(row, body);
    return json({ success: true, username: updated.username, user: sanitizeUserPayload(updated) });
  }

  const profileMatch = path.match(/^\/user\/profile\/(\d+)$/);
  if (profileMatch) {
    const row = await getUserById(Number(profileMatch[1]));
    if (!row) {
      return fail("User not found", 404);
    }
    return json(sanitizeUserPayload(row));
  }

  if (path === "/user/inventory/selection") {
    const body = req.method === "POST" ? await readJson(req) : {};
    const row = await findUserForUpdate(body);
    if (row) {
      await dbRun("UPDATE users SET inventory_selection = ? WHERE id = ?", JSON.stringify(body), row.id);
    }
    return json({ success: true });
  }

  if (path === "/user/refresheconomy") {
    const body = await readJson(req);
    const row = await findUserForUpdate(body);
    if (!row) {
      return json({ success: true });
    }
    return json({ success: true, user: sanitizeUserPayload(row) });
  }

  if (path === "/onlinecheck") {
    return json({ online: true, status: "online" });
  }

  if (path === "/settings.json" || path === "/user/config" || path === "/user/news" || path === "/user/age") {
    if (path === "/user/news") {
      return json([]);
    }
    return json({});
  }

  if (path.startsWith("/round/")) {
    return json({ success: true });
  }

  return fail("Not found", 404);
}

await initDb();

const server = Bun.serve({
  port: config.port,
  hostname: config.host,
  maxRequestBodySize: 64 * 1024 * 1024,
  fetch: async (req) => {
    const started = Date.now();
    const url = new URL(req.url);
    let res: Response;
    try {
      res = await handleRequest(req);
    } catch (error) {
      console.error(`[ERROR] ${req.method} ${url.pathname}:`, error);
      res = fail("Internal server error", 500);
    }
    if (url.pathname !== "/favicon.ico") {
      console.log(`${req.method} ${url.pathname} -> ${res.status} (${Date.now() - started}ms)`);
    }
    return res;
  },
});

console.log("========================================");
console.log(" Stumble Arena Backend");
console.log("========================================");
console.log(`API:    http://${config.host}:${server.port}`);
console.log(`Admin:  http://${config.host}:${server.port}/admin`);
console.log(`Admin key: ${config.adminKey}`);
console.log(`Database: ${usePostgres ? "Postgres remoto" : DB_PATH}`);
console.log("Deja esta ventana abierta mientras juegas.");
console.log("========================================");
