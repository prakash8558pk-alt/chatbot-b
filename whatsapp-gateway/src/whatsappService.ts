import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";

import makeWASocket, {
  BufferJSON,
  Browsers,
  DisconnectReason,
  fetchLatestBaileysVersion,
  initAuthCreds,
  makeCacheableSignalKeyStore,
  proto,
  type WASocket,
} from "@whiskeysockets/baileys";
import { Queue, Worker } from "bullmq";
import { Redis } from "ioredis";
import pino from "pino";
import QRCode from "qrcode";
import type { Server, Socket } from "socket.io";

import { loadGatewayEnv } from "./env.js";

loadGatewayEnv();

type OutboundJob = {
  clientId: string;
  jid: string;
  phoneNumber: string;
  text: string;
  kind: "ai_reply" | "lead_alert" | "manual_reply";
  clientMessageId?: string | null;
};

type InboundJob = {
  jid: string;
  phoneNumber: string;
  text: string;
  pushName: string | null;
  messageId: string | null;
  direction: "incoming" | "outgoing";
  senderType: "visitor" | "human" | "ai";
  createdAt: string | null;
  isHistory: boolean;
  attempts?: number;
};

type GatewayState = {
  clientId: string;
  socket: WASocket | null;
  qrCodeDataUrl: string | null;
  connected: boolean;
  phone: string | null;
  ownNumber: string | null;
  bootPromise: Promise<void> | null;
  lastQrAt: number | null;
  lastError: string | null;
  outboundQueue: OutboundJob[];
  inboundQueue: InboundJob[];
  outboundProcessing: boolean;
  inboundProcessing: boolean;
  reconnectTimer: NodeJS.Timeout | null;
  typingKeepAliveTimers: Map<string, NodeJS.Timeout>;
  typingActiveUntil: Map<string, number>;
};

type InitializeOptions = {
  forceNewSession?: boolean;
};

const gatewayLogger = pino({
  level: process.env.WHATSAPP_LOG_LEVEL || "info",
  base: { service: "trainingai-whatsapp-gateway" },
});

const sessions = new Map<string, GatewayState>();
let socketServer: Server | null = null;
const BACKEND_BASE_URL = (process.env.WHATSAPP_BACKEND_BASE_URL || "").replace(/\/$/, "");
const INTERNAL_SECRET = (process.env.WHATSAPP_INTERNAL_SECRET || "").trim();
const GATEWAY_KEY = (process.env.WHATSAPP_GATEWAY_KEY || "").trim();
const SOCKET_SECRET =
  (process.env.WHATSAPP_SOCKET_SECRET ||
    process.env.WHATSAPP_INTERNAL_SECRET ||
    process.env.AUTH_SECRET ||
    process.env.NEXTAUTH_SECRET ||
    process.env.JWT_SECRET ||
    "").trim();
const PAYLOAD_ENCRYPTION_SECRET = (process.env.WHATSAPP_PAYLOAD_ENCRYPTION_KEY || "").trim();
const OUTBOUND_QUEUE_REDIS_URL = (
  process.env.WHATSAPP_QUEUE_REDIS_URL ||
  process.env.REDIS_URL ||
  process.env.UPSTASH_REDIS_URL ||
  ""
).trim();
const LOCAL_MEMORY_REDIS_ENABLED =
  OUTBOUND_QUEUE_REDIS_URL.startsWith("memory://") ||
  (process.env.NODE_ENV !== "production" && !OUTBOUND_QUEUE_REDIS_URL);
const outboundQueueName = "trainingai-whatsapp-outbound";
const LOCAL_SHARED_STATE_DIR = path.resolve(
  process.env.WHATSAPP_SHARED_STATE_DIR || path.join(process.cwd(), ".local", "whatsapp-shared-state"),
);
const LOCAL_AUTH_CREDS_STORE = "auth-creds";
const LOCAL_AUTH_KEYS_STORE = "auth-keys";
const LOCAL_AUTH_LOCKS_STORE = "auth-locks";
const LOCAL_RUNTIME_STATE_STORE = "runtime-state";
let localStoreChain: Promise<unknown> = Promise.resolve();

const redisOptions = {
  maxRetriesPerRequest: null as null,
  enableReadyCheck: false,
};

const queueConnection =
  OUTBOUND_QUEUE_REDIS_URL && !OUTBOUND_QUEUE_REDIS_URL.startsWith("https://") && !LOCAL_MEMORY_REDIS_ENABLED
    ? new Redis(OUTBOUND_QUEUE_REDIS_URL, redisOptions)
    : null;
const workerConnection =
  OUTBOUND_QUEUE_REDIS_URL && !OUTBOUND_QUEUE_REDIS_URL.startsWith("https://") && !LOCAL_MEMORY_REDIS_ENABLED
    ? new Redis(OUTBOUND_QUEUE_REDIS_URL, redisOptions)
    : null;
const outboundQueue = queueConnection
  ? new Queue<OutboundJob>(outboundQueueName, { connection: queueConnection })
  : null;
const authStateConnection =
  OUTBOUND_QUEUE_REDIS_URL && !OUTBOUND_QUEUE_REDIS_URL.startsWith("https://") && !LOCAL_MEMORY_REDIS_ENABLED
    ? new Redis(OUTBOUND_QUEUE_REDIS_URL, redisOptions)
    : null;
const WHATSAPP_AUTH_LOCK_TTL_MS = Number(process.env.WHATSAPP_AUTH_LOCK_TTL_MS || 120000);
const WHATSAPP_RUNTIME_TTL_SECONDS = Number(process.env.WHATSAPP_RUNTIME_TTL_SECONDS || 300);

function encryptionEnabled() {
  return Boolean(PAYLOAD_ENCRYPTION_SECRET);
}

function payloadEncryptionKey() {
  return createHash("sha256").update(PAYLOAD_ENCRYPTION_SECRET, "utf8").digest();
}

function urlsafeBase64(value: Buffer) {
  return value.toString("base64url");
}

function decodeBase64Url(value: string) {
  return Buffer.from(value, "base64url");
}

function encryptPayload<T extends Record<string, unknown>>(payload: T): Record<string, string> | T {
  if (!encryptionEnabled()) {
    return payload;
  }
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", payloadEncryptionKey(), iv);
  const encrypted = Buffer.concat([cipher.update(JSON.stringify(payload), "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();
  return { payload: urlsafeBase64(Buffer.concat([iv, tag, encrypted])) };
}

export function decryptIncomingGatewayPayload(payload: unknown) {
  if (!encryptionEnabled()) {
    return (payload && typeof payload === "object" ? payload : {}) as Record<string, unknown>;
  }
  const token = String((payload as Record<string, unknown> | null)?.payload || "").trim();
  if (!token) {
    throw new Error("Encrypted WhatsApp payload is required");
  }
  const raw = decodeBase64Url(token);
  const iv = raw.subarray(0, 12);
  const tag = raw.subarray(12, 28);
  const encrypted = raw.subarray(28);
  const decipher = createDecipheriv("aes-256-gcm", payloadEncryptionKey(), iv);
  decipher.setAuthTag(tag);
  const plaintext = Buffer.concat([decipher.update(encrypted), decipher.final()]).toString("utf8");
  const parsed = JSON.parse(plaintext);
  if (!parsed || typeof parsed !== "object") {
    throw new Error("Decrypted WhatsApp payload is invalid");
  }
  return parsed as Record<string, unknown>;
}

function buildInternalHeaders() {
  return {
    "Content-Type": "application/json",
    ...(INTERNAL_SECRET ? { "x-whatsapp-internal-secret": INTERNAL_SECRET } : {}),
    ...(GATEWAY_KEY ? { "x-gateway-key": GATEWAY_KEY } : {}),
    ...(encryptionEnabled() ? { "x-whatsapp-payload-encrypted": "1" } : {}),
  };
}

function randomInt(min: number, max: number) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function estimateHumanTypingDelayMs(text: string) {
  const trimmed = String(text || "").trim();
  if (!trimmed) {
    return 2_000;
  }

  const wordCount = trimmed.split(/\s+/).filter(Boolean).length;
  const charCount = trimmed.length;
  const baseMs = 1_500;
  const wordMs = wordCount * 380;
  const charMs = charCount * 22;
  const punctuationPauses = (trimmed.match(/[,.!?]/g) || []).length * 160;
  const jitter = randomInt(250, 900);
  return Math.max(2_000, Math.min(baseMs + wordMs + charMs + punctuationPauses + jitter, 18_000));
}

function sanitizeClientId(rawClientId: string) {
  return rawClientId.replace(/[^a-zA-Z0-9_-]/g, "").trim();
}

function normalizePhone(value?: string | null) {
  const digits = String(value || "").replace(/\D/g, "");
  return digits || null;
}

function withCountryCode(value?: string | null, referencePhone?: string | null) {
  const phone = normalizePhone(value);
  const reference = normalizePhone(referencePhone);
  if (!phone) {
    return null;
  }

  if (phone.length === 10 && reference && reference.length > 10) {
    const countryCode = reference.slice(0, -10);
    if (countryCode) {
      return `${countryCode}${phone}`;
    }
  }

  return phone;
}

function toChatPhone(value?: string | null, referencePhone?: string | null) {
  const phone = normalizePhone(value);
  const reference = normalizePhone(referencePhone);
  if (!phone) {
    return null;
  }

  if (phone.length > 10 && reference && reference.length > 10) {
    const countryCode = reference.slice(0, -10);
    if (countryCode && phone.startsWith(countryCode)) {
      return phone.slice(countryCode.length);
    }
  }

  return phone;
}

function toJid(value?: string | null, referencePhone?: string | null) {
  const phone = withCountryCode(value, referencePhone);
  return phone ? `${phone}@s.whatsapp.net` : null;
}

function jidToPhone(value?: string | null, referencePhone?: string | null) {
  const raw = String(value || "").trim();
  if (!raw) {
    return null;
  }

  const local = raw.includes("@") ? raw.split("@")[0] : raw;
  return toChatPhone(local, referencePhone);
}

function extractInboundPhone(item: any, referencePhone?: string | null) {
  const candidates = [
    item?.key?.participantPn,
    item?.key?.senderPn,
    item?.participantPn,
    item?.senderPn,
    jidToPhone(item?.key?.remoteJid, referencePhone),
    jidToPhone(item?.key?.participant, referencePhone),
  ];

  for (const candidate of candidates) {
    const phone = toChatPhone(candidate, referencePhone);
    if (phone) {
      return phone;
    }
  }

  return null;
}

function unwrapMessageContent(message: any): any {
  let current = message;
  const wrapperKeys = [
    "ephemeralMessage",
    "viewOnceMessage",
    "viewOnceMessageV2",
    "viewOnceMessageV2Extension",
    "documentWithCaptionMessage",
  ];

  for (let depth = 0; depth < 8 && current; depth += 1) {
    const wrapper = wrapperKeys.find((key) => current?.[key]?.message);
    if (!wrapper) {
      break;
    }
    current = current[wrapper].message;
  }

  return current;
}

function extractMessageText(message: any) {
  const content = unwrapMessageContent(message);
  const candidate =
    content?.conversation ||
    content?.extendedTextMessage?.text ||
    content?.imageMessage?.caption ||
    content?.videoMessage?.caption ||
    content?.documentMessage?.caption ||
    content?.buttonsResponseMessage?.selectedDisplayText ||
    content?.listResponseMessage?.title ||
    content?.listResponseMessage?.singleSelectReply?.selectedRowId ||
    content?.templateButtonReplyMessage?.selectedDisplayText ||
    content?.templateButtonReplyMessage?.selectedId ||
    content?.interactiveResponseMessage?.body?.text ||
    content?.interactiveResponseMessage?.nativeFlowResponseMessage?.paramsJson ||
    "";

  return String(candidate || "").trim();
}

function ensureBackendBaseUrl() {
  if (!BACKEND_BASE_URL) {
    throw new Error("WHATSAPP_BACKEND_BASE_URL is required");
  }
}

function authCredsKey(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    throw new Error("Invalid clientId");
  }
  return `wa:auth:${safeClientId}:creds`;
}

function authKeysPrefix(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    throw new Error("Invalid clientId");
  }
  return `wa:auth:${safeClientId}:keys`;
}

function authLockKey(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    throw new Error("Invalid clientId");
  }
  return `wa:auth:${safeClientId}:lock`;
}

function runtimeStateKey(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    throw new Error("Invalid clientId");
  }
  return `wa:runtime:${safeClientId}`;
}

function localStateFile(storeName: string) {
  return path.join(LOCAL_SHARED_STATE_DIR, `${storeName}.json`);
}

async function ensureLocalStateDir() {
  await mkdir(LOCAL_SHARED_STATE_DIR, { recursive: true });
}

async function readLocalStore<T extends Record<string, any>>(storeName: string): Promise<T> {
  await ensureLocalStateDir();
  try {
    const raw = await readFile(localStateFile(storeName), "utf8");
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object") {
      return {} as T;
    }
    return parsed as T;
  } catch (error: any) {
    if (error?.code === "ENOENT") {
      return {} as T;
    }
    throw error;
  }
}

async function writeLocalStore(storeName: string, value: Record<string, any>) {
  await ensureLocalStateDir();
  const targetPath = localStateFile(storeName);
  const tempPath = `${targetPath}.${process.pid}.${Date.now()}.tmp`;
  await writeFile(tempPath, JSON.stringify(value), "utf8");
  await rename(tempPath, targetPath);
}

async function runLocalStoreTask<T>(task: () => Promise<T>) {
  const previous = localStoreChain;
  let release: () => void = () => undefined;
  localStoreChain = new Promise<void>((resolve) => {
    release = resolve;
  });
  await previous.catch(() => undefined);
  try {
    return await task();
  } finally {
    release();
  }
}

async function getLocalStringValue(storeName: string, key: string) {
  const store = await readLocalStore<Record<string, string>>(storeName);
  return typeof store[key] === "string" ? store[key] : null;
}

async function setLocalStringValue(storeName: string, key: string, value: string) {
  await runLocalStoreTask(async () => {
    const store = await readLocalStore<Record<string, string>>(storeName);
    store[key] = value;
    await writeLocalStore(storeName, store);
  });
}

async function deleteLocalStringPrefix(storeName: string, prefix: string) {
  await runLocalStoreTask(async () => {
    const store = await readLocalStore<Record<string, string>>(storeName);
    for (const key of Object.keys(store)) {
      if (key.startsWith(prefix)) {
        delete store[key];
      }
    }
    await writeLocalStore(storeName, store);
  });
}

async function deleteLocalStringValue(storeName: string, key: string) {
  await runLocalStoreTask(async () => {
    const store = await readLocalStore<Record<string, string>>(storeName);
    delete store[key];
    await writeLocalStore(storeName, store);
  });
}

async function getLocalLockValue(key: string) {
  const store = await readLocalStore<Record<string, { token: string; expiresAt: number }>>(LOCAL_AUTH_LOCKS_STORE);
  const current = store[key];
  if (!current || typeof current !== "object") {
    return null;
  }
  return {
    token: String(current.token || ""),
    expiresAt: Number(current.expiresAt || 0),
  };
}

async function setLocalLockValue(key: string, value: { token: string; expiresAt: number }) {
  await runLocalStoreTask(async () => {
    const store = await readLocalStore<Record<string, { token: string; expiresAt: number }>>(LOCAL_AUTH_LOCKS_STORE);
    store[key] = value;
    await writeLocalStore(LOCAL_AUTH_LOCKS_STORE, store);
  });
}

async function deleteLocalLockValue(key: string, token?: string) {
  await runLocalStoreTask(async () => {
    const store = await readLocalStore<Record<string, { token: string; expiresAt: number }>>(LOCAL_AUTH_LOCKS_STORE);
    if (!store[key]) {
      return;
    }
    if (token && store[key]?.token !== token) {
      return;
    }
    delete store[key];
    await writeLocalStore(LOCAL_AUTH_LOCKS_STORE, store);
  });
}

function buildRuntimeSnapshot(state: GatewayState) {
  return {
    clientId: state.clientId,
    status: state.connected ? "connected" : state.qrCodeDataUrl ? "qr_ready" : state.lastError ? "error" : "disconnected",
    connected: state.connected,
    connectedPhone: state.phone,
    ownNumber: state.ownNumber,
    qrAvailable: Boolean(state.qrCodeDataUrl),
    lastQrAt: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
    lastError: state.lastError,
    updatedAt: new Date().toISOString(),
    runtimeNode: process.env.RENDER_INSTANCE_ID || process.env.RAILWAY_REPLICA_ID || process.env.HOSTNAME || "unknown",
  };
}

async function syncRuntimeStateToRedis(state: GatewayState) {
  if (LOCAL_MEMORY_REDIS_ENABLED) {
    await runLocalStoreTask(async () => {
      const store = await readLocalStore<Record<string, Record<string, unknown>>>(LOCAL_RUNTIME_STATE_STORE);
      store[runtimeStateKey(state.clientId)] = buildRuntimeSnapshot(state);
      await writeLocalStore(LOCAL_RUNTIME_STATE_STORE, store);
    });
    return;
  }
  if (!authStateConnection) {
    return;
  }
  try {
    await authStateConnection.set(
      runtimeStateKey(state.clientId),
      JSON.stringify(buildRuntimeSnapshot(state)),
      "EX",
      WHATSAPP_RUNTIME_TTL_SECONDS,
    );
  } catch (error) {
    gatewayLogger.warn({ clientId: state.clientId, error }, "Unable to mirror WhatsApp runtime state in Redis");
  }
}

async function acquireAuthLock(clientId: string) {
  if (LOCAL_MEMORY_REDIS_ENABLED) {
    const token = randomBytes(12).toString("hex");
    const key = authLockKey(clientId);
    const now = Date.now();
    const existing = await getLocalLockValue(key);
    if (existing && existing.expiresAt > now) {
      throw new Error("WhatsApp auth is already being initialized on another node. Please retry.");
    }
    await setLocalLockValue(key, { token, expiresAt: now + WHATSAPP_AUTH_LOCK_TTL_MS });
    return { key, token };
  }
  if (!authStateConnection) {
    return null;
  }
  const token = randomBytes(12).toString("hex");
  const key = authLockKey(clientId);
  const startedAt = Date.now();
  while (Date.now() - startedAt < WHATSAPP_AUTH_LOCK_TTL_MS) {
    const acquired = await authStateConnection.set(key, token, "PX", WHATSAPP_AUTH_LOCK_TTL_MS, "NX");
    if (acquired === "OK") {
      return { key, token };
    }
    await delay(400);
  }
  throw new Error("WhatsApp auth is already being initialized on another node. Please retry.");
}

async function releaseAuthLock(lock: { key: string; token: string } | null) {
  if (LOCAL_MEMORY_REDIS_ENABLED) {
    if (!lock) {
      return;
    }
    await deleteLocalLockValue(lock.key, lock.token);
    return;
  }
  if (!authStateConnection || !lock) {
    return;
  }
  const currentToken = await authStateConnection.get(lock.key);
  if (currentToken === lock.token) {
    await authStateConnection.del(lock.key);
  }
}

function serializeAuthState(value: unknown) {
  return JSON.stringify(value, BufferJSON.replacer);
}

function deserializeAuthState<T>(value: string | null): T | null {
  if (!value) {
    return null;
  }
  return JSON.parse(value, BufferJSON.reviver) as T;
}

async function clearSessionDir(clientId: string) {
  if (LOCAL_MEMORY_REDIS_ENABLED) {
    await deleteLocalStringValue(LOCAL_AUTH_CREDS_STORE, authCredsKey(clientId));
    const prefix = `${authKeysPrefix(clientId)}:`;
    await deleteLocalStringPrefix(LOCAL_AUTH_KEYS_STORE, prefix);
    return;
  }
  if (!authStateConnection) {
    return;
  }
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    return;
  }
  const keys = [`wa:auth:${safeClientId}:creds`];
  let cursor = "0";
  do {
    const [nextCursor, foundKeys] = await authStateConnection.scan(cursor, "MATCH", `${authKeysPrefix(clientId)}:*`, "COUNT", 200);
    cursor = String(nextCursor || "0");
    if (Array.isArray(foundKeys) && foundKeys.length) {
      keys.push(...foundKeys);
    }
  } while (cursor !== "0");
  if (keys.length > 0) {
    await authStateConnection.del(...Array.from(new Set(keys)));
  }
}

async function useRedisAuthState(clientId: string) {
  if (LOCAL_MEMORY_REDIS_ENABLED) {
    const credsKey = authCredsKey(clientId);
    const keyPrefix = authKeysPrefix(clientId);
    const storedCreds = deserializeAuthState<any>(await getLocalStringValue(LOCAL_AUTH_CREDS_STORE, credsKey));
    const creds = storedCreds || initAuthCreds();

    return {
      state: {
        creds,
        keys: {
          get: async (type: string, ids: string[]) => {
            const values: Record<string, any> = {};
            for (const id of ids) {
              const key = `${keyPrefix}:${type}:${id}`;
              const storedValue = deserializeAuthState<any>(await getLocalStringValue(LOCAL_AUTH_KEYS_STORE, key));
              if (type === "app-state-sync-key" && storedValue) {
                values[id] = proto.Message.AppStateSyncKeyData.fromObject(storedValue);
              } else {
                values[id] = storedValue;
              }
            }
            return values;
          },
          set: async (data: Record<string, Record<string, any>>) => {
            await runLocalStoreTask(async () => {
              const store = await readLocalStore<Record<string, string>>(LOCAL_AUTH_KEYS_STORE);
              for (const category of Object.keys(data)) {
                for (const id of Object.keys(data[category] || {})) {
                  const value = data[category]?.[id];
                  const key = `${keyPrefix}:${category}:${id}`;
                  if (value) {
                    store[key] = serializeAuthState(value);
                  } else {
                    delete store[key];
                  }
                }
              }
              await writeLocalStore(LOCAL_AUTH_KEYS_STORE, store);
            });
          },
        },
      },
      saveCreds: async () => {
        await setLocalStringValue(LOCAL_AUTH_CREDS_STORE, credsKey, serializeAuthState(creds));
      },
    };
  }
  if (!authStateConnection) {
    throw new Error("WHATSAPP_QUEUE_REDIS_URL or REDIS_URL is required for stateless WhatsApp auth state");
  }

  const credsKey = authCredsKey(clientId);
  const keyPrefix = authKeysPrefix(clientId);
  const storedCreds = deserializeAuthState<any>(await authStateConnection.get(credsKey));
  const creds = storedCreds || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type: string, ids: string[]) => {
          const values: Record<string, any> = {};
          for (const id of ids) {
            const key = `${keyPrefix}:${type}:${id}`;
            const storedValue = deserializeAuthState<any>(await authStateConnection.get(key));
            if (type === "app-state-sync-key" && storedValue) {
              values[id] = proto.Message.AppStateSyncKeyData.fromObject(storedValue);
            } else {
              values[id] = storedValue;
            }
          }
          return values;
        },
        set: async (data: Record<string, Record<string, any>>) => {
          const pipeline = authStateConnection.multi();
          for (const category of Object.keys(data)) {
            for (const id of Object.keys(data[category] || {})) {
              const value = data[category]?.[id];
              const key = `${keyPrefix}:${category}:${id}`;
              if (value) {
                pipeline.set(key, serializeAuthState(value));
              } else {
                pipeline.del(key);
              }
            }
          }
          await pipeline.exec();
        },
      },
    },
    saveCreds: async () => {
      await authStateConnection.set(credsKey, serializeAuthState(creds));
    },
  };
}

function clientRoom(clientId: string) {
  return `client:${sanitizeClientId(clientId)}`;
}

function emitClientEvent(clientId: string, event: string, payload: Record<string, unknown>) {
  if (!socketServer) {
    return;
  }
  socketServer.to(clientRoom(clientId)).emit(event, payload);
}

function emitQueueEvent(job: OutboundJob, status: "pending" | "sending" | "delivered" | "failed", error?: unknown) {
  emitClientEvent(job.clientId, "whatsapp:queue", {
    phoneNumber: job.phoneNumber,
    kind: job.kind,
    status,
    clientMessageId: job.clientMessageId || null,
    error: error ? String((error as Error)?.message || error) : null,
    at: new Date().toISOString(),
  });
}

function emitActivity(clientId: string, payload: Record<string, unknown>) {
  emitClientEvent(clientId, "whatsapp:activity", {
    ...payload,
    at: new Date().toISOString(),
  });
}

function emitStatus(state: GatewayState) {
  emitClientEvent(state.clientId, "whatsapp:status", {
    clientId: state.clientId,
    status: state.connected ? "connected" : state.qrCodeDataUrl ? "qr_ready" : "disconnected",
    connected: state.connected,
    connected_phone: state.phone,
    qr_available: Boolean(state.qrCodeDataUrl),
    last_qr_at: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
    last_error: state.lastError,
    gateway_reachable: true,
  });
}

async function resetStateSession(state: GatewayState, options?: { removeSession?: boolean }) {
  if (state.reconnectTimer) {
    clearTimeout(state.reconnectTimer);
    state.reconnectTimer = null;
  }

  try {
    (state.socket as any)?.ws?.close?.();
  } catch {}

  state.socket = null;
  state.connected = false;
  state.phone = null;
  state.qrCodeDataUrl = null;
  state.lastQrAt = null;
  state.outboundQueue = [];
  state.inboundQueue = [];
  state.outboundProcessing = false;
  state.inboundProcessing = false;
  for (const timer of state.typingKeepAliveTimers.values()) {
    clearInterval(timer);
  }
  state.typingKeepAliveTimers.clear();
  state.typingActiveUntil.clear();

  if (options?.removeSession) {
    await clearSessionDir(state.clientId);
  }
}

async function syncStatusToBackend(state: GatewayState) {
  await syncRuntimeStateToRedis(state);
  if (!INTERNAL_SECRET && !GATEWAY_KEY) {
    return;
  }

  try {
    const payload = encryptPayload({
      client_id: state.clientId,
      status: state.connected ? "connected" : state.qrCodeDataUrl ? "qr_ready" : state.lastError ? "error" : "disconnected",
      connected: state.connected,
      phone: state.phone,
      qr_available: Boolean(state.qrCodeDataUrl),
      last_qr_at: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
      last_error: state.lastError,
    });
    await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/status-sync`, {
      method: "POST",
      headers: buildInternalHeaders(),
      body: JSON.stringify(payload),
    });
  } catch (error) {
    gatewayLogger.warn({ clientId: state.clientId, error }, "Unable to sync WhatsApp state to backend");
  }
}

function getOrCreateState(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  const existing = sessions.get(safeClientId);
  if (existing) {
    return existing;
  }

  const fresh: GatewayState = {
    clientId: safeClientId,
    socket: null,
    qrCodeDataUrl: null,
    connected: false,
    phone: null,
    ownNumber: null,
    bootPromise: null,
    lastQrAt: null,
    lastError: null,
    outboundQueue: [],
    inboundQueue: [],
    outboundProcessing: false,
    inboundProcessing: false,
    reconnectTimer: null,
    typingKeepAliveTimers: new Map<string, NodeJS.Timeout>(),
    typingActiveUntil: new Map<string, number>(),
  };
  sessions.set(safeClientId, fresh);
  return fresh;
}

async function sendTypingPresence(state: GatewayState, jid: string, presence: "composing" | "paused") {
  if (!state.socket || !state.connected) {
    return;
  }

  try {
    await state.socket.presenceSubscribe(jid);
  } catch {}

  try {
    await state.socket.sendPresenceUpdate(presence, jid);
  } catch {}
}

function stopTypingIndicatorForJid(state: GatewayState, jid: string) {
  const timer = state.typingKeepAliveTimers.get(jid);
  if (timer) {
    clearInterval(timer);
    state.typingKeepAliveTimers.delete(jid);
  }
  state.typingActiveUntil.delete(jid);
  void sendTypingPresence(state, jid, "paused");
}

async function activateTypingIndicator(state: GatewayState, jid: string, durationMs: number) {
  const activeUntil = Date.now() + Math.max(durationMs, 3_000);
  state.typingActiveUntil.set(jid, activeUntil);

  await sendTypingPresence(state, jid, "composing");

  if (state.typingKeepAliveTimers.has(jid)) {
    return;
  }

  const timer = setInterval(() => {
    const nextUntil = state.typingActiveUntil.get(jid) || 0;
    if (!state.socket || !state.connected || Date.now() >= nextUntil) {
      stopTypingIndicatorForJid(state, jid);
      return;
    }
    void sendTypingPresence(state, jid, "composing");
  }, 4_000);

  state.typingKeepAliveTimers.set(jid, timer);
}

async function sendOutboundJob(job: OutboundJob) {
  const state = await initializeWhatsApp(job.clientId);
  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  emitQueueEvent(job, "sending");

  try {
    if (job.kind === "ai_reply") {
      const totalDelayMs = estimateHumanTypingDelayMs(job.text);
      await activateTypingIndicator(state, job.jid, totalDelayMs);
      await delay(totalDelayMs);
    }
    await state.socket.sendMessage(job.jid, { text: job.text });
    stopTypingIndicatorForJid(state, job.jid);
    gatewayLogger.info(
      {
        clientId: state.clientId,
        jid: job.jid,
        kind: job.kind,
        clientMessageId: job.clientMessageId || null,
      },
      "WhatsApp outbound message delivered",
    );
    emitQueueEvent(job, "delivered");
    emitActivity(job.clientId, {
      phoneNumber: job.phoneNumber,
      direction: "outgoing",
      queueStatus: "delivered",
      clientMessageId: job.clientMessageId || null,
    });
    return {
      queued: true,
      target: job.phoneNumber,
      provider: outboundQueue ? "bullmq" : "memory",
    };
  } catch (error) {
    stopTypingIndicatorForJid(state, job.jid);
    emitQueueEvent(job, "failed", error);
    gatewayLogger.error(
      {
        clientId: state.clientId,
        jid: job.jid,
        kind: job.kind,
        clientMessageId: job.clientMessageId || null,
        error,
      },
      "WhatsApp outbound queue item failed",
    );
    throw error;
  }
}

if (outboundQueue && workerConnection) {
  const worker = new Worker<OutboundJob>(
    outboundQueueName,
    async (job) => sendOutboundJob(job.data),
    {
      connection: workerConnection,
      concurrency: 1,
    },
  );

  worker.on("failed", (job, error) => {
    if (!job?.data) {
      return;
    }
    emitQueueEvent(job.data, "failed", error);
    gatewayLogger.error({ error, jobId: job.id, data: job.data }, "BullMQ WhatsApp outbound job failed");
  });

  worker.on("error", (error) => {
    gatewayLogger.error({ error }, "BullMQ worker error");
  });
}

async function processOutboundQueue(state: GatewayState) {
  if (state.outboundProcessing) {
    return;
  }
  state.outboundProcessing = true;

  try {
    while (state.outboundQueue.length > 0) {
      const job = state.outboundQueue.shift();
      if (!job) {
        continue;
      }
      await sendOutboundJob(job);
    }
  } finally {
    state.outboundProcessing = false;
  }
}

async function enqueueOutboundMessage(
  clientId: string,
  jid: string,
  phoneNumber: string,
  text: string,
  kind: OutboundJob["kind"],
  clientMessageId?: string | null,
) {
  const job: OutboundJob = {
    clientId: sanitizeClientId(clientId),
    jid,
    phoneNumber,
    text,
    kind,
    clientMessageId: clientMessageId || null,
  };
  emitQueueEvent(job, "pending");
  if (outboundQueue) {
    await outboundQueue.add("send", job, {
      removeOnComplete: 200,
      removeOnFail: 500,
      attempts: 3,
      backoff: { type: "exponential", delay: 2500 },
    });
    return;
  }

  const state = getOrCreateState(clientId);
  state.outboundQueue.push(job);
  await processOutboundQueue(state);
}

async function forwardIncomingMessage(
  clientId: string,
  phoneNumber: string,
  message: string,
  pushName?: string | null,
  remoteJid?: string | null,
  messageId?: string | null,
  direction: "incoming" | "outgoing" = "incoming",
  senderType: "visitor" | "human" | "ai" = "visitor",
  createdAt?: string | null,
  isHistory = false,
) {
  ensureBackendBaseUrl();
  const payload = encryptPayload({
    client_id: clientId,
    phone_number: phoneNumber,
    message,
    push_name: pushName || undefined,
    remote_jid: remoteJid || undefined,
    message_id: messageId || undefined,
    direction,
    sender_type: senderType,
    created_at: createdAt || undefined,
    is_history: isHistory,
  });

  const response = await fetch(`${BACKEND_BASE_URL}/api/whatsapp/webhook`, {
    method: "POST",
    headers: buildInternalHeaders(),
    body: JSON.stringify(payload),
  });

  let data = (await response.json().catch(() => ({}))) as Record<string, unknown>;

  if (!response.ok && INTERNAL_SECRET) {
    const fallbackResponse = await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/incoming`, {
      method: "POST",
      headers: buildInternalHeaders(),
      body: JSON.stringify(payload),
    });

    data = (await fallbackResponse.json().catch(() => ({}))) as Record<string, unknown>;
    if (fallbackResponse.ok) {
      return data;
    }
  }

  if (!response.ok) {
    throw new Error(String((data as any)?.detail || "AI reply request failed"));
  }

  return data;
}

async function forwardChatPreview(
  clientId: string,
  phoneNumber: string,
  pushName?: string | null,
  createdAt?: string | null,
  direction: "incoming" | "outgoing" = "incoming",
  unreadIncrement = false,
) {
  if (!INTERNAL_SECRET) {
    return;
  }
  ensureBackendBaseUrl();

  try {
    await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/chat-preview`, {
      method: "POST",
      headers: buildInternalHeaders(),
      body: JSON.stringify(
        encryptPayload({
          client_id: clientId,
          phone_number: phoneNumber,
          push_name: pushName || undefined,
          created_at: createdAt || undefined,
          direction,
          unread_increment: unreadIncrement,
        }),
      ),
    });
  } catch (error) {
    gatewayLogger.warn({ clientId, phoneNumber, error }, "WhatsApp chat preview sync failed");
  }
}

async function processInboundQueue(state: GatewayState) {
  if (state.inboundProcessing) {
    return;
  }
  state.inboundProcessing = true;

  try {
    while (state.inboundQueue.length > 0) {
      const job = state.inboundQueue.shift();
      if (!job) {
        continue;
      }
      try {
        await forwardIncomingMessage(
          state.clientId,
          job.phoneNumber,
          job.text,
          job.pushName,
          job.jid,
          job.messageId,
          job.direction,
          job.senderType,
          job.createdAt,
          job.isHistory,
        );
      } catch (error) {
        gatewayLogger.error({ clientId: state.clientId, jid: job.jid, error }, "WhatsApp inbound queue item failed");
        const attempts = Number(job.attempts || 0) + 1;
        if (attempts < 4) {
          state.inboundQueue.unshift({
            ...job,
            attempts,
          });
          await delay(Math.min(1500 * attempts, 5000));
        }
      }
    }
  } finally {
    state.inboundProcessing = false;
  }
}

function registerSocketHandlers(state: GatewayState, socket: WASocket) {
  socket.ev.on("creds.update", async () => {
    await syncStatusToBackend(state);
    emitStatus(state);
  });

  socket.ev.on("connection.update", async (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      state.qrCodeDataUrl = await QRCode.toDataURL(qr, {
        errorCorrectionLevel: "M",
        margin: 1,
        width: 320,
      });
      state.connected = false;
      state.phone = null;
      state.lastQrAt = Date.now();
      state.lastError = null;
      await syncStatusToBackend(state);
      emitStatus(state);
    }

    if (connection === "open") {
      state.connected = true;
      state.qrCodeDataUrl = null;
      state.phone = socket.user?.id?.split(":")[0] || null;
      state.lastError = null;
      await syncStatusToBackend(state);
      emitStatus(state);
      gatewayLogger.info({ clientId: state.clientId, phone: state.phone }, "WhatsApp connected");
    }

    if (connection === "close") {
      state.connected = false;
      state.phone = null;
      state.socket = null;

      const statusCode = (lastDisconnect?.error as any)?.output?.statusCode;
      const loggedOut = statusCode === DisconnectReason.loggedOut;
      state.lastError = loggedOut
        ? "WhatsApp session expired. Please connect again and scan a fresh QR."
        : statusCode === DisconnectReason.connectionLost || statusCode === 408
          ? "WhatsApp pairing expired. Refresh and scan the latest QR."
          : "WhatsApp disconnected";

      if (loggedOut) {
        await resetStateSession(state, { removeSession: true });
      }

      await syncStatusToBackend(state);
      emitStatus(state);
      gatewayLogger.warn({ clientId: state.clientId, statusCode, loggedOut }, "WhatsApp connection closed");

      if (state.reconnectTimer) {
        clearTimeout(state.reconnectTimer);
        state.reconnectTimer = null;
      }

      if (!loggedOut) {
        state.reconnectTimer = setTimeout(() => {
          state.reconnectTimer = null;
          void initializeWhatsApp(state.clientId, state.ownNumber || undefined);
        }, 3000);
      }
    }
  });

  socket.ev.on("messages.upsert", async (payload) => {
    try {
      const messages = payload.messages || [];

      for (const item of messages) {
        if (item.key?.fromMe) {
          continue;
        }
        const remoteJid = item.key?.remoteJid;
        if (!remoteJid || (!remoteJid.endsWith("@s.whatsapp.net") && !remoteJid.endsWith("@lid"))) {
          continue;
        }

        const text = extractMessageText(item.message);
        const phoneNumber = extractInboundPhone(item, state.ownNumber || state.phone);
        if (!phoneNumber) {
          gatewayLogger.warn(
            {
              clientId: state.clientId,
              remoteJid,
              participantPn: item.key?.participantPn || null,
              senderPn: item.key?.senderPn || null,
            },
            "WhatsApp inbound message skipped because phone number could not be resolved",
          );
          continue;
        }
        const createdAt =
          typeof item.messageTimestamp === "number" ? new Date(item.messageTimestamp * 1000).toISOString() : null;

        if (!text) {
          await forwardChatPreview(state.clientId, phoneNumber, item.pushName || null, createdAt, "incoming", true);
          emitActivity(state.clientId, {
            phoneNumber,
            direction: "incoming",
            queueStatus: "preview",
          });
          continue;
        }

        state.inboundQueue.push({
          jid: remoteJid,
          phoneNumber,
          text,
          pushName: item.pushName || null,
          messageId: item.key?.id || null,
          direction: "incoming",
          senderType: "visitor",
          createdAt,
          isHistory: false,
        });
        emitActivity(state.clientId, {
          phoneNumber,
          direction: "incoming",
          messageId: item.key?.id || null,
          queueStatus: "received",
        });
      }

      await processInboundQueue(state);
    } catch (error) {
      gatewayLogger.error({ clientId: state.clientId, error }, "WhatsApp messages.upsert handler failed");
    }
  });

  socket.ev.on("messaging-history.set", async ({ messages }) => {
    try {
      for (const item of messages || []) {
        const remoteJid = item.key?.remoteJid;
        if (!remoteJid || (!remoteJid.endsWith("@s.whatsapp.net") && !remoteJid.endsWith("@lid"))) {
          continue;
        }

        const text = extractMessageText(item.message);
        const phoneNumber = extractInboundPhone(item, state.ownNumber || state.phone);
        if (!phoneNumber) {
          continue;
        }

        const rawTimestamp = item.messageTimestamp as number | { low?: number } | undefined;
        const timestampSeconds = typeof rawTimestamp === "number" ? rawTimestamp : Number(rawTimestamp?.low || 0);
        const createdAt = timestampSeconds ? new Date(timestampSeconds * 1000).toISOString() : null;

        if (!text) {
          await forwardChatPreview(
            state.clientId,
            phoneNumber,
            item.pushName || null,
            createdAt,
            item.key?.fromMe ? "outgoing" : "incoming",
            !item.key?.fromMe,
          );
          continue;
        }

        state.inboundQueue.push({
          jid: remoteJid,
          phoneNumber,
          text,
          pushName: item.pushName || null,
          messageId: item.key?.id || null,
          direction: item.key?.fromMe ? "outgoing" : "incoming",
          senderType: item.key?.fromMe ? "human" : "visitor",
          createdAt,
          isHistory: true,
        });
      }

      await processInboundQueue(state);
    } catch (error) {
      gatewayLogger.error({ clientId: state.clientId, error }, "WhatsApp messaging-history.set handler failed");
    }
  });
}

export function attachSocketServer(io: Server) {
  socketServer = io;

  io.use((socket: Socket, next) => {
    const clientId = sanitizeClientId(String(socket.handshake.auth.clientId || socket.handshake.query.clientId || ""));
    const token = String(socket.handshake.auth.token || socket.handshake.query.token || "");
    if (!clientId || !SOCKET_SECRET) {
      next(new Error("Realtime authentication is unavailable"));
      return;
    }

    const decoded = Buffer.from(token || "", "base64url").toString("utf8");
    const [tokenClientId, expiresAtRaw, signature] = decoded.split(":");
    if (!tokenClientId || !expiresAtRaw || !signature) {
      next(new Error("Invalid socket token"));
      return;
    }

    const expectedPayload = `${tokenClientId}:${expiresAtRaw}`;
    const expectedSignature = createHmac("sha256", SOCKET_SECRET).update(expectedPayload, "utf8").digest();
    let providedSignature: Buffer;
    try {
      providedSignature = Buffer.from(signature, "base64url");
    } catch {
      next(new Error("Invalid socket token"));
      return;
    }

    if (tokenClientId !== clientId) {
      next(new Error("Socket token client mismatch"));
      return;
    }
    if (Number(expiresAtRaw) <= Math.floor(Date.now() / 1000)) {
      next(new Error("Socket token expired"));
      return;
    }
    if (expectedSignature.length !== providedSignature.length || !timingSafeEqual(expectedSignature, providedSignature)) {
      next(new Error("Socket token signature mismatch"));
      return;
    }

    socket.data.clientId = clientId;
    next();
  });

  io.on("connection", (socket) => {
    const clientId = sanitizeClientId(String(socket.data.clientId || ""));
    if (!clientId) {
      socket.disconnect(true);
      return;
    }
    socket.join(clientRoom(clientId));
    gatewayLogger.debug({ clientId, socketId: socket.id }, "WhatsApp realtime client connected");
    socket.emit("whatsapp:ready", {
      clientId,
      queueProvider: outboundQueue ? "bullmq" : "memory",
      connectedAt: new Date().toISOString(),
    });
    socket.on("disconnect", (reason) => {
      gatewayLogger.debug({ clientId, socketId: socket.id, reason }, "WhatsApp realtime client disconnected");
      socket.removeAllListeners();
    });
  });
}

export async function initializeWhatsApp(clientId: string, ownNumber?: string, options?: InitializeOptions) {
  const state = getOrCreateState(clientId);
  state.ownNumber = normalizePhone(ownNumber) || state.ownNumber;

  if (!options?.forceNewSession) {
    if (state.socket) {
      return state;
    }

    if (state.bootPromise) {
      await state.bootPromise;
      return state;
    }
  }

  const authLock = await acquireAuthLock(clientId);
  try {
    if (options?.forceNewSession) {
      await resetStateSession(state, { removeSession: true });
      state.lastError = null;
      await syncStatusToBackend(state);
      emitStatus(state);
    }

    if (state.socket) {
      return state;
    }

    if (state.bootPromise) {
      await state.bootPromise;
      return state;
    }

    state.bootPromise = (async () => {
      const { state: authState, saveCreds } = await useRedisAuthState(clientId);
      const { version } = await fetchLatestBaileysVersion();

      const socket = makeWASocket({
        version,
        browser: Browsers.windows("TrainingAI B2B AI Growth System"),
        auth: {
          creds: authState.creds,
          keys: makeCacheableSignalKeyStore(authState.keys, gatewayLogger),
        },
        printQRInTerminal: false,
        markOnlineOnConnect: false,
        syncFullHistory: true,
        logger: gatewayLogger,
        defaultQueryTimeoutMs: 60_000,
        connectTimeoutMs: 60_000,
        keepAliveIntervalMs: 25_000,
      });

      state.socket = socket;
      registerSocketHandlers(state, socket);
      socket.ev.on("creds.update", saveCreds);
      await saveCreds();
    })();

    try {
      await state.bootPromise;
    } finally {
      state.bootPromise = null;
    }

    return state;
  } finally {
    await releaseAuthLock(authLock);
  }
}

export async function getWhatsAppQrState(clientId: string) {
  const state = await initializeWhatsApp(clientId);

  return {
    clientId: state.clientId,
    status: state.connected ? "connected" : state.qrCodeDataUrl ? "qr_ready" : "initializing",
    connected: state.connected,
    phone: state.phone,
    qrCodeDataUrl: state.connected ? null : state.qrCodeDataUrl,
    lastQrAt: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
    lastError: state.lastError,
    queueProvider: outboundQueue ? "bullmq" : "memory",
  };
}

export async function getWhatsAppConnectionState(clientId: string) {
  const state = await initializeWhatsApp(clientId);

  return {
    clientId: state.clientId,
    status: state.connected ? "connected" : state.qrCodeDataUrl ? "qr_ready" : "disconnected",
    connected: state.connected,
    phone: state.phone,
    qrAvailable: Boolean(state.qrCodeDataUrl),
    lastQrAt: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
    lastError: state.lastError,
    queueProvider: outboundQueue ? "bullmq" : "memory",
  };
}

export async function disconnectWhatsApp(clientId: string) {
  const state = getOrCreateState(clientId);
  await resetStateSession(state, { removeSession: true });
  state.lastError = "WhatsApp disconnected by admin. Reconnect to generate a fresh QR.";
  await syncStatusToBackend(state);
  emitStatus(state);

  return {
    clientId: state.clientId,
    status: "disconnected",
    connected: false,
    phone: null,
    qrAvailable: false,
    lastQrAt: null,
    lastError: state.lastError,
    queueProvider: outboundQueue ? "bullmq" : "memory",
  };
}

export async function sendLeadAlert(clientId: string, message: string, phoneNumber?: string | null) {
  const state = await initializeWhatsApp(clientId);
  const normalizedTarget = withCountryCode(phoneNumber || state.ownNumber || state.phone, state.ownNumber || state.phone);
  const targetJid = toJid(normalizedTarget, state.ownNumber || state.phone);

  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  if (!targetJid || !normalizedTarget) {
    throw new Error("No connected WhatsApp number is available for this client.");
  }

  await enqueueOutboundMessage(state.clientId, targetJid, normalizedTarget, message, "lead_alert");

  return {
    queued: true,
    target: normalizedTarget,
    provider: outboundQueue ? "bullmq" : "memory",
  };
}

export async function sendManualMessage(
  clientId: string,
  message: string,
  phoneNumber: string,
  kind: "manual_reply" | "ai_reply" = "manual_reply",
  clientMessageId?: string,
) {
  const state = await initializeWhatsApp(clientId);
  const normalizedTarget = withCountryCode(phoneNumber, state.ownNumber || state.phone);
  const targetJid = toJid(normalizedTarget, state.ownNumber || state.phone);

  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  if (!targetJid || !normalizedTarget) {
    throw new Error("A valid WhatsApp phone number is required.");
  }

  await enqueueOutboundMessage(state.clientId, targetJid, normalizedTarget, message, kind, clientMessageId);
  return {
    queued: true,
    target: normalizedTarget,
    provider: outboundQueue ? "bullmq" : "memory",
    clientMessageId: clientMessageId || null,
  };
}

export async function sendTypingIndicator(clientId: string, phoneNumber: string, durationMs = 30_000) {
  const state = await initializeWhatsApp(clientId);
  const targetJid = toJid(phoneNumber, state.ownNumber || state.phone);

  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  if (!targetJid) {
    throw new Error("A valid WhatsApp phone number is required.");
  }

  await activateTypingIndicator(state, targetJid, durationMs);
  return {
    ok: true,
    target: targetJid.replace("@s.whatsapp.net", ""),
    typingUntil: new Date(state.typingActiveUntil.get(targetJid) || Date.now()).toISOString(),
  };
}

export { gatewayLogger };
