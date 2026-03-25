import fs from "node:fs/promises";
import path from "node:path";
import makeWASocket, {
  Browsers,
  DisconnectReason,
  fetchLatestBaileysVersion,
  makeCacheableSignalKeyStore,
  useMultiFileAuthState,
  type WASocket,
} from "@whiskeysockets/baileys";
import QRCode from "qrcode";
import pino from "pino";

type OutboundJob = {
  jid: string;
  text: string;
  kind: "ai_reply" | "lead_alert" | "manual_reply";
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

const logger = pino({ level: process.env.WHATSAPP_LOG_LEVEL || "info" });
const sessions = new Map<string, GatewayState>();
const SESSION_ROOT =
  process.env.WHATSAPP_SESSION_DIR ||
  // Render mounts the persistent disk at /opt/render/project/src/.session-store,
  // while this service runs from /opt/render/project/src/whatsapp-gateway.
  // Use the mounted parent path so Baileys auth survives deploys/restarts.
  (process.env.RENDER
    ? path.join("/opt/render/project/src", ".session-store", "whatsapp")
    : path.join(process.cwd(), ".session-store", "whatsapp"));
const BACKEND_BASE_URL = (process.env.WHATSAPP_BACKEND_BASE_URL || "http://127.0.0.1:8000").replace(/\/$/, "");
const INTERNAL_SECRET = (process.env.WHATSAPP_INTERNAL_SECRET || "").trim();
const GATEWAY_KEY = (process.env.WHATSAPP_GATEWAY_KEY || "").trim();

function randomInt(min: number, max: number) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

function extractMessageText(message: any) {
  return (
    message?.conversation ||
    message?.extendedTextMessage?.text ||
    message?.imageMessage?.caption ||
    message?.videoMessage?.caption ||
    ""
  )
    .toString()
    .trim();
}

async function ensureDir(dirPath: string) {
  await fs.mkdir(dirPath, { recursive: true });
}

async function getSessionDir(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    throw new Error("Invalid clientId");
  }
  const dir = path.join(SESSION_ROOT, safeClientId);
  await ensureDir(dir);
  return dir;
}

async function clearSessionDir(clientId: string) {
  const safeClientId = sanitizeClientId(clientId);
  if (!safeClientId) {
    return;
  }
  const dir = path.join(SESSION_ROOT, safeClientId);
  await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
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
  if (!INTERNAL_SECRET && !GATEWAY_KEY) {
    return;
  }

  try {
    await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/status-sync`, {
      method: "POST",
        headers: {
          "Content-Type": "application/json",
          ...(INTERNAL_SECRET ? { "x-whatsapp-internal-secret": INTERNAL_SECRET } : {}),
          ...(GATEWAY_KEY ? { "x-gateway-key": GATEWAY_KEY } : {}),
        },
      body: JSON.stringify({
        client_id: state.clientId,
        status: state.connected
          ? "connected"
          : state.qrCodeDataUrl
            ? "qr_ready"
            : state.lastError
              ? "error"
              : "disconnected",
        connected: state.connected,
        phone: state.phone,
        qr_available: Boolean(state.qrCodeDataUrl),
        last_qr_at: state.lastQrAt ? new Date(state.lastQrAt).toISOString() : null,
        last_error: state.lastError,
      }),
    });
  } catch (error) {
    logger.warn({ clientId: state.clientId, error }, "Unable to sync WhatsApp state to backend");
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

async function processOutboundQueue(state: GatewayState) {
  if (state.outboundProcessing) {
    return;
  }
  state.outboundProcessing = true;

  try {
    while (state.outboundQueue.length > 0) {
      const job = state.outboundQueue.shift();
      if (!job || !state.socket || !state.connected) {
        continue;
      }
      try {
        await activateTypingIndicator(state, job.jid, 30_000);
        await delay(randomInt(8000, 15000));
        await delay(randomInt(3000, 6000));

        await state.socket.sendMessage(job.jid, { text: job.text });
        stopTypingIndicatorForJid(state, job.jid);
        logger.info({ clientId: state.clientId, jid: job.jid, kind: job.kind }, "WhatsApp outbound message sent");
      } catch (error) {
        stopTypingIndicatorForJid(state, job.jid);
        logger.error({ clientId: state.clientId, jid: job.jid, kind: job.kind, error }, "WhatsApp outbound queue item failed");
      }
    }
  } finally {
    state.outboundProcessing = false;
  }
}

async function enqueueOutboundMessage(clientId: string, jid: string, text: string, kind: OutboundJob["kind"]) {
  const state = getOrCreateState(clientId);
  state.outboundQueue.push({ jid, text, kind });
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
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
  };

  if (GATEWAY_KEY) {
    headers["x-gateway-key"] = GATEWAY_KEY;
  }

  if (INTERNAL_SECRET) {
    headers["x-whatsapp-internal-secret"] = INTERNAL_SECRET;
  }

  console.log(
    "[WA GATEWAY -> FASTAPI]",
    JSON.stringify(
      {
        clientId,
        phoneNumber,
        pushName: pushName || null,
        remoteJid: remoteJid || null,
        messageId: messageId || null,
        direction,
        senderType,
        createdAt: createdAt || null,
        isHistory,
        message,
        webhookUrl: `${BACKEND_BASE_URL}/api/whatsapp/webhook`,
      },
      null,
      2,
    ),
  );

  const response = await fetch(`${BACKEND_BASE_URL}/api/whatsapp/webhook`, {
    method: "POST",
    headers,
    body: JSON.stringify({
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
    }),
  });

  let data = (await response.json().catch(() => ({}))) as Record<string, unknown>;

  if (!response.ok && INTERNAL_SECRET) {
    const fallbackResponse = await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/incoming`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-whatsapp-internal-secret": INTERNAL_SECRET,
      },
      body: JSON.stringify({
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
      }),
    });

    data = (await fallbackResponse.json().catch(() => ({}))) as Record<string, unknown>;
    if (fallbackResponse.ok) {
      return data;
    }
  }

  if (!response.ok) {
    throw new Error((data as any)?.detail || "AI reply request failed");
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

  try {
    await fetch(`${BACKEND_BASE_URL}/api/internal/whatsapp/chat-preview`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-whatsapp-internal-secret": INTERNAL_SECRET,
      },
      body: JSON.stringify({
        client_id: clientId,
        phone_number: phoneNumber,
        push_name: pushName || undefined,
        created_at: createdAt || undefined,
        direction,
        unread_increment: unreadIncrement,
      }),
    });
  } catch (error) {
    logger.warn({ clientId, phoneNumber, error }, "WhatsApp chat preview sync failed");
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
        logger.error({ clientId: state.clientId, jid: job.jid, error }, "WhatsApp inbound queue item failed");
      }
    }
  } finally {
    state.inboundProcessing = false;
  }
}

function registerSocketHandlers(state: GatewayState, socket: WASocket) {
  socket.ev.on("creds.update", async () => {
    await syncStatusToBackend(state);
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
    }

    if (connection === "open") {
      state.connected = true;
      state.qrCodeDataUrl = null;
      state.phone = socket.user?.id?.split(":")[0] || null;
      state.lastError = null;
      await syncStatusToBackend(state);
      logger.info({ clientId: state.clientId, phone: state.phone }, "WhatsApp connected");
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
      logger.warn({ clientId: state.clientId, statusCode, loggedOut }, "WhatsApp connection closed");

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
            logger.warn(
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
          if (!text) {
            await forwardChatPreview(
              state.clientId,
              phoneNumber,
              item.pushName || null,
              typeof item.messageTimestamp === "number"
                ? new Date(item.messageTimestamp * 1000).toISOString()
                : null,
              "incoming",
              true,
            );
            continue;
          }

          console.log(
            "[WA GATEWAY RECEIVED]",
            JSON.stringify(
              {
                clientId: state.clientId,
                remoteJid: item.key?.remoteJid || null,
                phoneNumber,
                participantPn: item.key?.participantPn || null,
                senderPn: item.key?.senderPn || null,
                fromMe: item.key?.fromMe || false,
                messageId: item.key?.id || null,
                pushName: item.pushName || null,
              text,
              messageTimestamp: item.messageTimestamp || null,
            },
            null,
            2,
          ),
        );

          state.inboundQueue.push({
            jid: remoteJid,
            phoneNumber,
            text,
            pushName: item.pushName || null,
            messageId: item.key?.id || null,
          direction: "incoming",
          senderType: "visitor",
          createdAt:
            typeof item.messageTimestamp === "number"
              ? new Date(item.messageTimestamp * 1000).toISOString()
              : null,
          isHistory: false,
        });
      }

      await processInboundQueue(state);
    } catch (error) {
      logger.error({ clientId: state.clientId, error }, "WhatsApp messages.upsert handler failed");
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
        const timestampSeconds =
          typeof rawTimestamp === "number" ? rawTimestamp : Number(rawTimestamp?.low || 0);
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
      logger.error({ clientId: state.clientId, error }, "WhatsApp messaging-history.set handler failed");
    }
  });
}

export async function initializeWhatsApp(clientId: string, ownNumber?: string, options?: InitializeOptions) {
  const state = getOrCreateState(clientId);
  state.ownNumber = normalizePhone(ownNumber) || state.ownNumber;

  if (options?.forceNewSession) {
    await resetStateSession(state, { removeSession: true });
    state.lastError = null;
    await syncStatusToBackend(state);
  }

  // Status/QR polling can call initialize repeatedly while the socket is still
  // handshaking. Reusing any live socket avoids Baileys session replacement
  // conflicts ("stream:error conflict/replaced").
  if (state.socket) {
    return state;
  }

  if (state.bootPromise) {
    await state.bootPromise;
    return state;
  }

  state.bootPromise = (async () => {
    const sessionDir = await getSessionDir(clientId);
    const { state: authState, saveCreds } = await useMultiFileAuthState(sessionDir);
    const { version } = await fetchLatestBaileysVersion();

    const socket = makeWASocket({
      version,
      browser: Browsers.windows("TrainingAI B2B AI Growth System"),
      auth: {
        creds: authState.creds,
        keys: makeCacheableSignalKeyStore(authState.keys, logger),
      },
      printQRInTerminal: false,
      markOnlineOnConnect: false,
      syncFullHistory: true,
      logger,
      defaultQueryTimeoutMs: 60_000,
      connectTimeoutMs: 60_000,
      keepAliveIntervalMs: 25_000,
    });

    state.socket = socket;
    registerSocketHandlers(state, socket);
    socket.ev.on("creds.update", saveCreds);
  })();

  try {
    await state.bootPromise;
  } finally {
    state.bootPromise = null;
  }

  return state;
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
  };
}

export async function sendLeadAlert(clientId: string, message: string, phoneNumber?: string | null) {
  const state = await initializeWhatsApp(clientId);
  const targetJid = toJid(phoneNumber || state.ownNumber || state.phone, state.ownNumber || state.phone);

  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  if (!targetJid) {
    throw new Error("No connected WhatsApp number is available for this client.");
  }

  await enqueueOutboundMessage(state.clientId, targetJid, message, "lead_alert");

  return {
    queued: true,
    target: targetJid.replace("@s.whatsapp.net", ""),
  };
}

export async function sendManualMessage(clientId: string, message: string, phoneNumber: string, kind: "manual_reply" | "ai_reply" = "manual_reply") {
  const state = await initializeWhatsApp(clientId);
  const targetJid = toJid(phoneNumber, state.ownNumber || state.phone);

  if (!state.connected || !state.socket) {
    throw new Error("WhatsApp is not connected yet.");
  }

  if (!targetJid) {
    throw new Error("A valid WhatsApp phone number is required.");
  }

  await enqueueOutboundMessage(state.clientId, targetJid, message, kind);
  return {
    queued: true,
    target: targetJid.replace("@s.whatsapp.net", ""),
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
