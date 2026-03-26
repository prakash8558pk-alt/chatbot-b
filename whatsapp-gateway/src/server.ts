import { createServer } from "node:http";

import cors from "cors";
import express from "express";
import rateLimit from "express-rate-limit";
import helmet from "helmet";
import Joi from "joi";
import { Server } from "socket.io";

import {
  attachSocketServer,
  disconnectWhatsApp,
  decryptIncomingGatewayPayload,
  gatewayLogger,
  getWhatsAppConnectionState,
  getWhatsAppQrState,
  initializeWhatsApp,
  sendLeadAlert,
  sendManualMessage,
  sendTypingIndicator,
} from "./whatsappService.js";

const app = express();
app.disable("x-powered-by");

function parseAllowedOrigins() {
  const defaults = [
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "https://trainingai.in",
    "https://www.trainingai.in",
    "https://resultfast-backend.onrender.com",
  ];
  const configured = String(
    process.env.WHATSAPP_CORS_ALLOWED_ORIGINS || process.env.CORS_ALLOWED_ORIGINS || "",
  )
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);
  return Array.from(new Set([...defaults, ...configured]));
}

const allowedOrigins = parseAllowedOrigins();
const messagingRateLimiter = rateLimit({
  windowMs: 60 * 1000,
  max: 60,
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: "Too many WhatsApp messaging requests. Please slow down." },
});
const sessionRateLimiter = rateLimit({
  windowMs: 60 * 1000,
  max: 20,
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: "Too many WhatsApp session requests. Please wait a minute." },
});

function ensureSafeText(value: unknown, maxLength: number) {
  return String(value || "").trim().slice(0, maxLength);
}

function normalizePhone(value: unknown) {
  return String(value || "").replace(/\D/g, "").trim();
}

function sanitizeMessageBody(value: unknown, maxLength: number) {
  const sanitized = String(value || "")
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g, "")
    .replace(/<\s*\/?\s*(script|iframe|object|embed|style|link|meta)[^>]*>/gi, "")
    .trim()
    .slice(0, maxLength);

  const lowered = sanitized.toLowerCase();
  if (
    lowered.includes("javascript:") ||
    lowered.includes("vbscript:") ||
    lowered.includes("data:text/html") ||
    lowered.includes("onerror=") ||
    lowered.includes("onload=")
  ) {
    throw new Error("Unsafe WhatsApp message content detected");
  }

  return sanitized;
}

function allowOrigin(origin?: string | undefined) {
  if (!origin) {
    return true;
  }
  return allowedOrigins.includes(origin);
}

const requestBodySchemas = {
  init: Joi.object({
    clientId: Joi.string().trim().pattern(/^[a-zA-Z0-9_-]+$/).max(100).required(),
    ownNumber: Joi.string().allow("", null).optional(),
  }),
  leadAlert: Joi.object({
    clientId: Joi.string().trim().pattern(/^[a-zA-Z0-9_-]+$/).max(100).required(),
    message: Joi.string().trim().max(4000).required(),
    phoneNumber: Joi.string().allow("", null).optional(),
  }),
  manualSend: Joi.object({
    clientId: Joi.string().trim().pattern(/^[a-zA-Z0-9_-]+$/).max(100).required(),
    phoneNumber: Joi.string().trim().max(20).required(),
    message: Joi.string().trim().max(4000).required(),
    kind: Joi.string().valid("manual_reply", "ai_reply").default("manual_reply"),
    messageId: Joi.string().trim().max(120).allow("", null).optional(),
  }),
  typing: Joi.object({
    clientId: Joi.string().trim().pattern(/^[a-zA-Z0-9_-]+$/).max(100).required(),
    phoneNumber: Joi.string().trim().max(20).required(),
    durationMs: Joi.number().integer().min(3000).max(120000).default(30000),
  }),
};

app.use(
  helmet({
    contentSecurityPolicy: false,
    crossOriginEmbedderPolicy: false,
    crossOriginResourcePolicy: { policy: "cross-origin" },
  }),
);
app.use(
  cors({
    origin(origin, callback) {
      if (allowOrigin(origin)) {
        callback(null, true);
        return;
      }
      callback(new Error("Origin not allowed by WhatsApp gateway CORS policy."));
    },
    credentials: true,
  }),
);
app.use(express.json({ limit: "256kb" }));
app.use(["/api/whatsapp/manual-send", "/api/whatsapp/lead-alert", "/api/whatsapp/typing"], messagingRateLimiter);
app.use(["/api/whatsapp/init", "/api/whatsapp/session", "/api/whatsapp/qr", "/api/whatsapp/status"], sessionRateLimiter);
app.use((req, res, next) => {
  if (String(req.headers["x-whatsapp-payload-encrypted"] || "").trim() === "1") {
    try {
      req.body = decryptIncomingGatewayPayload(req.body);
    } catch (error: any) {
      gatewayLogger.warn({ path: req.path, error: error?.message || String(error) }, "Encrypted payload rejected");
      res.status(400).json({ error: "Invalid encrypted WhatsApp payload" });
      return;
    }
  }
  next();
});

app.use((req, res, next) => {
  if (req.path === "/health" || req.path === "/") {
    return next();
  }

  const expected = (process.env.WHATSAPP_GATEWAY_KEY || "").trim();
  if (!expected) {
    return res.status(503).json({ error: "WHATSAPP_GATEWAY_KEY is not configured" });
  }

  const provided = String(req.headers["x-gateway-key"] || "").trim();
  if (provided !== expected) {
    gatewayLogger.warn({ path: req.path, ip: req.ip }, "Gateway request rejected due to invalid key");
    return res.status(403).json({ error: "Forbidden" });
  }
  return next();
});

function validatePayload<T>(schema: Joi.ObjectSchema<T>, payload: unknown) {
  const { error, value } = schema.validate(payload, {
    abortEarly: false,
    stripUnknown: true,
  });
  if (error) {
    return { error: error.message, value: null };
  }
  return { error: null, value };
}

app.get("/health", (_req, res) => {
  res.json({ status: "ok", allowedOrigins });
});

app.get("/", (_req, res) => {
  res.json({
    status: "ok",
    service: "resultfast-whatsapp-gateway",
    message: "WhatsApp gateway is running. Use /health for uptime checks. Protected API routes require x-gateway-key.",
  });
});

app.post("/api/whatsapp/init", async (req, res) => {
  try {
    const validated = validatePayload(requestBodySchemas.init, req.body);
    if (validated.error || !validated.value) {
      return res.status(400).json({ error: validated.error || "Invalid payload" });
    }

    const clientId = ensureSafeText(validated.value.clientId, 100);
    const ownNumber = normalizePhone(validated.value.ownNumber) || undefined;
    await initializeWhatsApp(clientId, ownNumber, { forceNewSession: true });

    return res.json({
      ok: true,
      clientId,
      message: "WhatsApp initialization started",
    });
  } catch (error: any) {
    gatewayLogger.error({ error }, "WhatsApp init failed");
    return res.status(500).json({
      error: "Failed to initialize WhatsApp",
      details: error?.message || "Unknown error",
    });
  }
});

app.get("/api/whatsapp/qr", async (req, res) => {
  try {
    const clientId = ensureSafeText(req.query.clientId, 100);
    if (!clientId) {
      return res.status(400).json({ error: "clientId is required" });
    }
    const item = await getWhatsAppQrState(clientId);
    return res.json(item);
  } catch (error: any) {
    gatewayLogger.error({ error }, "WhatsApp QR failed");
    return res.status(500).json({
      error: "Failed to generate QR",
      details: error?.message || "Unknown error",
    });
  }
});

app.get("/api/whatsapp/status", async (req, res) => {
  try {
    const clientId = ensureSafeText(req.query.clientId, 100);
    if (!clientId) {
      return res.status(400).json({ error: "clientId is required" });
    }
    const item = await getWhatsAppConnectionState(clientId);
    return res.json(item);
  } catch (error: any) {
    gatewayLogger.error({ error }, "WhatsApp status failed");
    return res.status(500).json({
      error: "Failed to fetch WhatsApp status",
      details: error?.message || "Unknown error",
    });
  }
});

app.delete("/api/whatsapp/session", async (req, res) => {
  try {
    const validated = validatePayload(requestBodySchemas.init, req.body);
    if (validated.error || !validated.value) {
      return res.status(400).json({ error: validated.error || "Invalid payload" });
    }

    const clientId = ensureSafeText(validated.value.clientId, 100);
    const item = await disconnectWhatsApp(clientId);
    return res.json({
      ok: true,
      item,
      message: "WhatsApp session disconnected. Scan a fresh QR to reconnect.",
    });
  } catch (error: any) {
    gatewayLogger.error({ error }, "WhatsApp disconnect failed");
    return res.status(500).json({
      error: "Failed to disconnect WhatsApp session",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/lead-alert", async (req, res) => {
  try {
    const validated = validatePayload(requestBodySchemas.leadAlert, req.body);
    if (validated.error || !validated.value) {
      return res.status(400).json({ error: validated.error || "Invalid payload" });
    }

    const clientId = ensureSafeText(validated.value.clientId, 100);
    const message = sanitizeMessageBody(validated.value.message, 4000);
    const phoneNumber = normalizePhone(validated.value.phoneNumber) || undefined;

    if (!clientId || !message) {
      return res.status(400).json({ error: "clientId and message are required" });
    }

    const item = await sendLeadAlert(clientId, message, phoneNumber);
    return res.json(item);
  } catch (error: any) {
    gatewayLogger.error({ error }, "Lead alert failed");
    return res.status(500).json({
      error: "Failed to queue WhatsApp lead alert",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/manual-send", async (req, res) => {
  try {
    const validated = validatePayload(requestBodySchemas.manualSend, req.body);
    if (validated.error || !validated.value) {
      return res.status(400).json({ error: validated.error || "Invalid payload" });
    }

    const clientId = ensureSafeText(validated.value.clientId, 100);
    const phoneNumber = normalizePhone(validated.value.phoneNumber);
    const message = sanitizeMessageBody(validated.value.message, 4000);
    const kind = ensureSafeText(validated.value.kind || "manual_reply", 20) === "ai_reply" ? "ai_reply" : "manual_reply";
    const messageId = ensureSafeText(validated.value.messageId, 120) || undefined;

    if (!clientId || !phoneNumber || !message) {
      return res.status(400).json({ error: "clientId, phoneNumber, and message are required" });
    }

    const item = await sendManualMessage(clientId, message, phoneNumber, kind, messageId);
    return res.json(item);
  } catch (error: any) {
    gatewayLogger.error({ error }, "Manual WhatsApp send failed");
    return res.status(500).json({
      error: "Failed to queue manual WhatsApp message",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/typing", async (req, res) => {
  try {
    const validated = validatePayload(requestBodySchemas.typing, req.body);
    if (validated.error || !validated.value) {
      return res.status(400).json({ error: validated.error || "Invalid payload" });
    }

    const clientId = ensureSafeText(validated.value.clientId, 100);
    const phoneNumber = normalizePhone(validated.value.phoneNumber);
    const durationMs = Number(validated.value.durationMs || 30000);

    if (!clientId || !phoneNumber) {
      return res.status(400).json({ error: "clientId and phoneNumber are required" });
    }

    const item = await sendTypingIndicator(clientId, phoneNumber, Number.isFinite(durationMs) ? durationMs : 30000);
    return res.json(item);
  } catch (error: any) {
    gatewayLogger.error({ error }, "WhatsApp typing failed");
    return res.status(500).json({
      error: "Failed to activate WhatsApp typing",
      details: error?.message || "Unknown error",
    });
  }
});

const port = Number(process.env.PORT || process.env.WHATSAPP_GATEWAY_PORT || 3011);
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: {
    origin(origin, callback) {
      if (allowOrigin(origin)) {
        callback(null, true);
        return;
      }
      callback(new Error("Origin not allowed by WhatsApp realtime policy."));
    },
    credentials: true,
  },
  transports: ["websocket", "polling"],
});

attachSocketServer(io);

httpServer.listen(port, () => {
  gatewayLogger.info({ port, allowedOrigins }, "WhatsApp gateway listening");
});
