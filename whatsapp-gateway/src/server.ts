import express from "express";
import cors from "cors";
import { getWhatsAppConnectionState, getWhatsAppQrState, initializeWhatsApp, sendLeadAlert, sendManualMessage, sendTypingIndicator } from "./whatsappService.js";

const app = express();
app.disable("x-powered-by");

function ensureSafeText(value: unknown, maxLength: number) {
  return String(value || "").trim().slice(0, maxLength);
}

function normalizePhone(value: unknown) {
  return String(value || "").replace(/\D/g, "").trim();
}

app.use(
  cors({
    origin: "*",
    credentials: false,
  }),
);
app.use(express.json({ limit: "1mb" }));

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
    return res.status(403).json({ error: "Forbidden" });
  }
  return next();
});

app.get("/health", (_req, res) => {
  res.json({ status: "ok" });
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
    const clientId = ensureSafeText(req.body?.clientId, 100);
    const ownNumber = normalizePhone(req.body?.ownNumber) || undefined;
    if (!clientId) {
      return res.status(400).json({ error: "clientId is required" });
    }

    await initializeWhatsApp(clientId, ownNumber, { forceNewSession: true });

    return res.json({
      ok: true,
      clientId,
      message: "WhatsApp initialization started",
    });
  } catch (error: any) {
    console.error("WhatsApp init failed:", error);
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
    console.error("WhatsApp QR failed:", error);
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
    console.error("WhatsApp status failed:", error);
    return res.status(500).json({
      error: "Failed to fetch WhatsApp status",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/lead-alert", async (req, res) => {
  try {
    const clientId = ensureSafeText(req.body?.clientId, 100);
    const message = ensureSafeText(req.body?.message, 4000);
    const phoneNumber = normalizePhone(req.body?.phoneNumber) || undefined;

    if (!clientId || !message) {
      return res.status(400).json({ error: "clientId and message are required" });
    }

    const item = await sendLeadAlert(clientId, message, phoneNumber);
    return res.json(item);
  } catch (error: any) {
    console.error("Lead alert failed:", error);
    return res.status(500).json({
      error: "Failed to queue WhatsApp lead alert",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/manual-send", async (req, res) => {
  try {
    const clientId = ensureSafeText(req.body?.clientId, 100);
    const phoneNumber = normalizePhone(req.body?.phoneNumber);
    const message = ensureSafeText(req.body?.message, 4000);
    const kind = ensureSafeText(req.body?.kind || "manual_reply", 20) === "ai_reply" ? "ai_reply" : "manual_reply";

    if (!clientId || !phoneNumber || !message) {
      return res.status(400).json({ error: "clientId, phoneNumber, and message are required" });
    }

    const item = await sendManualMessage(clientId, message, phoneNumber, kind);
    return res.json(item);
  } catch (error: any) {
    console.error("Manual WhatsApp send failed:", error);
    return res.status(500).json({
      error: "Failed to queue manual WhatsApp message",
      details: error?.message || "Unknown error",
    });
  }
});

app.post("/api/whatsapp/typing", async (req, res) => {
  try {
    const clientId = ensureSafeText(req.body?.clientId, 100);
    const phoneNumber = normalizePhone(req.body?.phoneNumber);
    const durationMs = Number(req.body?.durationMs || 30000);

    if (!clientId || !phoneNumber) {
      return res.status(400).json({ error: "clientId and phoneNumber are required" });
    }

    const item = await sendTypingIndicator(clientId, phoneNumber, Number.isFinite(durationMs) ? durationMs : 30000);
    return res.json(item);
  } catch (error: any) {
    console.error("WhatsApp typing failed:", error);
    return res.status(500).json({
      error: "Failed to activate WhatsApp typing",
      details: error?.message || "Unknown error",
    });
  }
});

const port = Number(process.env.WHATSAPP_GATEWAY_PORT || 3011);

app.listen(port, () => {
  console.log(`WhatsApp gateway listening on port ${port}`);
});
