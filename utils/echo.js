const { AsyncLocalStorage } = require("async_hooks");
const axios = require("axios");
const db = require("../config/db");
const logger = require("./logger");

// Bot replies → the account's subscribed webhook (url_webhooks, set via the
// developer API POST /whatsapp/subscribe). Meta never sends a webhook for
// messages we send, so without this a subscriber (e.g. cpaas) sees the
// customer's messages but not the bot's replies.
//
// Every reply goes out as axios POST .../{phone_number_id}/messages; a
// response interceptor copies the exact payload sent plus Meta's message id
// into a Meta-shaped "message_echoes" event. The business number comes from
// the webhook being processed (runWithBusiness), so nothing else changes.
// Kept identical in shubham-whatsapp-chatbot and shubham-whatsapp-automation.

const context = new AsyncLocalStorage();
const sender = axios.create({ timeout: 5000 }); // own instance: no interceptor, no loop
const SUBS_TTL_MS = 60 * 1000;
const subsCache = new Map(); // business number → { rows, expires }

/** Run fn with the business number (webhook sender_id) of the message being answered. */
function runWithBusiness(businessNumber, source, fn) {
  return context.run({ businessNumber: String(businessNumber || ""), source }, fn);
}

async function subscriptions(number) {
  const hit = subsCache.get(number);
  if (hit && hit.expires > Date.now()) return hit.rows;
  const [rows] = await db.query(
    "SELECT url, secret_key FROM url_webhooks WHERE phone_number = ? AND status = 1",
    [number]
  );
  subsCache.set(number, { rows, expires: Date.now() + SUBS_TTL_MS });
  return rows;
}

function buildEcho(ctx, phoneNumberId, sent, wamid) {
  const echo = {
    from: ctx.businessNumber,
    to: sent.to,
    id: wamid,
    timestamp: String(Math.floor(Date.now() / 1000)),
    type: sent.type,
    [sent.type]: sent[sent.type],
  };
  return {
    object: "whatsapp_business_account",
    entry: [{
      id: "",
      changes: [{
        field: "message_echoes",
        value: {
          messaging_product: "whatsapp",
          metadata: { display_phone_number: ctx.businessNumber, phone_number_id: phoneNumberId },
          message_echoes: [echo],
        },
      }],
    }],
    phone_number: ctx.businessNumber,
    timestamp: new Date().toISOString(),
    source: ctx.source,
  };
}

async function forward(ctx, phoneNumberId, sent, wamid) {
  const subs = await subscriptions(ctx.businessNumber);
  if (!subs.length) return;
  const payload = buildEcho(ctx, phoneNumberId, sent, wamid);
  for (const sub of subs) {
    let status = "success", code = null, error = null;
    try {
      const res = await sender.post(sub.url, payload, {
        headers: { "Content-Type": "application/json", "X-Secret-Key": sub.secret_key },
      });
      code = res.status;
    } catch (err) {
      status = "failed";
      code = err.response?.status || null;
      error = err.message;
      logger.error(`Echo to ${sub.url} failed: ${err.message}`);
    }
    db.query(
      `INSERT INTO url_webhook_logs (url, phone_number, status, response_code, error_message, payload, created_at)
       VALUES (?, ?, ?, ?, ?, ?, NOW())`,
      [sub.url, ctx.businessNumber, status, code, error, JSON.stringify(payload)]
    ).catch(() => {});
  }
}

function onResponse(res) {
  try {
    const ctx = context.getStore();
    const url = String(res.config?.url || "");
    if (ctx?.businessNumber && /\/messages\/?$/.test(url)) {
      const sent = typeof res.config.data === "string" ? JSON.parse(res.config.data) : res.config.data;
      const wamid = res.data?.messages?.[0]?.id;
      // Only real messages (not mark-as-read / typing calls to the same endpoint).
      if (sent?.messaging_product === "whatsapp" && sent.to && sent.type && wamid) {
        const phoneNumberId = url.match(/\/(\d+)\/messages\/?$/)?.[1] || "";
        forward(ctx, phoneNumberId, sent, wamid).catch(err => logger.error(`Echo failed: ${err.message}`));
      }
    }
  } catch (err) {
    logger.error(`Echo hook error: ${err.message}`);
  }
  return res;
}

axios.interceptors.response.use(onResponse);

// Service-message charging: 1 service credit per free-form bot reply (utils/serviceCredits.js).
require("./serviceCredits").install(axios, () => context.getStore());

module.exports = { runWithBusiness };
