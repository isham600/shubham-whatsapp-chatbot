const db = require("../config/db");
const logger = require("./logger");

// Credit charging for everything the bots send to Meta.
//
// Meta charges free-form replies since 1 Oct 2026, so every bot reply costs
// 1 credit from credits.whatsapp_service_credits. Templates the bots send
// (flow Template node, keyword "Template" reply) cost 1 credit from the
// template's own wallet, the same columns campaigns use:
//   Permissions.whatsapp_credits = 1 → whatsapp_credits (unified)
//   category 2 utility / 3 authentication → whatsapp_utility_credits
//   otherwise (1 marketing)               → whatsapp_marketing_credits
// Every charge, refund and block is a row in service_credit_logs
// (credit_column says which wallet).
//
// Rules — same as PP1 campaigns and the backend's utils/service-credits.ts:
//   payer = ci_admin.MasterReseller when set, otherwise the account itself
//   blocked at 0, unless the payer is a reseller with Permissions.postpaid = 1
//
// Hooked into the global axios by utils/echo.js: a request interceptor charges
// before the reply leaves (and cancels it when the wallet is empty), the
// response side stores Meta's message id, and a failed send is refunded.
// Kept identical in shubham-whatsapp-chatbot and shubham-whatsapp-automation.

const ACCOUNT_TTL_MS = 60 * 1000;
const accountCache = new Map(); // business number → { username, expires }

// Business number (webhook sender_id) → account username. Same lookup the bots
// use to load their config: wati, then wati_branded, live rows before "_bk".
async function usernameForNumber(number) {
  const hit = accountCache.get(number);
  if (hit && hit.expires > Date.now()) return hit.username;
  let username = null;
  for (const table of ["wati", "wati_branded"]) {
    const [rows] = await db.query(
      `SELECT username FROM ${table} WHERE whatsapp_number = ?
       ORDER BY (username LIKE '%\\_bk') ASC, id DESC LIMIT 1`,
      [number]
    );
    if (rows.length) { username = rows[0].username; break; }
  }
  if (!username) {
    const [rows] = await db.query("SELECT username FROM ci_admin WHERE mobile_no = ? LIMIT 1", [number]);
    username = rows[0]?.username || null;
  }
  accountCache.set(number, { username, expires: Date.now() + ACCOUNT_TTL_MS });
  return username;
}

async function payerFor(username) {
  const [rows] = await db.query(
    `SELECT a.MasterReseller, p.postpaid, p.whatsapp_credits AS unified, m.usertype
     FROM ci_admin a
     LEFT JOIN ci_admin m ON m.username = COALESCE(NULLIF(TRIM(a.MasterReseller), ''), a.username)
     LEFT JOIN Permissions p ON p.username = m.username
     WHERE a.username = ? LIMIT 1`,
    [username]
  );
  const row = rows[0] || {};
  const payer = String(row.MasterReseller || "").trim() || username;
  const allowNegative = Number(row.postpaid) === 1 && String(row.usertype || "").toLowerCase() === "reseller";
  return { payer, allowNegative, unified: Number(row.unified) === 1 };
}

const SERVICE_COLUMN = "whatsapp_service_credits";
const COLUMNS = new Set([SERVICE_COLUMN, "whatsapp_marketing_credits", "whatsapp_utility_credits", "whatsapp_credits"]);

async function balanceOf(username, column = SERVICE_COLUMN) {
  if (!COLUMNS.has(column)) throw new Error(`Bad credit column ${column}`);
  const [rows] = await db.query(
    `SELECT ${column} AS bal FROM credits WHERE username = ? LIMIT 1`,
    [username]
  );
  return rows.length ? Number(rows[0].bal || 0) : null;
}

// Wallet for a template: same rule as PP1 campaigns (waba-engine CreditService).
async function templateColumn(username, templateName, unified) {
  if (unified) return "whatsapp_credits";
  const [rows] = await db.query(
    "SELECT category FROM templates WHERE template_name = ? AND username = ? ORDER BY id DESC LIMIT 1",
    [templateName, username]
  );
  const cat = Number(rows[0]?.category);
  return cat === 2 || cat === 3 ? "whatsapp_utility_credits" : "whatsapp_marketing_credits";
}

async function writeLog(c, action, credits, balanceAfter, note = null) {
  try {
    const [res] = await db.query(
      `INSERT INTO service_credit_logs
         (username, billed_username, source, credit_column, action, credits, balance_after,
          business_number, customer_number, message_ref, note, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())`,
      [c.username, c.payer, c.source, c.column, action, credits, balanceAfter,
       c.businessNumber, c.customerNumber, c.messageRef || null, note ? String(note).slice(0, 255) : null]
    );
    return res.insertId || null;
  } catch (err) {
    logger.error(`Service credit log failed (${action} ${c.payer}): ${err.message}`);
    return null;
  }
}

// A real message: POST …/messages with a whatsapp body that has a type
// (mark-as-read / typing calls have no `type`). A call that charges for
// itself passes { skipServiceCharge: true } in its axios config.
function isChargeableReply(config) {
  if (config.skipServiceCharge) return false;
  if (String(config.method || "").toLowerCase() !== "post") return false;
  if (!/\/messages\/?$/.test(String(config.url || ""))) return false;
  let body = config.data;
  if (typeof body === "string") {
    try { body = JSON.parse(body); } catch { return false; }
  }
  return !!(body && body.messaging_product === "whatsapp" && body.to && body.type)
    ? body : false;
}

/** Returns charge info, or throws an error that cancels the request when the wallet is empty. */
async function charge(ctx, body) {
  const username = await usernameForNumber(ctx.businessNumber);
  if (!username) return null; // unknown account — cannot bill, let it through as before
  const { payer, allowNegative, unified } = await payerFor(username);
  const isTemplate = body.type === "template";
  const templateName = isTemplate ? String(body.template?.name || "") : "";
  const column = isTemplate ? await templateColumn(username, templateName, unified) : SERVICE_COLUMN;
  const c = {
    username, payer, column, source: ctx.source === "automation" ? "automation" : "chatbot",
    businessNumber: ctx.businessNumber, customerNumber: String(body.to),
  };
  const [res] = await db.query(
    allowNegative
      ? `UPDATE credits SET ${column} = ${column} - 1 WHERE username = ?`
      : `UPDATE credits SET ${column} = ${column} - 1 WHERE username = ? AND ${column} >= 1`,
    [payer]
  );
  const balanceAfter = await balanceOf(payer, column);
  const what = isTemplate ? `template ${templateName}` : "service reply";
  if (!res.affectedRows) {
    await writeLog(c, "blocked", 0, balanceAfter, `insufficient ${column} (${what})`);
    const label = isTemplate ? `${column.replace(/_/g, " ")}` : "WhatsApp service credits";
    const err = new Error(`Insufficient ${label} for ${payer} (balance ${balanceAfter ?? 0}) — ${what} to ${body.to} not sent`);
    err.code = "SERVICE_CREDITS_INSUFFICIENT";
    throw err;
  }
  c.logId = await writeLog(c, "deduct", 1, balanceAfter, isTemplate ? `template ${templateName}` : null);
  return c;
}

async function refund(c, reason) {
  if (!COLUMNS.has(c.column)) return;
  await db.query(
    `UPDATE credits SET ${c.column} = ${c.column} + 1 WHERE username = ?`,
    [c.payer]
  );
  await writeLog(c, "refund", 1, await balanceOf(c.payer, c.column), `send failed: ${reason}`);
}

/** Install on an axios instance. getCtx() returns { businessNumber, source } of the webhook being answered. */
function install(axios, getCtx) {
  axios.interceptors.request.use(async (config) => {
    const ctx = getCtx();
    if (!ctx?.businessNumber) return config;
    const body = isChargeableReply(config);
    if (!body) return config;
    try {
      const c = await charge(ctx, body);
      if (c) config.serviceCharge = c;
    } catch (err) {
      if (err.code === "SERVICE_CREDITS_INSUFFICIENT") {
        logger.warn(err.message);
        throw err; // cancels the send
      }
      // A DB hiccup must not silence the bot: send uncharged, but say so.
      logger.error(`Service credit charge failed, reply sent uncharged: ${err.message}`);
    }
    return config;
  });

  axios.interceptors.response.use(
    (res) => {
      const c = res.config?.serviceCharge;
      const wamid = res.data?.messages?.[0]?.id;
      if (c?.logId && wamid) {
        db.query("UPDATE service_credit_logs SET message_ref = ? WHERE id = ?", [wamid, c.logId]).catch(() => {});
      }
      return res;
    },
    (err) => {
      const c = err.config?.serviceCharge;
      if (c) {
        const reason = err.response?.data?.error?.message || err.message;
        refund(c, reason).catch((e) => logger.error(`Service credit refund failed for ${c.payer}: ${e.message}`));
      }
      return Promise.reject(err);
    }
  );
}

module.exports = { install };
