const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const { getConfig } = require("./config");
const { launchPersistentBrowser } = require("./browser");
const { captureAndFormat } = require("./capture_and_format");

function getIstClock(now = new Date()) {
  const dtf = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    weekday: "short",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
  const parts = Object.fromEntries(dtf.formatToParts(now).map((p) => [p.type, p.value]));
  const istDate = `${parts.year}-${parts.month}-${parts.day}`;
  const hour = Number(parts.hour);
  const minute = Number(parts.minute);
  return {
    istDate,
    weekday: parts.weekday,
    hour,
    minute,
    totalMinutes: hour * 60 + minute,
    istTime: `${parts.hour}:${parts.minute}:${parts.second}`,
  };
}

function loadHolidays(cfg) {
  const holidays = new Set(cfg.marketHours.extraHolidays || []);
  try {
    if (fs.existsSync(cfg.holidaysFile)) {
      const parsed = JSON.parse(fs.readFileSync(cfg.holidaysFile, "utf8"));
      if (Array.isArray(parsed.days)) {
        parsed.days.forEach((d) => holidays.add(String(d)));
      }
    }
  } catch {
    // Ignore malformed holiday cache and rely on weekday/hours guard.
  }
  return holidays;
}

/**
 * Guard: NSE active market hours (9:15 AM - 3:30 PM IST, Mon-Fri, non-holiday).
 */
function checkMarketHours(cfg, now = new Date()) {
  const clock = getIstClock(now);
  const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
  const dayNum = weekdayMap[clock.weekday];
  const holidays = loadHolidays(cfg);

  if (!cfg.marketHours.tradingDays.includes(dayNum)) {
    return { allowed: false, reason: `Weekend (${clock.weekday} ${clock.istDate} IST)`, ...clock };
  }
  if (holidays.has(clock.istDate)) {
    return { allowed: false, reason: `NSE trading holiday (${clock.istDate})`, ...clock };
  }
  if (clock.totalMinutes < cfg.marketHours.openMinutes || clock.totalMinutes > cfg.marketHours.closeMinutes) {
    return {
      allowed: false,
      reason: `Outside NSE session 09:15-15:30 IST (current ${clock.istTime} IST)`,
      ...clock,
    };
  }
  return { allowed: true, reason: `Active NSE session (${clock.weekday} ${clock.istTime} IST)`, ...clock };
}

function readPublishState(stateFile) {
  try {
    if (fs.existsSync(stateFile)) {
      return JSON.parse(fs.readFileSync(stateFile, "utf8"));
    }
  } catch {
    // Corrupted state file resets cleanly.
  }
  return { lastPublishedAtMs: 0, lastDigest: "" };
}

function checkRateLimit(summaryText, cfg, nowMs = Date.now()) {
  const minMs = Math.max(0, cfg.rateLimit.minIntervalSeconds) * 1000;
  const state = readPublishState(cfg.rateLimit.stateFile);
  const digest = crypto.createHash("sha256").update(summaryText || "").digest("hex");
  const elapsedMs = nowMs - (state.lastPublishedAtMs || 0);

  if (state.lastPublishedAtMs && elapsedMs < minMs) {
    return {
      allowed: false,
      reason: `Rate limit active (${Math.ceil((minMs - elapsedMs) / 1000)}s remaining of ${cfg.rateLimit.minIntervalSeconds}s cooldown)`,
      elapsedSeconds: Math.floor(elapsedMs / 1000),
      remainingSeconds: Math.ceil((minMs - elapsedMs) / 1000),
      digest,
    };
  }

  return {
    allowed: true,
    reason: state.lastPublishedAtMs
      ? `Cooldown satisfied (${Math.floor(elapsedMs / 1000)}s elapsed)`
      : "No prior publish recorded",
    elapsedSeconds: state.lastPublishedAtMs ? Math.floor(elapsedMs / 1000) : null,
    remainingSeconds: 0,
    digest,
  };
}

function recordPublish(digest, cfg, nowMs = Date.now()) {
  fs.mkdirSync(path.dirname(cfg.rateLimit.stateFile), { recursive: true });
  fs.writeFileSync(
    cfg.rateLimit.stateFile,
    JSON.stringify({ lastPublishedAtMs: nowMs, lastDigest: digest, updatedAt: new Date(nowMs).toISOString() }, null, 2)
  );
}

/**
 * REST Webhook publisher: posts structured JSON, formatted summary text,
 * and optional base64 PNG charts.
 */
async function publishToWebhook(captureResult, cfg) {
  if (!cfg.webhook.url) {
    throw new Error("WEBHOOK_URL is not configured.");
  }
  const files = [captureResult.screenshots.smartPath, captureResult.screenshots.sectorPath].filter(Boolean);
  const attachments = files.map((filePath) => {
    const base = {
      filename: path.basename(filePath),
      mimeType: "image/png",
      path: filePath,
    };
    if (cfg.webhook.includeImagesBase64 && fs.existsSync(filePath)) {
      base.base64 = fs.readFileSync(filePath).toString("base64");
    }
    return base;
  });

  const payload = {
    source: "market-lab",
    capturedAtIst: captureResult.data.capturedAtIst,
    liveMode: captureResult.data.liveMode,
    summaryText: captureResult.summaryText,
    data: captureResult.data,
    attachments,
  };

  const res = await fetch(cfg.webhook.url, {
    method: "POST",
    headers: cfg.webhook.headers,
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(cfg.webhook.timeoutMs),
  });

  if (!res.ok) {
    const body = await res.text().catch(() => "");
    throw new Error(`Webhook POST failed (${res.status} ${res.statusText}): ${body.slice(0, 200)}`);
  }

  return { transport: "webhook", status: res.status, url: cfg.webhook.url };
}

/**
 * WhatsApp Web publisher: reuses the persistent Chromium context so QR login stays cached.
 */
async function publishToWhatsAppWeb(captureResult, cfg, context) {
  const target = cfg.whatsapp.targetChat;
  if (!target) {
    throw new Error("WHATSAPP_TARGET (chat or group name) is not configured.");
  }

  const page = context.pages().find((p) => p.url().startsWith("https://web.whatsapp.com")) || (await context.newPage());
  await page.goto(cfg.whatsapp.url, { waitUntil: "domcontentloaded", timeout: cfg.timeoutMs });

  const searchSel = 'div[contenteditable="true"][data-tab="3"], div[aria-label="Search input textbox"]';
  const qrSel = 'canvas[aria-label*="Scan"], div[data-ref]';

  // Wait for either logged-in WhatsApp chat list or QR screen
  await page.waitForSelector(`${searchSel}, ${qrSel}`, { timeout: cfg.timeoutMs });
  const hasQr = await page.locator(qrSel).first().isVisible().catch(() => false);
  if (hasQr) {
    if (cfg.headless) {
      throw new Error("WhatsApp Web requires QR scan first. Run once in headed mode (--headed) to authenticate ./chromium_profile.");
    }
    console.log("WhatsApp Web QR code detected. Scan it in the Chromium window to persist login...");
    await page.waitForSelector(searchSel, { timeout: cfg.whatsapp.loginTimeoutMs });
  }

  const searchBox = page.locator(searchSel).first();
  await searchBox.click();
  await searchBox.fill("");
  await page.keyboard.type(target, { delay: 25 });

  const chatMatch = page.locator(`span[title="${target.replace(/"/g, '\\"')}"]`).first();
  await chatMatch.waitFor({ state: "visible", timeout: 20000 });
  await chatMatch.click();

  // Attach both captured PNG files; attach summary text as caption on the first image
  const files = [captureResult.screenshots.smartPath, captureResult.screenshots.sectorPath].filter((f) => fs.existsSync(f));
  const attachBtn = page.locator('button[aria-label="Attach"], span[data-icon="plus"], span[data-icon="clip"]').first();
  await attachBtn.click();

  const fileInput = page.locator('input[type="file"][accept*="image"]').first();
  await fileInput.setInputFiles(files);

  const captionBox = page.locator('div[contenteditable="true"][data-tab="10"], div[aria-label*="Add a caption"], div[aria-label*="Type a message"]').first();
  await captionBox.waitFor({ state: "visible", timeout: 15000 });
  await captionBox.click();

  // Insert multi-line summary using Shift+Enter for newlines so WhatsApp doesn't prematurely send
  const lines = captureResult.summaryText.split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (lines[i]) await page.keyboard.type(lines[i], { delay: 2 });
    if (i < lines.length - 1) await page.keyboard.press("Shift+Enter");
  }

  const sendBtn = page.locator('span[data-icon="send"], button[aria-label="Send"]').first();
  await sendBtn.click();
  await page.waitForTimeout(2500);

  return { transport: "whatsapp", targetChat: target, filesSent: files.length };
}

/**
 * Orchestrate capture, scheduling/rate-limit guards, and modular delivery.
 */
async function publish(options = {}) {
  const cfg = getConfig(options);
  const dryRun = Boolean(options.dryRun);
  const target = options.target || process.env.PUBLISH_TARGET || (cfg.webhook.url && cfg.whatsapp.targetChat ? "both" : cfg.webhook.url ? "webhook" : cfg.whatsapp.targetChat ? "whatsapp" : "none");
  const forceMarketHours = Boolean(options.forceMarketHours || process.env.IGNORE_MARKET_HOURS === "1");
  const forceRateLimit = Boolean(options.forceRateLimit);

  const marketGuard = checkMarketHours(cfg);
  if (!dryRun && !forceMarketHours && !marketGuard.allowed) {
    return { ok: false, skipped: "market_hours", marketGuard };
  }

  if (!dryRun && !forceRateLimit) {
    const preRate = checkRateLimit("", cfg);
    if (!preRate.allowed) {
      return { ok: false, skipped: "rate_limit", marketGuard, rateGuard: preRate };
    }
  }

  const context = await launchPersistentBrowser(cfg);
  try {
    const captureResult = await captureAndFormat({ ...options, context });
    const rateGuard = checkRateLimit(captureResult.summaryText, cfg);

    if (dryRun) {
      return {
        ok: true,
        dryRun: true,
        target,
        marketGuard,
        rateGuard,
        captureResult,
        deliveries: [],
      };
    }

    if (!forceRateLimit && !rateGuard.allowed) {
      return { ok: false, skipped: "rate_limit", marketGuard, rateGuard, captureResult };
    }

    const deliveries = [];
    if (target === "webhook" || target === "both") {
      deliveries.push(await publishToWebhook(captureResult, cfg));
    }
    if (target === "whatsapp" || target === "both") {
      deliveries.push(await publishToWhatsAppWeb(captureResult, cfg, context));
    }
    if (deliveries.length === 0) {
      throw new Error("No publish target configured. Set WEBHOOK_URL, WHATSAPP_TARGET, or pass --dry-run.");
    }

    recordPublish(rateGuard.digest, cfg);
    return { ok: true, dryRun: false, target, marketGuard, rateGuard, captureResult, deliveries };
  } finally {
    await context.close();
  }
}

if (require.main === module) {
  const args = process.argv.slice(2);
  const argVal = (prefix) => {
    const hit = args.find((a) => a.startsWith(prefix));
    return hit ? hit.slice(prefix.length) : undefined;
  };
  const dryRun = args.includes("--dry-run");
  const forceMarketHours = args.includes("--force-market-hours");
  const forceRateLimit = args.includes("--force-rate-limit");
  const headless = args.includes("--headless") ? true : args.includes("--headed") ? false : undefined;

  publish({
    dryRun,
    target: argVal("--target="),
    whatsappTarget: argVal("--whatsapp-target="),
    webhookUrl: argVal("--webhook-url="),
    forceMarketHours,
    forceRateLimit,
    headless,
  })
    .then((res) => {
      console.log(`Market Hours Guard: ${res.marketGuard.allowed ? "PASS" : "BLOCKED"} — ${res.marketGuard.reason}`);
      if (res.rateGuard) {
        console.log(`Rate Limit Guard:   ${res.rateGuard.allowed ? "PASS" : "BLOCKED"} — ${res.rateGuard.reason}`);
      }
      if (res.skipped) {
        console.log(`Broadcast skipped (${res.skipped}).`);
        return;
      }
      console.log(`Browser Driver:     ${res.captureResult.browserDriver}`);
      console.log(`Smart Money PNG:    ${res.captureResult.screenshots.smartPath}`);
      console.log(`Sector Map PNG:     ${res.captureResult.screenshots.sectorPath}`);
      console.log(`Page Errors:        ${res.captureResult.diagnostics.pageErrors.length} page / ${res.captureResult.diagnostics.consoleErrors.length} console`);
      if (res.dryRun) {
        console.log(`Dry-Run Mode:       true (configured target: ${res.target}; no external broadcast sent)`);
      } else {
        console.log("Deliveries:", JSON.stringify(res.deliveries));
      }
      console.log("\n--- FORMATTED PAYLOAD ---\n");
      console.log(res.captureResult.summaryText);
    })
    .catch((err) => {
      console.error("publish failed:", err);
      process.exit(1);
    });
}

module.exports = {
  checkMarketHours,
  checkRateLimit,
  publish,
  publishToWebhook,
  publishToWhatsAppWeb,
};
