const fs = require("fs");
const path = require("path");
const { getConfig } = require("./config");
const { launchPersistentBrowser } = require("./browser");

async function readStdinJson() {
  const chunks = [];
  for await (const chunk of process.stdin) chunks.push(chunk);
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  return raw ? JSON.parse(raw) : {};
}

async function sendViaWebhook(input, cfg) {
  const url = input.webhookUrl || cfg.webhook.url;
  if (!url) return { channel: "webhook", sent: false, reason: "webhook_url not configured" };
  const imagePath = input.imagePath && fs.existsSync(input.imagePath) ? input.imagePath : null;
  const attachments = imagePath
    ? [{
        filename: path.basename(imagePath),
        mimeType: "image/png",
        base64: fs.readFileSync(imagePath).toString("base64"),
      }]
    : [];
  const res = await fetch(url, {
    method: "POST",
    headers: cfg.webhook.headers,
    body: JSON.stringify({
      source: "market-lab-alerts",
      scanType: input.scanType || "ALERT",
      summaryText: input.text || "",
      items: input.items || [],
      attachments,
    }),
    signal: AbortSignal.timeout(cfg.webhook.timeoutMs),
  });
  if (!res.ok) throw new Error(`Webhook HTTP ${res.status}`);
  return { channel: "webhook", sent: true, status: res.status };
}

async function sendViaWhatsApp(input, cfg) {
  const target = input.whatsappTarget || cfg.whatsapp.targetChat;
  if (!target) return { channel: "whatsapp", sent: false, reason: "whatsapp_target not configured" };

  const context = await launchPersistentBrowser({ ...cfg, headless: true });
  try {
    const page = context.pages().find((p) => p.url().startsWith("https://web.whatsapp.com")) || (await context.newPage());
    await page.goto(cfg.whatsapp.url, { waitUntil: "domcontentloaded", timeout: cfg.timeoutMs });
    const searchSel = 'div[contenteditable="true"][data-tab="3"], div[aria-label="Search input textbox"]';
    const qrSel = 'canvas[aria-label*="Scan"], div[data-ref]';
    await page.waitForSelector(`${searchSel}, ${qrSel}`, { timeout: 20000 });
    const hasQr = await page.locator(qrSel).first().isVisible().catch(() => false);
    if (hasQr) {
      return { channel: "whatsapp", sent: false, reason: "WhatsApp Web QR scan required (--headed publish.js first)" };
    }
    const searchBox = page.locator(searchSel).first();
    await searchBox.click();
    await searchBox.fill("");
    await page.keyboard.type(target, { delay: 20 });
    const match = page.locator(`span[title="${target.replace(/"/g, '\\"')}"]`).first();
    await match.waitFor({ state: "visible", timeout: 15000 });
    await match.click();

    const imagePath = input.imagePath && fs.existsSync(input.imagePath) ? input.imagePath : null;
    if (imagePath) {
      const attachBtn = page.locator('button[aria-label="Attach"], span[data-icon="plus"], span[data-icon="clip"]').first();
      await attachBtn.click();
      await page.locator('input[type="file"][accept*="image"]').first().setInputFiles([imagePath]);
      const capBox = page.locator('div[contenteditable="true"][data-tab="10"], div[aria-label*="Add a caption"]').first();
      await capBox.waitFor({ state: "visible", timeout: 12000 });
      await capBox.click();
    } else {
      const msgBox = page.locator('div[contenteditable="true"][data-tab="10"], div[aria-label*="Type a message"]').first();
      await msgBox.click();
    }

    const lines = String(input.text || "").split("\n");
    for (let i = 0; i < lines.length; i++) {
      if (lines[i]) await page.keyboard.type(lines[i], { delay: 2 });
      if (i < lines.length - 1) await page.keyboard.press("Shift+Enter");
    }
    await page.locator('span[data-icon="send"], button[aria-label="Send"]').first().click();
    await page.waitForTimeout(2000);
    return { channel: "whatsapp", sent: true, targetChat: target };
  } finally {
    await context.close();
  }
}

(async () => {
  try {
    const input = await readStdinJson();
    const cfg = getConfig();
    const results = [];
    if (input.webhookUrl || cfg.webhook.url) {
      results.push(await sendViaWebhook(input, cfg));
    }
    if (input.whatsappTarget || cfg.whatsapp.targetChat) {
      results.push(await sendViaWhatsApp(input, cfg));
    }
    console.log(JSON.stringify({ ok: true, results }));
  } catch (err) {
    console.log(JSON.stringify({ ok: false, error: err.message }));
    process.exitCode = 1;
  }
})();
