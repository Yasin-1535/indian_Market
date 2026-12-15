const fs = require("fs");
const path = require("path");
const { chromium } = require("playwright");

function findCachedChromium() {
  const localAppData = process.env.LOCALAPPDATA;
  if (!localAppData) return null;
  const cacheDir = path.join(localAppData, "ms-playwright");
  if (!fs.existsSync(cacheDir)) return null;
  const dirs = fs
    .readdirSync(cacheDir, { withFileTypes: true })
    .filter((d) => d.isDirectory() && /^chromium-\d+$/.test(d.name))
    .map((d) => d.name)
    .sort()
    .reverse();
  for (const dir of dirs) {
    const exe = path.join(cacheDir, dir, "chrome-win64", "chrome.exe");
    if (fs.existsSync(exe)) return exe;
  }
  return null;
}

/**
 * Launch Google Chromium / Chrome with a persistent profile directory so
 * dashboard preferences and WhatsApp Web QR logins persist across runs.
 */
async function launchPersistentBrowser(cfg) {
  fs.mkdirSync(cfg.profileDir, { recursive: true });

  const baseOptions = {
    headless: cfg.headless,
    viewport: cfg.viewport,
    deviceScaleFactor: cfg.deviceScaleFactor,
    args: [
      "--disable-blink-features=AutomationControlled",
      "--no-first-run",
      "--no-default-browser-check",
    ],
  };

  const attempts = [];
  if (cfg.executablePath) {
    attempts.push({ label: `executable:${cfg.executablePath}`, opts: { ...baseOptions, executablePath: cfg.executablePath } });
  } else {
    const bundled = chromium.executablePath();
    if (process.env.USE_BUNDLED_CHROMIUM === "1" && bundled && fs.existsSync(bundled)) {
      attempts.push({ label: "bundled-chromium", opts: baseOptions });
    }
    if (cfg.browserChannel) {
      attempts.push({ label: `channel:${cfg.browserChannel}`, opts: { ...baseOptions, channel: cfg.browserChannel } });
    }
    if (bundled && fs.existsSync(bundled)) {
      attempts.push({ label: "bundled-chromium", opts: baseOptions });
    }
    const cached = findCachedChromium();
    if (cached) {
      attempts.push({ label: `cached:${cached}`, opts: { ...baseOptions, executablePath: cached } });
    }
  }

  let lastError = null;
  for (const attempt of attempts) {
    try {
      const context = await chromium.launchPersistentContext(cfg.profileDir, attempt.opts);
      context._launchDriver = attempt.label;
      return context;
    } catch (err) {
      lastError = err;
    }
  }

  throw new Error(
    `Failed to launch persistent Chromium (${attempts.map((a) => a.label).join(", ")}): ${lastError ? lastError.message : "no candidate browser found"}`
  );
}

module.exports = { launchPersistentBrowser };
