const path = require("path");

function parseHeaders(raw) {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function getConfig(overrides = {}) {
  const rootDir = __dirname;
  const outputDir = path.resolve(rootDir, overrides.outputDir || process.env.OUTPUT_DIR || "output");
  return {
    rootDir,
    dashboardUrl: overrides.dashboardUrl || process.env.MARKETLAB_URL || "http://localhost:8810",
    profileDir: path.resolve(rootDir, overrides.profileDir || process.env.CHROMIUM_PROFILE || "chromium_profile"),
    outputDir,
    headless: overrides.headless ?? (process.env.HEADLESS === "1"),
    browserChannel: overrides.browserChannel !== undefined
      ? overrides.browserChannel
      : (process.env.CHROMIUM_CHANNEL || "chrome"),
    executablePath: overrides.executablePath || process.env.CHROMIUM_EXECUTABLE || "",
    viewport: { width: 1480, height: 940 },
    deviceScaleFactor: 2,
    timeoutMs: Number(overrides.timeoutMs || process.env.BRIDGE_TIMEOUT_MS || 45000),
    holidaysFile: path.resolve(rootDir, "..", "data", "holidays.json"),
    marketHours: {
      timezone: "Asia/Kolkata",
      openMinutes: 9 * 60 + 15,
      closeMinutes: 15 * 60 + 30,
      tradingDays: [1, 2, 3, 4, 5], // Mon-Fri
      extraHolidays: (process.env.NSE_HOLIDAYS || "")
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean),
    },
    rateLimit: {
      minIntervalSeconds: Number(
        overrides.minIntervalSeconds ?? process.env.MIN_PUBLISH_INTERVAL_SEC ?? 300
      ),
      stateFile: path.join(outputDir, ".publish_state.json"),
    },
    whatsapp: {
      url: "https://web.whatsapp.com/",
      targetChat: overrides.whatsappTarget ?? process.env.WHATSAPP_TARGET ?? "",
      loginTimeoutMs: Number(process.env.WHATSAPP_LOGIN_TIMEOUT_MS || 120000),
    },
    webhook: {
      url: overrides.webhookUrl ?? process.env.WEBHOOK_URL ?? "",
      headers: {
        "Content-Type": "application/json",
        ...parseHeaders(process.env.WEBHOOK_HEADERS),
        ...(overrides.webhookHeaders || {}),
      },
      timeoutMs: Number(process.env.WEBHOOK_TIMEOUT_MS || 15000),
      includeImagesBase64:
        overrides.includeImagesBase64 ?? (process.env.WEBHOOK_INCLUDE_IMAGES !== "0"),
    },
  };
}

module.exports = { getConfig };
