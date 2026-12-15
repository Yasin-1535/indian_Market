const fs = require("fs");
const path = require("path");
const { getConfig } = require("./config");
const { launchPersistentBrowser } = require("./browser");

/**
 * Wait until all three Shadow DOM sections (#smart-host, #sector-host, #lab-host)
 * and the top Live Prices bar (#top) have populated real data.
 */
async function waitForDashboardData(page, timeoutMs) {
  await page.waitForFunction(() => {
    const boot = document.querySelector("#boot");
    if (boot) return false;

    const srcTxt = document.querySelector("#srctxt")?.textContent?.trim() || "";
    const hasSrcMode = Boolean(
      document.querySelector("#ch-free.on") || document.querySelector("#ch-api.on")
    );
    if (!hasSrcMode || !srcTxt || srcTxt === "Free data") return false;

    const smartRoot = document.querySelector("#smart-host")?.shadowRoot;
    if (!smartRoot) return false;
    const liveBadge = smartRoot.querySelector("#live")?.textContent?.trim() || "";
    if (!liveBadge || /loading the tape|server not reachable/i.test(liveBadge)) return false;
    const bullTiles = smartRoot.querySelectorAll("#hbull .tile[data-s]").length;
    const bearTiles = smartRoot.querySelectorAll("#hbear .tile[data-s]").length;
    const idxPrices = [...smartRoot.querySelectorAll("#cards .icard .px")].filter(
      (el) => el.textContent.trim().length > 0
    ).length;
    if (bullTiles === 0 || bearTiles === 0 || idxPrices < 2) return false;

    const sectorRoot = document.querySelector("#sector-host")?.shadowRoot;
    if (!sectorRoot) return false;
    const bubbles = sectorRoot.querySelectorAll("#hsvg #bubs .bub").length;
    const sideRows = sectorRoot.querySelectorAll("#side .row").length;
    if (bubbles === 0 || sideRows === 0) return false;

    const labRoot = document.querySelector("#lab-host")?.shadowRoot;
    if (!labRoot) return false;
    const mktFilter = labRoot.querySelector("#swmk .mk");
    const hasForm = labRoot.querySelectorAll("#form .row, #form .empty").length > 0;
    const hasTrig = labRoot.querySelectorAll("#trig .row, #trig .empty").length > 0;
    if (!mktFilter || !hasForm || !hasTrig) return false;

    return true;
  }, { timeout: timeoutMs, polling: 400 });

  // Allow canvas glide (650ms) and SVG transitions to settle before capturing screenshots.
  await page.waitForTimeout(1200);
}

/**
 * Extract structured market metrics from the rendered Market Lab DOM (piercing open shadow roots).
 */
async function extractMarketData(page) {
  return page.evaluate(() => {
    const clean = (s) => String(s || "").replace(/\s+/g, " ").trim();

    const chApiOn = Boolean(document.querySelector("#ch-api.on"));
    const srcText = clean(document.querySelector("#srctxt")?.textContent);
    const dotLive = Boolean(document.querySelector("#srcdot.on"));

    const smartRoot = document.querySelector("#smart-host")?.shadowRoot;
    const sectorRoot = document.querySelector("#sector-host")?.shadowRoot;
    const labRoot = document.querySelector("#lab-host")?.shadowRoot;

    const parseTile = (tile) => {
      const rankText = clean(tile.querySelector(".rk")?.textContent);
      const rank = parseInt(rankText, 10) || 999;
      const sym = clean(tile.dataset.s || tile.querySelector(".lab b")?.textContent);
      const pctEl = tile.querySelector(".lab > span.up:not(.stars), .lab > span.down:not(.stars)");
      const pct = clean(pctEl?.textContent);
      const ltpRaw = clean(tile.querySelector(".px")?.textContent) || clean(tile.dataset.v);
      const tag = clean(tile.querySelector(".lab .tag")?.textContent);
      const structBold = clean(tile.querySelector(".det b")?.textContent);
      return {
        rank,
        sym,
        pct,
        ltp: ltpRaw,
        structure: tag || structBold || null,
      };
    };

    const topBullish = [...(smartRoot?.querySelectorAll("#hbull .tile[data-s]") || [])]
      .map(parseTile)
      .sort((a, b) => a.rank - b.rank)
      .slice(0, 5);

    const topBearish = [...(smartRoot?.querySelectorAll("#hbear .tile[data-s]") || [])]
      .map(parseTile)
      .sort((a, b) => a.rank - b.rank)
      .slice(0, 5);

    const indices = [...(smartRoot?.querySelectorAll("#cards .icard") || [])]
      .map((card) => ({
        name: clean(card.querySelector(".lab b")?.textContent),
        pct: clean(card.querySelector(".lab span.up, .lab span.down")?.textContent),
        ltp: clean(card.querySelector(".px")?.textContent).replace(/\s*◂$/, ""),
        lateNotice: clean(card.querySelector(".lab .muted")?.textContent) || null,
      }))
      .filter((x) => x.name);

    // Sector Map extraction: sectors rendered above #side .niftysep are beating NIFTY
    const side = sectorRoot?.querySelector("#side");
    const niftySep = side?.querySelector(".niftysep");
    const niftyPct = clean(niftySep?.querySelector("span:last-child")?.textContent);
    const activeRange = clean(sectorRoot?.querySelector("#ranges button.on")?.textContent) || "Today";

    const leadingSectors = [];
    const allSectors = [];
    if (side) {
      let seenNiftyLine = false;
      for (const child of side.children) {
        if (child.classList.contains("niftysep")) {
          seenNiftyLine = true;
          continue;
        }
        if (child.classList.contains("row")) {
          const spans = child.querySelectorAll("span");
          const rank = parseInt(clean(spans[0]?.textContent), 10) || allSectors.length + 1;
          const name = clean(spans[1]?.textContent);
          const pctText = clean(child.querySelector("span.mono")?.textContent);
          const item = { rank, name, pct: pctText };
          allSectors.push(item);
          if (niftySep && !seenNiftyLine) {
            leadingSectors.push(item);
          }
        }
      }
    }

    // Swing Lab extraction
    const mkEl = labRoot?.querySelector("#swmk .mk");
    const marketFilter = {
      allowed: Boolean(mkEl?.classList.contains("on")),
      text: clean(mkEl?.textContent),
    };
    const scanTimestamp = clean(labRoot?.querySelector("#radt")?.textContent).replace(/^·\s*/, "");
    const formingCountText = clean(labRoot?.querySelector("#nform")?.textContent);
    const triggeredCountText = clean(labRoot?.querySelector("#ntrig")?.textContent);

    const trigRows = [...(labRoot?.querySelectorAll("#trig .row[data-s]") || [])].map((row) => ({
      sym: clean(row.dataset.s),
      pill: clean(row.querySelector(".pill")?.textContent),
      rightText: clean(row.querySelector(".r")?.textContent),
      meta: clean(row.querySelector(".m")?.textContent),
    }));

    const triggeredSignals = trigRows.filter((r) => r.pill === "TRIGGERED");
    const openPositions = trigRows.filter((r) => r.pill === "OPEN").slice(0, 5);
    const readySetups = [...(labRoot?.querySelectorAll("#form .row[data-s]") || [])]
      .slice(0, 5)
      .map((row) => ({
        sym: clean(row.dataset.s),
        triggerText: clean(row.querySelector(".r")?.textContent),
        meta: clean(row.querySelector(".m")?.textContent),
      }));

    return {
      capturedAtIst: new Date().toLocaleString("en-IN", {
        timeZone: "Asia/Kolkata",
        dateStyle: "medium",
        timeStyle: "medium",
      }),
      liveMode: {
        mode: chApiOn ? "angel" : "free",
        isRealtimeStream: chApiOn && dotLive,
        statusText: srcText,
      },
      smartMoney: {
        clockText: clean(smartRoot?.querySelector("#live")?.textContent),
        bullishCount: parseInt(clean(smartRoot?.querySelector("#nb")?.textContent), 10) || 0,
        bearishCount: parseInt(clean(smartRoot?.querySelector("#nr")?.textContent), 10) || 0,
        leadingSector: clean(smartRoot?.querySelector("#leadl")?.textContent),
        laggingSector: clean(smartRoot?.querySelector("#lagl")?.textContent),
        indices,
        topBullish,
        topBearish,
      },
      sectorMap: {
        range: activeRange,
        niftyPct,
        leadingSectors: leadingSectors.length ? leadingSectors : allSectors.slice(0, 5),
        beatingNiftyCount: leadingSectors.length,
        totalSectors: allSectors.length,
      },
      swingLab: {
        marketFilter,
        scanTimestamp,
        formingCount: parseInt(formingCountText, 10) || 0,
        triggeredSummary: triggeredCountText,
        triggeredSignals,
        openPositions,
        readySetups,
      },
    };
  });
}

function formatMarketSummary(data) {
  const sm = data.smartMoney;
  const sec = data.sectorMap;
  const sw = data.swingLab;
  const modeLabel = data.liveMode.isRealtimeStream
    ? "Angel One SmartAPI (Real-Time)"
    : data.liveMode.statusText || "Free Public Data";

  const lines = [];
  lines.push(`*NSE Market Lab Snapshot* (${data.capturedAtIst} IST)`);
  lines.push(`Source: ${modeLabel} | Status: ${sm.clockText}`);

  if (sm.indices.length) {
    lines.push(
      `Indices: ${sm.indices
        .map((i) => `${i.name.replace(" INDEX", "")} ${i.ltp} (${i.pct}${i.lateNotice ? " " + i.lateNotice : ""})`)
        .join(" | ")}`
    );
  }
  lines.push(`Breadth (F&O): ${sm.bullishCount} Bullish / ${sm.bearishCount} Bearish`);

  lines.push("");
  lines.push("*Top 5 Bullish F&O Movers*");
  sm.topBullish.forEach((s) => {
    lines.push(`#${String(s.rank).padStart(2, "0")} ${s.sym}: ${s.pct} (₹${s.ltp}${s.structure ? ` · ${s.structure}` : ""})`);
  });

  lines.push("");
  lines.push("*Top 5 Bearish F&O Movers*");
  sm.topBearish.forEach((s) => {
    lines.push(`#${String(s.rank).padStart(2, "0")} ${s.sym}: ${s.pct} (₹${s.ltp}${s.structure ? ` · ${s.structure}` : ""})`);
  });

  lines.push("");
  lines.push(`*Leading Sectors vs NIFTY (${sec.range}: ${sec.niftyPct || "–"})*`);
  if (sec.beatingNiftyCount > 0) {
    sec.leadingSectors.slice(0, 6).forEach((s) => {
      lines.push(`#${s.rank} ${s.name}: ${s.pct}`);
    });
  } else {
    lines.push(`No sector ahead of NIFTY; top relative: ${sec.leadingSectors.slice(0, 3).map((s) => `${s.name} (${s.pct})`).join(", ")}`);
  }

  lines.push("");
  lines.push(`*Swing Lab Radar* (${sw.marketFilter.allowed ? "Market Filter ON" : "Market Filter OFF"})`);
  if (sw.triggeredSignals.length) {
    lines.push("Newly Triggered Signals:");
    sw.triggeredSignals.slice(0, 5).forEach((t) => {
      lines.push(`• ${t.sym} (${t.rightText}) — ${t.meta}`);
    });
  } else {
    lines.push(`Newly Triggered Signals: None (${sw.triggeredSummary || "0 triggered"})`);
  }

  if (sw.readySetups.length) {
    lines.push(`Top Ready VCP Setups (${sw.formingCount} forming):`);
    sw.readySetups.slice(0, 5).forEach((r) => {
      lines.push(`• ${r.sym} (${r.triggerText}) — ${r.meta}`);
    });
  }

  return lines.join("\n");
}

async function captureScreenshots(page, outputDir) {
  fs.mkdirSync(outputDir, { recursive: true });
  const smartPath = path.join(outputDir, "smart_money.png");
  const sectorPath = path.join(outputDir, "sector_map.png");

  const prevState = await page.evaluate(() => {
    const top = document.querySelector("#top");
    const fab = document.querySelector("#theme");
    const state = {
      topPos: top ? top.style.position : "",
      fabVis: fab ? fab.style.visibility : "",
    };
    if (fab) fab.style.visibility = "hidden";
    return state;
  });

  // 1) Smart Money view: top bar + Smart Money waterfall & tiles (clear hover first)
  await page.mouse.move(0, 0);
  await page.evaluate(() => {
    window.scrollTo(0, 0);
    const stage = document.querySelector("#smart-host")?.shadowRoot?.querySelector("#stage");
    if (stage) stage.dispatchEvent(new MouseEvent("mouseleave", { bubbles: true }));
  });
  await page.waitForTimeout(350);
  const smartRect = await page.evaluate(() => {
    const top = document.querySelector("#top")?.getBoundingClientRect();
    const smart = document.querySelector("#smart-host")?.getBoundingClientRect();
    if (!smart) return null;
    const y = top ? Math.max(0, top.top + window.scrollY) : Math.max(0, smart.top + window.scrollY);
    const bottom = smart.bottom + window.scrollY;
    return {
      x: 0,
      y,
      width: Math.max(1, Math.round(document.documentElement.clientWidth)),
      height: Math.max(1, Math.round(bottom - y)),
    };
  });
  if (smartRect) {
    await page.screenshot({ path: smartPath, clip: smartRect });
  } else {
    await page.locator("#smart-host").screenshot({ path: smartPath });
  }

  // 2) Sector Map view: unstick #top so the Sector Map header is never covered
  await page.evaluate(() => {
    const top = document.querySelector("#top");
    if (top) top.style.position = "static";
  });
  const sectorHost = page.locator("#sector-host");
  await sectorHost.scrollIntoViewIfNeeded();
  await page.waitForTimeout(450);
  await sectorHost.screenshot({ path: sectorPath });

  await page.evaluate(
    ({ topPos, fabVis }) => {
      const top = document.querySelector("#top");
      const fab = document.querySelector("#theme");
      if (top) top.style.position = topPos;
      if (fab) fab.style.visibility = fabVis;
    },
    prevState
  );

  return { smartPath, sectorPath };
}

/**
 * Open Market Lab in persistent Google Chromium, wait for live tiles,
 * capture high-resolution screenshots, and return structured metrics + summary text.
 * If an existing Playwright BrowserContext is supplied, it will be reused (and left open).
 */
async function captureAndFormat(options = {}) {
  const cfg = getConfig(options);
  const ownContext = !options.context;
  const context = options.context || (await launchPersistentBrowser(cfg));

  const pageErrors = [];
  const consoleErrors = [];
  const failedRequests = [];
  let page = null;

  try {
    page = context.pages().find((p) => p.url().startsWith(cfg.dashboardUrl)) || (await context.newPage());
    page.on("pageerror", (err) => pageErrors.push(err.message));
    page.on("console", (msg) => {
      if (msg.type() === "error") consoleErrors.push(msg.text());
    });
    page.on("response", (res) => {
      if (res.status() >= 400) {
        failedRequests.push({ url: res.url(), status: res.status() });
      }
    });

    await page.goto(cfg.dashboardUrl, { waitUntil: "domcontentloaded", timeout: cfg.timeoutMs });
    await waitForDashboardData(page, cfg.timeoutMs);

    const data = await extractMarketData(page);
    const screenshots = await captureScreenshots(page, cfg.outputDir);
    const summaryText = formatMarketSummary(data);

    const summaryJsonPath = path.join(cfg.outputDir, "latest_snapshot.json");
    const summaryTxtPath = path.join(cfg.outputDir, "latest_summary.txt");
    fs.writeFileSync(
      summaryJsonPath,
      JSON.stringify({ data, screenshots, consoleErrors, pageErrors, failedRequests }, null, 2)
    );
    fs.writeFileSync(summaryTxtPath, summaryText, "utf8");

    return {
      browserDriver: context._launchDriver || "unknown",
      data,
      summaryText,
      screenshots,
      artifacts: { summaryJsonPath, summaryTxtPath },
      diagnostics: { consoleErrors, pageErrors, failedRequests },
    };
  } finally {
    if (ownContext) {
      await context.close();
    } else if (page && options.closePage) {
      await page.close().catch(() => {});
    }
  }
}

if (require.main === module) {
  const args = process.argv.slice(2);
  const headless = args.includes("--headless") ? true : args.includes("--headed") ? false : undefined;
  const urlArg = args.find((a) => a.startsWith("--url="));
  const outArg = args.find((a) => a.startsWith("--out="));

  captureAndFormat({
    headless,
    dashboardUrl: urlArg ? urlArg.slice(6) : undefined,
    outputDir: outArg ? outArg.slice(6) : undefined,
  })
    .then((res) => {
      console.log(`Browser: ${res.browserDriver}`);
      console.log(`Screenshots: ${res.screenshots.smartPath}, ${res.screenshots.sectorPath}`);
      if (res.diagnostics.consoleErrors.length || res.diagnostics.pageErrors.length) {
        console.warn("Page diagnostics:", res.diagnostics);
      }
      console.log("\n--- FORMATTED MARKET SUMMARY ---\n");
      console.log(res.summaryText);
    })
    .catch((err) => {
      console.error("capture_and_format failed:", err);
      process.exit(1);
    });
}

module.exports = {
  captureAndFormat,
  extractMarketData,
  formatMarketSummary,
  waitForDashboardData,
};
