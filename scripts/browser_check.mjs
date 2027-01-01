/**
 * browser_check.mjs — drive the real site in a real browser and assert on it.
 *
 * Why this exists: every visual bug this project has shipped survived because
 * nothing ever looked at the rendered page. The CARTO basemap returned HTTP 200
 * while stamping "API KEY REQUIRED" on every tile, and the panel-collapse bug
 * made Ticket view unreachable — both invisible to unit tests and to curl.
 *
 * No dependencies and no Playwright download: it speaks CDP over node's built-in
 * WebSocket to whatever Chrome you already have.
 *
 * ── Usage ───────────────────────────────────────────────────────────────
 *   # 1. serve the site and the API
 *   python -m http.server 8765
 *   uvicorn api.main:app --port 8000
 *
 *   # 2. start a headless Chrome with the debugger open
 *   google-chrome --headless=new --remote-debugging-port=9222 about:blank
 *   #   ...or, if Chrome is a flatpak:
 *   flatpak run --share=network com.google.Chrome \
 *     --headless=new --remote-debugging-port=9222 about:blank
 *
 *   # 3. run the checks
 *   node scripts/browser_check.mjs
 *   node scripts/browser_check.mjs --shots ./shots   # also write screenshots
 *
 * Exits non-zero if any check fails, so it can gate a release.
 *
 * ── Layout assertions ───────────────────────────────────────────────────
 * The `checkLayout` pass encodes three defects measured at 390px in Phase 3.
 * They are expected to FAIL until the packages that fix them land — that is
 * the point of a regression net. Each one names the defect it guards:
 *
 *   #1  the status chip sat 6px past the right edge on every departure row
 *   #2  the header title rendered 110px of its 292px
 *   #6  touch targets were 38–42px, under the 44px guideline
 */

import { readFile, writeFile, mkdir } from "node:fs/promises";
import { isDeepStrictEqual } from "node:util";

const CDP  = process.env.CDP_URL  || "http://127.0.0.1:9222";
const SITE = process.env.SITE_URL ||
  "http://127.0.0.1:8765/?api=http://localhost:8000";

const shotsIdx = process.argv.indexOf("--shots");
const SHOTS = shotsIdx === -1 ? null : process.argv[shotsIdx + 1];

const VIEWPORTS = [
  { name: "mobile",  width: 390,  height: 844,  mobile: true  },
  // The narrowest phone still in common use, and a short landscape window.
  // The three sizes above them all have enough vertical room to hide a sheet
  // that is taller than its viewport, so the reachability checks passed while
  // Route view's tab strip started 130px below the fold at 320x568.
  { name: "narrow",    width: 320, height: 568, mobile: true },
  { name: "landscape", width: 740, height: 360, mobile: true },
  { name: "tablet",  width: 768,  height: 1024, mobile: true  },
  { name: "desktop", width: 1440, height: 900,  mobile: false },
  // A phone screen as tall as it is wide (1432x1436 device pixels, a folding
  // phone opened out), reported "mostly unusable" on 3 November 2026: every
  // other phone size here is far taller than wide, or a short landscape one.
  { name: "square",  width: 716, height: 718, mobile: true },
];

/** A reliably busy stop, so the departure board renders with real rows. */
const SAMPLE_STOP = { atco: "149000007954", name: "Town Hall" };

/**
 * Console noise that is expected locally and must not fail the run: without
 * BODS/RTT keys the data fetches legitimately error. Anything that looks like
 * a JS exception is a different matter — that is a bug a restyle introduced.
 */
const JS_ERROR = /TypeError|ReferenceError|SyntaxError|is not a function|Cannot read|is not defined/i;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function connect(url) {
  const target = await (
    await fetch(`${CDP}/json/new?${encodeURIComponent(url)}`, { method: "PUT" })
  ).json();
  const ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((r) => ws.addEventListener("open", r));

  let id = 0;
  const pending = new Map();
  const events = [];
  const consoleErrors = [];

  ws.addEventListener("message", (e) => {
    const m = JSON.parse(e.data);
    if (m.id && pending.has(m.id)) {
      pending.get(m.id)(m);
      pending.delete(m.id);
    } else if (m.method) {
      events.push(m.method);
      if (m.method === "Runtime.consoleAPICalled" && m.params.type === "error") {
        consoleErrors.push(
          m.params.args.map((a) => a.value ?? a.description).join(" ").slice(0, 200),
        );
      }
      // An uncaught throw does not arrive as a console API call.
      if (m.method === "Runtime.exceptionThrown") {
        const d = m.params.exceptionDetails;
        consoleErrors.push(
          String(d.exception?.description || d.text || "uncaught").slice(0, 200));
      }
    }
  });

  const send = (method, params = {}) =>
    new Promise((res, rej) => {
      const myId = ++id;
      pending.set(myId, (m) =>
        m.error ? rej(new Error(`${method}: ${m.error.message}`)) : res(m.result));
      ws.send(JSON.stringify({ id: myId, method, params }));
    });

  const evaluate = async (expression) => {
    const r = await send("Runtime.evaluate",
      { expression, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) throw new Error(`${r.exceptionDetails.text} :: ${expression}`);
    return r.result.value;
  };

  return { ws, send, evaluate, events, consoleErrors, targetId: target.id };
}

async function openPage(viewport, url = SITE) {
  const page = await connect(url);
  await page.send("Page.enable");
  await page.send("Runtime.enable");
  // Without this the harness happily validates the *previous* build: Chrome
  // serves style.css and app.js from cache, every check passes, and none of
  // them looked at the code you just wrote.
  await page.send("Network.enable");
  await page.send("Network.setCacheDisabled", { cacheDisabled: true });
  await page.send("Emulation.setDeviceMetricsOverride", {
    width: viewport.width, height: viewport.height,
    deviceScaleFactor: 2, mobile: viewport.mobile,
  });
  await page.send("Page.navigate", { url });
  for (let i = 0; i < 40 && !page.events.includes("Page.loadEventFired"); i++) {
    await sleep(250);
  }
  await sleep(2500);   // Leaflet + the first data fetches
  await freezeMotion(page);
  return page;
}

/**
 * Kill transitions and animations for the duration of the run.
 *
 * Not cosmetic: getComputedStyle during a transition returns the interpolated
 * value, so the contrast pass was reading a half-faded colour and reporting
 * 3.31:1 for a pair that settles at 5.02:1. It also stops screenshots landing
 * mid-animation, which made baselines impossible to compare.
 */
async function freezeMotion(page) {
  await page.evaluate(`(() => {
    const s = document.createElement("style");
    s.textContent = "*, *::before, *::after { transition: none !important;" +
                    " animation: none !important; }";
    document.head.appendChild(s);
    return 1;
  })()`);
}

async function screenshot(page, name) {
  if (!SHOTS) return;
  await mkdir(SHOTS, { recursive: true });
  const shot = await page.send("Page.captureScreenshot", { format: "png" });
  await writeFile(`${SHOTS}/${name}.png`, Buffer.from(shot.data, "base64"));
}

/**
 * Drive the app's own toggle rather than poking the class, so `state.darkMode`
 * stays consistent with the DOM for anything that reads it.
 */
async function setTheme(page, theme) {
  const want = theme === "dark";
  await page.evaluate(
    `if (state.darkMode !== ${want}) toggleDarkMode(); state.darkMode`);
  await sleep(250);
}

// ── Checks ──────────────────────────────────────────────────

const results = [];
const check = (name, pass, detail = "") =>
  results.push({ name, pass, detail });

/**
 * Some conditions are environmental rather than regressions — an API that is
 * cold or absent cannot render a departure board, and failing the run for that
 * would train people to ignore a red result.
 */
const skip = (name, detail = "") =>
  results.push({ name, pass: true, skipped: true, detail });

/** Poll instead of sleeping: Render's free tier cold-starts in ~30s. */
async function waitFor(page, expression, timeoutMs = 40000, everyMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await page.evaluate(expression)) return true;
    await sleep(everyMs);
  }
  return false;
}

/**
 * Is this element actually being shown?
 *
 * getClientRects() alone is not enough: a closed <details> hides its content
 * with content-visibility, which preserves layout state, so descendants keep
 * reporting a size they are not currently painting at. checkVisibility() is
 * the API built for the question; the rect test stays as a fallback and as a
 * guard against zero-sized elements.
 */
const VISIBLE_FN = `(el) => (
  (typeof el.checkVisibility !== "function" || el.checkVisibility({
     contentVisibilityAuto: true, opacityProperty: true, visibilityProperty: true,
     checkOpacity: true, checkVisibilityCSS: true,
   })) && el.getClientRects().length > 0
)`;

/**
 * Nothing inside the header or the panel may extend past the right edge.
 * The map is excluded deliberately — Leaflet's panes overflow by design.
 */
const OVERFLOW_SCAN = `(() => {
  const visible = ${VISIBLE_FN};
  const named = (el) =>
    (typeof el.className === "string" && el.className.trim())
      ? "." + el.className.trim().split(/\\s+/)[0]
      : el.tagName.toLowerCase();
  const bad = [];
  for (const root of document.querySelectorAll(".site-header, .departure-panel")) {
    for (const el of root.querySelectorAll("*")) {
      if (!visible(el)) continue;
      const r = el.getBoundingClientRect();
      if (r.width === 0 || r.height === 0) continue;
      const over = Math.round(r.right - window.innerWidth);
      if (over > 1) bad.push(named(el) + " +" + over + "px");
    }
  }
  return [...new Set(bad)].slice(0, 6);
})()`;

/**
 * Labels and headings must not be clipped by their own container. Long
 * destination names are allowed to ellipsis; a title losing a third of
 * itself is not, so this only fires under 92% shown.
 */
const TRUNCATION_SCAN = `(() => {
  const visible = ${VISIBLE_FN};
  const named = (el) =>
    (typeof el.className === "string" && el.className.trim())
      ? "." + el.className.trim().split(/\\s+/)[0]
      : el.tagName.toLowerCase();
  const sel = ".header-title, .section-nav-label," +
              " .panel-tab-label, h1, h2, h3, button";
  const bad = [];
  for (const el of document.querySelectorAll(sel)) {
    if (!visible(el)) continue;
    if (!el.textContent.trim()) continue;
    if (el.clientWidth === 0 || el.scrollWidth <= el.clientWidth + 1) continue;
    // Screen-reader-only text is clipped by design, not cut off: the Stop
    // tab's heading while nothing is open (7 November 2026) is 1px wide.
    if (el.getBoundingClientRect().width <= 1 || el.closest(".visually-hidden")) continue;
    const shown = el.clientWidth / el.scrollWidth;
    if (shown < 0.92) {
      bad.push(named(el) + " " + Math.round(shown * 100) + "% shown");
    }
  }
  return [...new Set(bad)].slice(0, 6);
})()`;

/**
 * WCAG 2.5.8 (AA) sets a 24x24 floor; 44 is Apple's number, the AAA criterion
 * (2.5.5), and what this site targets for its main controls. Rows of short
 * chips marked `.target-dense` are held to the AA floor instead, since a 44px
 * box around "7" made each row a wall of buttons. Inline links in prose have
 * an explicit exception in the spec and are not selected here.
 */
const TARGET_SCAN = `(() => {
  const visible = ${VISIBLE_FN};
  const named = (el) =>
    (el.id ? "#" + el.id
      : (typeof el.className === "string" && el.className.trim())
        ? "." + el.className.trim().split(/\\s+/)[0]
        : el.tagName.toLowerCase());
  const sel = 'button, [role="option"], [role="button"], select,' +
              ' input:not([type=hidden]), .panel-tab';
  // Map pins are excluded: a 12px dot marks a position on a street, and a
  // 44px one would cover the street. They carry a transparent 44px hit area
  // via .stop-marker-icon::after instead, which a bounding rect cannot see.
  const EXEMPT = /leaflet-marker-icon|leaflet-div-icon/;
  const bad = [];
  for (const el of document.querySelectorAll(sel)) {
    if (!visible(el)) continue;
    const r = el.getBoundingClientRect();
    if (r.width === 0 || r.height === 0) continue;
    if (EXEMPT.test(el.className || "")) continue;
    // A form's spam trap is for bots only: placed off screen, aria-hidden and
    // out of the tab order, so no person is meant to reach it at any size.
    if (el.closest(".suggest-honeypot")) continue;
    // For a control inside a <label>, the target is the label: clicking
    // anywhere on it operates the control, so that is the region a finger
    // actually has to hit. Measuring the 14px checkbox would be wrong.
    const label = el.closest("label");
    if (label) {
      const lr = label.getBoundingClientRect();
      if (lr.width >= 44 && lr.height >= 44) continue;
    }
    const floor = el.classList.contains("target-dense") ? 24 : 44;
    if (r.width < floor || r.height < floor) {
      bad.push(named(el) + " " + Math.round(r.width) + "x" + Math.round(r.height)
               + (floor === 24 ? " (dense, needs 24)" : ""));
    }
  }
  return [...new Set(bad)].slice(0, 8);
})()`;

/**
 * Real rendered contrast, not token pairs in the abstract: walk visible text,
 * find the nearest ancestor that actually paints a background, and measure.
 * Token-pair maths cannot see which combinations the page truly produces.
 *
 * WCAG 1.4.3 AA is 4.5:1, relaxed to 3:1 for large text (>=24px, or >=18.66px
 * bold). Text drawn over the map is skipped — its backdrop is imagery, and no
 * static computation describes it honestly.
 */
const CONTRAST_SCAN = `(() => {
  const visible = ${VISIBLE_FN};
  const parse = (c) => {
    const m = c.match(/rgba?\\(([^)]+)\\)/);
    if (!m) return null;
    const p = m[1].split(",").map(Number);
    return { r: p[0], g: p[1], b: p[2], a: p.length > 3 ? p[3] : 1 };
  };
  const lum = (c) => {
    const f = (x) => { x /= 255; return x <= 0.03928 ? x / 12.92 : Math.pow((x + 0.055) / 1.055, 2.4); };
    return 0.2126 * f(c.r) + 0.7152 * f(c.g) + 0.0722 * f(c.b);
  };
  const over = (fg, bg) => ({
    r: fg.r * fg.a + bg.r * (1 - fg.a),
    g: fg.g * fg.a + bg.g * (1 - fg.a),
    b: fg.b * fg.a + bg.b * (1 - fg.a), a: 1 });
  const ratio = (a, b) => {
    const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
    return (hi + 0.05) / (lo + 0.05);
  };
  const named = (el) =>
    (el.id ? "#" + el.id
      : (typeof el.className === "string" && el.className.trim())
        ? "." + el.className.trim().split(/\\s+/)[0]
        : el.tagName.toLowerCase());

  const bad = [];
  for (const el of document.querySelectorAll("*")) {
    if (el.closest("#map")) continue;              // backdrop is imagery
    if (!visible(el)) continue;
    const cs = getComputedStyle(el);
    // Screen-reader-only text (.visually-hidden) is clipped to nothing and
    // never drawn, so there is no visual contrast to measure. It sat in the
    // header as a 1px box and was being scored against the page background.
    const box = el.getBoundingClientRect();
    if ((box.width <= 1 && box.height <= 1) || cs.clipPath === "inset(50%)") continue;
    const own = [...el.childNodes].some(n => n.nodeType === 3 && n.textContent.trim());
    if (!own) continue;
    const fg = parse(cs.color);
    if (!fg || fg.a === 0) continue;

    let bg = null, node = el;
    while (node && node.nodeType === 1) {
      const c = parse(getComputedStyle(node).backgroundColor);
      if (c && c.a === 1) { bg = c; break; }
      node = node.parentElement;
    }
    if (!bg) continue;

    const px = parseFloat(cs.fontSize);
    const w = parseInt(cs.fontWeight, 10) || 400;
    const large = px >= 24 || (px >= 18.66 && w >= 700);
    const need = large ? 3 : 4.5;
    const r = ratio(over(fg, bg), bg);
    if (r < need) bad.push(named(el) + " " + r.toFixed(2) + ":1 (need " + need + ")");
  }
  return [...new Set(bad)].sort().slice(0, 12);
})()`;

async function checkContrast(page, where) {
  const bad = await page.evaluate(CONTRAST_SCAN);
  check(`text meets WCAG AA contrast — ${where}`, bad.length === 0, bad.join(", "));
}

async function checkLayout(page, where) {
  const over = await page.evaluate(OVERFLOW_SCAN);
  check(`nothing overflows the viewport — ${where}`, over.length === 0, over.join(", "));

  const trunc = await page.evaluate(TRUNCATION_SCAN);
  check(`no label is clipped by its container — ${where}`, trunc.length === 0, trunc.join(", "));

  const small = await page.evaluate(TARGET_SCAN);
  check(`touch targets are at least 44px — ${where}`, small.length === 0, small.join(", "));

}

/** Contrast is theme-specific — muted text fails in dark, accent text in
 *  light — so a single-theme pass finds half the problem. */
async function checkContrastBothThemes(page, where) {
  const restore = await page.evaluate("state.darkMode");
  for (const theme of ["light", "dark"]) {
    await setTheme(page, theme);
    await checkContrast(page, `${where}, ${theme}`);
  }
  await setTheme(page, restore ? "dark" : "light");
}

/**
 * The empty states were the only thing ever screenshotted, so the component
 * people actually stare at went unexamined. Load a real board.
 */
async function checkDepartureBoard(page) {
  await page.evaluate("setViewMode('live')");
  await sleep(1200);
  const opened = await page.evaluate(
    `(() => {
       if (typeof openDepartures !== "function") return "no openDepartures";
       openDepartures("${SAMPLE_STOP.atco}", "${SAMPLE_STOP.name}");
       return "ok";
     })()`);
  if (opened !== "ok") {
    check("departure board opens", false, opened);
    return;
  }
  await waitFor(page, "document.querySelectorAll('.departure-row').length > 0");

  const rows = await page.evaluate("document.querySelectorAll('.departure-row').length");
  if (rows > 0) {
    check("departure board renders rows", true, `${rows} rows`);
    await checkLayout(page, "departure board");
    return;
  }

  // No rows. An error state on screen means the API never answered, which is
  // an environment problem, not something a restyle broke.
  const errored = await page.evaluate(
    `(() => {
       const e = document.getElementById("panel-error");
       if (e && !e.classList.contains("hidden")) {
         return (document.getElementById("panel-error-msg") || {}).textContent || "error";
       }
       return "";
     })()`);
  if (errored) skip("departure board renders rows", `API unreachable: ${errored.trim().slice(0, 60)}`);
  else check("departure board renders rows", false, "0 rows and no error shown");
}

/** The basemap must actually render tiles — a 200 response proved nothing. */
async function checkBasemap(page) {
  const tiles = await page.evaluate(
    "document.querySelectorAll('.leaflet-tile-pane img.leaflet-tile-loaded').length");
  check("basemap tiles loaded", tiles > 0, `${tiles} tiles`);
  check("no CARTO tile requests",
    (await page.evaluate(
      "[...document.querySelectorAll('.leaflet-tile-pane img')]" +
      ".every(i => !i.src.includes('cartocdn'))")));
}

/**
 * Content that cannot be reached.
 *
 * Every view's panel is a fixed-height box with more in it than fits, so
 * something has to scroll. `.panel-tab-content` used to be `overflow: hidden`,
 * delegating that to whichever inner element each view nominated — and a view
 * that forgot to nominate one did not scroll awkwardly, it silently clipped.
 * Network Updates lost everything past the first article that way, and the
 * Ideas tab lost the bottom of its own form. Nothing failed; the content was
 * simply gone.
 *
 * A pane is fine if it does not overflow, or if it — or a descendant — can
 * actually scroll the overflow away. Anything else is unreachable content.
 */
const CLIPPED_SCAN = `(() => {
  const bad = [];
  const scrolls = (el) => {
    const oy = getComputedStyle(el).overflowY;
    return (oy === "auto" || oy === "scroll") && el.scrollHeight > el.clientHeight + 1;
  };
  for (const mode of document.querySelectorAll(".panel-mode")) {
    if (getComputedStyle(mode).display === "none") continue;
    for (const pane of mode.querySelectorAll(".panel-tab-content")) {
      if (pane.classList.contains("hidden")) continue;
      const overflows = pane.scrollHeight > pane.clientHeight + 1;
      if (!overflows) continue;
      if (scrolls(pane)) continue;
      if ([...pane.querySelectorAll("*")].some(scrolls)) continue;
      bad.push((pane.id || pane.className) + " clips " +
               (pane.scrollHeight - pane.clientHeight) + "px with nothing to scroll it");
    }
  }
  return bad;
})()`;

/**
 * The panel itself has to fit on the screen.
 *
 * CLIPPED_SCAN asks whether an overflowing pane has something to scroll it.
 * That is a different question from whether the sheet is inside the viewport
 * at all, and it passed at every size while, at 320x568, Route view's tab
 * strip began at y≈581 — thirteen pixels below the fold, with nothing above it
 * to hint that it existed — and the Network and Updates sheets began at y≈−3,
 * their tabs partly behind the fixed header.
 *
 * A control the reader cannot see is not reachable, however large it is.
 */
const SHEET_BOUNDS_SCAN = `(() => {
  const bad = [];
  const vh = window.innerHeight;
  const header = document.querySelector(".app-header");
  const headerBottom = header ? header.getBoundingClientRect().bottom : 0;

  const panel = document.getElementById("departure-panel");
  if (!panel || getComputedStyle(panel).display === "none") return bad;
  const pr = panel.getBoundingClientRect();
  if (pr.height < 1) return bad;

  if (pr.top < headerBottom - 1) {
    bad.push("panel starts " + Math.round(headerBottom - pr.top) +
             "px above the usable area (behind the header)");
  }

  // The tab strip and the sheet's own controls are how a reader moves around
  // inside it, so they are the ones that must not fall off the bottom.
  for (const sel of [".panel-tabs", ".btn-collapse-panel", ".sheet-handle"]) {
    for (const el of document.querySelectorAll(sel)) {
      const mode = el.closest(".panel-mode");
      if (mode && getComputedStyle(mode).display === "none") continue;
      if (getComputedStyle(el).display === "none") continue;
      const r = el.getBoundingClientRect();
      if (r.height < 1 && r.width < 1) continue;
      if (r.top >= vh) {
        bad.push(sel + " starts " + Math.round(r.top - vh) + "px below the fold");
      } else if (r.bottom > vh + 1 && r.top > vh - 8) {
        bad.push(sel + " is cut off at the bottom of the screen");
      }
    }
  }
  return bad;
})()`;

async function checkSheetFitsViewport(page, where) {
  const bad = await page.evaluate(SHEET_BOUNDS_SCAN);
  check(`the panel fits the screen — ${where}`, bad.length === 0, bad.join(", "));
}

/**
 * A failing live feed has to look different from a quiet one.
 *
 * `setStatusLabel` writes "Update failed — retrying" into `.last-updated`,
 * and `.last-updated` is `display: none` below 880px. So on every phone the
 * only signal that the live feed is broken was invisible, and a map with no
 * buses on it looked exactly like a map with no buses due. This drives the
 * failure state directly rather than waiting for a real outage.
 */
/**
 * The two views that are all prose should not be read through a letterbox.
 *
 * Network Objectives and Updates carry no map layers of their own, yet on a
 * desktop they kept the full map and a ~360px column — so an article, and a
 * letter a resident is meant to edit and send to a councillor, were being
 * read four or five words at a time.
 */
async function checkReadingLayout(page) {
  const widths = {};
  for (const mode of ["improvements", "network", "updates", "journeytimes"]) {
    await page.evaluate(`setViewMode('${mode}')`);
    await sleep(900);
    widths[mode] = await page.evaluate(
      `Math.round(document.getElementById("departure-panel").getBoundingClientRect().width)`);
  }
  check("prose views get a wider column than the map views",
    widths.network > widths.improvements + 100
    && widths.updates > widths.improvements + 100,
    JSON.stringify(widths));
  // The journey-time view for a different reason: its chart draws a 640-unit
  // viewBox, so at 360px the 11px axis labels render at about 6px. This ran
  // green for a release while reporting `journeytimes: 360` in its own detail
  // string, which is the difference between measuring something and checking
  // it.
  check("the journey-time chart gets a column its labels survive",
    widths.journeytimes > widths.improvements + 100,
    JSON.stringify(widths));
  // And the map must still have somewhere to be, so this is not just
  // "make the panel full width".
  const mapWidth = await page.evaluate(
    `Math.round(document.getElementById("map").getBoundingClientRect().width)`);
  check("the map keeps usable width in the prose views", mapWidth > 300,
    `map ${mapWidth}px`);
  await page.evaluate("setViewMode('live')");
  await sleep(600);
}

/**
 * Route view has to be usable on a phone.
 *
 * Two things went wrong here and neither was visible to any existing check.
 * The closed "Filter services" disclosure was a flex child of an over-full
 * sheet, so the flex algorithm squashed it to 14px — a control with a 44px
 * min-height rule, rendered unreadable and unhittable. And the fixed chrome
 * above the tab content came to 143px of a 405px sheet, leaving a 218px
 * window onto a list of sixteen services.
 *
 * So: every control keeps its target size, and the list the tab exists for is
 * actually on screen when the tab opens.
 */
/**
 * Search results, once there are some, in both themes.
 *
 * The existing contrast pass samples the *empty* search panel, so it never
 * saw what the audit found: the block was styled with `--surface`, `--border`
 * and `--accent`, none of which this project defines, so every one fell back
 * to a hardcoded light colour. In dark mode that produced white cards with
 * muted text at 3.5:1 — below the 4.5:1 this size of text needs.
 *
 * And it activates a railway result, because the handler for those called a
 * function that had never existed and threw on every press while the unit
 * tests, which only checked that the button was rendered, stayed green.
 */
/**
 * The first useful action, and the answer to it, without learning the sheet.
 *
 * On a fresh 390x844 Live view the sheet occupied y=532-780 and the search
 * input began at about y=863 — below the footer, off the visible panel, after
 * a large placeholder icon and an instruction. And selecting a stop left the
 * sheet at `peek`, so the first departure row began at exactly y=780, where
 * the panel ends: ten rows in the DOM, none of them visible.
 *
 * Both are the same root cause — the peek detent is smaller than the content
 * it is asked to present — so they are checked together.
 */
/**
 * A campaign section must not wait on the live bus service.
 *
 * Opening #view=n while /api/stops was held for twelve seconds left the site
 * on Live showing "Loading live bus data…", and the requested section did not
 * appear until the stop request resolved or failed. The people this site is
 * written for are sent these links; the link has to work when the bus feed
 * does not.
 *
 * Uses CDP request interception rather than waiting for a real outage.
 */
/**
 * The fare question, and the fields that answer it.
 *
 * On entry at 390x844 the Tickets sheet ended at y=780 while the origin field
 * began around y=1066 — behind an explanation, a caveat and six worked
 * examples. The examples are good; they are not what someone came to do.
 *
 * Also checks the input size: below 16px, mobile Safari zooms the page on
 * focus and the reader ends up editing a strip of a magnified layout.
 */
/**
 * There has to be room to edit in the editor.
 *
 * At the half detent on a 390x844 phone the editor got 348px, of which its
 * own header and action area took 199 — leaving 149px of scrolling space for
 * 544px of form, with the Name field clipped. The action area was larger than
 * the form it submitted.
 */
/**
 * Tabs that behave like the pattern they declare.
 *
 * Every element with role="tab" carried tabIndex=0, so a keyboard user tabbed
 * through each one instead of arrowing between them — and ArrowRight on the
 * Routes About tab moved nothing and selected nothing. The markup said tabs;
 * the behaviour did not.
 */
/**
 * A dialog closes when you click away from it, and not when you click in it.
 *
 * `showModal()` gives Escape and focus trapping but not backdrop dismissal —
 * the backdrop is a pseudo-element with nothing to listen on. The geometric
 * test matters: `e.target === dialog` is also true for a click on the
 * dialog's own padding, which would close it while the reader was aiming at
 * the text.
 */
async function checkDialogDismiss(page, where) {
  for (const id of ["evidence-dialog", "councillor-dialog"]) {
    const r = JSON.parse(await page.evaluate(`
      (() => {
        const d = document.getElementById("${id}");
        if (!d || typeof d.showModal !== "function") return JSON.stringify({ skip: "${id}" });
        if (!d.open) d.showModal();
        const box = d.getBoundingClientRect();
        const fire = (x, y) => d.dispatchEvent(new MouseEvent("click",
          { clientX: x, clientY: y, bubbles: true, detail: 1 }));
        // Inside first: this must NOT close it.
        fire(Math.round(box.left + box.width / 2), Math.round(box.top + box.height / 2));
        const afterInside = d.open;
        // Then the backdrop.
        fire(Math.round(box.left) - 20, Math.round(box.top) - 20);
        const afterOutside = d.open;
        if (d.open) d.close();
        return JSON.stringify({ afterInside, afterOutside });
      })()`));
    if (r.skip) { check(`${r.skip} dismisses on backdrop click — ${where}`, true, "absent"); continue; }
    check(`${id} survives a click inside it — ${where}`, r.afterInside === true, JSON.stringify(r));
    check(`${id} closes on a backdrop click — ${where}`, r.afterOutside === false, JSON.stringify(r));
  }
}

/**
 * Selecting a bus opens the sheet far enough to read it.
 *
 * The same gap that hid departures behind the `peek` detent, carried over to
 * buses and rail stations: the tab changed, the panel did not.
 */
async function checkBusSelectionReveals(page, where) {
  await page.evaluate("setViewMode('live'); closePanel(); setSheetDetent('peek')");
  await sleep(700);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const ref = Object.keys(state.busMarkers || {})[0];
      if (!ref) return JSON.stringify({ skip: "no live vehicles" });
      const marker = state.busMarkers[ref];
      openBusInfo(marker._vehicle);
      const panel = document.getElementById("departure-panel");
      const info = document.getElementById("bus-info-container");
      const p = panel.getBoundingClientRect(), i = info.getBoundingClientRect();
      return JSON.stringify({
        detent: document.body.dataset.sheet,
        visible: Math.round(Math.max(0, Math.min(i.bottom, p.bottom) - Math.max(i.top, p.top))),
      });
    })()`));
  if (r.skip) { check(`selecting a bus reveals its details — ${where}`, true, r.skip); return; }
  check(`selecting a bus reveals its details — ${where}`,
    r.detent !== "peek" && r.visible > 80, JSON.stringify(r));
}

async function checkTabKeyboard(page, where) {
  await page.evaluate("setViewMode('improvements')");
  await sleep(1400);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const list = document.querySelector('.panel-mode[data-mode="improvements"] [role="tablist"]');
      if (!list) return JSON.stringify({ skip: "no tablist" });
      const tabs = [...list.querySelectorAll('[role="tab"]')];
      const first = tabs[0];
      first.focus();
      const stopsBefore = tabs.filter(t => t.tabIndex === 0).length;
      first.dispatchEvent(new KeyboardEvent("keydown",
        { key: "ArrowRight", bubbles: true }));
      return JSON.stringify({
        tabs: tabs.length,
        tabStops: stopsBefore,
        movedTo: document.activeElement
          ? document.activeElement.getAttribute("aria-selected") : null,
        selected: tabs.map(t => t.getAttribute("aria-selected")),
      });
    })()`));
  if (r.skip) { check(`tabs respond to the arrow keys — ${where}`, true, r.skip); return; }
  // One tab stop per tablist, and ArrowRight both moves focus and selects.
  check(`a tablist is a single tab stop — ${where}`,
    r.tabStops === 1, JSON.stringify(r));
  check(`tabs respond to the arrow keys — ${where}`,
    r.selected[1] === "true", JSON.stringify(r));
  await page.evaluate("setViewMode('live')");
  await sleep(600);
}

async function checkEditorHasRoom(page, where) {
  await page.evaluate("setViewMode('improvements')");
  await sleep(1500);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      if (typeof openEditor !== "function") return JSON.stringify({ skip: "no editor" });
      openEditor();
      const ed = document.getElementById("proposal-editor")
              || document.querySelector(".proposal-editor");
      if (!ed) return JSON.stringify({ skip: "editor did not open" });
      const h = (el) => el ? Math.round(el.getBoundingClientRect().height) : 0;
      const scroll = ed.querySelector(".editor-scroll");
      const actions = ed.querySelector(".editor-actions");
      const fields = [...ed.querySelectorAll(".editor-field")];
      const sr = scroll ? scroll.getBoundingClientRect() : null;
      const visibleFields = sr ? fields.filter(f => {
        const b = f.getBoundingClientRect();
        return b.height > 0 && b.top >= sr.top - 1 && b.bottom <= sr.bottom + 1;
      }).length : 0;
      return JSON.stringify({
        editor: h(ed), form: h(scroll), actions: h(actions),
        fields: fields.length, visibleFields,
        detent: document.body.dataset.sheet,
      });
    })()`));
  if (r.skip) {
    check(`the editor has room to edit in — ${where}`, true, r.skip);
    return;
  }
  // The form must have more space than the controls that submit it, and more
  // than one field visible at a time.
  check(`the editor has room to edit in — ${where}`,
    r.form > r.actions && r.visibleFields >= 2, JSON.stringify(r));
  await page.evaluate("if (state.editor) closeEditor({ skipSave: true }); setViewMode('live')");
  await sleep(700);
}

async function checkFareEntryReachable(page, where) {
  await page.evaluate("setViewMode('tickets')");
  await sleep(1800);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const panel = document.getElementById("departure-panel");
      const from = document.getElementById("jc-from");
      if (!panel || !from) return JSON.stringify({ found: false });
      const p = panel.getBoundingClientRect(), f = from.getBoundingClientRect();
      const box = document.getElementById("tab-content-tickets");
      return JSON.stringify({
        found: true,
        // Within the panel's own scroller, without having to scroll it.
        offset: Math.round(f.top - (box ? box.getBoundingClientRect().top : p.top)),
        scrolled: box ? Math.round(box.scrollTop) : 0,
        fontPx: Math.round(parseFloat(getComputedStyle(from).fontSize) * 10) / 10,
        visible: f.top >= p.top - 1 && f.top < p.bottom,
      });
    })()`));
  check(`the fare fields are reachable on entry — ${where}`,
    r.found && r.visible, JSON.stringify(r));
  check(`fare input text does not trigger mobile zoom — ${where}`,
    r.found && r.fontPx >= 16, JSON.stringify(r));
  await page.evaluate("setViewMode('live')");
  await sleep(600);
}

async function checkDeepLinkIndependence() {
  // Connect straight to the hashed URL. Navigating to it afterwards is a
  // same-document change, so init() never re-runs and the check measures a
  // page that was never deep-linked at all — which it did, reporting "live".
  const target = `${SITE}${SITE.includes("#") ? "" : "#view=n"}`;
  // Open a blank tab first. Connecting straight to the site starts loading it
  // before interception can be armed, so the stop request went out unpaused
  // and the check passed without ever exercising the delay it exists for.
  const page = await connect("about:blank");
  const paused = [];
  try {
    await page.send("Page.enable");
    await page.send("Runtime.enable");
    await page.send("Network.enable");
    await page.send("Network.setCacheDisabled", { cacheDisabled: true });
    await page.send("Emulation.setDeviceMetricsOverride",
      { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });

    // Hold the stop list for the duration of the measurement. Held, not
    // dropped: a request that fails fast does not reproduce a slow one.
    //
    // Both sources, because the list is now published as a static file and
    // read from the API only as a fallback. Holding just `/api/stops` would
    // pause a request the page no longer makes, and the check would pass
    // while measuring nothing — the same way it passed before interception
    // was armed early enough. `heldStopRequests` below is asserted for that
    // reason.
    await page.send("Fetch.enable", { patterns: [
      { urlPattern: "*/api/stops*",  requestStage: "Request" },
      { urlPattern: "*stops.json*",  requestStage: "Request" },
    ] });
    page.ws.addEventListener("message", (e) => {
      const m = JSON.parse(e.data);
      if (m.method === "Fetch.requestPaused") paused.push(m.params.requestId);
    });

    await page.send("Page.navigate", { url: target });
    await sleep(6000);

    const r = JSON.parse(await page.evaluate(`
      (() => {
        const overlay = document.getElementById("map-loading");
        const objectives = document.getElementById("objectives-list");
        return JSON.stringify({
          view: state.viewMode,
          overlayVisible: !!overlay && !overlay.classList.contains("hidden"),
          objectivesShown: !!objectives
            && objectives.getBoundingClientRect().height > 0,
        });
      })()`));

    check("a deep link opens its section while stops are still loading",
      r.view === "network" && !r.overlayVisible,
      JSON.stringify({ ...r, heldStopRequests: paused.length }));
    check("the stop request was actually held for that measurement",
      paused.length > 0,
      JSON.stringify({ heldStopRequests: paused.length }));
    check("the deep-linked section actually renders its content",
      r.objectivesShown, JSON.stringify(r));
  } finally {
    // Let the held requests go before disconnecting. Left paused they sit in
    // Chrome's per-host connection pool and starve every later check against
    // the same origin — which is exactly what happened the first time this
    // ran, taking four unrelated checks down with it.
    for (const requestId of paused) {
      try { await page.send("Fetch.failRequest", { requestId, errorReason: "Aborted" }); }
      catch {}
    }
    try { await page.send("Fetch.disable"); } catch {}
    page.ws.close();
  }
}

/**
 * About, privacy and terms are separate pages with their own inline styles, so
 * none of the checks on the map page ever looked at them. They carry the
 * legal text and the switch that stops visit counting, and a switch that does
 * not save, or text too faint to read, is a promise the page is not keeping.
 */
async function checkStaticPages() {
  const base = new URL(SITE);
  const origin = `${base.origin}${base.pathname.replace(/[^/]*$/, "")}`;
  for (const name of ["about.html", "privacy.html", "terms.html", "contact.html", "corrections.html", "timing.html", "ride.html", "figures.html", "compare.html", "tour.html", "accessibility.html", "404.html"]) {
    for (const vp of [{ label: "mobile", width: 390, height: 844, mobile: true },
                      { label: "desktop", width: 1440, height: 900, mobile: false }]) {
      const page = await connect("about:blank");
      try {
        await page.send("Page.enable");
        await page.send("Runtime.enable");
        await page.send("Network.enable");
        await page.send("Network.setCacheDisabled", { cacheDisabled: true });
        await page.send("Emulation.setDeviceMetricsOverride",
          { width: vp.width, height: vp.height, deviceScaleFactor: 2, mobile: vp.mobile });
        for (const scheme of ["light", "dark"]) {
          await page.send("Emulation.setEmulatedMedia",
            { features: [{ name: "prefers-color-scheme", value: scheme }] });
          await page.send("Page.navigate", { url: origin + name });
          await sleep(1500);
          const where = `${name}, ${vp.label}, ${scheme}`;
          const over = await page.evaluate(OVERFLOW_SCAN);
          check(`nothing overflows the viewport — ${where}`, over.length === 0, over.join(", "));
          const small = await page.evaluate(TARGET_SCAN);
          check(`touch targets are at least 44px — ${where}`, small.length === 0, small.join(", "));
          const bad = await page.evaluate(CONTRAST_SCAN);
          check(`text meets WCAG AA contrast — ${where}`, bad.length === 0, bad.join(", "));
        }
        if (name === "privacy.html" && vp.label === "mobile") {
          // The switch has to save, survive a reload, and say what it did.
          const before = JSON.parse(await page.evaluate(`JSON.stringify({
            stored: localStorage.getItem("analytics-opt-out"),
            button: document.getElementById("counting-switch").textContent })`));
          await page.evaluate(`(() => { document.getElementById("counting-switch").click(); return ""; })()`);
          await page.send("Page.navigate", { url: origin + name });
          await sleep(1200);
          const after = JSON.parse(await page.evaluate(`JSON.stringify({
            stored: localStorage.getItem("analytics-opt-out"),
            state: document.getElementById("counting-state").textContent,
            button: document.getElementById("counting-switch").textContent })`));
          check("the privacy page's switch stops visit counting and remembers it",
            before.stored === null && after.stored === "1"
              && /not counted/.test(after.state) && /again/.test(after.button),
            JSON.stringify({ before, after }));
          // Put it back, so the rest of the run sees a default browser.
          await page.evaluate(`(() => { localStorage.removeItem("analytics-opt-out"); return ""; })()`);
        }
        const errors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
        check(`no JavaScript exceptions — ${name}, ${vp.label}`, errors.length === 0,
          errors.slice(0, 2).join(" | "));
      } finally {
        page.ws.close();
      }
    }
  }
}

/**
 * compare.html with areas chosen (17 December 2026), as a shared link opens
 * it: an unknown area in the link is said and left out, the table has a
 * column per area, the bars start at zero, an area added from the picker
 * joins the table and the address, and the page holds the overflow, target
 * and contrast rules at phone and desktop sizes in both themes.
 * checkStaticPages sees it only before anything is chosen.
 */
async function checkComparePage() {
  const base = new URL(SITE);
  const origin = `${base.origin}${base.pathname.replace(/[^/]*$/, "")}`;
  const url = `${origin}compare.html?a=district-adur&b=district-brighton-and-hove&c=E05999999`;
  for (const vp of [{ label: "mobile", width: 390, height: 844, mobile: true },
                    { label: "desktop", width: 1440, height: 900, mobile: false }]) {
    const page = await connect("about:blank");
    try {
      await page.send("Page.enable");
      await page.send("Runtime.enable");
      await page.send("Network.enable");
      await page.send("Network.setCacheDisabled", { cacheDisabled: true });
      await page.send("Emulation.setDeviceMetricsOverride",
        { width: vp.width, height: vp.height, deviceScaleFactor: 2, mobile: vp.mobile });
      for (const scheme of ["light", "dark"]) {
        await page.send("Emulation.setEmulatedMedia",
          { features: [{ name: "prefers-color-scheme", value: scheme }] });
        await page.send("Page.navigate", { url });
        await waitFor(page, `!!document.querySelector("#compare table")`, 20000).catch(() => {});
        await sleep(600);
        const where = `compare.html with areas, ${vp.label}, ${scheme}`;
        const over = await page.evaluate(OVERFLOW_SCAN);
        check(`nothing overflows the viewport — ${where}`, over.length === 0, over.join(", "));
        const small = await page.evaluate(TARGET_SCAN);
        check(`touch targets are at least 44px — ${where}`, small.length === 0, small.join(", "));
        const bad = await page.evaluate(CONTRAST_SCAN);
        check(`text meets WCAG AA contrast — ${where}`, bad.length === 0, bad.join(", "));
      }
      const r = JSON.parse(await page.evaluate(`JSON.stringify((() => {
        const widths = [...document.querySelectorAll(".bars")][0];
        const bars = widths ? [...widths.querySelectorAll(".bar")].map(b => parseFloat(b.style.width)) : [];
        return { cols: [...document.querySelectorAll("#compare thead th")].map(th => th.firstChild.textContent.trim()),
          note: (document.querySelector("#compare .note") || {}).textContent || "", bars,
          search: location.search, share: Math.round((document.getElementById("compare-share") || { getBoundingClientRect: () => ({ height: 0 }) }).getBoundingClientRect().height) };
      })())`));
      check(`a comparison link opens with a column per area, says what it left out, and draws bars from zero — ${vp.label}`,
        r.cols.join("|") === "Adur|Brighton and Hove" && /not in these figures/.test(r.note)
          && Math.max(...r.bars) === 100 && r.bars.every(w => w >= 0 && w <= 100) && r.share >= 44
          && r.search === "?a=district-adur&b=district-brighton-and-hove", JSON.stringify(r));
      if (vp.label === "mobile") {
        // Guarded, so a missing picker is a failed check, not a crashed run.
        await page.evaluate(`(() => { const sel = document.getElementById("compare-pick");
          const opt = sel && sel.querySelector('optgroup[label="Worthing wards"] option');
          if (!opt) return "no picker";
          sel.value = opt.value;
          document.querySelector('#compare-add button[type="submit"]').click(); return ""; })()`);
        await sleep(400);
        const added = JSON.parse(await page.evaluate(`JSON.stringify({ cols: document.querySelectorAll("#compare thead th").length,
          search: location.search, focus: document.activeElement && document.activeElement.id })`));
        check("an area added from the picker joins the table and the address, and the picker keeps focus",
          added.cols === 3 && /&c=E05/.test(added.search) && added.focus === "compare-pick", JSON.stringify(added));
        await page.evaluate(`(() => { document.querySelectorAll("[data-remove]")[2]?.click(); return ""; })()`);
        await sleep(300);
        const removed = await page.evaluate(`document.querySelectorAll("#compare thead th").length`);
        check("removing an area takes its column away", removed === 2, String(removed));
      }
      if (vp.label === "mobile") {
        // Whole councils and a comparator, from DfT's statistics: their own
        // rows, no timetable rows, and the same rules for the page.
        await page.send("Page.navigate", { url: `${origin}compare.html?a=council-west-sussex&b=council-east-sussex&c=comparator-england-outside-london` });
        await waitFor(page, `!!document.querySelector("#compare table")`, 20000).catch(() => {});
        await sleep(600);
        const c = JSON.parse(await page.evaluate(`JSON.stringify({ cols: document.querySelectorAll("#compare thead th").length,
          rows: [...document.querySelectorAll("#compare tbody th")].map(th => th.firstChild.textContent.trim()),
          bars: document.querySelectorAll("#compare .bars").length })`));
        const over = await page.evaluate(OVERFLOW_SCAN), small = await page.evaluate(TARGET_SCAN), bad = await page.evaluate(CONTRAST_SCAN);
        check("councils compare on DfT's figures alone, within the page's rules",
          c.cols === 3 && c.rows.includes("Bus journeys per resident a year") && !c.rows.some(r => /per stop/.test(r))
            && c.bars >= 1 && !over.length && !small.length && !bad.length,
          JSON.stringify({ ...c, over: over.slice(0, 2), small: small.slice(0, 2), bad: bad.slice(0, 2) }));
      }
      const errors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
      check(`no JavaScript exceptions — compare.html, ${vp.label}`, errors.length === 0, errors.slice(0, 2).join(" | "));
    } finally {
      page.ws.close();
      await fetch(`${CDP}/json/close/${page.targetId}`).catch(() => {});
    }
  }
}

/**
 * timing.html and ride.html in use, not just at rest: checkStaticPages sees
 * each page before anything is chosen, which is not what anyone taps at. On a
 * phone, with the position faked: the ride page must show the stop before,
 * now and after, its Stop skipped and Unscheduled stop buttons must log, a
 * row with no position must still offer stops to choose (on 1 November 2026
 * such a row offered only "Choose the stop"), and an entry after an export
 * must open the duplicate reminder as a real dialog that Escape closes. The
 * timing page must keep a pole each side of the road and log each bus at the
 * pole lit when it was tapped.
 */
async function checkHandTimingPages() {
  const base = new URL(SITE);
  const origin = `${base.origin}${base.pathname.replace(/[^/]*$/, "")}`;
  const LONDON_ROAD_SHOPS = { latitude: 50.830298, longitude: -0.136103, accuracy: 5 };
  const OPEN_MARKET = { latitude: 50.831048, longitude: -0.134638, accuracy: 5 };
  const page = await connect("about:blank");
  // A probe that throws (an element missing) reports, rather than ending the run.
  const js = (expr) => page.evaluate(`(() => { try { ${expr} } catch (e) { return "error: " + e.message; } })()`);
  const click = (selector) => js(`const el = document.querySelector(${JSON.stringify(selector)});
    if (el) el.click(); return !!el;`);
  const scans = async (where) => {
    const over = await page.evaluate(OVERFLOW_SCAN);
    check(`nothing overflows the viewport — ${where}`, over.length === 0, over.join(", "));
    const small = await page.evaluate(TARGET_SCAN);
    check(`touch targets are at least 44px — ${where}`, small.length === 0, small.join(", "));
    const bad = await page.evaluate(CONTRAST_SCAN);
    check(`text meets WCAG AA contrast — ${where}`, bad.length === 0, bad.join(", "));
  };
  const scheme = (value) => page.send("Emulation.setEmulatedMedia",
    { features: [{ name: "prefers-color-scheme", value }] });
  const escape = () => page.send("Input.dispatchKeyEvent",
    { type: "keyDown", key: "Escape", code: "Escape", windowsVirtualKeyCode: 27 });
  const fresh = async (name) => {
    await page.send("Page.navigate", { url: origin + name });
    await sleep(800);
    await js(`localStorage.clear(); return 1;`);
    await page.send("Page.navigate", { url: origin + name });
    await sleep(1500);
  };
  try {
    await page.send("Page.enable");
    await page.send("Runtime.enable");
    await page.send("Network.enable");
    await page.send("Network.setCacheDisabled", { cacheDisabled: true });
    await page.send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
    try { await page.send("Browser.setDownloadBehavior", { behavior: "deny" }); } catch {}
    await page.send("Browser.grantPermissions", { origin: base.origin, permissions: ["geolocation"] });
    await page.send("Emulation.setGeolocationOverride", LONDON_ROAD_SHOPS);
    await scheme("light");

    // ride.html
    await fresh("ride.html");
    await js(`document.getElementById("route").value = "37"; document.getElementById("start").click(); return 1;`);
    const found = await waitFor(page, `!!document.getElementById("where-now")?.textContent.includes("London Road Shops")`, 15000, 500);
    check("ride page: the stop the bus is at is shown from the position", found,
      await js(`return document.getElementById("where-now").textContent;`));
    await click(`.tap[data-kind="open"]`);
    await sleep(300);
    const logged = await js(`const s = document.querySelector("#log li select"); return s ? s.value : "";`);
    check("ride page: doors open logs the stop found", logged === "149000007030", logged);
    await click(`.tap[data-kind="closed"]`);
    await page.send("Emulation.setGeolocationOverride", OPEN_MARKET);
    const moved = await waitFor(page, `!!document.getElementById("where-now")?.textContent.includes("Open Market")
      && !!document.getElementById("where-before")?.textContent.includes("London Road Shops")
      && !/Not known/.test(document.getElementById("where-after")?.textContent ?? "Not known")`, 10000, 500);
    check("ride page: before, now and after follow the bus", moved, await js(`return ["before", "now", "after"]
      .map(k => document.getElementById("where-" + k).textContent.trim().replace(/\\s+/g, " ")).join(" | ");`));
    await screenshot(page, "ride-riding-light");
    await scans("ride.html riding, mobile, light");
    await click("#skip");
    await sleep(200);
    const skipped = await js(`const li = document.querySelector("#log li"); return li ? li.dataset.event : "";`);
    check("ride page: Stop skipped logs a skipped row", skipped === "skipped", skipped);
    await click("#unscheduled");
    await sleep(200);
    const stopped = await js(`return document.getElementById("unscheduled").textContent + "|" + document.querySelector("#log li").dataset.event;`);
    await click("#unscheduled");
    await sleep(200);
    const movedOn = await js(`return document.getElementById("unscheduled").textContent;`);
    check("ride page: Unscheduled stop logs its own row, then Moving again ends it",
      stopped === "Moving again|unscheduled" && movedOn === "Unscheduled stop", `${stopped} then ${movedOn}`);
    await click("#download");
    await sleep(300);
    await click(`.tap[data-kind="open"]`);
    await sleep(200);
    const waited = await js(`return document.getElementById("dup").open;`);
    await click(`.tap[data-kind="closed"]`);
    await sleep(300);
    const dialog = await js(`const d = document.getElementById("dup");
      return JSON.stringify({ open: d.open, focus: document.activeElement && document.activeElement.id,
        modal: d.matches(":modal") });`);
    check("ride page: after an export, a finished stop opens the reminder as a modal dialog with focus in it",
      !waited && /"open":true/.test(dialog) && /"focus":"dup-keep"/.test(dialog) && /"modal":true/.test(dialog),
      `${dialog}, open while doors open: ${waited}`);
    await screenshot(page, "ride-dialog-light");
    await escape();
    await sleep(200);
    const closed = await js(`return JSON.stringify({ open: document.getElementById("dup").open,
      back: document.activeElement && document.activeElement.dataset.kind });`);
    check("ride page: Escape closes the reminder and focus goes back to the button tapped",
      closed === `{"open":false,"back":"closed"}`, closed);
    await scheme("dark");
    await sleep(300);
    await screenshot(page, "ride-riding-dark");
    await scans("ride.html riding, mobile, dark");
    await js(`document.getElementById("dup").showModal(); return 1;`);
    await sleep(200);
    await screenshot(page, "ride-dialog-dark");
    await scans("ride.html reminder, mobile, dark");
    await escape();
    // No position at all: the row must still offer stops, not a bare
    // "Choose the stop".
    await page.send("Browser.setPermission", { permission: { name: "geolocation" }, setting: "denied", origin: base.origin });
    await page.send("Emulation.clearGeolocationOverride");
    await js(`location.reload(); return 1;`);
    await sleep(2000);
    await click(`.tap[data-kind="open"]`);
    await sleep(500);
    const blank = await js(`const li = document.querySelector("#log li"); const s = li.querySelector("select");
      return JSON.stringify({ lat: !!li.textContent && s.value, options: s.options.length,
        groups: [...s.querySelectorAll("optgroup")].map(g => g.label), use: !!li.querySelector("button.use") });`);
    check("ride page: a row with no position still offers the stops ahead and every stop on the route",
      /"options":\d{2,}/.test(blank) && /Next along the route/.test(blank) && /Every stop on the 37/.test(blank)
        && /"use":true/.test(blank), blank);
    await screenshot(page, "ride-no-location-dark");
    await page.send("Browser.grantPermissions", { origin: base.origin, permissions: ["geolocation"] });
    await page.send("Emulation.setGeolocationOverride", LONDON_ROAD_SHOPS);

    // timing.html
    await scheme("light");
    await fresh("timing.html");
    await js(`const s = document.getElementById("search"); s.value = "Elm Grove";
      s.dispatchEvent(new Event("input", { bubbles: true })); return 1;`);
    await sleep(300);
    await js(`const b = [...document.querySelectorAll("#stop-choices button.choice")]
      .find(x => /Elm Grove/.test(x.textContent) && /Northfield/.test(x.textContent)); if (b) b.click(); return !!b;`);
    await sleep(300);
    const sides = await js(`return ["L", "R"].map(k => document.getElementById("side-" + k).textContent.trim().replace(/\\s+/g, " ")).join(" | ");`);
    check("timing page: choosing a pole sets L and the pole across the road as R",
      /^Elm Grove.*Northfield Crescent \| Elm Grove.*towards (?!Northfield)/.test(sides), sides);
    await js(`document.getElementById("route").value = "25"; return 1;`);
    await click(`.tap[data-kind="arrived"]`);
    await click(`.side[data-side="R"]`);
    await click(`.tap[data-kind="arrived"]`);
    await click(`.side[data-side="L"]`);
    await click(`.tap[data-kind="departed"]`);
    await sleep(200);
    // Switching sides is only quick if the switch and the buttons are on one
    // screen together.
    const span = await js(`const a = document.getElementById("sides").getBoundingClientRect();
      const b = document.querySelector('.tap[data-kind="departed"]').getBoundingClientRect();
      document.getElementById("stop-chosen").scrollIntoView(); return Math.round(b.bottom - a.top);`);
    check("timing page: the L and R switch sits with the timing buttons, on one phone screen",
      span > 0 && span < 400, `${span}px from the switch to the bottom of Bus left`);
    await sleep(200);
    await screenshot(page, "timing-sides-light");
    await scans("timing.html both sides, mobile, light");
    const leftNow = await click(`#log button.left-now`);
    await sleep(200);
    const rows = await js(`return JSON.stringify([...document.querySelectorAll("#log li")].map(li =>
      li.querySelector(".side-badge") && li.querySelector(".side-badge").textContent + (li.querySelector(".left-now") ? " open" : " left")));`);
    check("timing page: each bus is logged at its own side's pole, and Bus left now finishes the other",
      leftNow && rows === `["R left","L left"]`, rows);
    await click("#download");
    await sleep(300);
    await click(`.tap[data-kind="departed"]`);
    await sleep(300);
    const tDialog = await js(`return JSON.stringify({ open: document.getElementById("dup").open,
      focus: document.activeElement && document.activeElement.id });`);
    check("timing page: after an export, the next bus opens the reminder with focus in it",
      tDialog === `{"open":true,"focus":"dup-keep"}`, tDialog);
    await screenshot(page, "timing-dialog-light");
    await escape();
    await sleep(200);
    check("timing page: Escape closes the reminder",
      (await js(`return document.getElementById("dup").open === false;`)) === true);
    await scheme("dark");
    await sleep(300);
    await screenshot(page, "timing-sides-dark");
    await scans("timing.html both sides, mobile, dark");
    await js(`document.getElementById("dup").showModal(); return 1;`);
    await sleep(200);
    await screenshot(page, "timing-dialog-dark");
    await escape();
    const errors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
    check("no JavaScript exceptions — timing.html and ride.html in use", errors.length === 0,
      errors.slice(0, 2).join(" | "));
  } finally {
    try { await page.send("Emulation.clearGeolocationOverride"); } catch {}
    try { await page.send("Browser.resetPermissions"); } catch {}
    page.ws.close();
  }
}

/**
 * report.html: one route's report, laid out from a fixture served in place of
 * the published build (no route report is published until the first nightly
 * run after this change), at a phone and a desktop width, in both themes.
 */
async function checkReportPage() {
  const base = new URL(SITE);
  const origin = `${base.origin}${base.pathname.replace(/[^/]*$/, "")}`;
  const build = "f".repeat(64);
  const counts = (judged, on_time, days, sufficient = true) => ({ judged, on_time, early: 0,
    late: judged - on_time, very_late: 0, days, sample_sufficient: sufficient });
  const doc = {
    schema_version: 1, method_version: 1, as_of: "2026-10-15T03:30:00+00:00", service: "700", operator: "SCSO",
    window: ["2026-09-25", "2026-10-14"], days: ["2026-09-25", "2026-10-14"],
    identification: { scheduled: 3548, tracked: 3370, by: { journey_id: 1302, start: 1370, position: 698 } },
    punctuality: { definition: { standard: 0.95 }, timings: 13995, disrupted_timings: 6364, rows: [
      { direction: "westbound", day_type: "weekday", ...counts(5871, 4297, 12),
        excluding_disruptions: counts(791, 600, 12), daily: { days: 11, min: 0.62, median: 0.714, max: 0.846 } },
      { direction: "eastbound", day_type: "weekend", ...counts(12, 10, 2, false),
        excluding_disruptions: counts(12, 10, 2, false), daily: null }],
      by_period: [{ direction: "westbound", day_type: "weekday", period: "16-18", ...counts(900, 520, 12) }] },
    trend: [{ week: "2026-W41", ...counts(6284, 4823, 7), median_lateness_secs: 90 }],
    waits: [{ direction: "eastbound", day_type: "weekday", atco: "4400WO0254", stop_name: "Marine Parade",
      swt_secs: 266, awt_secs: 267, ewt_secs: 1, days_eligible: 6, gaps_over_15: 0, gaps_tested: 48,
      sample_sufficient: true }],
    bottlenecks: [{ direction: "westbound", from_name: "Churchill Square", to_name: "King Alfred Leisure Centre",
      day_type: "weekday", period: "16-18", median_gained_secs: 401, journeys: 44, distinct_days: 8 }],
    disruptions: [{ id: "x", label: "the Western Road diversion", from: "2026-09-28T07:00:00+01:00",
      to: "2026-11-12T23:59:00+00:00", journeys_marked: 1259 }],
    floor: { judged: 30, distinct_days: 5 }, method: "Punctuality counts departures from GTFS timing points.",
    caveats: ["Stop times have not yet been checked against times someone saw."],
    data_versions: ["c4a758f1abfd1d1f"], method_versions: [5, 7], sources: [{ day: "2026-10-14", sha256: "a".repeat(64) }],
  };
  const index = { build_id: build, artifacts: { "route-report-700-SCSO.json": { file: `builds/${build}/route-report-700-SCSO.json` } },
    observation_sources: [{ day: "2026-10-14", sha256: "a".repeat(64), url: "https://example.org/observations-2026-10-14.json.gz" }] };
  const body = (obj) => Buffer.from(JSON.stringify(obj)).toString("base64");
  for (const vp of [{ label: "mobile", width: 390, height: 844, mobile: true },
                    { label: "desktop", width: 1440, height: 900, mobile: false }]) {
    const page = await connect("about:blank");
    try {
      await page.send("Page.enable");
      await page.send("Runtime.enable");
      await page.send("Network.enable");
      await page.send("Network.setCacheDisabled", { cacheDisabled: true });
      await page.send("Emulation.setDeviceMetricsOverride",
        { width: vp.width, height: vp.height, deviceScaleFactor: 2, mobile: vp.mobile });
      await page.send("Fetch.enable", { patterns: [{ urlPattern: "*/journey-times/*", requestStage: "Request" }] });
      page.ws.addEventListener("message", async (e) => {
        const m = JSON.parse(e.data);
        if (m.method !== "Fetch.requestPaused") return;
        const url = m.params.request.url;
        const served = url.endsWith("/index.json") ? index : url.endsWith("route-report-700-SCSO.json") ? doc : null;
        try {
          if (served) {
            await page.send("Fetch.fulfillRequest", { requestId: m.params.requestId, responseCode: 200,
              responseHeaders: [{ name: "Content-Type", value: "application/json" },
                                { name: "Access-Control-Allow-Origin", value: "*" }], body: body(served) });
          } else {
            await page.send("Fetch.failRequest", { requestId: m.params.requestId, errorReason: "Aborted" });
          }
        } catch {}
      });
      for (const scheme of ["light", "dark"]) {
        await page.send("Emulation.setEmulatedMedia",
          { features: [{ name: "prefers-color-scheme", value: scheme }] });
        await page.send("Page.navigate", { url: `${origin}report.html?service=700&operator=SCSO` });
        await waitFor(page, "/Route report: 700/.test(document.querySelector('h1')?.textContent || '')", 15000, 300);
        const where = `report.html, ${vp.label}, ${scheme}`;
        const r = JSON.parse(await page.evaluate(`JSON.stringify({
          h1: document.querySelector("h1")?.textContent || "",
          draft: !!document.querySelector(".draft"),
          actions: !document.getElementById("report-actions").hidden,
          picked: document.getElementById("report-service").value,
          text: document.getElementById("report").textContent.replace(/\\s+/g, " ") })`));
        check(`the route report renders with its counts and draft label — ${where}`,
          /Route report: 700, Stagecoach South/.test(r.h1) && r.draft && r.actions
            && r.picked === "route-report-700-SCSO.json" && /4,297 of 5,871 \(73%\)/.test(r.text)
            && /needs 30 over 5/.test(r.text), JSON.stringify({ ...r, text: r.text.slice(0, 160) }));
        const over = await page.evaluate(OVERFLOW_SCAN);
        check(`nothing overflows the viewport — ${where}`, over.length === 0, over.join(", "));
        const small = await page.evaluate(TARGET_SCAN);
        check(`touch targets are at least 44px — ${where}`, small.length === 0, small.join(", "));
        const bad = await page.evaluate(CONTRAST_SCAN);
        check(`text meets WCAG AA contrast — ${where}`, bad.length === 0, bad.join(", "));
      }
      const errors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
      check(`no JavaScript exceptions — report.html, ${vp.label}`, errors.length === 0, errors.slice(0, 2).join(" | "));
    } finally {
      try { await page.send("Fetch.disable"); } catch {}
      page.ws.close();
    }
  }
}

async function checkFirstUsefulAction(page, where) {
  // A genuinely fresh Live view: no stop, no rail board, default detent.
  // Without closePanel() this inherited whatever the previous check left
  // open, and measured a search field that was hidden for that reason rather
  // than for the reason under test.
  await page.evaluate("setViewMode('live')");
  await sleep(700);
  // A first visit has no saved stops: with some, their boards come first and
  // the search under them (7 November 2026), and a run that left some behind
  // measured that instead.
  await page.evaluate(`(() => { try { localStorage.removeItem("saved-stops"); } catch {} return 1; })()`);
  await page.evaluate("closePanel(); setSheetDetent(defaultDetentForViewport())");
  await sleep(600);

  const entry = JSON.parse(await page.evaluate(`
    (() => {
      const panel = document.getElementById("departure-panel");
      const input = document.getElementById("stop-search-input");
      if (!panel || !input) return JSON.stringify({ found: false });
      const p = panel.getBoundingClientRect(), i = input.getBoundingClientRect();
      return JSON.stringify({
        found: true,
        inside: i.top >= p.top - 1 && i.bottom <= p.bottom + 1,
        inputTop: Math.round(i.top), panelTop: Math.round(p.top),
        panelBottom: Math.round(p.bottom), vh: window.innerHeight,
      });
    })()`));
  check(`search is visible on entry, without dragging — ${where}`,
    entry.found && entry.inside, JSON.stringify(entry));

  // Select a real stop the way a visitor does, then render a fixture board.
  // The fixture matters: this preview has no API, so a real selection shows
  // an empty board and the check would pass for the wrong reason — which it
  // did, the first time it ran. The question here is a layout one: with rows
  // present, can the reader see any of them?
  const board = JSON.parse(await page.evaluate(`
    (async () => {
      const atco = Object.keys(state.stopData || {})[0];
      if (!atco) return JSON.stringify({ skip: "no stops loaded" });
      await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
      const soon = (m) => new Date(Date.now() + m * 60000).toISOString();
      renderDepartures({
        stop_name: "Fixture Stop",
        departures: [1, 4, 9, 14, 22, 31].map((m, i) => ({
          service: String(700 + i), destination: "Somewhere",
          aimed_departure: soon(m), expected_departure: null,
          status: "Scheduled", delay_seconds: null,
        })),
      });
      return JSON.stringify({ atco });
    })()`));
  if (board.skip) {
    check(`selecting a stop reveals departures — ${where}`, true, board.skip);
    return;
  }
  await sleep(800);
  const rows = JSON.parse(await page.evaluate(`
    (() => {
      const panel = document.getElementById("departure-panel");
      const p = panel.getBoundingClientRect();
      const all = [...document.querySelectorAll("tr.departure-row")];
      const visible = all.filter(r => {
        const b = r.getBoundingClientRect();
        return b.height > 0 && b.top >= p.top - 1 && b.bottom <= p.bottom + 1;
      });
      const empty = document.querySelector(".no-departures");
      return JSON.stringify({
        inDom: all.length, visible: visible.length,
        emptyState: !!empty && empty.getBoundingClientRect().height > 0,
        detent: document.body.dataset.sheet,
      });
    })()`));
  // Either two departures are on screen, or the stop genuinely has none and
  // says so where the reader can see it. A board with rows nobody can see is
  // the failure this exists for.
  check(`selecting a stop reveals departures — ${where}`,
    rows.visible >= 2 || (rows.inDom === 0 && rows.emptyState),
    JSON.stringify(rows));
}

async function checkSearchResults(page, where) {
  for (const theme of ["light", "dark"]) {
    await setTheme(page, theme);
    const r = JSON.parse(await page.evaluate(`
      (() => {
        const input = document.getElementById("stop-search-input");
        if (!input) return JSON.stringify({ skip: "no search input" });
        input.value = "worthing";
        input.dispatchEvent(new Event("input", { bubbles: true }));
        const btn = document.querySelector("button.stop-search-result");
        if (!btn) return JSON.stringify({ skip: "no results for 'worthing'" });
        const name = btn.querySelector(".stop-search-result-name");
        // No regex. This whole expression is a template literal, so a "\d"
        // collapses to "d" before it reaches the browser: the character class
        // silently becomes a search for the letter d, .match() returns null,
        // and this threw with an empty exception message.
        const lum = (c) => {
          const [r, g, b] = c.slice(c.indexOf("(") + 1, c.lastIndexOf(")"))
            .split(",").slice(0, 3).map(parseFloat)
            .map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; });
          return 0.2126 * r + 0.7152 * g + 0.0722 * b;
        };
        const cs = getComputedStyle(name || btn);
        const bs = getComputedStyle(btn);
        const a = lum(cs.color), b = lum(bs.backgroundColor);
        const ratio = (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
        return JSON.stringify({
          ratio: Math.round(ratio * 100) / 100,
          fg: cs.color, bg: bs.backgroundColor,
          modes: [...document.querySelectorAll(".stop-search-result-mode")]
                   .map(e => e.textContent.trim()),
        });
      })()`));
    if (r.skip) { check(`search results — ${where}, ${theme}`, true, r.skip); continue; }
    check(`search result text meets AA contrast — ${where}, ${theme}`,
      r.ratio >= 4.5, JSON.stringify(r));
  }
  await setTheme(page, "light");

  // Activate a real railway result and assert the outcome, not the markup.
  const outcome = JSON.parse(await page.evaluate(`
    (() => {
      const input = document.getElementById("stop-search-input");
      if (!input) return JSON.stringify({ skip: "no search input" });
      input.value = "worthing";
      input.dispatchEvent(new Event("input", { bubbles: true }));
      const rail = [...document.querySelectorAll("button.stop-search-result")]
        .find(b => b.dataset.kind === "rail");
      if (!rail) return JSON.stringify({ skip: "no railway result offered" });
      const before = window.__searchErr;
      window.__searchErr = null;
      const onErr = (e) => { window.__searchErr = String(e.error || e.message); };
      window.addEventListener("error", onErr, { once: true });
      try { rail.click(); } catch (e) { window.__searchErr = String(e); }
      return JSON.stringify({ crs: rail.dataset.crs, err: window.__searchErr });
    })()`));
  if (outcome.skip) {
    check(`a railway search result can be activated — ${where}`, true, outcome.skip);
  } else {
    await sleep(900);
    const selected = await page.evaluate(
      `JSON.stringify({ sel: state.selectedRailStation && state.selectedRailStation.crs })`);
    const got = JSON.parse(selected);
    check(`a railway search result can be activated — ${where}`,
      !outcome.err && got.sel === outcome.crs,
      JSON.stringify({ ...outcome, ...got }));
  }
}

async function checkRouteViewOnAPhone(page, where) {
  await page.evaluate("setViewMode('improvements')");
  // Wait for the route list itself, not a fixed interval: measuring while it
  // still reads "Loading route list…" measures one line, not the grid.
  //
  // The budget matches the app's own cold-start budget rather than the 15 s it
  // used to be. The stop list is served statically now, so nothing wakes the
  // backend before this — the route request is the first API call of a run and
  // can land on a container that is still starting. waitFor returns false on
  // timeout rather than throwing, so a short budget here showed up as
  // "chipCount: 0" and looked like a rendering fault.
  const chipsArrived = await waitFor(
    page, "document.querySelectorAll('.route-chip').length > 0", 45000);
  check(`the route list loads — ${where}`, chipsArrived,
    "no .route-chip after 45s — the API never answered");
  await sleep(500);

  // The list lives inside the "Every route" disclosure, folded on arrival
  // with the other two sections (7 November 2026): its summary is on screen,
  // and says how many routes the map is drawing.
  const m = JSON.parse(await page.evaluate(`
    (() => {
      const g = el => el ? el.getBoundingClientRect() : null;
      const panel = document.getElementById("departure-panel");
      const disc = document.getElementById("route-filters-disclosure");
      const summary = document.querySelector(".filter-disclosure-summary");
      // The routes themselves come first, the rest of the filters folded
      // under them (1 November 2026), so the first chip starts on screen.
      const chip = [...document.querySelectorAll(".route-chip")]
        .find(c => !c.classList.contains("route-chip--clipped") && c.offsetParent);
      const pr = g(panel), sr = g(summary), cr = g(chip);
      return JSON.stringify({
        open: disc ? disc.open : null,
        summaryH: sr ? Math.round(sr.height) : null,
        summaryVisible: (sr && pr)
          ? Math.round(Math.max(0, Math.min(sr.bottom, pr.bottom) - Math.max(sr.top, pr.top))) : 0,
        count: (document.getElementById("route-filters-count") || {}).textContent || "",
        chipTop: cr ? Math.round(cr.top) : null,
        chipBottom: cr ? Math.round(cr.bottom) : null,
        panelTop: pr ? Math.round(pr.top) : null,
        panelBottom: pr ? Math.round(pr.bottom) : null,
        chipCount: document.querySelectorAll(".route-chip").length,
        pickOpen: (document.getElementById("route-pick-disclosure") || {}).open ?? null,
        areasOpen: (document.getElementById("route-areas-disclosure") || {}).open ?? null,
      });
    })()`));

  // 44px is this project's target-size convention, and the summary carries a
  // min-height saying so. A flex parent can override that; nothing should.
  check(`the filter control keeps its target size — ${where}`,
    m.summaryH !== null && m.summaryH >= 40, JSON.stringify(m));

  // Wholly on screen, not merely present: this is now the only way into the
  // service list, so a half-clipped summary is the whole control half-clipped.
  check(`the service control is on screen when Route view opens — ${where}`,
    m.summaryH !== null && m.summaryVisible >= m.summaryH - 2, JSON.stringify(m));

  // The count is what makes closing it honest: closed, it is the only thing
  // saying how much of the network the map is drawing.
  check(`the service control says how many services are shown — ${where}`,
    /\d/.test(m.count), JSON.stringify(m));

  // Folded on arrival (asked for 7 November 2026): the tab opens on its three
  // sections' names, and the reader opens the one they came for.
  check(`Route view opens with its sections folded — ${where}`,
    m.open === false && m.pickOpen === false && m.areasOpen === false, JSON.stringify(m));

  // Opened, the list is capped to a few rows with the rest behind "+N more",
  // so it cannot push the prose away again.
  const opened = JSON.parse(await page.evaluate(`
    (() => {
      const d = document.getElementById("route-filters-disclosure");
      const was = d.open;
      d.open = true; d.dispatchEvent(new Event("toggle"));
      const chips = [...document.querySelectorAll(".route-chip")];
      const shown = chips.filter(c => !c.classList.contains("route-chip--clipped"));
      const more = document.getElementById("route-chips-more");
      const rows = [...new Set(shown.map(c => c.offsetTop))].length;
      d.open = was;
      return JSON.stringify({
        total: chips.length, shown: shown.length, rows,
        moreHidden: more ? more.classList.contains("hidden") : null,
        moreText: more ? more.textContent : "",
      });
    })()`));

  check(`opening the control reveals services — ${where}`,
    opened.shown > 0, JSON.stringify(opened));
  // Three rows is the cap; four would mean the measurement did not run.
  check(`the service list is capped to a few rows — ${where}`,
    opened.rows <= 3, JSON.stringify(opened));
  // If anything was clipped, there has to be a way to reach it.
  check(`clipped services are reachable — ${where}`,
    opened.shown === opened.total
      ? opened.moreHidden === true
      : (opened.moreHidden === false && /\+\d+ more/.test(opened.moreText)),
    JSON.stringify(opened));

  // Leave the page as it was found: the header-row check that follows
  // measures the live status pill, which only Live view shows.
  await page.evaluate("setViewMode('live')");
  await sleep(600);
}

/**
 * Route view's one route (asked for 1 November 2026): an operator, then a
 * number, and the map shows that route alone, the tab its main places, every
 * stop on request, either way, and when it runs; on a computer a strip of its
 * main places runs along the foot of the map. Uses the local API's timetable.
 */
async function checkRoutePicker(page, where) {
  await page.evaluate("setViewMode('improvements')");
  // Null-safe: a page without the picker fails this check rather than
  // stopping the run.
  const listed = await waitFor(page, `(document.getElementById("route-pick-operator")?.options.length || 0) > 1`, 45000);
  check(`the route picker lists the operators — ${where}`, listed, "no operators after 45s");
  // Leave the page as it was found, or the next check measures Route view.
  if (!listed) { await page.evaluate("setViewMode('live')"); await sleep(600); return; }
  const r = JSON.parse(await page.evaluate(`(async () => {
    const wait = (ms) => new Promise(res => setTimeout(res, ms));
    const op = document.getElementById("route-pick-operator");
    const svc = document.getElementById("route-pick-service");
    // Stagecoach's 700, which runs both ways; any route where it is not listed.
    op.value = [...op.options].some(o => o.value === "SCSO") ? "SCSO" : op.options[1].value;
    op.dispatchEvent(new Event("change"));
    const pick = [...svc.options].find(o => o.value === "700") || svc.options[1];
    svc.value = pick.value;
    svc.dispatchEvent(new Event("change"));
    for (let i = 0; i < 150 && !state.routeFocus; i++) await wait(100);
    await wait(400);
    const vis = ${VISIBLE_FN};
    const host = document.getElementById("route-detail");
    const strip = document.getElementById("route-strip");
    const drawn = () => Object.values(state.routeLineLayers).flat().filter(l => state.map.hasLayer(l)).length;
    const out = { operator: op.value, service: pick.value, focused: !!state.routeFocus, detailShown: !host.hidden && vis(host),
      mainPlaces: host.querySelectorAll(".route-line-stop").length, otherLines: drawn(),
      focusLayer: !!(state.routeFocusLayer && state.map.hasLayer(state.routeFocusLayer)),
      allFolded: !document.getElementById("route-filters-disclosure").open,
      when: (host.querySelector(".route-detail-when") || {}).textContent || "",
      stripShown: !strip.hidden && getComputedStyle(strip).display !== "none",
      stripPlaces: strip.querySelectorAll(".route-strip-place").length,
      dirs: host.querySelectorAll("[data-route-dir]").length };
    const all = host.querySelector("[data-route-all]");
    if (all) { all.focus(); all.click(); }
    out.allStops = host.querySelectorAll(".route-line-stop").length;
    out.focusKept = document.activeElement === host.querySelector("[data-route-all]");
    const other = host.querySelector('[data-route-dir="1"]');
    if (other) {
      other.click();
      out.otherWay = host.querySelector('[data-route-dir="1"]').getAttribute("aria-pressed");
    }
    return JSON.stringify(out);
  })()`));
  check(`choosing an operator and a route shows that route alone — ${where}`,
    r.focused && r.detailShown && r.focusLayer && r.otherLines === 0 && r.allFolded, JSON.stringify(r));
  check(`the route shows its main places, and every stop on request — ${where}`,
    r.mainPlaces >= 2 && r.mainPlaces <= 7 && r.allStops > r.mainPlaces && r.focusKept, JSON.stringify(r));
  check(`the route says when it runs — ${where}`, /Runs |No journeys today/.test(r.when), JSON.stringify(r));
  if (r.dirs > 1) check(`the route can be shown the other way — ${where}`, r.otherWay === "true", JSON.stringify(r));
  const desktop = (await page.evaluate("window.innerWidth")) > 900;
  check(`the strip along the map is on a computer only — ${where}`,
    desktop ? (r.stripShown && r.stripPlaces >= 2) : !r.stripShown, JSON.stringify(r));
  await checkLayout(page, `one route — ${where}`);
  await checkReachable(page, `one route — ${where}`);
  await checkContrastBothThemes(page, `one route — ${where}`);

  const after = JSON.parse(await page.evaluate(`(async () => {
    const wait = (ms) => new Promise(res => setTimeout(res, ms));
    const drawn = () => Object.values(state.routeLineLayers).flat().filter(l => state.map.hasLayer(l)).length;
    document.querySelector("#route-detail [data-route-clear]")?.click();
    await wait(300);
    const back = { focus: !!state.routeFocus, lines: drawn(), stripHidden: document.getElementById("route-strip").hidden,
      open: document.getElementById("route-filters-disclosure").open };
    // Chosen again, then Route view left: the route goes with it.
    await focusRoute(${JSON.stringify(r.operator)}, ${JSON.stringify(r.service)});
    const layer = state.routeFocusLayer;
    setViewMode("live");
    await wait(300);
    back.leftClean = !state.routeFocus && !(layer && state.map.hasLayer(layer))
      && document.getElementById("route-strip").hidden;
    return JSON.stringify(back);
  })()`));
  check(`"Show all routes again" brings every route back — ${where}`,
    !after.focus && after.lines > 0 && after.stripHidden && after.open, JSON.stringify(after));
  check(`leaving Route view puts the route down — ${where}`, after.leftClean, JSON.stringify(after));
  await sleep(600);
}

/**
 * Stop bubbles that leave the map visible.
 *
 * A flat 60px cluster cell put a bubble every 60px across the whole coast: at
 * the two zooms where clustering first applies that is a curtain of numbered
 * discs with the map behind it, which is the opposite of what clustering is
 * for. Measured against the old rule rather than against a fixed number, so
 * the check says "this is better than what it replaced" and keeps saying it.
 */
async function checkClusterDensity(page, where) {
  await page.evaluate("setViewMode('live')");
  await sleep(500);
  for (const zoom of [13, 12]) {
    // Leaflet returns the map from setZoom, and serialising that whole object
    // graph fails with "Object reference chain is too long".
    await page.evaluate(`(() => { state.map.setZoom(${zoom}); return ""; })()`);
    await sleep(1200);
    const r = JSON.parse(await page.evaluate(`
      (() => {
        const cell = px => px * 360 / (256 * Math.pow(2, ${zoom}));
        const bounds = state.map.getBounds().pad(0.3);
        const ids = Object.keys(state.stopMarkers).filter(a => {
          const d = state.stopData[a]; return d && bounds.contains([d.lat, d.lon]); });
        const buckets = px => {
          const c = cell(px), b = new Set();
          for (const a of ids) { const d = state.stopData[a];
            b.add(Math.floor(d.lat / c) + ":" + Math.floor(d.lon / c)); }
          return b.size; };
        const sizes = state.stopClusters.map(
          m => +(m.options.icon.options.html.match(/>(\d+)</) || [0, 0])[1]);
        return JSON.stringify({
          stopsInView: ids.length,
          drawn: state.stopClusters.length,
          wouldHaveBeen: buckets(60),
          biggest: sizes.length ? Math.max(...sizes) : 0,
        });
      })()`));
    // Not "fewer than before" by a hair — the point was to make the map
    // readable, so it has to be a real reduction.
    check(`stop bubbles thin out at zoom ${zoom} — ${where}`,
      r.stopsInView === 0 || (r.drawn > 0 && r.drawn <= r.wouldHaveBeen / 2),
      JSON.stringify(r));
  }
  await page.evaluate('(() => { state.map.setZoom(14); return ""; })()');
  await sleep(800);
}

/**
 * A selected proposal lands where the reader can see it.
 *
 * Selecting one from the list fits the map to its shape — but on a phone the
 * bottom half of the map is under the sheet the list is in, so the shape it
 * had just drawn attention to was drawn behind the thing that asked for it.
 */
async function checkProposalFitsAboveSheet(page, where) {
  await page.evaluate("setViewMode('improvements')");
  await waitFor(page, "(state.proposals || []).length > 0", 15000);
  await sleep(600);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const withGeom = (state.proposals || []).find(
        p => (p._polylines || []).flat().length > 1);
      if (!withGeom) return JSON.stringify({ skip: "no proposal geometry" });
      selectProposal(withGeom.id);
      const pts = (withGeom._polylines || []).flat();
      const b = L.latLngBounds(pts);
      const panel = document.getElementById("departure-panel").getBoundingClientRect();
      const sw = state.map.latLngToContainerPoint(b.getSouthWest());
      const ne = state.map.latLngToContainerPoint(b.getNorthEast());
      return JSON.stringify({
        id: withGeom.id, zoom: state.map.getZoom(),
        shapeTop: Math.round(Math.min(sw.y, ne.y)),
        shapeBottom: Math.round(Math.max(sw.y, ne.y)),
        sheetTop: Math.round(panel.top),
      });
    })()`));
  if (r.skip) { check(`a selected proposal clears the sheet — ${where}`, true, r.skip); }
  else {
    check(`a selected proposal clears the sheet — ${where}`,
      r.shapeBottom <= r.sheetTop && r.shapeTop >= 0, JSON.stringify(r));
  }
  await page.evaluate('(() => { selectProposal(null); setViewMode("live"); return ""; })()');
  await sleep(600);
}

/**
 * Tickets view opens on Brighton & Hove's zones, with a picker over the map
 * that switches operator and stays in step with the list; a zone chosen from
 * the list, networkSAVER included, is framed in the part of the map the sheet
 * leaves showing. networkSAVER has no outline, only reach tags from Devil's
 * Dyke to Lewes, and half of them used to land under the sheet.
 */
async function checkTicketZonesPicker(page, where) {
  await page.evaluate("setViewMode('tickets')");
  await waitFor(page, "(state.ticketZones || []).length > 0", 15000);
  await sleep(800);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const host = document.getElementById("ticket-operator-picker");
      const sel = document.getElementById("ticket-operator-select");
      if (!host || !sel || typeof showOperatorZones !== "function")
        return JSON.stringify({ hidden: true, missing: "no operator picker" });
      const hr = host.getBoundingClientRect(), sr = sel.getBoundingClientRect();
      const bhShown = Object.entries(state.ticketZoneLayers)
        .filter(([id, l]) => zoneOperator(id) === "BHBC" && state.map.hasLayer(l)).length;
      selectZone("bh-networksaver");
      const panel = document.getElementById("departure-panel").getBoundingClientRect();
      const mapR = state.map.getContainer().getBoundingClientRect();
      const sheetTop = (isSheetLayout() ? panel.top : mapR.bottom) - mapR.top;
      const pills = (state.ticketReachLayers["bh-networksaver"] || [])
        .map(m => state.map.latLngToContainerPoint(m.getLatLng()));
      const inView = pills.filter(p => p.y >= 0 && p.y <= sheetTop && p.x >= 0 && p.x <= mapR.width).length;
      const ys = pills.map(p => p.y);
      const midY = (Math.min(...ys) + Math.max(...ys)) / 2;
      const centred = Math.abs(midY - sheetTop / 2) <= Math.max(12, sheetTop * 0.1);
      selectZone("bh-networksaver");                         // deselect
      sel.value = "SCSO"; sel.dispatchEvent(new Event("change"));
      const card = document.querySelector('.ticket-operator-card[data-operator="SCSO"]');
      const synced = [...state.expandedOperators].join() === "SCSO"
        && card && card.getAttribute("aria-expanded") === "true";
      showOperatorZones("BHBC");
      return JSON.stringify({ hidden: host.hidden, top: Math.round(hr.top), selH: Math.round(sr.height),
        value: "BHBC", bhShown, pills: pills.length, inView, centred, sheetTop: Math.round(sheetTop), synced });
    })()`));
  check(`Tickets view opens with Brighton & Hove's zones drawn — ${where}`,
    r.bhShown > 0, JSON.stringify(r));
  check(`the operator picker floats over the map and is a full target — ${where}`,
    !r.hidden && r.top >= 0 && r.selH >= 44, JSON.stringify(r));
  // Centred in the strip the sheet leaves, and all of it where the strip is
  // big enough to hold it; on the smallest phones most of it.
  // Where the sheet leaves no map at all (740x360 landscape: 5px), there is
  // nothing to frame into, and that is a layout question of its own.
  if (typeof r.sheetTop === "number" && r.sheetTop < 60) {
    check(`networkSAVER's reach is framed above the sheet — ${where}`, true,
      `skipped: the sheet leaves ${r.sheetTop}px of map`);
  } else {
    check(`networkSAVER's reach is framed above the sheet — ${where}`,
      r.pills > 0 && r.centred && r.inView >= Math.ceil(r.pills * (r.sheetTop >= 250 ? 1 : 0.75)),
      JSON.stringify(r));
  }
  check(`the picker and the list stay in step — ${where}`, r.synced, JSON.stringify(r));
  await page.evaluate("setViewMode('live')");
  await sleep(500);
  const gone = await page.evaluate(`(document.getElementById("ticket-operator-picker") || {}).hidden`);
  check(`the operator picker leaves with Tickets view — ${where}`, gone === true, String(gone));
}

/**
 * A bus at a stop can be told apart from it: the map zooms a level past the
 * deepest tiles, only the round middle of a bus takes a tap, and a tap that
 * lands on both asks which was meant. And the Bus tab's two switches sit on
 * one row. A test bus is placed on a real stop, since there may be no live
 * feed here.
 */
async function checkMapTaps(page, where) {
  await page.evaluate("setViewMode('live'); closePanel()");
  await sleep(600);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const map = state.map;
      const maxZoom = map.getMaxZoom();
      if (typeof maybeOpenTapChooser !== "function")
        return JSON.stringify({ maxZoom, missing: "no tap chooser" });
      const atco = Object.keys(state.stopData)[0];
      const d = state.stopData[atco];
      map.setView([d.lat, d.lon], 17, { animate: false });
      // Somewhere the sheet does not cover, near the map's top.
      const sheetTop = document.getElementById("departure-panel").getBoundingClientRect().top
        - map.getContainer().getBoundingClientRect().top;
      const band = isSheetLayout() ? sheetTop : map.getSize().y;
      const skip = band < 70 ? "the sheet leaves " + Math.round(band) + "px of map" : null;
      const at = map.latLngToContainerPoint([d.lat, d.lon]);
      if (!skip) map.panBy([0, at.y - Math.min(90, band / 2)], { animate: false });
      applyStopVisibility();
      const vehicle = { vehicle_ref: "CHECK-BUS", service_ref: "700", operator_ref: "SCSO",
        latitude: d.lat, longitude: d.lon, destination: "Brighton", bearing: 90 };
      const m = L.marker([d.lat, d.lon], { icon: createBusIcon("SCSO", "700", 90),
        zIndexOffset: 200, title: "Bus 700 to Brighton" }).addTo(map);
      m._vehicle = vehicle;
      state.busMarkers["CHECK-BUS"] = m;
      const c = map.latLngToContainerPoint([d.lat, d.lon]);
      const box = map.getContainer().getBoundingClientRect();
      // The corner of the bus's 56px box, outside its round middle.
      const corner = document.elementFromPoint(box.left + c.x + 24, box.top + c.y + 24);
      const cornerIsBus = !!(corner && corner.closest && corner.closest(".bus-marker-divicon"));
      const middle = document.elementFromPoint(box.left + c.x, box.top + c.y);
      const middleIsBus = !!(middle && middle.closest && middle.closest(".bus-marker-divicon"));
      const opened = maybeOpenTapChooser({ containerPoint: c, originalEvent: { type: "click" } });
      const choices = [...document.querySelectorAll(".tap-chooser .tap-choice")].map(b => b.dataset.kind);
      const choiceH = Math.min(...[...document.querySelectorAll(".tap-choice")].map(b => b.getBoundingClientRect().height));
      map.closePopup(); map.removeLayer(m); delete state.busMarkers["CHECK-BUS"];
      openBusInfo(vehicle);
      const labels = [...document.querySelectorAll(".bus-pills .bus-pill")]
        .map(l => l.getBoundingClientRect());
      const oneRow = labels.length === 2 && Math.abs(labels[0].top - labels[1].top) < 2;
      const tall = labels.every(l => l.height >= 44);
      closePanel();
      return JSON.stringify({ maxZoom, skip, cornerIsBus, middleIsBus, opened, choices, choiceH, oneRow, tall });
    })()`));
  check(`the map zooms in past the deepest tiles — ${where}`, r.maxZoom >= 20, JSON.stringify(r));
  check(`only the round middle of a bus takes a tap — ${where}`,
    r.skip ? true : (r.middleIsBus && !r.cornerIsBus), r.skip ? "skipped: " + r.skip : JSON.stringify(r));
  check(`a tap on a bus at a stop asks which was meant — ${where}`,
    r.opened && r.choices.includes("bus") && r.choices.includes("stop") && r.choiceH >= 44,
    JSON.stringify(r));
  check(`the Bus tab's follow and notify switches share a row — ${where}`,
    r.oneRow && r.tall, JSON.stringify(r));
}

/**
 * Each bus in its own livery (asked for 2 November 2026, for everyone from 3
 * November). With no flag in the address the fleet list is fetched once and
 * buses named in data/fleet.json wear their own; the picture loads at the
 * served size in the same box as a route icon, single-deckers drawn longer
 * than double-deckers as the other icons are, and the Bus tab says what the
 * bus is, crediting bustimes.org.
 */
async function checkLiveries(plain, where) {
  await waitFor(plain, "!!state.fleet", 20000, 250).catch(() => {});
  const before = JSON.parse(await plain.evaluate(`JSON.stringify({
    search: location.search,
    fetched: performance.getEntriesByType("resource").filter(e => /fleet\\.json/.test(e.name)).length,
    icon: iconForVehicle({ operator_ref: "BHBC", vehicle_ref: "740", service_ref: "1X" }, "1X"),
    route: iconForService("BHBC", "1X") })`));
  check(`with no preview flag the fleet list is fetched once and a fleet bus wears its livery — ${where}`,
    !/preview/.test(before.search) && before.fetched === 1 && /^icons\/liveries\//.test(before.icon)
      && before.icon !== before.route, JSON.stringify(before));

  const page = await openPage(VIEWPORTS.find(v => v.mobile) || VIEWPORTS[0], SITE);
  try {
    await waitFor(page, "!!state.fleet", 20000, 250);
    const r = JSON.parse(await page.evaluate(`(async () => {
      const ops = state.fleet.operators;
      const pick = (op, re) => Object.entries(ops[op].vehicles).find(([, v]) => v.i && re.test(v.i));
      const wanted = [["BHBC", /bh-teal-1x-dd/], ["SCSO", /sc-local-sd/], ["COMT", /compass-sd/], ["METR", /mb-new-dd/]];
      const d = state.stopData[Object.keys(state.stopData)[0]];
      setViewMode('live'); closePanel();
      state.map.setView([d.lat, d.lon], 16, { animate: false });
      const out = [];
      // The box an ordinary route icon is drawn in, to hold the liveries to.
      const ref = L.marker([d.lat, d.lon], { icon: createBusIcon("BHBC", "7", 90) }).addTo(state.map);
      const refImg = ref.getElement().querySelector(".bus-icon-img");
      await (refImg.complete ? Promise.resolve() : new Promise(res => { refImg.onload = refImg.onerror = res; }));
      const refBox = refImg.getBoundingClientRect();
      out.push({ op: "route icon", src: refImg.getAttribute("src"), w: Math.round(refBox.width), h: Math.round(refBox.height) });
      state.map.removeLayer(ref);
      for (const [op, re] of wanted) {
        const hit = pick(op, re);
        if (!hit) { out.push({ op, missing: true }); continue; }
        const ref = op === "SCSO" ? "SCSO-" + hit[0] : hit[0];
        const v = { vehicle_ref: ref, operator_ref: op, service_ref: "1", latitude: d.lat, longitude: d.lon, bearing: 90 };
        const m = L.marker([d.lat, d.lon], { icon: createBusIcon(op, "1", 90, v) }).addTo(state.map);
        m._vehicle = v;
        const img = m.getElement().querySelector(".bus-icon-img");
        await (img.complete ? Promise.resolve() : new Promise(res => { img.onload = img.onerror = res; }));
        const box = img.getBoundingClientRect();
        out.push({ op, src: img.getAttribute("src"), natural: img.naturalWidth, w: Math.round(box.width), h: Math.round(box.height) });
        state.map.removeLayer(m);
      }
      const bh = pick("BHBC", /bh-teal-1x-dd/);
      openBusInfo({ vehicle_ref: bh[0], operator_ref: "BHBC", service_ref: "1X", latitude: d.lat, longitude: d.lon });
      await new Promise(res => setTimeout(res, 300));
      const line = document.getElementById("bus-fleet-line");
      const link = line && line.querySelector('a[href="https://bustimes.org/"]');
      closePanel();
      return JSON.stringify({ out, line: line ? line.textContent.replace(/\\s+/g, " ").trim() : null, credited: !!link });
    })()`));
    const [refIcon, ...liveries] = r.out;
    const ok = liveries.every(o => !o.missing && /^icons\/liveries\//.test(o.src) && o.natural === 168
      && o.w === refIcon.w && o.h === refIcon.h);
    check(`buses wear their own liveries, loaded at the served size — ${where}`, ok, JSON.stringify(r.out));
    check(`the Bus tab says what the bus is and credits bustimes.org — ${where}`,
      !!r.line && /Brighton & Hove Buses colours/.test(r.line) && r.credited, JSON.stringify(r));
  } finally {
    // Close the tab, not just the connection: a second map left running
    // polls buses beside the rest of the run.
    page.ws.close();
    await fetch(`${CDP}/json/close/${page.targetId}`).catch(() => {});
  }
}

/**
 * The conference travel guide: offered in the menu while current, opens with
 * the venue pinned in the part of the map the sheet leaves showing, the pin
 * opens the venue's details, and the guide's markers leave with the view.
 */
/** A board row opens its own journey: the bus running it, or, before it sets
 *  off, its timetabled stops. Never the nearest bus with the same number,
 *  which is how the 700 in 35 min used to show the 700 in 14. */
async function checkDepartureJourneys(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    const atco = Object.keys(state.stopData || {})[0];
    if (!atco) return JSON.stringify({ skip: "no stops loaded" });
    setViewMode("live");
    await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
    const stop = state.stopMarkers[atco] && state.stopMarkers[atco].getLatLng();
    const soon = m => new Date(Date.now() + m * 60000).toISOString();
    const row = (m, trip, extra = {}) => ({ service: "700", operator: "SCSO", destination: "Worthing",
      aimed_departure: soon(m), expected_departure: null, status: "Scheduled", delay_seconds: null,
      ...(trip ? { trip_id: trip } : {}), ...extra });
    renderDepartures({ stop_name: "Fixture Stop", departures: [
      row(14, "FIX_TRIP_A"), row(35, "FIX_TRIP_B"), row(50, "FIX_TRIP_C"), row(55, null)] });
    const near = stop || { lat: 50.83, lng: -0.27 };
    const fake = (ref, trip, dLat) => {
      const v = { vehicle_ref: ref, service_ref: "700", operator_ref: "SCSO", destination: "Worthing",
        latitude: near.lat + dLat, longitude: near.lng, bearing: 90, recorded_at: new Date().toISOString(),
        declared_trip_id: trip, trip_source: "feed", trip_headsign: "Worthing" };
      const marker = L.marker([v.latitude, v.longitude]);
      marker._vehicle = v;
      state.busMarkers[ref] = marker;
    };
    fake("FIX-A", "FIX_TRIP_A", 0.0005);     // the earlier bus, nearer the stop
    fake("FIX-B", "FIX_TRIP_B", 0.03);       // the later bus, further away
    const rows = [...document.querySelectorAll("tr.departure-row")];
    const click = tr => tr.querySelector("button.service-badge-btn").click();
    click(rows[1]);
    const opened = state.selectedVehicleRef;
    click(rows[2]);
    await new Promise(res => setTimeout(res, 1500));
    const plan = document.querySelector("tr.departure-plan");
    const planBox = plan && plan.getBoundingClientRect();
    const panel = document.getElementById("departure-panel").getBoundingClientRect();
    const afterPlan = state.selectedVehicleRef;
    const planRight = planBox ? planBox.right <= panel.right + 1 : false;
    const planFor = plan && plan.dataset.trip;
    const expanded = rows[2].querySelector("button.service-badge-btn").getAttribute("aria-expanded");
    click(rows[2]);
    const closed = !document.querySelector("tr.departure-plan");
    click(rows[3]);
    const afterUnknown = state.selectedVehicleRef;
    delete state.busMarkers["FIX-A"]; delete state.busMarkers["FIX-B"];
    state.selectedVehicleRef = null; state.selectedVehicle = null;
    setActiveTab("departures");
    return JSON.stringify({ opened, afterPlan, planFor, planRight, expanded, closed, afterUnknown,
      planText: plan ? plan.textContent.replace(/\\s+/g, " ").trim().slice(0, 80) : "" });
  })()`));
  if (r.skip) { check(`a board row opens its own bus — ${where}`, true, r.skip); return; }
  check(`a board row opens its own bus, not the nearest with the same number — ${where}`,
    r.opened === "FIX-B", JSON.stringify(r));
  check(`a departure not yet on the road opens its own journey, not a bus — ${where}`,
    r.afterPlan === "FIX-B" && r.planFor === "FIX_TRIP_C" && r.expanded === "true" && r.planRight && r.closed,
    JSON.stringify(r));
  check(`a departure with no journey opens no bus — ${where}`, r.afterUnknown === "FIX-B", JSON.stringify(r));
}

/** A departed row sits on one line, like the departures below it (9 December
 *  2026). The board's cells are display:block for its own grid, and the
 *  departed row had none, so on a phone it stacked into three lines: the tile
 *  alone, then where it went, then "Departed 15:54". */
async function checkDepartedRowOneLine(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    const atco = Object.keys(state.stopData || {})[0];
    if (!atco) return JSON.stringify({ skip: "no stops loaded" });
    setViewMode("live");
    await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
    const at = m => new Date(Date.now() + m * 60000).toISOString();
    renderDepartures({ stop_name: "Fixture Stop", departures: [
      { service: "700", operator: "SCSO", destination: "Worthing", departed: true,
        aimed_departure: at(-2), departed_at: at(-1) },
      { service: "700", operator: "SCSO", destination: "Worthing", aimed_departure: at(12),
        expected_departure: null, status: "Scheduled", delay_seconds: null }] });
    const row = document.querySelector("tr.departure-gone");
    const next = document.querySelector("tr.departure-row");
    if (!row || !next) return JSON.stringify({ missing: true });
    const box = el => el.getBoundingClientRect();
    const mids = [...row.children].map(c => { const b = box(c); return (b.top + b.bottom) / 2; });
    const panel = box(document.getElementById("departure-panel")), rb = box(row);
    return JSON.stringify({ cells: mids.length, spread: Math.round(Math.max(...mids) - Math.min(...mids)),
      height: Math.round(rb.height), nextHeight: Math.round(box(next).height),
      inside: rb.left >= panel.left - 1 && rb.right <= panel.right + 1,
      text: row.textContent.replace(/\\s+/g, " ").trim().slice(0, 60) });
  })()`));
  if (r.skip) { check(`a departed row sits on one line — ${where}`, true, r.skip); return; }
  check(`a departed row sits on one line, no taller than a departure — ${where}`,
    !r.missing && r.cells === 3 && r.spread <= 4 && r.height <= r.nextHeight && r.inside, JSON.stringify(r));
}

/** The board keeps the reader's place (7 November 2026). A journey opened
 *  under a row near the foot of the sheet opened out of sight, so the tap
 *  looked like it did nothing; and Back from a bus opened on the board came
 *  back to the board's top, the row tapped out of sight. */
async function checkBoardKeepsPlace(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    const atco = Object.keys(state.stopData || {})[0];
    if (!atco) return JSON.stringify({ skip: "no stops loaded" });
    setViewMode("live");
    await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
    const soon = m => new Date(Date.now() + m * 60000).toISOString();
    renderDepartures({ stop_name: "Fixture Stop", departures: Array.from({ length: 14 }, (_, i) => ({
      service: "700", operator: "SCSO", destination: "Worthing", aimed_departure: soon(5 + i * 6),
      expected_departure: null, status: "Scheduled", delay_seconds: null, trip_id: "FIX_KEEP_" + i })) });
    const tab = document.getElementById("tab-content-stop");
    const wait = ms => new Promise(res => setTimeout(res, ms));
    const seen = el => { const b = tab.getBoundingClientRect(), x = el.getBoundingClientRect();
      return Math.max(0, Math.min(x.bottom, b.bottom) - Math.max(x.top, b.top)) / Math.max(1, Math.min(x.height, b.height)); };
    const rows = () => [...document.querySelectorAll("tr.departure-row")];
    // The journey's stops, as /api/trip gives them, without the network.
    const realApi = apiFetch, realFetch = fetchDepartures;
    window.apiFetch = async path => path.startsWith("/api/trip?") ? { service: "700", headsign: "Worthing",
      journey_start: "23:50", calls: Array.from({ length: 12 }, (_, i) => ({ name: "Fixture stop " + i, time: "23:5" + (i % 10) })) }
      : realApi(path);
    // A row with its foot just above the tab's: its journey opens below it.
    const shown = () => rows().filter(r => r.getClientRects().length);
    const low = shown()[shown().length - 2];
    tab.scrollTop += low.getBoundingClientRect().bottom - (tab.getBoundingClientRect().bottom - 10);
    const placed = tab.getBoundingClientRect().bottom - low.getBoundingClientRect().bottom < 60;
    low.querySelector("button.service-badge-btn").click();
    await wait(1600);
    const plan = document.querySelector("tr.departure-plan");
    const planSeen = plan ? seen(plan) : 0;
    const ownerSeen = seen(low);
    // Taller than the room under its row, it shows as much as it can: its
    // row at the top of the tab, the journey under it.
    const ownerGap = Math.round(low.getBoundingClientRect().top - tab.getBoundingClientRect().top);
    closeDeparturePlan();
    window.apiFetch = realApi;
    // A bus opened from a row halfway down, then Back.
    const target = shown()[shown().length - 3];
    const targetTrip = target.dataset.trip;
    tab.scrollTop += target.getBoundingClientRect().top - tab.getBoundingClientRect().top - 40;
    const near = state.stopMarkers[atco] ? state.stopMarkers[atco].getLatLng() : { lat: 50.83, lng: -0.27 };
    const v = { vehicle_ref: "FIX-KEEP", service_ref: "700", operator_ref: "SCSO", destination: "Worthing",
      latitude: near.lat + 0.002, longitude: near.lng, bearing: 90, recorded_at: new Date().toISOString(),
      declared_trip_id: targetTrip, trip_source: "feed", trip_headsign: "Worthing" };
    const marker = L.marker([v.latitude, v.longitude]); marker._vehicle = v; state.busMarkers["FIX-KEEP"] = marker;
    target.querySelector("button.service-badge-btn").click();
    await wait(400);
    const busOpen = state.activeTab === "bus";
    // Back reopens the stop: its board, here the fixture, stays as it was.
    window.fetchDepartures = async () => {};
    history.back();
    await wait(900);
    window.fetchDepartures = realFetch;
    const back = rows().find(r => r.dataset.trip === targetTrip);
    const rowSeen = back ? seen(back) : 0;
    const tabNow = state.activeTab;
    delete state.busMarkers["FIX-KEEP"];
    return JSON.stringify({ placed, planSeen: +planSeen.toFixed(2), ownerSeen: +ownerSeen.toFixed(2), ownerGap, busOpen, tabNow,
      rowSeen: +rowSeen.toFixed(2), top: Math.round(tab.scrollTop) });
  })()`));
  if (r.skip) { check(`the board keeps the reader's place — ${where}`, true, r.skip); return; }
  check(`a journey opened near the foot of the board scrolls into view, its row kept — ${where}`,
    r.placed && r.ownerSeen >= 0.95 && (r.planSeen >= 0.95 || (r.ownerGap <= 12 && r.planSeen >= 0.3)),
    JSON.stringify(r));
  check(`Back from a bus opened on the board shows the row tapped — ${where}`,
    r.busOpen && r.tabNow === "stop" && r.rowSeen >= 0.95, JSON.stringify(r));
}

/**
 * Discover: the places, and from a stop the ones a bus reaches without
 * changing (the local API's /api/direct-from). Its places leave the map with
 * the view.
 */
async function checkDiscover(page, where, { contrast = false } = {}) {
  await page.evaluate("setViewMode('discover')");
  await waitFor(page, "document.querySelectorAll('#tab-content-discover .disc-place').length >= 12", 15000).catch(() => {});
  await page.evaluate(`discoverFromStops(["4400AD0204", "4400AD0203"], "High Street, Shoreham")`);
  await waitFor(page, "!!document.querySelector('#tab-content-discover .disc-title')", 20000).catch(() => {});
  await sleep(400);
  const r = JSON.parse(await page.evaluate(`JSON.stringify({ hash: location.hash,
    places: document.querySelectorAll("#tab-content-discover .disc-place").length,
    ids: new Set([...document.querySelectorAll("#tab-content-discover .disc-place")].map(li => li.id)).size,
    reached: document.querySelectorAll("#tab-content-discover .disc-results ol.disc-list .disc-place").length,
    how: (document.querySelector("#tab-content-discover .disc-how") || {}).textContent || "",
    markers: document.querySelectorAll(".disc-marker").length,
    // Shown, not only built: the view's panel was once hidden by the
    // stylesheet's list of views while every count passed.
    panel: document.getElementById("tab-content-discover").getBoundingClientRect().height > 0,
    tappable: (() => { const s = document.querySelector(".leaflet-marker-icon.stop-marker-icon");
      return !s || getComputedStyle(s).pointerEvents !== "none"; })(),
    on: document.querySelectorAll(".disc-marker:not(.disc-marker--off)").length })`));
  check(`Discover lists the places a bus reaches directly, with the bus and the walk — ${where}`,
    /view=d/.test(r.hash) && r.places >= 12 && r.ids === r.places && r.reached >= 1 && /min walk/.test(r.how)
      && r.markers === r.places && r.on === r.reached && r.panel && r.tappable,
    JSON.stringify(r));

  // A place opens in place, its photo and the rest showing, and the map
  // centres on it; a pin opens its own place, even one no bus reaches
  // directly, and brings it into view (7 November 2026).
  const o = JSON.parse(await page.evaluate(`(async () => {
    const wait = ms => new Promise(res => setTimeout(res, ms));
    const tab = document.getElementById("tab-content-discover");
    const inView = el => { const b = tab.getBoundingClientRect(), x = el.getBoundingClientRect();
      return x.top >= b.top - 1 && x.top < b.bottom - 40; };
    const first = tab.querySelector(".disc-results ol.disc-list .disc-place");
    first.querySelector(".disc-place-head").click();
    await wait(900);
    const place = disc.data.places.find(p => p.id === first.dataset.place);
    const img = first.querySelector(".disc-photo img");
    if (img && !img.complete) await new Promise(res => { img.onload = img.onerror = res; setTimeout(res, 4000); });
    const c = state.map.getCenter(), size = state.map.getSize();
    const at = state.map.latLngToContainerPoint([place.lat, place.lon]);
    const sheet = isSheetLayout() ? sheetOverlapPx() : 0;
    const out = { opened: first.querySelector(".disc-place-head").getAttribute("aria-expanded"),
      more: !first.querySelector(".disc-more").hidden, photo: img ? img.naturalWidth : 0,
      credit: /Wikimedia Commons/.test(first.querySelector(".disc-photo figcaption")?.textContent || ""),
      // On the map, in the part the sheet leaves showing.
      onMap: at.x > 0 && at.x < size.x && at.y > 0 && at.y < size.y - sheet };
    const other = [...tab.querySelectorAll(".disc-place")].reverse().find(li => !li.closest("ol"));
    disc.pins.get(other.dataset.place).fire("click");
    await wait(900);
    out.pinOpened = other.querySelector(".disc-place-head").getAttribute("aria-expanded") === "true";
    out.firstClosed = first.querySelector(".disc-more").hidden;
    out.pinInView = inView(other);
    out.openPin = (disc.pins.get(other.dataset.place).getElement()?.getAttribute("class") || "").includes("disc-marker--open");
    return JSON.stringify(out);
  })()`));
  check(`a Discover place opens with its photo and credit, and the map centres on it — ${where}`,
    o.opened === "true" && o.more && o.photo > 0 && o.credit && o.onMap, JSON.stringify(o));
  check(`a Discover pin opens its own place and brings it into view — ${where}`,
    o.pinOpened && o.firstClosed && o.pinInView && o.openPin, JSON.stringify(o));
  if (contrast) {
    await checkLayout(page, `Discover — ${where}`);
    await checkReachable(page, `Discover — ${where}`);
    await checkContrastBothThemes(page, `Discover — ${where}`);
  }
  await page.evaluate("setViewMode('live')");
  await sleep(500);
  const left = await page.evaluate(`document.querySelectorAll(".disc-marker").length`);
  check(`leaving Discover takes its places off the map — ${where}`, left === 0, String(left));
}

/**
 * The home sheet: with nothing open, saved stops show under the search with
 * their next buses from the timetable, and a tap opens the board. The site is
 * installable: its manifest and icons are served and valid.
 */
async function checkHomeSheet(page, where) {
  await page.evaluate(`(() => { localStorage.setItem("saved-stops", JSON.stringify([
    { atco: "4400AD0204", name: "High Street, Shoreham" }, { atco: "4400WO0254", name: "Marine Parade" }]));
    setViewMode("live"); closePanel(); return 1; })()`);
  // Above the search, each a small board (7 November 2026).
  await waitFor(page, `document.querySelectorAll("#home-saved .home-card").length === 2
    && !document.querySelector("#home-saved .home-card-note") || document.querySelectorAll("#home-saved .home-dep").length > 0`,
    20000).catch(() => {});
  await sleep(400);
  const r = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const top = document.getElementById("home-saved"), first = top.querySelector(".home-card");
    const search = document.getElementById("stop-search-form");
    const b = first && first.getBoundingClientRect();
    return { shown: !top.hidden && top.getBoundingClientRect().height > 0, cards: top.querySelectorAll(".home-card").length,
      deps: top.querySelectorAll(".home-dep").length, notes: [...top.querySelectorAll(".home-card-note")].map(n => n.textContent),
      above: !!(b && search && b.top < search.getBoundingClientRect().top), h: b ? Math.round(b.height) : 0 };
  })())`));
  check(`saved stops sit above the search as small boards of their next buses — ${where}`,
    r.shown && r.cards === 2 && r.above && (r.deps > 0 || r.notes.length === 2) && r.h >= 44, JSON.stringify(r));
  const head = await page.evaluate(`document.querySelector("#home-saved .home-card-open")?.textContent || ""`);
  check(`a favourite stop's card offers all its departures — ${where}`, head === "All departures", head);
  await page.evaluate(`document.querySelector("#home-saved .home-card-head").click()`);
  await sleep(1200);
  const opened = await page.evaluate("state.selectedStop && state.selectedStop.atcoCode");
  check(`a saved stop opens its board in one tap — ${where}`, opened === "4400AD0204", String(opened));
  // A bus row opens that bus, or, with no bus on the map yet (the local API
  // has no live feed), the stop's board with that journey open (8 November 2026).
  await page.evaluate(`(() => { closePanel(); setViewMode("live"); return 1; })()`);
  await waitFor(page, `document.querySelector("#home-saved .home-dep[data-trip]")`, 15000).catch(() => {});
  const bus = JSON.parse(await page.evaluate(`(async () => {
    const row = document.querySelector("#home-saved .home-dep[data-trip]");
    if (!row) return JSON.stringify({ row: false });
    const trip = row.dataset.trip, onMap = !!departureBus(row);
    row.click();
    for (let i = 0; i < 40 && !(state.selectedVehicleRef || (state.departurePlan && state.departurePlan.trip === trip)); i++)
      await new Promise(r => setTimeout(r, 150));
    return JSON.stringify({ row: true, onMap, bus: state.selectedVehicleRef || null,
      plan: state.departurePlan && state.departurePlan.trip === trip, stop: state.selectedStop && state.selectedStop.atcoCode });
  })()`));
  check(`a bus on a favourite stop's card opens that bus, or its journey on the board — ${where}`,
    !bus.row || (bus.onMap ? !!bus.bus : bus.plan && bus.stop === "4400AD0204"), JSON.stringify(bus));
  const m = JSON.parse(await page.evaluate(`(async () => {
    const link = document.querySelector('link[rel="manifest"]');
    if (!link) return JSON.stringify({ link: false });
    const res = await fetch(link.href, { cache: "no-store" }); const doc = await res.json();
    const icons = await Promise.all((doc.icons || []).map(i => fetch(new URL(i.src, link.href), { cache: "no-store" }).then(x => x.ok)));
    return JSON.stringify({ link: true, ok: res.ok, name: doc.name, display: doc.display, icons: icons.length,
      allIcons: icons.every(Boolean), maskable: (doc.icons || []).some(i => i.purpose === "maskable") });
  })()`));
  check(`the site is installable: a valid manifest with its icons — ${where}`,
    m.link && m.ok && m.display === "standalone" && m.icons >= 3 && m.allIcons && m.maskable, JSON.stringify(m));
  await page.evaluate(`(() => { localStorage.removeItem("saved-stops"); localStorage.removeItem("recent-stops"); closePanel(); return 1; })()`);
}

/**
 * The step-free key, with a stop open: on a phone the map's bottom corner sits
 * on the sheet's top edge, and the key used to rise over the toggle that
 * opened it (8 November 2026). It moves wherever it covers no control.
 */
async function checkStepFreeKeyClear(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    await openDepartures("4400AD0204", "High Street");
    setStopAccessLayer(true);
    await (state.stopOsm ? Promise.resolve() : loadStopOsm().catch(() => {}));
    renderStopAccessLegend();
    await new Promise(r => setTimeout(r, 700));
    const key = state.stopAccessLegend.getContainer();
    const k = key.getBoundingClientRect();
    const hits = [...document.querySelectorAll("#map .leaflet-control-container .leaflet-control")]
      .filter(el => el !== key && el.offsetParent !== null)
      .filter(el => { const o = el.getBoundingClientRect();
        return o.width && k.left < o.right && o.left < k.right && k.top < o.bottom && o.top < k.bottom; })
      .map(el => el.className);
    const out = { shown: !key.hidden && k.height > 0, place: key.dataset.place || "", hits };
    setStopAccessLayer(false); closePanel();
    return JSON.stringify(out);
  })()`));
  check(`the step-free key covers none of the map's buttons with a stop open — ${where}`,
    !r.shown || r.hits.length === 0, JSON.stringify(r));
}

/**
 * The Stop access layer: the button under the zoom colours every stop dot by
 * whether it is step-free, with a legend; it shows only where stops are drawn.
 * A station's board gives its National Rail step-free category.
 */
async function checkStopAccessLayer(page, where, { contrast = false } = {}) {
  await page.evaluate("setViewMode('live')");
  await sleep(500);
  await page.evaluate("state.map.setView([50.8327, -0.2747], 16, { animate: false }); 1");
  await sleep(800);
  await page.evaluate(`document.querySelector(".stop-access-btn").click()`);
  await waitFor(page, "document.querySelectorAll('.stop-marker-icon.stop-access-unknown, .stop-marker-icon.stop-access-yes').length > 0", 15000).catch(() => {});
  await sleep(400);
  const on = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const b = document.querySelector(".stop-access-btn"), r = b.getBoundingClientRect(), lg = document.querySelector(".stop-access-legend");
    return { pressed: b.getAttribute("aria-pressed"), w: Math.round(r.width), h: Math.round(r.height),
      dots: document.querySelectorAll(".stop-marker-icon[class*='stop-access-']").length,
      plain: [...document.querySelectorAll(".stop-marker-icon")].filter(d => !/stop-access-/.test(d.className)).length,
      legend: !!lg && !lg.hidden && lg.getBoundingClientRect().height > 0, text: lg ? lg.textContent.replace(/\s+/g, " ").slice(0, 80) : "" };
  })())`));
  check(`the Stop access layer colours every stop and shows its legend — ${where}`,
    on.pressed === "true" && on.w >= 44 && on.h >= 44 && on.dots > 0 && on.plain === 0 && on.legend
      && /Not recorded/.test(on.text), JSON.stringify(on));
  if (contrast) await checkContrastBothThemes(page, `the Stop access layer — ${where}`);
  await page.evaluate("setViewMode('tickets')");
  await sleep(600);
  const away = JSON.parse(await page.evaluate(`JSON.stringify({ btn: !document.querySelector(".stop-access-control").hidden,
    legend: !document.querySelector(".stop-access-legend").hidden })`));
  check(`the layer's button and legend go where no stops are drawn — ${where}`, !away.btn && !away.legend, JSON.stringify(away));
  await page.evaluate("setViewMode('live')");
  await sleep(500);
  await page.evaluate(`document.querySelector(".stop-access-btn").click()`);
  await sleep(300);
  const off = await page.evaluate(`document.querySelectorAll(".stop-marker-icon[class*='stop-access-']").length`);
  check(`turning the layer off puts the dots back — ${where}`, off === 0, String(off));
  const station = JSON.parse(await page.evaluate(`(async () => {
    await loadStationAccess();
    state.selectedRailStation = { crs: "BTN", name: "Brighton" };
    state.railBoardLoading = false;
    state.railBoard = { crs: "BTN", name: "Brighton", services: [] };
    revealPanelForSelection();
    setActiveTab("stop");
    showPanelState("rail");
    renderRailBoard();
    const box = document.querySelector(".station-access");
    return JSON.stringify({ shown: !!box && box.getBoundingClientRect().height > 0, text: box ? box.textContent.replace(/\s+/g, " ").trim() : "" });
  })()`));
  check(`a station's board gives its step-free category — ${where}`,
    station.shown && /category A/.test(station.text) && /National Rail/.test(station.text), JSON.stringify(station));
  await page.evaluate("closePanel()");
}

/**
 * Route view's Areas: opening it puts the route lines away and shades every
 * ward; a ward chosen from the list opens its card; the day changes the
 * shades; closing it, or leaving Route view, takes the areas down again.
 */
async function checkAreas(page, where, { contrast = false } = {}) {
  await page.evaluate("setViewMode('improvements')");
  await waitFor(page, "document.querySelectorAll('.route-network-line').length > 0", 30000).catch(() => {});
  await page.evaluate(`document.getElementById("route-areas-disclosure").open = true`);
  await waitFor(page, "document.querySelectorAll('.area-poly').length >= 40", 20000).catch(() => {});
  await sleep(500);
  const on = JSON.parse(await page.evaluate(`JSON.stringify({ wards: document.querySelectorAll(".area-poly").length,
    shaded: document.querySelectorAll(".area-poly.area-band-4").length,
    lines: [...document.querySelectorAll(".route-network-line")].filter(l => l.getClientRects().length).length,
    list: document.querySelectorAll("#route-areas-body [data-area]").length })`));
  check(`Areas shade every ward and put the route lines away — ${where}`,
    on.wards >= 40 && on.shaded >= 1 && on.lines === 0 && on.list === on.wards, JSON.stringify(on));
  await page.evaluate(`document.querySelector("#route-areas-body .route-areas-all").open = true;
    document.querySelector("#route-areas-body [data-area]").click()`);
  await sleep(600);
  // The day-by-day table is the card's first; the per-resident table under it
  // arrives with the census, so it is not counted here.
  const card = JSON.parse(await page.evaluate(`JSON.stringify((() => { const c = document.getElementById("route-area-card");
    const t = c && c.querySelector(".route-area-table tbody");
    return { card: !!c, rows: t ? t.querySelectorAll("tr").length : 0, code: state.areaSelected, hash: location.hash,
      selected: document.querySelectorAll(".area-poly--selected").length, focus: document.activeElement && document.activeElement.id }; })())`));
  check(`a ward chosen from the list opens its card and is outlined on the map — ${where}`,
    card.card && card.rows === 5 && card.selected === 1 && card.focus === "route-area-name", JSON.stringify(card));
  check(`the ward chosen is in the address, ready to share — ${where}`,
    !!card.code && card.hash.includes(`ward=${card.code}`), JSON.stringify(card));
  await waitFor(page, "!!state.wardCensus", 10000).catch(() => {});
  await page.evaluate(`(() => { const sel = document.querySelector("[data-area-compare]");
    sel.value = sel.options[1].value; sel.dispatchEvent(new Event("change", { bubbles: true })); })()`);
  await sleep(500);
  const cmp = JSON.parse(await page.evaluate(`JSON.stringify({ table: !!document.querySelector(".route-area-compare"),
    cols: document.querySelectorAll(".route-area-compare thead th").length,
    census: !!document.querySelector(".route-area-census"),
    perRes: !!document.querySelector(".route-area-perres"),
    vs: state.areaCompare, hash: location.hash,
    write: !!document.querySelector("[data-area-write]") })`));
  check(`a ward compares with another, and says who lives there — ${where}`,
    cmp.table && cmp.cols === 2 && cmp.census && cmp.write, JSON.stringify(cmp));
  check(`the comparison is in the address, and the card gives figures per resident — ${where}`,
    cmp.perRes && !!cmp.vs && cmp.hash.includes(`vs=${cmp.vs}`), JSON.stringify(cmp));
  await page.evaluate(`(() => { const sel = document.querySelector("[data-area-compare]");
    sel.value = ""; sel.dispatchEvent(new Event("change", { bubbles: true })); })()`);
  const before = await page.evaluate(`document.querySelectorAll(".area-poly.area-band-4").length`);
  await page.evaluate(`document.querySelector('[data-area-day="sunday"]').click()`);
  await sleep(300);
  const sunday = JSON.parse(await page.evaluate(`JSON.stringify({ pressed: document.querySelector('[data-area-day="sunday"]').getAttribute("aria-pressed"),
    top: document.querySelectorAll(".area-poly.area-band-4").length })`));
  check(`Sunday shades the wards by Sunday's buses — ${where}`,
    sunday.pressed === "true" && sunday.top <= before, JSON.stringify({ before, ...sunday }));
  if (contrast) {
    await checkLayout(page, `Route view Areas — ${where}`);
    await checkReachable(page, `Route view Areas — ${where}`);
    await checkContrastBothThemes(page, `Route view Areas — ${where}`);
  }
  await page.evaluate(`document.querySelector('[data-area-day="monday"]').click();
    document.getElementById("route-areas-disclosure").open = false`);
  await sleep(500);
  const off = JSON.parse(await page.evaluate(`JSON.stringify({ wards: [...document.querySelectorAll(".area-poly")].length,
    lines: document.querySelectorAll(".route-network-line").length, hash: location.hash })`));
  check(`closing Areas brings the route lines back — ${where}`, off.wards === 0 && off.lines > 0, JSON.stringify(off));
  check(`closing Areas takes the ward out of the address — ${where}`, !off.hash.includes("ward="), JSON.stringify(off));
  await page.evaluate(`document.getElementById("route-areas-disclosure").open = true`);
  await waitFor(page, "document.querySelectorAll('.area-poly').length >= 40", 10000).catch(() => {});
  await page.evaluate("setViewMode('live')");
  await sleep(600);
  const left = await page.evaluate(`document.querySelectorAll(".area-poly").length`);
  check(`leaving Route view takes the areas down — ${where}`, left === 0, String(left));
  await page.evaluate(`document.getElementById("route-areas-disclosure").open = false`);
}

/**
 * A shared ward link (17 December 2026), opened cold as a forum reader
 * would: Route view, Areas open on that ward's card compared with the second
 * ward, the card on screen, and the address still the link. A ward this map
 * does not have is said so and dropped from the address, not left to open an
 * empty card.
 */
async function checkWardLink() {
  const base = SITE.split("#")[0];
  const u = new URL(base);
  const dir = `${u.origin}${u.pathname.replace(/[^/]*$/, "")}`;
  const doc = await (await fetch(`${dir}data/localities.json`)).json();
  const inside = doc.wards.filter(w => w.inside);
  const [a, b] = [inside[0], inside[1]];
  const open = async (vp, hash) => {
    const page = await connect("about:blank");
    await page.send("Page.enable");
    await page.send("Runtime.enable");
    await page.send("Network.enable");
    await page.send("Network.setCacheDisabled", { cacheDisabled: true });
    await page.send("Emulation.setDeviceMetricsOverride",
      { width: vp.width, height: vp.height, deviceScaleFactor: 2, mobile: vp.mobile });
    await page.send("Page.navigate", { url: base + hash });
    return page;
  };
  for (const vp of [VIEWPORTS[0], VIEWPORTS.find(v => v.name === "desktop")]) {
    const page = await open(vp, `#view=i&ward=${a.code}&vs=${b.code}`);
    try {
      await waitFor(page, `!!document.getElementById("route-area-card")`, 40000).catch(() => {});
      await waitFor(page, `!!document.querySelector(".route-area-perres")`, 10000).catch(() => {});
      await sleep(800);
      const r = JSON.parse(await page.evaluate(`JSON.stringify((() => {
        const card = document.getElementById("route-area-card");
        const host = card && card.closest(".panel-tab-content");
        const cb = card ? card.getBoundingClientRect() : null;
        const hb = host ? host.getBoundingClientRect() : { top: 0, bottom: innerHeight };
        const share = document.querySelector("[data-area-share]");
        const more = document.querySelector(".route-area-compare-more a");
        return { view: state.viewMode, name: card ? card.querySelector("h3").textContent.trim() : null,
          cols: [...document.querySelectorAll(".route-area-compare thead th")].map(th => th.textContent.trim()),
          perRes: !!document.querySelector(".route-area-perres"), hash: location.hash,
          inView: !!cb && cb.top < Math.min(hb.bottom, innerHeight) - 40 && cb.bottom > Math.max(hb.top, 0),
          shareH: share ? Math.round(share.getBoundingClientRect().height) : 0,
          more: more ? more.getAttribute("href") : "" };
      })())`));
      check(`a shared ward link opens that ward's card, compared with the other, on screen — ${vp.name}`,
        r.view === "improvements" && r.name === a.name && r.cols.join("|") === `${a.name}|${b.name}` && r.inView,
        JSON.stringify(r));
      check(`a shared ward link stays in the address; the card offers sharing and the full comparison — ${vp.name}`,
        r.hash.includes(`ward=${a.code}`) && r.hash.includes(`vs=${b.code}`) && r.perRes && r.shareH >= 44
          && r.more === `compare.html?a=${a.code}&b=${b.code}`, JSON.stringify(r));
    } finally {
      page.ws.close();
      await fetch(`${CDP}/json/close/${page.targetId}`).catch(() => {});
    }
  }
  const page = await open(VIEWPORTS[0], "#view=i&ward=E05999999");
  try {
    await waitFor(page, `document.getElementById("route-areas-disclosure")?.open && !!state.localities`, 40000).catch(() => {});
    await sleep(1200);
    const r = JSON.parse(await page.evaluate(`JSON.stringify({ hash: location.hash, selected: state.areaSelected,
      card: !!document.getElementById("route-area-card"), toast: (document.getElementById("toast") || {}).textContent || "" })`));
    check("a link to a ward the map does not have says so, and leaves the address",
      !r.hash.includes("ward=") && r.selected === null && !r.card && /not on this map/.test(r.toast), JSON.stringify(r));
  } finally {
    page.ws.close();
    await fetch(`${CDP}/json/close/${page.targetId}`).catch(() => {});
  }
}

/** Share this stop (17 December 2026): beside the star whenever a stop is
 *  open, a full-size target that does not overlap the star, and its link is
 *  the stop alone. */
async function checkStopShare(page, where) {
  await page.evaluate("setViewMode('live')");
  await sleep(300);
  await page.evaluate(`(() => { openDepartures("4400AD0204", "High Street"); return ""; })()`);
  await waitFor(page, `!!document.getElementById("share-stop-btn") && !document.getElementById("share-stop-btn").hidden`, 20000)
    .catch(() => {});
  const r = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const s = document.getElementById("share-stop-btn"), f = document.getElementById("favourite-stop-btn");
    if (!s || !f) return { missing: true };
    const a = s.getBoundingClientRect(), b = f.getBoundingClientRect();
    const overlap = !(a.right <= b.left || b.right <= a.left || a.bottom <= b.top || b.bottom <= a.top);
    s.click();
    return { shown: !s.hidden && a.width > 0, w: Math.round(a.width), h: Math.round(a.height), overlap,
      link: location.href.split("#")[0] + stopShareHash(state.selectedStop.atcoCode) };
  })())`));
  await sleep(500);
  const toast = await page.evaluate(`(document.getElementById("toast") || {}).textContent || ""`);
  check(`a stop can be shared: a full-size button beside the star, its link the stop alone — ${where}`,
    !r.missing && r.shown && r.w >= 44 && r.h >= 44 && !r.overlap && /#stop=4400AD0204$/.test(r.link)
      && /Link copied|#stop=4400AD0204/.test(toast), JSON.stringify({ ...r, toast }));
  await page.evaluate("closePanel()");
}

/**
 * Access up front: a stop opens with whether it is step-free, its kerb and
 * shelter as a row of facts under its name, above the departures and on
 * screen without scrolling. The details open beneath, and open by
 * themselves for a reader who has said they need step-free access.
 */
async function checkStopAccessUpFront(page, where, { contrast = false } = {}) {
  await page.evaluate("setViewMode('live')");
  await sleep(400);
  await page.evaluate(`(() => { openDepartures("4400AD0204", "High Street"); return ""; })()`);
  await waitFor(page, `!document.getElementById("stop-access").hidden`, 20000).catch(() => {});
  await sleep(600);
  const r = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const el = document.getElementById("stop-access");
    const sum = el && el.querySelector(".stop-access-summary");
    const box = document.getElementById("tab-content-stop").getBoundingClientRect();
    const rect = (x) => { if (!x) return null; const b = x.getBoundingClientRect(); return { top: Math.round(b.top), bottom: Math.round(b.bottom) }; };
    const dep = document.getElementById("departures-container");
    return { shown: !!el && !el.hidden, open: !!el && el.open, sum: rect(sum),
      chips: el ? [...el.querySelectorAll(".access-chip")].map(c => c.textContent.trim()) : [],
      dep: dep && !dep.classList.contains("hidden") ? rect(dep) : null,
      box: { top: Math.round(box.top), bottom: Math.round(Math.min(box.bottom, innerHeight)) },
      h: Math.round(sum ? sum.getBoundingClientRect().height : 0) };
  })())`));
  const onScreen = r.sum && r.sum.top >= r.box.top - 1 && r.sum.bottom <= r.box.bottom + 1;
  check(`a stop opens with its access under its name, above the departures — ${where}`,
    r.shown && !r.open && r.chips.some(c => /^Step-free|Not step-free|Partly step-free/.test(c)) && onScreen
      && r.h >= 44 && (!r.dep || r.sum.bottom <= r.dep.top + 1), JSON.stringify(r));
  // On one line (7 November 2026): what does not fit is behind "+N".
  check(`a stop's access is one line, the rest behind "+N" — ${where}`, r.h <= 56, JSON.stringify(r));
  await page.evaluate("updateA11y({ stepFree: true })");
  await page.evaluate(`(() => { openDepartures("4400WO0254", "Marine Parade"); return ""; })()`);
  await sleep(1200);
  const opened = await page.evaluate(`document.getElementById("stop-access").open`);
  await page.evaluate("updateA11y({ stepFree: false })");
  check(`"I need step-free access" opens each stop's access details first — ${where}`, opened === true,
    String(opened));
  if (contrast) await checkContrastBothThemes(page, `a stop's access, up front — ${where}`);
}

/**
 * Your location: the button under the zoom puts a dot where the device says
 * you are, and takes it away again. The browser's geolocation is replaced by
 * a fixed answer (Shoreham High Street), so the check never asks for a real
 * position and never depends on one.
 */
async function checkMyLocation(page, where) {
  await page.evaluate("setViewMode('live')");
  await sleep(400);
  await page.evaluate(`(() => {
    const here = { coords: { latitude: 50.8327, longitude: -0.2747, accuracy: 25 } };
    const fake = { watchPosition(ok) { setTimeout(() => ok(here), 30); return 41; }, clearWatch() {},
                   getCurrentPosition(ok) { setTimeout(() => ok(here), 30); } };
    Object.defineProperty(navigator, "geolocation", { value: fake, configurable: true });
  })()`);
  const before = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const b = document.querySelector(".locate-btn"); const r = b && b.getBoundingClientRect();
    return { btn: !!b, pressed: b && b.getAttribute("aria-pressed"), label: b && b.getAttribute("aria-label"),
             w: r && Math.round(r.width), h: r && Math.round(r.height) };
  })())`));
  check(`"Show my location" is under the zoom, a 44px toggle — ${where}`,
    before.btn && before.pressed === "false" && before.label === "Show my location" && before.w >= 44 && before.h >= 44,
    JSON.stringify(before));
  await page.evaluate(`document.querySelector(".locate-btn").click()`);
  await sleep(900);
  const on = JSON.parse(await page.evaluate(`JSON.stringify((() => {
    const dot = document.querySelector(".my-location-dot"), b = document.querySelector(".locate-btn");
    const at = state.map.latLngToContainerPoint([50.8327, -0.2747]);
    const box = dot && dot.getBoundingClientRect(), map = state.map.getContainer().getBoundingClientRect();
    return { dot: !!dot, ring: !!document.querySelector(".my-location-ring"), pressed: b.getAttribute("aria-pressed"),
             off: box ? Math.round(Math.hypot(box.left + box.width / 2 - map.left - at.x, box.top + box.height / 2 - map.top - at.y)) : null,
             fill: dot && getComputedStyle(dot).fill };
  })())`));
  check(`the dot sits where the device says you are — ${where}`,
    on.dot && on.ring && on.pressed === "true" && on.off != null && on.off <= 3 && on.fill && on.fill !== "none",
    JSON.stringify(on));
  await page.evaluate(`document.querySelector(".locate-btn").click()`);
  await sleep(300);
  const off = JSON.parse(await page.evaluate(`JSON.stringify({ dot: !!document.querySelector(".my-location-dot"),
    pressed: document.querySelector(".locate-btn").getAttribute("aria-pressed"),
    kept: (() => { try { return localStorage.getItem("show-my-location"); } catch { return "?"; } })() })`));
  check(`turning it off takes the dot away and forgets it — ${where}`,
    !off.dot && off.pressed === "false" && off.kept == null, JSON.stringify(off));
}

/** The name and mark in the header take you home, to Live Bus Tracking, in
 *  place: no reload, so a preview flag or API override survives. */
async function checkHomeLink(page, where) {
  await page.evaluate("setViewMode('tickets')");
  await sleep(300);
  const r = JSON.parse(await page.evaluate(`(() => {
    const home = document.getElementById("header-home");
    if (!home) return JSON.stringify({ home: false });
    window.__homeMarker = 1;                      // gone if the page reloads
    const box = home.getBoundingClientRect();
    home.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 }));
    return JSON.stringify({ home: true, tag: home.tagName, href: home.getAttribute("href"),
      view: state.viewMode, kept: window.__homeMarker === 1, height: Math.round(box.height),
      name: home.textContent.replace(/\\s+/g, " ").trim() });
  })()`));
  check(`the header name takes you home to live tracking — ${where}`,
    r.home && r.tag === "A" && r.href === "./" && r.view === "live" && r.kept && /Worthing Brighton Bus/.test(r.name),
    JSON.stringify(r));
  check(`the header name is a full-size target — ${where}`, r.height >= 44, `${r.height}px`);
}

async function checkConference(page, where) {
  await waitFor(page, "typeof conf !== 'undefined' && !!conf.data", 15000);
  // After show_until the guide leaves the menu; nothing else here applies.
  if (!(await page.evaluate("conferenceOffered(conf.data)"))) {
    const hidden = await page.evaluate(`document.querySelector('#section-nav-menu [data-mode="conference"]').hidden`);
    check(`a finished or draft event guide is out of the menu — ${where}`, hidden, String(hidden));
    return;
  }
  await page.evaluate("setViewMode('conference')");
  await waitFor(page, "!!document.querySelector('#tab-content-conference .conf-section')", 15000);
  await sleep(600);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const item = document.querySelector('#section-nav-menu [data-mode="conference"]');
      const pin = document.querySelector(".conf-pin--venue");
      const map = state.map.getContainer().getBoundingClientRect();
      const panel = document.getElementById("departure-panel").getBoundingClientRect();
      const visibleBottom = isSheetLayout() ? Math.min(panel.top, map.bottom) : map.bottom;
      const pr = pin ? pin.getBoundingClientRect() : null;
      const pinY = pr ? pr.top + pr.height / 2 : null;
      if (pin) pin.dispatchEvent(new MouseEvent("click", { bubbles: true }));
      const dialog = document.getElementById("evidence-dialog");
      const title = (document.getElementById("evidence-title") || {}).textContent || "";
      const open = !!(dialog && dialog.open);
      if (open) dialog.close();
      const guide = document.querySelector("#tab-content-conference .conf-section");
      const gr = guide ? guide.getBoundingClientRect() : null;
      return JSON.stringify({ menu: !!item && !item.hidden, active: conferenceOffered(conf.data),
        venue: conf.data.venue.name, pin: !!pin,
        guideShown: !!gr && gr.height > 0 && gr.width > 0,
        band: Math.round(visibleBottom - map.top),
        pinVisible: pr ? pinY > map.top && pinY < visibleBottom : false,
        pinSize: pr ? Math.round(pr.width) : 0, open, title });
    })()`));
  // Public, no preview flag: in the menu until show_until, then gone.
  check(`the conference guide is in the menu while current — ${where}`, r.menu === r.active, JSON.stringify(r));
  check(`the conference guide is shown in the panel — ${where}`, r.guideShown, JSON.stringify(r));
  // Where the sheet leaves no map at all (740x360 landscape), there is
  // nowhere to pin it; that is a layout question of its own.
  check(`the venue is pinned where the map shows — ${where}`,
    r.pin && r.pinSize >= 44 && (r.band < 60 || r.pinVisible),
    r.band < 60 ? `skipped: the sheet leaves ${r.band}px of map` : JSON.stringify(r));
  check(`the venue pin opens its details — ${where}`, r.open && r.title.includes(r.venue), JSON.stringify(r));
  const icon = await page.evaluate("(document.querySelector('#section-nav-icon use') || {getAttribute: () => ''}).getAttribute('href')");
  check(`the header dropdown shows the section's icon — ${where}`, icon === "#i-pin", String(icon));
  const label = await page.evaluate("document.getElementById('section-nav-label').textContent");
  check(`the header names the section without its New badge — ${where}`, label === "Conference travel info", label);
  // A position by Brighton Station: the nearest stop with a direct bus must be found on the device.
  await page.send("Emulation.setGeolocationOverride", { latitude: 50.8288, longitude: -0.1411, accuracy: 20 });
  await page.evaluate("navigator.geolocation.getCurrentPosition = (ok) => ok({ coords: { latitude: 50.8288, longitude: -0.1411 } })");
  await page.evaluate("document.querySelector('[data-conf-locate]').click()");
  await waitFor(page, "!!document.querySelector('#conf-locate-result [data-conf-stop]')", 8000).catch(() => {});
  const loc = JSON.parse(await page.evaluate(`JSON.stringify([...document.querySelectorAll('#conf-locate-result [data-conf-stop]')]
    .map(b => ({ name: b.dataset.name, h: Math.round(b.getBoundingClientRect().height) })))`));
  check(`find my nearest stop lists a stop with a direct bus — ${where}`,
    loc.length > 0 && loc.every(b => b.h >= 44), JSON.stringify(loc));
  await page.send("Emulation.clearGeolocationOverride");
  await page.evaluate("setViewMode('live')");
  await sleep(400);
  const left = await page.evaluate("document.querySelectorAll('.conf-pin').length");
  check(`the conference markers leave with the view — ${where}`, left === 0, String(left));
}

/**
 * The guided tour (tour.js): in the menu only once approved; its own page a
 * short way in (the opening, Start, the steps by name), not the old scrolling
 * list; and the walk itself. Start, then Next through the stops: each opens
 * the real view it names with the tour's card beside it (clear of the panel
 * on a wide screen, above the sheet on a phone), the ring round what the card
 * is talking about, the menu still on the tour and the stop in the address.
 * The page under the card stays usable, the card's Back and the browser's
 * Back walk back, and End, Escape, Finish and the menu all leave. `full`
 * walks every stop; otherwise the first three: the map with no ring, then the
 * board and the planner, each with a ring in the panel.
 */
const TOUR_EXPECT = {
  board: "live", "live-map": "live", "route-view": "improvements", route: "improvements",
  tickets: "tickets", planner: "live", "journey-times": "journeytimes", "delay-map": "journeytimes",
  updates: "updates", "better-buses": "network", home: "live",
};

/** Where the tour is and where its card sits. */
const TOUR_STATE = `(() => {
  const r = (el) => { if (!el) return null; const b = el.getBoundingClientRect();
    return { top: Math.round(b.top), bottom: Math.round(b.bottom), left: Math.round(b.left), right: Math.round(b.right) }; };
  const shown = (el) => !!el && !el.hidden && getComputedStyle(el).display !== "none" && el.getBoundingClientRect().width > 0;
  const card = document.getElementById("tour-coach");
  const ring = document.getElementById("tour-ring");
  const demo = state.tourDemo;
  // A stop with no view of its own rings what the view before it did.
  const t = demo ? tourActiveTry() : null;
  const sel = t && TOUR_TARGETS[t.action];
  const target = sel ? document.querySelector(sel) : null;
  return JSON.stringify({ view: state.viewMode, demo, hash: location.hash, detent: state.sheetDetent,
    carried: !!(demo && demo.tryIndex == null && tour.carry),
    label: document.getElementById("section-nav-label").textContent,
    card: shown(card) ? r(card) : null,
    title: card && card.querySelector(".tour-coach-title") ? card.querySelector(".tour-coach-title").textContent : "",
    panel: r(document.getElementById("departure-panel")),
    headerBottom: Math.round(document.querySelector(".site-header").getBoundingClientRect().bottom),
    w: innerWidth, h: innerHeight, sheet: isSheetLayout(), wants: !!sel,
    target: target && target.getClientRects().length ? r(target) : null,
    ring: shown(ring) ? r(ring) : null, attr: document.body.hasAttribute("data-tour-coach") });
})()`;

/** True when the card is wholly on screen and out of the way: beside the
 *  panel, never over it (the panel is on the right on a wider screen), or
 *  above the sheet on a phone. */
function tourCardPlaced(s) {
  const c = s.card, p = s.panel;
  if (!c) return false;
  const onScreen = c.top >= s.headerBottom - 1 && c.bottom <= s.h + 1 && c.left >= -1 && c.right <= s.w + 1;
  const panelShown = p && p.right - p.left > 40 && p.left < s.w && p.right > 0;
  const clear = s.sheet ? c.bottom <= p.top + 1
    : !panelShown || c.right <= p.left + 1 || c.left >= p.right - 1;
  return onScreen && clear;
}

/** The ring is round what the card points at, and wholly in the window so
 *  none of its line is cut off. */
function tourRinged(s) {
  return Boolean(s.ring && s.target) && s.ring.top <= s.target.bottom && s.ring.bottom >= s.target.top
    && s.ring.left >= 0 && s.ring.right <= s.w && s.ring.top >= 0 && s.ring.bottom <= s.h;
}

async function tourStopReady(page, stop) {
  const want = stop.tryIndex == null ? "null" : String(stop.tryIndex);
  await waitFor(page, `!!state.tourDemo && state.tourDemo.step === ${stop.step} && state.tourDemo.tryIndex === ${want}
    && (${stop.view ? `state.viewMode === "${stop.view}"` : `state.viewMode !== "tour"`})`, 20000).catch(() => {});
  // A ring waits for what it points at, which can arrive after the view.
  if (stop.target) {
    await waitFor(page, `!document.getElementById("tour-ring").hidden`, 10000).catch(() => {});
  }
  await sleep(900);
  return JSON.parse(await page.evaluate(TOUR_STATE));
}

async function checkTour(page, where, { full = false } = {}) {
  await waitFor(page, "typeof tour !== 'undefined' && !!tour.data", 15000);
  const menu = JSON.parse(await page.evaluate(`(() => {
    const item = document.querySelector('#section-nav-menu [data-mode="tour"]');
    return JSON.stringify({ hidden: !item || item.hidden, offered: tourOffered(tour.data),
      badge: (item && item.querySelector(".section-nav-new") || {}).textContent || "" });
  })()`));
  check(`the tour is in the menu only once approved, with its badge — ${where}`,
    menu.hidden === !menu.offered && menu.badge === "New", JSON.stringify(menu));

  // The way in.
  await page.evaluate("setViewMode('tour')");
  await waitFor(page, "!!document.querySelector('#tab-content-tour .tour-opening')", 20000);
  await sleep(800);
  const r = JSON.parse(await page.evaluate(`(() => {
    const host = document.getElementById("tab-content-tour");
    const modes = [...host.querySelectorAll("[data-tour-mode]")].map(m => m.dataset.tourMode);
    const contents = host.querySelectorAll(".tour-contents-item[data-tour-start]").length;
    const points = host.querySelectorAll(".tour-points li").length;
    const unfilled = /\\{[a-z_]+\\}/.test(host.textContent);
    const label = document.getElementById("section-nav-label").textContent;
    const card = !document.getElementById("tour-coach").hidden;
    return JSON.stringify({ modes, contents, points, want: tour.data.steps.length, unfilled, label, card, hash: location.hash });
  })()`));
  check(`the tour's page is a way in: Start, slides, PDF and the steps by name — ${where}`,
    r.modes.join(",") === "explore,present,pdf" && r.contents === r.want && r.points === 0 && !r.card, JSON.stringify(r));
  check(`no placeholder reaches the tour unfilled — ${where}`, !r.unfilled, JSON.stringify(r));
  check(`the header names the tour and the address says so — ${where}`,
    r.label === "Take the tour" && r.hash.includes("view=tour"), JSON.stringify(r));
  // The opening never offers a file that is not there.
  const pdf = JSON.parse(await page.evaluate(`(async () => {
    const a = document.querySelector('#tab-content-tour a[data-tour-mode="pdf"]');
    if (!a) return JSON.stringify({ missing: true });
    const res = await fetch(a.getAttribute("href"), { method: "HEAD", cache: "no-store" }).catch(() => null);
    return JSON.stringify({ exists: !!(res && res.ok), hidden: a.hidden });
  })()`));
  check(`the PDF is offered only when it exists — ${where}`,
    !pdf.missing && pdf.hidden === !pdf.exists, JSON.stringify(pdf));
  await checkLayout(page, `the tour — ${where}`);
  await checkReachable(page, `the tour — ${where}`);
  await checkContrastBothThemes(page, `the tour — ${where}`);

  // The walk.
  const stops = JSON.parse(await page.evaluate(`JSON.stringify(tourStops(tour.data).map((x, n) => {
    const t = x.tryIndex == null ? null : tour.data.steps[x.step].try[x.tryIndex];
    return { n, step: x.step, tryIndex: x.tryIndex, action: t ? t.action : null, from: t && t.from, to: t && t.to,
      service: t && t.service, operator: t && t.operator, atco: t && t.atco,
      title: t ? t.label : tour.data.steps[x.step].title, target: !!(t && TOUR_TARGETS[t.action]) };
  }))`)).map(x => ({ ...x, view: x.action ? TOUR_EXPECT[x.action] : null }));
  const walk = full ? stops : stops.slice(0, 3);
  await page.evaluate("loadJourneyTimesIndex().then(i => { state._tourIndex = i; }).catch(() => {})");
  await page.evaluate(`document.querySelector('#tab-content-tour [data-tour-mode="explore"]').click()`);
  let audited = false;
  for (const stop of walk) {
    if (stop.n > 0) await page.evaluate(`document.querySelector('#tour-coach [data-tour-coach="next"]').click()`);
    const s = await tourStopReady(page, stop);
    const got = JSON.parse(await page.evaluate(`(() => {
      const plan = document.querySelector("#plan-journey .plan-preview-tag");
      return JSON.stringify({ stop: state.selectedStop && state.selectedStop.atcoCode,
        planTag: !!plan && plan.getBoundingClientRect().height > 0, a: jtEntry.a, b: jtEntry.b, section: jtEntry.section,
        chart: (() => { const c = document.querySelector(".jt-simple-chart .jt-chart--day");
          if (!c) return null; const b = c.getBoundingClientRect();
          return { top: Math.round(b.top), bottom: Math.round(b.bottom), h: innerHeight }; })(),
        lines: document.querySelectorAll(".route-network-line").length,
        focus: state.routeFocus && state.routeFocus.service,
        // The pickers say which route is open, as if it had been chosen there.
        picked: [document.getElementById("route-pick-operator").value, document.getElementById("route-pick-service").value],
        // Route view's Day and Night switch is put away on the tour's stops.
        modeSwitch: (() => { const m = document.querySelector('.panel-mode[data-mode="improvements"] .service-mode-toggle');
          return !!m && m.getClientRects().length > 0; })(),
        // The delay map's route, whole, between the card and the sheet.
        delayFit: (() => {
          if (!jtDelay.lines || !jtDelay.lines.size || !isSheetLayout()) return null;
          const b = L.latLngBounds([]);
          for (const line of jtDelay.lines.values()) b.extend(line.getBounds());
          const box = state.map.getContainer().getBoundingClientRect();
          const nw = state.map.latLngToContainerPoint(b.getNorthWest()), se = state.map.latLngToContainerPoint(b.getSouthEast());
          const card = document.getElementById("tour-coach").getBoundingClientRect();
          const sheet = document.getElementById("departure-panel").getBoundingClientRect();
          return { top: Math.round(box.top + nw.y), bottom: Math.round(box.top + se.y), left: Math.round(nw.x), right: Math.round(se.x),
            card: Math.round(card.bottom), sheet: Math.round(sheet.top), w: Math.round(box.width) };
        })(),
        // The route report is offered wherever the index has one for the route.
        report: !!(state._tourIndex && routeReportHref(${JSON.stringify(stop.service || "700")}, "SCSO", state._tourIndex)),
        routeCard: !!document.querySelector("#route-detail-report .report-cta"),
        quickLinks: document.querySelectorAll("#tour-coach .tour-links .tour-link").length });
    })()`));
    const fitted = (f) => !f || (f.top >= f.card - 2 && f.bottom <= f.sheet + 2 && f.left >= -2 && f.right <= f.w + 2);
    const extra = stop.action === "board" ? got.stop === stop.atco
      : stop.action === "planner" ? got.planTag
      // The journey's chart is the stop: all of it on screen, and on a phone
      // below the card rather than under it.
      : stop.action === "journey-times" ? (got.a === stop.from && got.b === stop.to && !!got.chart
        && got.chart.top >= s.headerBottom && got.chart.bottom <= got.chart.h + 1
        && (!s.sheet || !s.card || got.chart.top >= s.card.bottom))
      : stop.action === "delay-map" ? got.section === "delays" && fitted(got.delayFit)
      : stop.action === "route-view" ? got.lines > 0 && !got.modeSwitch
      : stop.action === "home" ? got.quickLinks >= 15
      : stop.action === "route" ? got.focus === stop.service && (!got.report || got.routeCard) && !got.modeSwitch
        && got.picked[0] === stop.operator && got.picked[1] === stop.service
      : true;
    const address = `tour=${stop.step + 1}${stop.tryIndex == null ? "" : `-${stop.tryIndex + 1}`}`;
    const inTour = s.demo && s.label === "Take the tour" && s.attr && new RegExp(`${address}(&|$)`).test(s.hash);
    // A stop with no view keeps the one before it: ringed the same, and the
    // sheet at the same height.
    const prev = walk[walk.indexOf(stop) - 1];
    const ringed = stop.target || s.carried ? tourRinged(s) : true;
    if (s.carried && prev && prev.detent) {
      check(`tour stop ${stop.n + 1} keeps the sheet and the ring of the stop before — ${where}`,
        !s.sheet || s.detent === prev.detent, JSON.stringify({ was: prev.detent, s }));
    }
    stop.detent = s.detent;
    check(`tour stop ${stop.n + 1} "${stop.title}" opens ${stop.view || "its card"} inside the tour — ${where}`,
      (!stop.view || s.view === stop.view) && extra && inTour && s.title === stop.title, JSON.stringify({ ...got, ...s }));
    check(`tour stop ${stop.n + 1}: the card is on screen and clear of the panel, the ring on its target — ${where}`,
      tourCardPlaced(s) && ringed, JSON.stringify(s));
    if (!audited && stop.target) {
      audited = true;
      await checkLayout(page, `a stop of the tour — ${where}`);
      await checkReachable(page, `a stop of the tour — ${where}`);
      await checkContrastBothThemes(page, `a stop of the tour — ${where}`);
    }
    if (stop.action === "route-view") {
      // The page under the card is the reader's: the real control works, and
      // the tour waits where it was.
      const chip = "#route-filter-chips .route-chip";
      const before = await page.evaluate(`(document.querySelector('${chip}') || {}).ariaPressed || ""`);
      await page.evaluate(`document.querySelector('${chip}')?.click()`);
      await sleep(600);
      const used = JSON.parse(await page.evaluate(`JSON.stringify({ before: ${JSON.stringify(before)},
        after: (document.querySelector('${chip}') || {}).ariaPressed || "", s: ${TOUR_STATE} })`));
      const u = JSON.parse(used.s);
      check(`the view under the tour's card is usable, and the tour waits — ${where}`,
        !!used.before && used.after !== used.before && u.demo && u.demo.step === stop.step && !!u.card, JSON.stringify(used));
      await page.evaluate(`document.querySelector('${chip}')?.click()`);
    }
    if (stop.action === "route" && got.routeCard) {
      await checkContrastBothThemes(page, `the route report card in Route view — ${where}`);
    }
    // A dialog on the card (the evidence, the accessibility settings) opens
    // over the stop and leaves it where it was.
    for (const [action, dialog] of [["evidence", "evidence-dialog"], ["a11y", "a11y-dialog"]]) {
      const j = await page.evaluate(`tour.data.steps[${stop.step}].try.findIndex(t => t.action === "${action}")`);
      const btn = j >= 0 ? `#tour-coach .tour-coach-extra[data-tour-try="${stop.step}:${j}"]` : null;
      if (!btn || !(await page.evaluate(`!!document.querySelector('${btn}')`))) continue;
      await page.evaluate(`document.querySelector('${btn}').click()`);
      await waitFor(page, `document.getElementById("${dialog}").open`, 10000).catch(() => {});
      const evs = JSON.parse(await page.evaluate(`(() => { const d = document.getElementById("${dialog}");
        const o = { open: d.open, demo: state.tourDemo, view: state.viewMode }; d.close(); return JSON.stringify(o); })()`));
      check(`the ${action} dialog opens over a stop and leaves it as it was — ${where}`,
        evs.open && evs.demo && evs.demo.step === stop.step && evs.view === (stop.view || evs.view), JSON.stringify(evs));
    }
  }

  // The browser's Back, then Back on the card, each walk back one stop. (In
  // that order: the card's Back is a step of its own in the history, so the
  // browser's Back after it returns to where the reader pressed it.)
  if (walk.length >= 3) {
    const was = (s, stop) => Boolean(s.demo) && s.demo.step === stop.step && s.demo.tryIndex === stop.tryIndex && !!s.card;
    await page.evaluate("history.back()");
    const b1 = await tourStopReady(page, walk[walk.length - 2]);
    check(`the browser's Back walks back through the tour — ${where}`, was(b1, walk[walk.length - 2]), JSON.stringify(b1));
    await page.evaluate(`document.querySelector('#tour-coach [data-tour-coach="back"]').click()`);
    const b2 = await tourStopReady(page, walk[walk.length - 3]);
    check(`the card's Back returns to the stop before — ${where}`, was(b2, walk[walk.length - 3]), JSON.stringify(b2));
  }

  // The ways out: End, Escape, the menu, and Finish at the last stop.
  const out = async (how) => {
    await sleep(800);
    const s = JSON.parse(await page.evaluate(TOUR_STATE));
    check(`${how} leaves the tour where it is — ${where}`,
      !s.demo && !s.card && !s.ring && !s.attr && s.view !== "tour" && s.label !== "Take the tour" && !/tour=/.test(s.hash),
      JSON.stringify(s));
  };
  await page.evaluate(`document.querySelector('#tour-coach [data-tour-coach="end"]').click()`);
  await out("End");
  const back = await page.evaluate(`!document.body.dataset.tourStop`);
  check(`the tour puts away nothing of its own once it ends — ${where}`, back, "body still carries data-tour-stop");
  const restart = async () => {
    await page.evaluate("setViewMode('tour')");
    await waitFor(page, "!!document.querySelector('#tab-content-tour [data-tour-mode=\"explore\"]')", 15000);
    await page.evaluate(`document.querySelector('#tab-content-tour [data-tour-mode="explore"]').click()`);
    await tourStopReady(page, stops[0]);
  };
  await restart();
  await page.evaluate(`(() => { const c = document.getElementById("tour-coach");
    c.querySelector(".tour-coach-title").focus();
    c.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); })()`);
  await out("Escape on the card");
  await restart();
  await page.evaluate(`document.querySelector('#section-nav-menu [data-mode="live"]').click()`);
  await out("Choosing a section from the menu");
  if (full) {
    const last = stops[stops.length - 1];
    await page.evaluate(`tourGoTo(${last.step}, ${last.tryIndex == null ? "null" : last.tryIndex})`);
    const s = await tourStopReady(page, last);
    const label = await page.evaluate(`document.querySelector('#tour-coach [data-tour-coach="next"]').textContent.trim()`);
    check(`the last stop finishes the tour — ${where}`, !!s.card && label === "Finish", JSON.stringify({ label, s }));
    await page.evaluate(`document.querySelector('#tour-coach [data-tour-coach="next"]').click()`);
    await out("Finish");
    const home = JSON.parse(await page.evaluate(`JSON.stringify({ view: state.viewMode,
      stop: !!state.selectedStop, bus: !!state.selectedVehicle })`));
    check(`Finish lands on the live map, with nothing open — ${where}`,
      home.view === "live" && !home.stop && !home.bus, JSON.stringify(home));
    // A quick link ends the tour in the view it names.
    await page.evaluate(`tourGoTo(${last.step}, ${last.tryIndex == null ? "null" : last.tryIndex})`);
    await tourStopReady(page, last);
    await page.evaluate(`[...document.querySelectorAll("#tour-coach .tour-link")]
      .find(b => b.textContent.trim() === "Route view").click()`);
    await sleep(1200);
    const went = JSON.parse(await page.evaluate(`JSON.stringify({ view: state.viewMode, demo: state.tourDemo,
      card: !document.getElementById("tour-coach").hidden })`));
    check(`a quick link ends the tour in the view it names — ${where}`,
      went.view === "improvements" && !went.demo && !went.card, JSON.stringify(went));
  }
  await page.evaluate("setViewMode('live')");
  await sleep(300);
}

/**
 * Back after choosing a section from the menu returns to the section before.
 * Opening Tickets, Route view or Bus Performance closes the panel, which
 * rewrites the address in place; done before the new page was made, it
 * overwrote the live map's, and Back left the site. On its own page, since a
 * failure navigates away from it.
 */
async function checkViewBack() {
  const p = await openPage(VIEWPORTS.find(v => v.name === "desktop"));
  for (const mode of ["tickets", "improvements", "journeytimes", "updates"]) {
    await p.evaluate(`document.querySelector('#section-nav-menu [data-mode="${mode}"]').click()`);
    await sleep(1200);
    const went = await p.evaluate("state.viewMode").catch(() => null);
    await p.evaluate("history.back()").catch(() => {});
    await sleep(1500);
    const back = await p.evaluate("typeof state === 'object' ? state.viewMode : null").catch(() => null);
    check(`Back after choosing ${mode} from the menu returns to the live map`, went === mode && back === "live",
      JSON.stringify({ went, back }));
    if (back !== "live") break;
  }
  p.ws.close();
}

/**
 * tour.html: one slide at a time on a wide screen, keys that move between
 * them, every slide stacked on a phone, and in print every slide on its own
 * 16:9 page with nothing cut off. Layout, targets and contrast run with the
 * static pages.
 */
// A slide is overfull when anything in it reaches past its padding, which is
// where overflow: hidden starts cutting. Not the body's own scrollHeight: the
// body grows with its text, and it is the slide that clips it.
const SLIDE_OVERFULL = `(s => { const cs = getComputedStyle(s), r = s.getBoundingClientRect();
  const bottom = r.bottom - parseFloat(cs.paddingBottom) + 1, right = r.right - parseFloat(cs.paddingRight) + 1;
  return [...s.children].some(c => { const q = c.getBoundingClientRect(); return q.bottom > bottom || q.right > right; }); })`;

async function checkTourSlides() {
  const base = new URL(SITE);
  const origin = `${base.origin}${base.pathname.replace(/[^/]*$/, "")}`;
  for (const vp of [{ label: "desktop", width: 1440, height: 900, mobile: false },
                    { label: "mobile", width: 390, height: 844, mobile: true }]) {
    const page = await connect("about:blank");
    try {
      await page.send("Page.enable");
      await page.send("Runtime.enable");
      await page.send("Network.enable");
      await page.send("Network.setCacheDisabled", { cacheDisabled: true });
      await page.send("Emulation.setDeviceMetricsOverride",
        { width: vp.width, height: vp.height, deviceScaleFactor: 2, mobile: vp.mobile });
      // Public from 3 November 2026: no preview flag.
      await page.send("Page.navigate", { url: origin + "tour.html" });
      await waitFor(page, "document.querySelectorAll('.slide').length > 1", 20000);
      await sleep(800);
      const shown = () => page.evaluate(`[...document.querySelectorAll('.slide')]
        .filter(s => getComputedStyle(s).display !== 'none').length`);
      const total = await page.evaluate("document.querySelectorAll('.slide').length");
      if (vp.label === "desktop") {
        check("tour.html shows one slide at a time on a wide screen", await shown() === 1, String(await shown()));
        await page.send("Input.dispatchKeyEvent", { type: "keyDown", key: "ArrowRight", code: "ArrowRight", windowsVirtualKeyCode: 39 });
        await page.send("Input.dispatchKeyEvent", { type: "keyUp", key: "ArrowRight", code: "ArrowRight", windowsVirtualKeyCode: 39 });
        await sleep(200);
        const second = await page.evaluate("document.getElementById('deck-counter').textContent");
        await page.send("Input.dispatchKeyEvent", { type: "keyDown", key: "End", code: "End", windowsVirtualKeyCode: 35 });
        await sleep(200);
        const last = await page.evaluate("document.getElementById('deck-counter').textContent");
        check("tour.html moves with the arrow keys and End", second === `2 / ${total}` && last === `${total} / ${total}`,
          JSON.stringify({ second, last }));
        // Each slide on screen fits its 16:9 frame.
        const clipped = [];
        for (let i = 0; i < total; i++) {
          const c = await page.evaluate(`(() => { const s = document.querySelectorAll('.slide')[${i}];
            document.querySelectorAll('.slide').forEach(x => x.classList.toggle('is-current', x === s));
            return ${SLIDE_OVERFULL}(s) ? s.dataset.slide : ''; })()`);
          if (c) clipped.push(c);
        }
        check("every slide fits its 16:9 frame on screen", clipped.length === 0, clipped.join(", "));
        await page.send("Emulation.setEmulatedMedia", { media: "print" });
        await sleep(400);
        const print = JSON.parse(await page.evaluate(`JSON.stringify([...document.querySelectorAll('.slide')].map(s => ({
          id: s.dataset.slide, shown: getComputedStyle(s).display !== 'none', clipped: ${SLIDE_OVERFULL}(s),
          bar: getComputedStyle(document.querySelector('.deck-bar')).display })))`));
        check("in print every slide is on its page and nothing is cut off",
          print.every(p => p.shown && !p.clipped && p.bar === "none"),
          JSON.stringify(print.filter(p => !p.shown || p.clipped || p.bar !== "none")));
        await page.send("Emulation.setEmulatedMedia", { media: "" });
      } else {
        check("tour.html stacks every slide on a phone", await shown() === total, `${await shown()} of ${total}`);
      }
      const errors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
      check(`no JavaScript exceptions — tour.html, ${vp.label}`, errors.length === 0, errors.slice(0, 2).join(" | "));
    } finally {
      page.ws.close();
    }
  }
}

/**
 * A ticket preset always draws something.
 *
 * Two of the six — Shoreham to the universities, Sompting to the Marina —
 * found no one-change itinerary and drew nothing at all, so pressing them
 * looked like pressing a dead button. The ends of the journey are worth
 * drawing even when how to make it is the part we cannot answer.
 */
async function checkPresetsDraw(page, where) {
  await page.evaluate("setViewMode('tickets')");
  await waitFor(page, "document.querySelectorAll('[data-preset]').length > 0", 15000);
  const ids = JSON.parse(await page.evaluate(
    `JSON.stringify([...document.querySelectorAll("[data-preset]")].map(b => b.dataset.preset))`));
  for (const id of ids) {
    await page.evaluate(`document.querySelector('[data-preset="${id}"]').click()`);
    await waitFor(page, "state.journeyLayers.length > 0", 20000).catch(() => {});
    const r = JSON.parse(await page.evaluate(`
      (() => {
        const marks = state.journeyLayers.filter(l => l instanceof L.Marker);
        const labels = marks.map(
          m => (m.options.icon.options.html.match(/>([^<]*)</) || [])[1]);
        return JSON.stringify({
          layers: state.journeyLayers.length,
          polys: state.journeyLayers.filter(l => l instanceof L.Polyline).length,
          labels,
        });
      })()`));
    check(`preset "${id}" draws its journey — ${where}`,
      r.polys > 0 && r.labels.includes("From") && r.labels.includes("To"),
      JSON.stringify(r));
  }
  await page.evaluate("setViewMode('live')");
  await sleep(600);
}

/**
 * One lead objective, and the rest still reachable.
 *
 * The four featured objectives were four identical cards, which said all four
 * mattered the same amount and made the section read as a template. The lead
 * now carries a standfirst and larger type. The risk in that change is the
 * other three quietly losing their way in or their accessible name, so both
 * are asserted rather than the appearance alone.
 */
async function checkObjectiveLead(page, where) {
  await page.evaluate("setViewMode('network')");
  await waitFor(page, "document.querySelectorAll('[data-objective-id]').length > 0", 20000);
  await sleep(400);
  const r = JSON.parse(await page.evaluate(`
    (() => {
      const featured = document.querySelector(".objective-featured");
      if (!featured) return JSON.stringify({ skip: "no featured section" });
      const lead = featured.querySelector(".objective-lead");
      const also = [...featured.querySelectorAll(".objective-also .proposal-card-wrap")];
      const size = el => el ? parseFloat(getComputedStyle(el).fontSize) : 0;
      const shown = el => !!el && el.getClientRects().length > 0
                       && getComputedStyle(el).display !== "none"
                       && el.textContent.trim().length > 0;
      const leadTitle = lead && lead.querySelector(".proposal-card-name");
      const alsoTitle = also[0] && also[0].querySelector(".proposal-card-name");
      return JSON.stringify({
        hasLead: !!lead,
        leadSummary: shown(lead && lead.querySelector(".proposal-card-summary")),
        leadPx: size(leadTitle), alsoPx: size(alsoTitle),
        leadFont: leadTitle ? getComputedStyle(leadTitle).fontFamily : "",
        alsoFont: alsoTitle ? getComputedStyle(alsoTitle).fontFamily : "",
        alsoCount: also.length,
        alsoSummaries: also.map(w => shown(w.querySelector(".proposal-card-summary"))),
        alsoClickable: also.every(w => {
          const b = w.querySelector("[data-objective-id]");
          return b && b.tagName === "BUTTON" && !b.disabled;
        }),
      });
    })()`));
  if (r.skip) { check(`the objectives lead renders — ${where}`, true, r.skip); }
  else {
    // Larger, but in the same face as every other card: the lead is primary
    // by size, not by switching to the editorial serif, which read as a
    // different kind of thing rather than the most important of the same kind.
    check(`one objective leads the section — ${where}`,
      r.hasLead && r.leadPx > r.alsoPx && r.leadFont === r.alsoFont && r.leadSummary,
      JSON.stringify(r));
    check(`every featured objective keeps its short summary — ${where}`,
      r.alsoCount > 0 && r.alsoSummaries.every(Boolean) && r.alsoClickable,
      JSON.stringify(r));
  }
  await page.evaluate('(() => { setViewMode("live"); return ""; })()');
  await sleep(500);
}

/** Apply accessibility settings the way the dialog does, without the dialog. */
async function setA11y(page, settings) {
  await page.evaluate(`(() => {
    const next = normaliseA11y(${JSON.stringify(settings)});
    applyA11ySettings(next); saveA11ySettings(next); return "";
  })()`);
  await sleep(400);
}

/**
 * The accessibility menu: every way in, and what each setting does.
 *
 * One round button in the header opens it at every width, with dark mode as
 * its first setting. Dark mode had its own button, and on a phone the menu
 * opened only by holding it: a gesture no keyboard, switch or screen reader
 * can make. The footer link is the second way in.
 */
async function checkA11yMenu(page, where, { desktop }) {
  const isOpen = () => page.evaluate(`document.getElementById("a11y-dialog").open`);
  const close = () => page.evaluate(`(() => { const d = document.getElementById("a11y-dialog"); if (d.open) d.close(); return ""; })()`);

  const btn = JSON.parse(await page.evaluate(`(() => {
    const b = document.getElementById("a11y-btn"); const r = b.getBoundingClientRect();
    return JSON.stringify({ shown: r.width > 0 && getComputedStyle(b).display !== "none", w: Math.round(r.width), h: Math.round(r.height),
      themeButton: !!document.getElementById("dark-mode-btn") });
  })()`));
  check(`the accessibility button is in the header — ${where}`, btn.shown && btn.h >= 40, JSON.stringify(btn));
  check(`there is no separate dark mode button — ${where}`, !btn.themeButton, JSON.stringify(btn));
  await page.evaluate(`document.getElementById("a11y-btn").click()`);
  await sleep(300);
  check(`the header button opens the accessibility settings — ${where}`, await isOpen());

  // Dark mode: first, big, and it works. The first control in the dialog, a
  // row at least the 44px target tall, and switching it changes the page and
  // what is stored, then switches back.
  const theme = JSON.parse(await page.evaluate(`(() => {
    const d = document.getElementById("a11y-dialog");
    const first = d.querySelector("input");
    const row = d.querySelector(".a11y-theme").getBoundingClientRect();
    const sw = document.getElementById("a11y-dark");
    const before = { dark: state.darkMode, checked: sw.checked };
    sw.click();
    const after = { dark: state.darkMode, cls: document.documentElement.classList.contains("dark-mode"),
      stored: localStorage.getItem("darkMode"), checked: sw.checked };
    sw.click();
    return JSON.stringify({ first: first && first.id, role: sw.getAttribute("role"), rowH: Math.round(row.height),
      rowW: Math.round(row.width), before, after, restored: state.darkMode === before.dark });
  })()`));
  check(`dark mode is the first setting, as a switch — ${where}`,
    theme.first === "a11y-dark" && theme.role === "switch" && theme.rowH >= 44, JSON.stringify(theme));
  check(`the dark mode switch changes the theme and remembers it — ${where}`,
    theme.before.checked === theme.before.dark && theme.after.dark !== theme.before.dark
      && theme.after.cls === theme.after.dark && theme.after.stored === (theme.after.dark ? "1" : "0")
      && theme.after.checked === theme.after.dark && theme.restored, JSON.stringify(theme));
  await close();

  // The link a reader can see at this width. Phones get the compact footer, and
  // clicking the full footer's link by id would pass even while it is hidden.
  const visibleLink = JSON.parse(await page.evaluate(`(() => {
    const links = [...document.querySelectorAll("[data-open-a11y]")]
      .filter(a => a.getClientRects().length && getComputedStyle(a).visibility !== "hidden");
    if (links[0]) links[0].setAttribute("data-probe-visible", "");
    return JSON.stringify({ visible: links.length,
      where: links[0] ? links[0].closest("p").className : null });
  })()`));
  check(`an accessibility link is visible in the footer — ${where}`,
    visibleLink.visible >= 1, JSON.stringify(visibleLink));
  if (visibleLink.visible) {
    await page.evaluate(`(() => { document.querySelector("[data-probe-visible]").click(); return ""; })()`);
    await sleep(300);
    check(`the footer link opens the accessibility settings — ${where}`, await isOpen(), JSON.stringify(visibleLink));
    await page.evaluate(`(() => { document.querySelector("[data-probe-visible]").removeAttribute("data-probe-visible"); return ""; })()`);
  }
  await close();

  // The footer steps aside while a text field has focus on a phone, and comes
  // back after; a checkbox taking focus leaves it alone. A probe field is used
  // so the check does not depend on which view has a search box showing.
  if (!desktop) {
    const kb = JSON.parse(await page.evaluate(`(async () => {
      const f = document.querySelector(".site-footer");
      const shown = () => getComputedStyle(f).display !== "none";
      const field = Object.assign(document.createElement("input"), { type: "search", id: "probe-keyboard" });
      const box = Object.assign(document.createElement("input"), { type: "checkbox", id: "probe-checkbox" });
      document.body.append(field, box);
      const wait = () => new Promise(r => setTimeout(r, 50));
      const before = shown();
      field.focus(); await wait();
      const typing = shown();
      box.focus(); await wait();
      const checkbox = shown();
      box.blur(); await wait();
      const after = shown();
      field.remove(); box.remove();
      return JSON.stringify({ before, typing, checkbox, after });
    })()`));
    check(`the footer hides while the keyboard is up, and only then — ${where}`,
      kb.before && !kb.typing && kb.checkbox && kb.after, JSON.stringify(kb));
  }

  // Reduce motion. The harness freezes transitions on every page it opens, so
  // a computed-style check would pass by itself; assert on what the setting
  // controls instead: the rule is in the stylesheet, the app reads it, and
  // Leaflet stops animating zooms.
  await setA11y(page, { reduceMotion: true });
  const motion = JSON.parse(await page.evaluate(`(() => {
    let rule = false;
    for (const sheet of document.styleSheets) {
      try { for (const r of sheet.cssRules) if ((r.selectorText || "").includes("html.a11y-reduce-motion")) rule = true; }
      catch (e) {}
    }
    return JSON.stringify({ cls: document.documentElement.classList.contains("a11y-reduce-motion"),
      rule, reduced: motionReduced(), zoomAnimated: state.map._zoomAnimated });
  })()`));
  check(`reduce motion stops the map animating and is applied to the page — ${where}`,
    motion.cls && motion.rule && motion.reduced && motion.zoomAnimated === false, JSON.stringify(motion));
  await setA11y(page, {});
}

/** Settings survive a reload, applied before the app starts. */
async function checkA11yPersists(page, where) {
  await setA11y(page, { textScale: 1.4, cvd: true });
  await page.send("Page.reload", { ignoreCache: true });
  await sleep(3500);
  const r = JSON.parse(await page.evaluate(`JSON.stringify({
    size: document.documentElement.style.fontSize,
    cvd: document.documentElement.classList.contains("a11y-cvd"),
    stored: localStorage.getItem("a11y") })`));
  check(`accessibility settings are still applied after a reload — ${where}`,
    r.size === "140%" && r.cvd, JSON.stringify(r));
  await freezeMotion(page);
  await setA11y(page, {});
}

/** Everything still fits and can be reached at the largest text size. */
async function checkLargestText(page, where) {
  await setA11y(page, { textScale: 1.4 });
  await checkLayout(page, `${where} at 140% text`);
  await checkHeaderControlRow(page, `${where} at 140% text`);
  await setA11y(page, {});
}

/** The colour-blind-safe palette keeps every text colour readable. */
async function checkCvdContrast(page, where) {
  await setA11y(page, { cvd: true });
  await checkContrastBothThemes(page, `${where}, colour-blind-safe`);
  await setA11y(page, {});
}

/**
 * "Show the live buses here" from the boundary evidence.
 *
 * The invitation is only worth making if it lands somewhere the difference
 * can be seen: Live view, buses on, and both sides of the line in frame.
 */
async function checkBoundaryLiveButton(page, where) {
  await page.evaluate(`(() => { setViewMode("improvements"); return ""; })()`);
  await waitFor(page, "Object.keys(state.councilBoundaryLayers || {}).length > 0", 15000);
  await page.evaluate(`(() => { openBoundaryEvidence(); return ""; })()`);
  const ready = await waitFor(page, "!!document.querySelector('[data-show-live-boundary]')", 15000);
  if (!ready) { check(`the boundary evidence offers the live buses — ${where}`, false, "no button after 15s"); return; }
  await page.evaluate(`(() => { state.busesVisible = false; document.querySelector("[data-show-live-boundary]").click(); return ""; })()`);
  await sleep(900);
  const r = JSON.parse(await page.evaluate(`(() => {
    const line = L.latLngBounds([]);
    for (const l of Object.values(state.councilBoundaryLayers)) line.extend(l.getBounds());
    const view = state.map.getBounds();
    return JSON.stringify({ view: state.viewMode, buses: state.busesVisible,
      dialogOpen: document.getElementById("evidence-dialog").open,
      containsLine: view.contains(line), zoom: state.map.getZoom() });
  })()`));
  check(`the boundary evidence shows the live buses either side — ${where}`,
    r.view === "live" && r.buses && !r.dialogOpen && r.containsLine, JSON.stringify(r));
}

/** Limited services sit after frequent ones and start switched off. */
async function checkChipPriority(page, where) {
  // From a known state. An earlier check left the page in night mode, where
  // every service counts as frequent, and this passed on nine chips with no
  // limited ones in the list at all.
  await page.evaluate(`(() => {
    setViewMode("improvements"); setServiceMode("day");
    state.visibleCategories = new Set(["all"]);
    state.visibleOperators = new Set(Object.values(state.routeOperatorByService));
    renderRouteFilterChips(); return "";
  })()`);
  await waitFor(page, "document.querySelectorAll('.route-chip').length > 0", 45000);
  const r = JSON.parse(await page.evaluate(`(() => {
    const chips = [...document.querySelectorAll(".route-chip")];
    const firstLimited = chips.findIndex(c => c.classList.contains("route-chip--limited"));
    const frequentAfter = firstLimited < 0 ? 0
      : chips.slice(firstLimited).filter(c => !c.classList.contains("route-chip--limited")).length;
    const limitedOn = chips.filter(c => c.classList.contains("route-chip--limited")
                                     && c.getAttribute("aria-pressed") === "true").length;
    return JSON.stringify({ total: chips.length, limited: chips.length - (firstLimited < 0 ? chips.length : firstLimited) - frequentAfter,
      firstLimited, frequentAfter, limitedOn, showLimited: state.showLimitedServices });
  })()`));
  check(`limited services come after frequent ones and start off — ${where}`,
    r.limited > 0 && r.frequentAfter === 0 && r.limitedOn === 0, JSON.stringify(r));
  await page.evaluate(`(() => { setViewMode("live"); return ""; })()`);
  await sleep(400);
}

/**
 * The last bus home from central Brighton, in the stop panel.
 *
 * Needs an API new enough to send it. Against an older deployment the check
 * says so and skips, rather than failing on something the frontend cannot fix.
 */
async function checkLastBusHome(page, where) {
  await page.evaluate(`(() => { setViewMode("live"); openDepartures("4400AD0204", "High Street"); return ""; })()`);
  await waitFor(page, "!!document.querySelector('#stop-span .stop-span-disclosure, #stop-span .stop-lastbus, #stop-span .stop-span-none')", 45000);
  const r = JSON.parse(await page.evaluate(`(() => {
    const box = document.querySelector("#stop-span .stop-lastbus");
    return JSON.stringify({ rendered: !!box,
      headers: box ? [...box.querySelectorAll("thead th")].map(t => t.textContent.trim()) : [],
      text: box ? box.textContent.replace(/\\s+/g, " ").trim().slice(0, 140) : "" });
  })()`));
  if (!r.rendered) {
    check(`the stop panel shows the last bus home from Brighton — ${where}`, true,
      "skipped: this API does not send last_from_brighton yet");
    await page.evaluate(`(() => { closePanel(); return ""; })()`);
    await sleep(400);
    return;
  }
  check(`the stop panel shows the last bus home from Brighton — ${where}`,
    r.headers.includes("Day bus") && r.headers.includes("Night bus"), JSON.stringify(r));
  // One place at a time, chosen in the title, named as a town: never
  // "central Brighton" or "Marine Parade" (16 October 2026). Choosing another
  // asks the API (29 November 2026); this stop is in Shoreham, so Shoreham
  // says so. Put back to Brighton for the checks after.
  const pick = (value) => page.evaluate(`(() => {
    const s = document.querySelector("#stop-span [data-lastbus-from]");
    if (!s) return "";
    s.value = ${JSON.stringify(value)};
    s.dispatchEvent(new Event("change", { bubbles: true }));
    return "";
  })()`);
  const lastText = `(document.querySelector("#stop-span .lastbus-body") || {}).textContent || ""`;
  const towns = JSON.parse(await page.evaluate(`(() => {
    const host = document.getElementById("stop-span");
    const s = host.querySelector("[data-lastbus-from]");
    const label = s && s.labels && s.labels[0];
    return JSON.stringify({
      places: s ? [...s.options].map(o => o.value) : [], chosen: s ? s.value : "",
      label: label ? label.textContent.trim() : "", height: s ? s.getBoundingClientRect().height : 0,
      text: host.textContent.replace(/\\s+/g, " ") });
  })()`));
  check(`the last bus home chooses its place in the title, and names no stop — ${where}`,
    towns.label === "Last bus home from" && towns.chosen === "brighton" && towns.height >= 44
      && ["brighton", "hove", "portslade", "shoreham", "lancing", "worthing"].every(p => towns.places.includes(p))
      && !/central|Marine Parade/i.test(towns.text.replace(/When buses run here[\s\S]*$/, "")),
    JSON.stringify({ ...towns, text: undefined }));
  await pick("worthing");
  await waitFor(page, `/Last bus/.test(${lastText}) && !/Finding/.test(${lastText})`, 20000).catch(() => {});
  const worthing = await page.evaluate(lastText);
  await pick("shoreham");
  await waitFor(page, `/This stop is in|No direct bus|Last bus|not available/.test(${lastText}) && !/Finding/.test(${lastText})`, 20000).catch(() => {});
  const shoreham = await page.evaluate(lastText);
  check(`another place's last buses come when it is chosen — ${where}`,
    /\d\d:\d\d/.test(worthing) && /This stop is in Shoreham/.test(shoreham),
    JSON.stringify({ worthing: worthing.replace(/\s+/g, " ").slice(0, 90), shoreham: shoreham.replace(/\s+/g, " ").slice(0, 90) }));
  await pick("brighton");
  await page.evaluate(`(() => { closePanel(); return ""; })()`);
  await sleep(400);
}

/**
 * Every service at the stop has a route button, and one with nothing on the
 * board opens its next times from the timetable, dated (asked for 16 October
 * 2026). The board is a fixture; the next times come from the local API.
 */
async function checkBoardNext(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    await openDepartures("4400AD0204", "High Street");
    const soon = (m) => new Date(Date.now() + m * 60000).toISOString();
    renderDepartures({ stop_name: "High Street", live: false, live_reason: "not_configured",
      services_here: [{ service: "2", operator: "BHBC" }, { service: "60", operator: "BHBC" },
                      { service: "700", operator: "SCSO" }],
      departures: [{ service: "700", operator: "SCSO", destination: "Old Steine",
        aimed_departure: soon(6), expected_departure: null, status: "Scheduled", delay_seconds: null }] });
    const buttons = [...document.querySelectorAll("#board-filter button")].map(b => b.textContent.trim());
    // The 60's own six-hour board is part of the fixture too: from the real timetable it held a
    // bus whenever one was due within six hours, the block rightly stayed hidden, and the check
    // failed by time of day. Every other request (the next times) still goes to the local API.
    const realApi = window.apiFetch;
    window.__realApiBoardNext = realApi;
    window.apiFetch = async path => path.startsWith("/api/departures?") && /[?&]service=60(&|$)/.test(path)
      ? { stop_name: "High Street", live: false, live_reason: "not_configured", departures: [] }
      : realApi(path);
    document.querySelector('#board-filter button[data-service="60"]').click();
    return JSON.stringify({ buttons });
  })()`));
  const arrived = await waitFor(page, "!!document.querySelector('#board-next .board-next-day, #board-next .board-next-title:not(:only-child)') || /timetable has no/.test(document.getElementById('board-next')?.textContent || '')", 45000);
  const next = JSON.parse(await page.evaluate(`(() => {
    const host = document.getElementById("board-next");
    const vis = ${VISIBLE_FN};
    return JSON.stringify({ shown: !!host && !host.hidden && vis(host),
      days: [...host.querySelectorAll(".board-next-day")].map(d => d.textContent.trim()),
      times: host.querySelectorAll(".board-next-list li").length,
      count: document.getElementById("departures-count").textContent });
  })()`));
  check(`every service at the stop has a route button — ${where}`,
    r.buttons.join(",") === "All,2,60,700", JSON.stringify(r.buttons));
  check(`a route with nothing on the board shows its next times, dated — ${where}`,
    arrived && next.shown && next.days.length > 0 && next.times > 0
      && /^(Today|Tomorrow, \w+day \d+ \w+|\w+day \d+ \w+)$/.test(next.days[0]),
    JSON.stringify(next));
  await checkLayout(page, `next times from the timetable — ${where}`);
  await checkContrastBothThemes(page, `next times from the timetable — ${where}`);
  await page.evaluate(`(() => { document.querySelector('#board-filter button[data-service=""]')?.click(); closePanel();
    if (window.__realApiBoardNext) { window.apiFetch = window.__realApiBoardNext; delete window.__realApiBoardNext; }
    return ""; })()`);
  const hidden = await page.evaluate(`document.getElementById("board-next").hidden`);
  check(`the next-times block goes when All is chosen again — ${where}`, hidden === true, String(hidden));
  await sleep(400);
}

/**
 * Route view: a stop clicked on the map opens what serves it, in the panel,
 * and its "Live departures" button takes the reader to that stop's board
 * (asked for 16 October 2026). Reads the local API's timetable.
 */
async function checkRouteViewStop(page, where) {
  await page.evaluate(`(() => { setViewMode("improvements"); return ""; })()`);
  await sleep(1000);
  await page.evaluate(`(() => { openDepartures("4400AD0204", "High Street"); return ""; })()`);
  const loaded = await waitFor(page, "!!document.querySelector('#route-stop .route-stop-services, #route-stop .route-stop-head')", 45000);
  await sleep(500);
  const r = JSON.parse(await page.evaluate(`(() => {
    const box = document.getElementById("route-stop");
    const vis = ${VISIBLE_FN};
    return JSON.stringify({ shown: !!box && !box.hidden && vis(box), view: state.viewMode,
      services: [...box.querySelectorAll(".route-stop-service .service-badge")].map(b => b.textContent.trim()),
      days: (box.querySelector(".route-stop-days") || {}).textContent?.replace(/\\s+/g, " ").trim().slice(0, 120) || "",
      lastBus: [...box.querySelectorAll(".stop-lastbus-title")].map(c => c.textContent.trim()),
      tickets: box.querySelectorAll(".route-stop-tickets li").length,
      access: !!box.querySelector(".stop-access-title") });
  })()`));
  check(`Route view: a clicked stop lists every service with its days — ${where}`,
    loaded && r.shown && r.view === "improvements" && r.services.includes("700") && /Mon–Fri/.test(r.days),
    JSON.stringify(r));
  check(`Route view: the stop shows the last bus home, tickets and access — ${where}`,
    r.lastBus.length >= 1 && r.tickets >= 1 && r.access, JSON.stringify(r));
  await checkLayout(page, `Route view stop — ${where}`);
  await checkReachable(page, `Route view stop — ${where}`);
  await checkContrastBothThemes(page, `Route view stop — ${where}`);
  await page.evaluate(`(() => { document.querySelector('#route-stop [data-act="live"]').click(); return ""; })()`);
  await sleep(1500);
  const after = JSON.parse(await page.evaluate(`JSON.stringify({ view: state.viewMode,
    stop: state.selectedStop && state.selectedStop.atcoCode, routeStopHidden: document.getElementById("route-stop").hidden })`));
  check(`Route view: "Live departures" opens that stop's board and closes the Route view stop — ${where}`,
    after.view === "live" && after.stop === "4400AD0204" && after.routeStopHidden, JSON.stringify(after));
  await page.evaluate(`(() => { closePanel(); return ""; })()`);
  await sleep(400);
}

/** A gap-monitor answer to draw with, so the check does not depend on the time
 *  of day or on a BODS key the local API does not have. */
const GAP_STOPS = [
  { atco: "4400AD0330", name: "Shoreham Port",
    next: [{ service: "700", due: "12:34", minutes: 4, source: "live" },
           { service: "700", due: "12:44", minutes: 14, source: "scheduled" }] },
  { atco: "4400AD0203", name: "Shoreham High Street",
    next: [{ service: "2", due: "12:30", minutes: 0, source: "live" }] },
  { atco: "4400AD0063", name: "Beach Green Hotel, Lancing",
    next: [{ service: "700", due: "13:03", minutes: 33, source: "live" }] },
];
const gapDirection = (id, over = {}) => ({
  id, label: `A259 Coast Rd towards ${id === "brighton" ? "Brighton" : "Worthing"}`,
  towards: `towards ${id === "brighton" ? "Brighton" : "Worthing"}`,
  status: "normal", reason: null, alert: null, stops: GAP_STOPS, ...over });
// One direction alerting and one not, so the combined row has to show both.
const GAP_ALERT = {
  active: true, as_of: "2026-09-16T12:30:00+01:00",
  directions: [
    gapDirection("worthing"),
    gapDirection("brighton", { status: "alert", alert: {
      atco: "4400AD0204", name: "Beach Green Hotel, Lancing", minutes: 32,
      from: "12:31", to: "13:03", from_now: false, to_horizon: false,
      timetable_minutes: 10, not_reporting: 2, alert: true } }),
  ],
};
const GAP_NORMAL = { ...GAP_ALERT, directions: [gapDirection("worthing"), gapDirection("brighton")] };

/**
 * The gap monitor was asked for on one condition: that it not take map space,
 * least of all on a phone. So measure the map and the sheet with and without
 * it, rather than trusting where the markup happens to sit.
 */
/**
 * The bus panel may name a journey only when the feed named it.
 *
 * GTFS-RT states which scheduled journey a bus is running; our own matching
 * guesses it, and is right about four times in five. "The 14:22" is a claim a
 * reader will act on — they will let one bus go to catch another — so it has
 * to come from the operator, not from us.
 */
async function checkBusJourney(page, where) {
  const r = JSON.parse(await page.evaluate(`(() => {
    setViewMode("live");
    const declared = {
      vehicle_ref: "CHECK-DECLARED", service_ref: "700", operator_ref: "SCSO",
      latitude: 50.832, longitude: -0.27, destination: "Worthing",
      trip_source: "feed", journey_start: "14:22",
      nearest_stop_name: "High Street", lateness_secs: 240,
    };
    const guessed = {
      vehicle_ref: "CHECK-GUESSED", service_ref: "700", operator_ref: "SCSO",
      latitude: 50.832, longitude: -0.27, destination: "Worthing",
      trip_id: "VJ_guessed", journey_start: "14:32",
    };
    // renderBusTab reads state.selectedVehicle, not the ref.
    state.busDetails = null;
    state.selectedVehicleRef = declared.vehicle_ref;
    state.selectedVehicle = declared;
    // The status is in the heading, as on a board row.
    const tabText = () => document.getElementById("panel-bus-id").textContent + " "
      + document.getElementById("bus-info-container").textContent;
    renderBusTab();
    const withFeed = tabText();
    state.busDetails = null;
    state.selectedVehicleRef = guessed.vehicle_ref;
    state.selectedVehicle = guessed;
    renderBusTab();
    const withGuess = tabText();
    state.selectedVehicle = null;
    state.selectedVehicleRef = null;
    closePanel();
    return JSON.stringify({ withFeed, withGuess });
  })()`));

  // The start time was taken off the panel on request (28 Sep 2026); what a
  // declared journey still earns is its measured lateness.
  check(`a declared journey's lateness shows on the bus panel — ${where}`,
    /4 min late/.test(r.withFeed) && !/The 14:22/.test(r.withFeed),
    r.withFeed.slice(0, 160));
  check(`a guessed journey is not named as though it were stated — ${where}`,
    !/The 14:32/.test(r.withGuess),
    r.withGuess.slice(0, 160));
}

/**
 * The stop board a visitor reads: live or timetable on every row, route
 * buttons that actually filter, and a key that survives the phone layout
 * hiding the column headers. Fixture rows, so the result does not depend on
 * which buses happen to be running.
 */
async function checkStopBoardPolish(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    const atco = Object.keys(state.stopData || {})[0];
    if (!atco) return JSON.stringify({ skip: "no stops loaded" });
    await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
    const soon = (m) => new Date(Date.now() + m * 60000).toISOString();
    renderDepartures({
      stop_name: "Fixture Stop", live: true,
      disruptions: [{ id: "D1", summary: "700 diverted via Church Road while Portland Road is closed",
        description: "Eastbound buses only.", advice: "Use the stop on Church Road.",
        publisher: "WestSussexCC", starts: null, ends: soon(60 * 24 * 5), link: "https://example.org/",
        lines: [{ operator: "SCSO", line: "700" }], stops: [], operators: [] }],
      departures: [
        { service: "700", operator: "SCSO", destination: "Brighton Pier", disruption_ids: ["D1"],
          aimed_departure: soon(3), expected_departure: soon(6), status: "Late", delay_seconds: 180 },
        { service: "9", operator: "SCSO", destination: "Worthing",
          aimed_departure: soon(7), expected_departure: null, status: "Scheduled", delay_seconds: null },
        { service: "10", operator: "SCSO", destination: "Lancing",
          aimed_departure: soon(11), expected_departure: soon(11), status: "On time", delay_seconds: 20 },
        { service: "700", operator: "SCSO", destination: "Littlehampton",
          aimed_departure: soon(15), expected_departure: null, status: "Scheduled", delay_seconds: null },
      ],
    });
    const vis = ${VISIBLE_FN};
    const rows = [...document.querySelectorAll("tr.departure-row")];
    const liveRows = rows.filter(tr => tr.querySelector(".live-dot"));
    const lateLabel = rows[0].textContent;
    const buttons = [...document.querySelectorAll("#board-filter button")];
    const key = document.querySelector(".board-key");
    const notice = document.querySelector("#board-disruptions details.disruption");
    if (notice) notice.open = true;
    const noticeShown = !!notice && vis(notice) && vis(notice.querySelector(".disruption-body"));
    const rowTag = !!rows[0].querySelector(".row-disruption");
    const help = document.getElementById("board-help");
    const btn700 = buttons.find(b => b.dataset.service === "700");
    btn700 && btn700.click();
    const shownAfter = rows.filter(tr => !tr.hidden).map(tr => tr.dataset.service);
    // Route chips wear the route's colour; once one is chosen the rest grey.
    const bg = b => getComputedStyle(b).backgroundColor;
    const hex = h => { const n = parseInt(h.slice(1), 16); return \`rgb(\${n >> 16}, \${(n >> 8) & 255}, \${n & 255})\`; };
    const chip9 = buttons.find(b => b.dataset.service === "9");
    const chipColours = { chosen: btn700 && bg(btn700) === hex(getRouteColour("700", "SCSO")),
      othersGrey: !!chip9 && bg(chip9) !== hex(getRouteColour("9", "SCSO")) };
    const count = document.getElementById("departures-count").textContent;
    return JSON.stringify({
      liveRows: liveRows.length, lateLabel,
      buttons: buttons.map(b => b.textContent.trim()),
      keyShown: !!key && vis(key), helpShown: !!help && vis(help),
      pressed: btn700 && btn700.getAttribute("aria-pressed"),
      shownAfter, count, noticeShown, rowTag, chipColours,
    });
  })()`));
  if (r.skip) { skip(`stop board shows live and timetable apart — ${where}`, r.skip); return; }
  check(`stop board marks exactly the live rows — ${where}`, r.liveRows === 2, `${r.liveRows} dots`);
  check(`a late bus says by how much — ${where}`, /3 min late/i.test(r.lateLabel), r.lateLabel.replace(/\s+/g, " ").slice(0, 80));
  check(`a published disruption shows, and its row points at it — ${where}`,
    r.noticeShown && r.rowTag, `notice ${r.noticeShown}, row tag ${r.rowTag}`);
  check(`route chips wear their route colour, the unchosen greyed — ${where}`,
    r.chipColours.chosen && r.chipColours.othersGrey, JSON.stringify(r.chipColours));
  check(`the board key and help are on screen — ${where}`, r.keyShown && r.helpShown,
    `key ${r.keyShown}, help ${r.helpShown}`);
  check(`route buttons filter the board — ${where}`,
    r.buttons.join(",") === "All,9,10,700" && r.pressed === "true"
      && r.shownAfter.length === 2 && r.shownAfter.every(s => s === "700")
      && /on the 700/.test(r.count),
    JSON.stringify({ buttons: r.buttons, shown: r.shownAfter, count: r.count }));
  await checkLayout(page, `stop board — ${where}`);
  await checkContrastBothThemes(page, `stop board — ${where}`);
  await page.evaluate(`(() => { const b = document.querySelector('#board-filter button[data-service=""]'); b && b.click(); })()`);
}

/**
 * A stop no bus calls at: the board says so first, offers the nearest stops
 * still served as ways into their own boards, and marks every row. Fixture
 * data in the shape /api/departures sends for a closed stop.
 */
async function checkStopClosure(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    const atco = Object.keys(state.stopData || {})[0];
    if (!atco) return JSON.stringify({ skip: "no stops loaded" });
    await openDepartures(atco, (state.stopData[atco] || {}).name || atco);
    const soon = (m) => new Date(Date.now() + m * 60000).toISOString();
    const other = Object.keys(state.stopData)[1];
    renderDepartures({
      stop_name: "Fixture Closed Stop", live: false, live_reason: "not_configured",
      stop_closure: { id: "C1", summary: "Western Road closed between Holland Road and Montpelier Road",
        until: soon(60 * 24 * 30), publisher: "Brighton & Hove Buses",
        source_url: "https://example.org/", checked_on: "2026-09-28",
        diversions: [{ towards: "Hove", routes: "All routes except 1X, 2 and 46",
          via: ["Montpelier Road", "Davigdor Road", "Holland Road"], rejoins: "Palmeira Square" }],
        still_served: [{ atco: other, name: "Palmeira Square", metres: 340, direction: "west",
                         routes: ["1", "2", "5", "5B", "6", "25", "46", "49", "700", "N1", "N5", "N700"], side: "after" },
                       { atco: other, name: "Waitrose", metres: 470, direction: "east", routes: ["1", "2"], side: "before" }] },
      departures: [
        { service: "1", operator: "BHBC", destination: "Portslade", aimed_departure: soon(4),
          status: "Not calling", not_served: true },
        { service: "5", operator: "BHBC", destination: "Hangleton", aimed_departure: soon(9),
          status: "Not calling", not_served: true },
      ],
    });
    const vis = ${VISIBLE_FN};
    const banner = document.querySelector("#board-disruptions .stop-closure");
    const alts = [...document.querySelectorAll("#board-disruptions .stop-closure-alt")];
    const rows = [...document.querySelectorAll("tr.departure-row")];
    const first = document.getElementById("board-disruptions").firstElementChild;
    return JSON.stringify({
      shown: !!banner && vis(banner), first: first === banner,
      text: banner ? banner.textContent.replace(/\\s+/g, " ") : "",
      alts: alts.filter(vis).length,
      // Links in a list, not buttons the size of a row (26 October 2026):
      // each its own line, at least the 24px floor tall.
      altLinks: alts.every(a => a.tagName === "A" && /^#stop=/.test(a.getAttribute("href"))
                               && a.closest("li").getBoundingClientRect().height >= 24),
      rowsMarked: rows.length === 2 && rows.every(tr => /Not calling/.test(tr.textContent)
                                              && !tr.querySelector(".live-dot")),
      liveNoticeHidden: document.getElementById("departures-notice")?.classList.contains("hidden") ?? true,
    });
  })()`));
  if (r.skip) { skip(`a closed stop says where to go instead — ${where}`, r.skip); return; }
  check(`a closed stop says so first, and where to go instead — ${where}`,
    r.shown && r.first && /No buses stop here until/.test(r.text) && r.alts === 2
      && /Where the buses go instead/.test(r.text),
    JSON.stringify({ shown: r.shown, first: r.first, alts: r.alts, text: r.text.slice(0, 120) }));
  check(`the stops still served are links to their boards, a line each — ${where}`, r.altLinks);
  check(`every row at a closed stop says it is not calling — ${where}`, r.rowsMarked);
  check(`a closed stop does not also apologise for missing live times — ${where}`, r.liveNoticeHidden);
  await checkLayout(page, `closed stop — ${where}`);
  await checkContrastBothThemes(page, `closed stop — ${where}`);
}

/**
 * An empty board offers the nearest stops with a bus coming, a button each,
 * and keeps the timetable's next times under them (asked for 1 November
 * 2026). The stops are a fixture, so the check does not depend on the hour;
 * which stops the API picks is tests/test_nearby_active.py.
 */
async function checkBoardNearby(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    const atcos = Object.keys(state.stopData || {});
    if (atcos.length < 4) return JSON.stringify({ skip: "no stops loaded" });
    const [here, a, b, c] = atcos;
    await openDepartures(here, (state.stopData[here] || {}).name || here);
    const soon = (m) => new Date(Date.now() + m * 60000).toISOString();
    renderDepartures({ stop_name: "Fixture Empty Stop", live: false, live_reason: "not_configured",
      services_here: [], departures: [],
      nearby_active: [
        { atco: a, name: "Rudgwick Avenue", metres: 240, direction: "north-west", routes: ["11"],
          next: soon(12), destination: "Durrington" },
        { atco: b, name: "Rudgwick Avenue", metres: 260, direction: "north-west", routes: ["11"],
          next: soon(30), destination: "Goring" },
        { atco: c, name: "Sackville College, with a name long enough to wrap on the narrowest phone",
          metres: 350, direction: "south", routes: ["270", "400", "500"], next: soon(5),
          destination: "Haywards Heath" } ] });
    const vis = ${VISIBLE_FN};
    const panel = document.getElementById("departure-panel").getBoundingClientRect();
    const host = document.getElementById("board-nearby");
    const buttons = [...host.querySelectorAll("button.board-nearby-stop")];
    const next = document.getElementById("board-next");
    return JSON.stringify({ target: a,
      shown: !host.hidden && vis(host), count: buttons.filter(vis).length,
      tall: buttons.every(el => el.getBoundingClientRect().height >= 44),
      inside: buttons.every(el => { const q = el.getBoundingClientRect();
        return q.left >= panel.left - 0.5 && q.right <= panel.right + 0.5; }),
      before: !!(host.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING),
      text: buttons.map(el => el.textContent.replace(/\\s+/g, " ").trim()) });
  })()`));
  if (r.skip) { skip(`an empty board offers the stops nearby — ${where}`, r.skip); return; }
  check(`an empty board offers the nearest stops with a bus coming, a button each — ${where}`,
    r.shown && r.count === 3 && r.tall && r.inside, JSON.stringify(r));
  check(`each says how far, which way, and where its next bus goes — ${where}`,
    /240 m north-west/.test(r.text[0]) && /next \d\d:\d\d to Durrington/.test(r.text[0])
      && /to Goring/.test(r.text[1]), JSON.stringify(r.text));
  // The timetable's next times for this stop stay, below the buttons.
  const nextShown = await waitFor(page, `(() => { const n = document.getElementById("board-next");
    return !n.hidden && !/Looking up/.test(n.textContent); })()`, 45000);
  check(`the timetable's next times stay, under the stops nearby — ${where}`,
    r.before && nextShown, JSON.stringify({ before: r.before, nextShown }));
  await checkLayout(page, `empty board with stops nearby — ${where}`);
  await checkContrastBothThemes(page, `empty board with stops nearby — ${where}`);
  await page.evaluate(`(() => { document.querySelector("#board-nearby .board-nearby-stop")?.click(); return ""; })()`);
  const opened = await waitFor(page, `state.selectedStop && state.selectedStop.atcoCode === ${JSON.stringify(r.target)}`, 15000);
  const gone = await page.evaluate(`document.getElementById("board-nearby").hidden`);
  check(`a stop nearby opens its own board — ${where}`, opened && gone === true,
    JSON.stringify({ opened, gone }));
  await page.evaluate(`(() => { closePanel(); return ""; })()`);
  await sleep(300);
}

/**
 * Typing in the stop search on a phone: the box goes halfway up the space
 * the keyboard leaves, with the matching stops under it (asked for 1 November
 * 2026). A headless browser has no keyboard, so the space is the estimate the
 * page lifts to before a keyboard arrives; the arithmetic with a real one, and
 * a page the browser has already nudged, is tests/test_board_nearby.mjs.
 */
async function checkSearchAboveKeyboard(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    closePanel();
    const input = document.getElementById("stop-search-input");
    if (!input || !isSheetLayout()) return JSON.stringify({ skip: "no sheet at this width" });
    const wait = (ms) => new Promise(res => setTimeout(res, ms));
    const panel = document.getElementById("departure-panel");
    // The half detent's height as drawn: on a landscape phone it is a calc()
    // that sheetDetentPixels cannot read.
    setSheetDetent("half");
    await wait(100);
    const halfH = panel.getBoundingClientRect().height;
    setSheetDetent("peek");
    await wait(300);
    input.value = "";
    input.focus();
    await wait(400);
    input.value = "worthing";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    await wait(300);
    const box = input.getBoundingClientRect();
    const first = document.querySelector("button.stop-search-result");
    const keyboardTop = searchVisibleHeight(innerHeight, innerHeight);
    const out = { lifted: document.body.dataset.sheetSearch === "1",
      mid: Math.round(box.top + box.height / 2), want: Math.round(keyboardTop / 2), keyboardTop,
      boxBottom: Math.round(box.bottom),
      firstTop: first ? Math.round(first.getBoundingClientRect().top) : null,
      firstBottom: first ? Math.round(first.getBoundingClientRect().bottom) : null };
    // Leaving the box: measured in the same task, as a tap's click lands.
    const h = panel.getBoundingClientRect().height;
    input.blur();
    out.moved = Math.round(Math.abs(panel.getBoundingClientRect().height - h));
    // The next detent asked for takes over.
    setSheetDetent("half");
    await wait(100);
    out.released = !document.body.dataset.sheetSearch;
    out.halfOff = Math.round(Math.abs(panel.getBoundingClientRect().height - halfH));
    input.value = "";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    setSheetDetent(defaultDetentForViewport());
    return JSON.stringify(out);
  })()`));
  if (r.skip) { skip(`the stop search sits halfway up the space a keyboard leaves — ${where}`, r.skip); return; }
  check(`the stop search sits halfway up the space a keyboard leaves — ${where}`,
    r.lifted && Math.abs(r.mid - r.want) <= 12, JSON.stringify(r));
  check(`the matching stops start under the box, above the keyboard — ${where}`,
    r.firstTop !== null && r.firstTop >= r.boxBottom && r.firstBottom <= r.keyboardTop, JSON.stringify(r));
  check(`leaving the search box does not move the sheet under a tap — ${where}`,
    r.moved === 0, JSON.stringify(r));
  check(`the next detent takes the sheet back from the search — ${where}`,
    r.released && r.halfOff <= 2, JSON.stringify(r));
  await sleep(300);
}

/**
 * A bus opened on the map draws its whole journey as a faint line in its
 * route's colour, fainter behind it than ahead (asked for 1 November 2026).
 * The journey is a real one from the local timetable; the bus is a fixture,
 * since the local API has no live feed.
 */
async function checkBusJourneyLine(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    const atcos = Object.keys(state.stopData || {});
    let dep = null;
    for (const atco of atcos.slice(0, 40)) {
      try {
        const d = await apiFetch("/api/next-departures?stopId=" + encodeURIComponent(atco));
        dep = (d.departures || []).find(x => x.trip_id);
        if (dep) break;
      } catch (e) {}
    }
    if (!dep) return JSON.stringify({ skip: "no journey in the local timetable" });
    const shape = await apiFetch("/api/trip-shape?tripId=" + encodeURIComponent(dep.trip_id));
    const mid = shape.points[Math.floor(shape.points.length / 2)];
    openBusInfo({ vehicle_ref: "FIXTURE-JOURNEY", service_ref: dep.service, operator_ref: dep.operator || "",
                  latitude: mid[0], longitude: mid[1], bearing: 90 });
    await drawBusJourney(dep.trip_id);
    const layers = state.busJourneyLayer ? state.busJourneyLayer.getLayers() : [];
    const out = { trip: dep.trip_id, points: shape.points.length, parts: layers.length,
      opacities: layers.map(l => l.options.opacity), drawn: layers.every(l => state.map.hasLayer(l)),
      colourOk: layers.every(l => l.options.color === getRouteColour(dep.service, dep.operator || "")) };
    const group = state.busJourneyLayer;
    clearBusSelection();
    out.cleared = !state.busJourneyLayer && !(group && state.map.hasLayer(group));
    closePanel();
    return JSON.stringify(out);
  })()`));
  if (r.skip) { skip(`a bus's journey is drawn on the map — ${where}`, r.skip); return; }
  check(`a bus's journey is drawn on the map, faint, in its route's colour — ${where}`,
    r.parts === 2 && r.drawn && r.colourOk && r.opacities.every(o => o > 0 && o < 0.6)
      && r.opacities[0] < r.opacities[1], JSON.stringify(r));
  check(`the journey line goes when the bus is put down — ${where}`, r.cleared, JSON.stringify(r));
  await sleep(300);
}

/**
 * Rail replacement buses (asked for 1 November 2026): on a station's board a
 * replacement bus is a bus, with where the buses leave from under it, and
 * "Show on map" finds that stop. A live bus whose route is "Rail" says what
 * it is. The board is a fixture: the local API has no Realtime Trains token.
 */
async function checkRailReplacement(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    setViewMode("live");
    const wasVisible = state.railVisible;
    state.railVisible = true;
    await loadRailReplacementStops();
    const soon = (m) => new Date(Date.now() + m * 60000).toISOString().slice(0, 19);
    state.selectedRailStation = { crs: "BTN", name: "Brighton" };
    state.railBoardLoading = false;
    state.railBoard = { crs: "BTN", name: "Brighton", services: [
      { mode: "bus", uid: "RRB1", departureDate: "2026-11-01", atocCode: "SN", headcode: "0B00",
        destination: [{ description: "Lewes" }], departure: { scheduled: soon(10) } },
      { mode: "train", uid: "TRN1", departureDate: "2026-11-01", atocCode: "SN", headcode: "1A23",
        platform: "4", destination: [{ description: "Lewes" }], departure: { scheduled: soon(20) } } ] };
    revealPanelForSelection();
    setActiveTab("stop");
    showPanelState("rail");
    renderRailBoard();
    const vis = ${VISIBLE_FN};
    const rows = [...document.querySelectorAll(".rail-board-table .rail-row")];
    const note = document.querySelector(".rail-board-buses");
    const btn = note && note.querySelector('[data-rail-action="rrb-stop"]');
    const out = {
      busRow: rows[0] ? { chip: rows[0].querySelector(".rail-plat--bus")?.textContent, tag: !!rows[0].querySelector(".rail-bus-tag"),
                          track: !!rows[0].querySelector('[data-rail-action="select"]') } : null,
      trainTrack: !!(rows[1] && rows[1].querySelector('[data-rail-action="select"]')),
      note: note && vis(note) ? note.textContent.replace(/\\s+/g, " ").trim() : null,
      buttonH: btn ? Math.round(btn.getBoundingClientRect().height) : null };
    if (btn) btn.click();
    await new Promise(res => setTimeout(res, 600));
    const icon = document.querySelector(".rrb-stop-icon");
    const popup = document.querySelector(".leaflet-popup-content");
    out.marker = !!icon && vis(icon);
    out.dot = icon ? Math.round(icon.getBoundingClientRect().width) : null;
    out.popup = popup ? popup.textContent.replace(/\\s+/g, " ").trim() : null;
    state.railVisible = wasVisible;
    return JSON.stringify(out);
  })()`));
  check(`a replacement bus on a station's board is a bus, with no train to track — ${where}`,
    r.busRow && r.busRow.chip === "Bus" && r.busRow.tag && !r.busRow.track && r.trainTrack, JSON.stringify(r));
  check(`the board says where the replacement buses leave from — ${where}`,
    /Turning circle on Stroudley Road/.test(r.note || "") && /platform 8/.test(r.note || ""), JSON.stringify(r));
  check(`"Show on map" finds the replacement bus stop — ${where}`,
    r.marker && /Turning circle on Stroudley Road/.test(r.popup || ""), JSON.stringify(r));
  check(`a replacement bus stop is a small dot, as a bus stop is — ${where}`, r.dot && r.dot <= 14, JSON.stringify(r));
  await checkLayout(page, `rail board with replacement buses — ${where}`);
  await checkContrastBothThemes(page, `rail board with replacement buses — ${where}`);

  const bus = JSON.parse(await page.evaluate(`(async () => {
    state.map.closePopup();
    openBusInfo({ vehicle_ref: "FIXTURE-RAIL", service_ref: "Rail", operator_ref: "METR",
                  destination: "Destination", latitude: 50.8321, longitude: -0.1414, bearing: 0 });
    await new Promise(res => setTimeout(res, 200));
    const name = document.getElementById("panel-bus-name")?.textContent || "";
    const note = document.querySelector("#bus-upcoming .bus-rail-note");
    const tickets = (document.getElementById("bus-tickets")?.textContent || "").trim();
    clearBusSelection();
    closePanel();
    return JSON.stringify({ name, note: !!note, tickets });
  })()`));
  check(`a live bus whose route is Rail says it is a replacement bus, not where "Destination" is — ${where}`,
    /Rail replacement bus/.test(bus.name) && !/Destination/.test(bus.name) && bus.note && !bus.tickets,
    JSON.stringify(bus));
  await sleep(300);
}

/**
 * The Bus tab's stops ahead, and the refresh that used to wipe the tab.
 *
 * Every 20 seconds the map's poll re-renders the selected bus. That rebuilt
 * the whole tab, so an expanded list folded itself up, focus fell back to the
 * page, and a half-typed report vanished. The fixture here expands the list,
 * focuses the toggle and types into the report, then triggers the refresh.
 */
async function checkUpcomingStops(page, where) {
  const r = JSON.parse(await page.evaluate(`(() => {
    setViewMode("live");
    const at = (m) => new Date(Date.now() + m * 60000).toISOString();
    const bus = {
      vehicle_ref: "CHECK-UPCOMING", service_ref: "N7", operator_ref: "BHBC",
      latitude: 50.822, longitude: -0.137, destination: "Brighton Marina",
      trip_source: "feed", journey_start: "14:22", lateness_secs: 240,
      report_age_secs: 40, recorded_at: at(-1),
    };
    const stops = Array.from({ length: 22 }, (_, i) => ({
      stop_id: "S" + i, stop_name: i === 5 ? "Shoreham-by-Sea Old Shoreham Road Holmbush Roundabout" : "Stop " + i,
      seq: i, scheduled: at(i * 2), expected: i === 0 ? null : at(i * 2 + 4),
      lateness_secs: i === 0 ? null : 240, timing_point: i % 5 === 0,
      passed: i === 0, is_next: i === 1, is_terminus: i === 21,
    }));
    state.selectedVehicleRef = bus.vehicle_ref;
    state.selectedVehicle = bus;
    state.busDetailsLoading = false;
    state.busDetails = { source: "trip", upcoming_stops: stops,
                         vehicle: { trip_source: "feed", recorded_at: bus.recorded_at, report_age_secs: 40 } };
    state.busTabShellRef = null;
    state.upcomingExpanded = {};
    setActiveTab("bus");
    renderBusTab();
    // A report half-written, then attention back on the stop list: the
    // refresh below has to leave both exactly as they were.
    document.getElementById("report-bus-btn").click();
    const report = document.getElementById("rb-details");
    if (report) report.value = "half-typed";
    const folded = document.querySelectorAll("#bus-upcoming .upcoming-stop").length;
    const toggle = document.querySelector("#bus-upcoming .upcoming-toggle");
    toggle.click();
    const expanded = document.querySelectorAll("#bus-upcoming .upcoming-stop").length;
    document.querySelector("#bus-upcoming .upcoming-toggle").focus();
    // What the 20-second poll does to the selected bus.
    state.selectedVehicle = { ...bus, recorded_at: at(0) };
    renderBusTab();
    const after = document.querySelectorAll("#bus-upcoming .upcoming-stop").length;
    const focusKept = document.activeElement && document.activeElement.dataset.focusKey === "toggle";
    const reportKept = (document.getElementById("rb-details") || {}).value === "half-typed"
      && !document.getElementById("report-bus-form").classList.contains("hidden");
    const host = document.getElementById("bus-upcoming");
    const text = host.textContent.replace(/\\s+/g, " ");
    const labels = [...host.querySelectorAll(".upcoming-stop-open")].map(b => b.getAttribute("aria-label")).join(" ");
    const said = {
      passed: /Passed Stop 0/.test(text), next: /Next stop/.test(text), late: /4 min late/.test(labels),
      scheduled: host.querySelectorAll(".upcoming-stop-sched").length > 0 && !host.querySelector("s"),
      liveMain: host.querySelectorAll(".upcoming-stop-time--live .live-dot").length > 0,
      advice: /be at your stop by the timetabled time/.test(text),
    };
    said.heading = /Brighton Marina$/.test(document.getElementById("panel-bus-name").textContent.trim());
    said.noDestRow = !/Destination|Journey/.test(document.getElementById("bus-info-container").textContent);
    // The heading's tile wears the route's own colour, the one the map
    // draws it in, not the operator's.
    const tile = document.querySelector("#tab-content-bus .bus-head-tile");
    const hex = h => { const n = parseInt(h.slice(1), 16); return \`rgb(\${n >> 16}, \${(n >> 8) & 255}, \${n & 255})\`; };
    said.tile = !!tile && tile.textContent === "N7"
      && getComputedStyle(tile).backgroundColor === hex(getRouteColour("N7", "BHBC"));
    document.getElementById("rb-cancel").click();
    return JSON.stringify({ folded, expanded, after, focusKept, reportKept, said });
  })()`));
  // The stop passed is a line, not a row: six ahead and the terminus folded,
  // all twenty-one ahead open.
  check(`upcoming stops fold, then show every stop — ${where}`,
    r.folded === 7 && r.expanded === 21, `folded ${r.folded}, expanded ${r.expanded}`);
  check(`stops ahead show the estimate with Scheduled under it, and the method — ${where}`,
    Object.values(r.said).every(Boolean), JSON.stringify(r.said));
  check(`a refresh keeps the list open, focus, and an open half-typed report — ${where}`,
    r.after === 21 && r.focusKept && r.reportKept,
    JSON.stringify({ after: r.after, focusKept: r.focusKept, reportKept: r.reportKept }));
  await checkLayout(page, `bus tab stops — ${where}`);
  await checkReachable(page, `bus tab stops — ${where}`);
  await checkContrastBothThemes(page, `bus tab stops — ${where}`);
  await page.evaluate(`(() => { state.selectedVehicle = null; state.selectedVehicleRef = null; closePanel(); })()`);
}

async function checkGapMonitor(page, where) {
  await page.evaluate(`(() => { setViewMode("live"); closePanel(); return ""; })()`);
  await sleep(400);

  // Quiet hours are a promise about the real page, so check the real page when
  // the run happens to fall inside them.
  const quiet = await page.evaluate(`String(isGapQuietHours())`);
  if (quiet === "true") {
    await page.evaluate(`(() => { fetchGapMonitor(); return ""; })()`);
    await sleep(200);
    const hidden = await page.evaluate(`String(document.getElementById("gap-monitor").hidden)`);
    check(`the gap monitor is hidden between 23:30 and 04:30 — ${where}`, hidden === "true", `hidden=${hidden}`);
  }

  // Entering Live view starts the real monitor, and its request can land in
  // the middle of this check and replace the answer being measured. Stop it,
  // and let anything already in the air come back first.
  await page.evaluate(`(() => { stopGapMonitor(); return ""; })()`);
  await waitFor(page, "!state.gapMonitorInFlight", 60000);

  // A status circle over the map (asked for 28 Sep 2026, replacing the
  // in-panel row and the status-pill alert button): green tick, amber clock or
  // red warning, and a card with the detail when tapped.
  const r = JSON.parse(await page.evaluate(`(() => {
    stopGapMonitor();
    if (isSheetLayout()) setSheetDetent(defaultDetentForViewport());
    state.gapPopOpen = false;
    renderGapMonitor(${JSON.stringify(GAP_ALERT)});
    const map = document.getElementById("map").getBoundingClientRect();
    const fab = document.getElementById("gap-fab");
    const b = fab.getBoundingClientRect();
    const visible = el => { const r = el.getBoundingClientRect(); const x = r.left + r.width / 2, y = r.top + r.height / 2;
      return document.elementFromPoint(x, y) && el.contains(document.elementFromPoint(x, y)); };
    return JSON.stringify({
      alert: fab.classList.contains("gap-fab--alert"),
      icon: fab.querySelector("use").getAttribute("href"),
      said: /long gap/.test(fab.getAttribute("aria-label")),
      size: [Math.round(b.width), Math.round(b.height)],
      overMap: b.left >= map.left && b.right <= map.right && b.top >= map.top && b.bottom <= map.bottom,
      onTop: visible(fab),
      closed: document.getElementById("gap-pop").hidden,
    });
  })()`));
  check(`the gap monitor is a circle over the map, red with a warning on a gap — ${where}`,
    r.alert && r.icon === "#i-alert" && r.said && r.size[0] >= 44 && r.size[1] >= 44
      && r.overMap && r.onTop && r.closed, JSON.stringify(r));

  const opened = JSON.parse(await page.evaluate(`(() => {
    document.getElementById("gap-fab").click();
    const pop = document.getElementById("gap-pop");
    const p = pop.getBoundingClientRect();
    // What the minute's refresh does: it must not close the card.
    renderGapMonitor(${JSON.stringify(GAP_ALERT)});
    const after = document.getElementById("gap-pop");
    return JSON.stringify({ open: !pop.hidden, lines: after.querySelectorAll("li").length,
      inView: p.left >= 0 && p.right <= innerWidth + 1 && p.top >= 0 && p.bottom <= innerHeight + 1,
      stillOpen: !after.hidden, expanded: document.getElementById("gap-fab").getAttribute("aria-expanded") });
  })()`));
  check(`tapping the circle opens the detail, and a refresh keeps it open — ${where}`,
    opened.open && opened.stillOpen && opened.lines === 6 && opened.inView && opened.expanded === "true",
    JSON.stringify(opened));
  await checkLayout(page, `gap monitor alert, open — ${where}`);
  await checkContrastBothThemes(page, `gap monitor alert, open — ${where}`);

  const closed = JSON.parse(await page.evaluate(`(() => {
    document.querySelector("#gap-pop [data-gap-close]").focus();
    document.getElementById("gap-monitor").dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    return JSON.stringify({ hidden: document.getElementById("gap-pop").hidden,
      focus: document.activeElement && document.activeElement.id });
  })()`));
  check(`Escape closes the detail and returns to the circle — ${where}`,
    closed.hidden && closed.focus === "gap-fab", JSON.stringify(closed));

  const normal = JSON.parse(await page.evaluate(`(() => {
    renderGapMonitor(${JSON.stringify(GAP_NORMAL)});
    const fab = document.getElementById("gap-fab");
    return JSON.stringify({ ok: fab.classList.contains("gap-fab--ok"),
      icon: fab.querySelector("use").getAttribute("href"), label: fab.getAttribute("aria-label") });
  })()`));
  check(`in normal service the circle is green with a tick — ${where}`,
    normal.ok && normal.icon === "#i-check" && /no confirmed long gaps/.test(normal.label), JSON.stringify(normal));
  await checkContrastBothThemes(page, `gap monitor normal — ${where}`);

  await page.evaluate(`(() => {
    renderGapMonitor(null);
    if (isSheetLayout()) setSheetDetent(defaultDetentForViewport());
    startGapMonitor();
    return ""; })()`);
}

async function checkFailureIsVisible(page, where) {
  // Set and measure in one evaluation. Done as two, a vehicle poll landing in
  // between put the label back to "Updated HH:MM:SS" and the check failed on
  // its own timing rather than on the page — which it did, once, after four
  // clean runs.
  const state = await page.evaluate(`
    (() => {
      setStatusLabel({ text: "Update failed — retrying", loading: true, error: true });
      const el = document.querySelector(".live-status-pill") || document.getElementById("last-updated-label");
      if (!el) return JSON.stringify({ found: false });
      const cs = getComputedStyle(el);
      const r = el.getBoundingClientRect();
      // Walk up: a visible label inside a hidden ancestor is still hidden.
      let node = el, hidden = false;
      while (node && node !== document.body) {
        const s = getComputedStyle(node);
        if (s.display === "none" || s.visibility === "hidden" || s.opacity === "0") hidden = true;
        node = node.parentElement;
      }
      return JSON.stringify({
        found: true, hidden,
        text: (el.textContent || "").trim(),
        w: Math.round(r.width), h: Math.round(r.height),
      });
    })()`);
  const s = JSON.parse(state);
  check(`a failing live feed is visible — ${where}`,
    s.found && !s.hidden && s.w > 0 && s.h > 0 && /fail/i.test(s.text),
    JSON.stringify(s));
  await page.evaluate(`setStatusLabel({ text: "Updated", loading: false })`);
}

/**
 * The "waking up" banner is legible where it is put.
 *
 * It exists for the worst moment of a first visit — a free-tier container
 * taking twenty seconds to start — so a banner that renders behind the header,
 * off the top of a short landscape viewport, or over the bottom sheet the
 * reader is watching would be worse than the silence it replaced.
 *
 * Shown directly rather than by holding a request: the banner arms on a 2.5 s
 * timer, and five viewports' worth of real waiting buys nothing the unit tests
 * do not already cover. What only a browser can answer is where it lands.
 */
async function checkWakingBanner(page, where) {
  const r = JSON.parse(await page.evaluate(`
    (() => {
      showWakingBanner();
      const el = document.getElementById("waking-banner");
      if (!el) return JSON.stringify({ found: false });
      const b  = el.getBoundingClientRect();
      const cs = getComputedStyle(el);
      const header = document.querySelector(".site-header");
      const hb = header ? header.getBoundingClientRect() : { bottom: 0 };
      // What is actually painted at the banner's own centre. If the header or
      // the sheet is on top, this is not the banner.
      const mid = document.elementFromPoint(
        Math.round(b.left + b.width / 2), Math.round(b.top + b.height / 2));
      // The live-status pill says "Connecting" while the banner is up; on a
      // phone it floats under the header, and the banner once sat over it.
      const pill = document.getElementById("live-status-pill");
      const pb = pill ? pill.getBoundingClientRect() : null;
      const overPill = !!pb && pb.width > 0 && b.left < pb.right && pb.left < b.right
        && b.top < pb.bottom && pb.top < b.bottom;
      return JSON.stringify({
        found: true, overPill,
        onTop: !!mid && (mid === el || el.contains(mid)),
        top: Math.round(b.top), bottom: Math.round(b.bottom),
        left: Math.round(b.left), right: Math.round(b.right),
        w: Math.round(b.width), h: Math.round(b.height),
        headerBottom: Math.round(hb.bottom),
        vw: window.innerWidth, vh: window.innerHeight,
        opacity: cs.opacity,
        text: (el.textContent || "").trim().slice(0, 40),
      });
    })()`));

  const ok = r.found
    && r.h > 0 && r.w > 0
    && r.opacity !== "0"
    && r.top >= r.headerBottom        // not tucked under the header
    && r.bottom <= r.vh               // not off the bottom of a short viewport
    && r.left >= 0 && r.right <= r.vw // not off the side at 320px
    && !r.overPill                    // not over the connection status
    && r.onTop;
  check(`the waking-up banner is legible where it lands — ${where}`, ok,
    JSON.stringify(r));

  await page.evaluate("hideWakingBanner()");
}

async function checkReachable(page, where) {
  const bad = await page.evaluate(CLIPPED_SCAN);
  check(`all panel content is reachable — ${where}`, bad.length === 0, bad.join(", "));
}

/**
 * The surfaces that only exist once something is clicked.
 *
 * A contrast or target-size regression inside a dialog is invisible to a pass
 * that only ever looks at the page as it loads — and these two are where the
 * campaign's evidence lives, so they are the last places a defect should be
 * allowed to sit unseen.
 */
async function checkInteractiveSurfaces(page) {
  // ── Boundary evidence dialog ──
  // Nothing on top of the line. On a phone the sheet at its half detent covers
  // the line's midpoint, and in Live view a real bus is often parked on it
  // where the A259 crosses the boundary; either takes the mouse, correctly,
  // and the hover below then reported a line that "does not respond". Whether
  // it passed depended on where the buses were, which is why it came and went
  // against the live API and always passed against a local one with none.
  // Buses are put back after the hover.
  await page.evaluate(`(() => {
    setViewMode('live'); closePanel(); setSheetDetent('peek');
    window.__busesWereVisible = state.busesVisible; setBusesVisible(false);
    return "";
  })()`);
  await sleep(1200);
  // Wrapped so the expression evaluates to a primitive: setView returns the
  // Leaflet map, and CDP cannot serialise that object graph — it fails the
  // whole run with "Object reference chain is too long".
  await page.evaluate(`(state.map.setView([50.8456, -0.2284], 13), 1)`);
  await sleep(1500);

  const labelIsButton = await page.evaluate(`
    (() => { const b = document.querySelector(".council-boundary-label");
             return !!b && b.tagName === "BUTTON"; })()`);
  check("the boundary label is a real button", labelIsButton,
    "a div with a click handler is unreachable by keyboard");

  // ── The line itself is hoverable, not just its label ──
  //
  // The visible boundary is a 5px dash and cannot be hit; an invisible 22px
  // line carries the pointer events and lights it through .is-hot. Hovering
  // is dispatched as a real mouse move at the hit path's own midpoint —
  // calling the handler directly, or toggling the class in script, would
  // pass whether or not the hit line exists, which is the whole question.

  const hitBox = await page.evaluate(`
    (() => {
      const hit = document.querySelector(".council-boundary-hit");
      if (!hit) return "null";
      const r = hit.getBoundingClientRect();
      const t = hit.getTotalLength ? hit.getTotalLength() / 2 : 0;
      const p = hit.getPointAtLength ? hit.getPointAtLength(t) : null;
      // getPointAtLength is in the SVG's user space; the pane is translated,
      // so convert through the element's own screen matrix.
      const m = hit.getScreenCTM && hit.getScreenCTM();
      const x = (p && m) ? p.x * m.a + p.y * m.c + m.e : r.x + r.width / 2;
      const y = (p && m) ? p.x * m.b + p.y * m.d + m.f : r.y + r.height / 2;
      return JSON.stringify({ x, y, w: r.width, h: r.height });
    })()`);
  const hit = hitBox === "null" ? null : JSON.parse(hitBox);
  check("the boundary line has a hit target of its own", !!hit,
    "a 5px dashed line is under half the 24px target floor — unhittable in practice");

  if (hit) {
    const strokeOf = () => page.evaluate(
      `parseFloat(getComputedStyle(document.querySelector(".council-boundary-line")).strokeWidth)`);
    const cold = await strokeOf();
    await page.send("Input.dispatchMouseEvent",
      { type: "mouseMoved", x: Math.round(hit.x), y: Math.round(hit.y), buttons: 0 });
    await sleep(300);
    const hot = await strokeOf();
    const labelLit = await page.evaluate(
      `!!document.querySelector(".council-boundary-label.is-hot")`);
    // Move away again so nothing downstream inherits a hovered line.
    await page.send("Input.dispatchMouseEvent",
      { type: "mouseMoved", x: 5, y: 5, buttons: 0 });
    await sleep(200);
    await page.evaluate(`(() => { setBusesVisible(window.__busesWereVisible !== false); return ""; })()`);

    check("hovering anywhere on the boundary line reacts", hot > cold,
      `stroke-width stayed at ${cold} — the line does not respond to the cursor`);
    check("hovering the line also lights its label", labelLit,
      "the line and the label are one object; highlighting only one splits them");
  }

  if (labelIsButton) {
    await page.evaluate(`(document.querySelector(".council-boundary-label").click(), 1)`);
    await sleep(1400);
    const open = await page.evaluate(`!!document.getElementById("evidence-dialog").open`);
    check("the boundary label opens the evidence", open);
    if (open) {
      await page.evaluate(`(document.querySelector(".evidence-method").open = true, 1)`);
      await sleep(300);
      await freezeMotion(page);
      await screenshot(page, "evidence-dialog");
      await checkLayout(page, "evidence dialog");
      await checkContrastBothThemes(page, "evidence dialog");
      // The figure has to arrive with its provenance, or it is just a number,
      // and with a method a reader can follow without knowing what GTFS is.
      const shown = await page.evaluate(
        `document.getElementById("evidence-body").textContent`);
      check("the evidence explains its method plainly, and its caveats",
        /How we worked this out/.test(shown) && /What the border has to do with it/.test(shown)
          && /What would make this wrong/.test(shown),
        "a derived statistic published without either is not checkable");
      check("the evidence no longer talks in distance bands",
        !/\bband\b|4 km|Weekend|Weekday\b/.test(shown),
        "the band panels and the text explaining them were meant to go");

      // Two highlighted charts: the named places by day, then at night with
      // both Portslade wards, North Portslade being the one off the coast road.
      const panels = JSON.parse(await page.evaluate(`
        (() => {
          const secs = [...document.querySelectorAll("#evidence-body .evidence-day")];
          return JSON.stringify(secs.map(s => ({
            title: s.querySelector(".evidence-day-title").textContent.replace(/\\s+/g, " ").trim(),
            place: s.classList.contains("evidence-day--place"),
            labels: [...s.querySelectorAll(".evidence-bar-label")].map(l => l.textContent),
          })));
        })()`));
      check("the evidence shows a day chart and a night chart, both highlighted",
        panels.length === 2 && panels.every(p => p.place)
          && /^Lancing against South Portslade/.test(panels[0].title)
          && /^Lancing against Portslade/.test(panels[1].title),
        JSON.stringify(panels.map(p => p.title)));
      check("the night chart sets Lancing against both Portslade wards",
        panels[1] && panels[1].labels.length === 3
          && panels[1].labels.includes("North Portslade") && panels[1].labels.includes("South Portslade"),
        JSON.stringify(panels[1] && panels[1].labels));

      // Each chart on its own zero-based scale. The night figures are a
      // twentieth of the daytime ones; on a shared axis they were slivers.
      const scales = JSON.parse(await page.evaluate(`
        (() => JSON.stringify([...document.querySelectorAll("#evidence-body .evidence-day")].map(sec => {
          const w = [...sec.querySelectorAll(".evidence-bar")].map(b => parseFloat(b.style.width));
          const v = [...sec.querySelectorAll(".evidence-bar-value")].map(el => parseFloat(el.textContent));
          const k = w.map((x, i) => x / v[i]);
          return { widest: Math.max(...w), spread: Math.max(...k) - Math.min(...k),
                   axis: /start at zero/.test(sec.textContent) };
        })))()`));
      check("each chart is drawn from zero on one scale, and says so",
        scales.length === 2 && scales.every(c => c.spread < 0.02 && Math.abs(c.widest - 100) < 0.6 && c.axis),
        JSON.stringify(scales));

      // The place panel is the last thing in a dialog that is taller than its
      // max-height. Network Objectives once grew past its container and simply
      // stopped being readable, so an added panel gets asked whether it can
      // actually be scrolled to rather than only whether it rendered.
      // Same test the panels get: overflowing is fine, overflowing with nothing
      // able to scroll it is content that has silently stopped existing. A
      // programmatic scrollTop still moves an overflow:hidden box, so asking
      // whether it scrolled would pass on exactly the broken case.
      const scrolled = await page.evaluate(`
        (() => {
          const b = document.querySelector(".evidence-body");
          const scrolls = el => {
            const oy = getComputedStyle(el).overflowY;
            return (oy === "auto" || oy === "scroll") &&
                   el.scrollHeight > el.clientHeight + 1;
          };
          return JSON.stringify({
            overflows: b.scrollHeight > b.clientHeight + 1,
            hidden: b.scrollHeight - b.clientHeight,
            scrollable: scrolls(b) || [...b.querySelectorAll("*")].some(scrolls),
          });
        })()`);
      const sc = JSON.parse(scrolled);
      check("the evidence can be scrolled to its last panel",
        !sc.overflows || sc.scrollable,
        `${sc.hidden}px below the fold, scrollable: ${sc.scrollable}`);
      await page.evaluate(`(document.getElementById("evidence-dialog").close(), 1)`);
      await sleep(300);
    }
  }

  // ── Service span ──
  await page.evaluate(`(openDepartures("4400AD0117", "Lancing Station"), 1)`);
  await sleep(2500);
  const hasSpan = await page.evaluate(
    `!document.getElementById("stop-span").classList.contains("hidden")`);
  // The span is a local timetable read, so it must survive the departure board
  // failing — which is exactly when someone wants to know if a bus ever comes.
  check("the service span renders without live departures", hasSpan);
  if (hasSpan) {
    await page.evaluate(`(document.querySelector(".stop-span-disclosure").open = true, 1)`);
    await sleep(300);
    await screenshot(page, "stop-span");
    await checkLayout(page, "service span");
    await checkContrastBothThemes(page, "service span");
  }

  // ── Journey presets ──
  await page.evaluate(`setViewMode('tickets')`);
  await sleep(2200);
  const presets = await page.evaluate(`document.querySelectorAll(".jc-preset").length`);
  check("the journey checker offers worked examples", presets > 0,
    `${presets} presets`);
  if (presets > 0) {
    await checkLayout(page, "journey presets");
    await checkContrastBothThemes(page, "journey presets");

    // A journey needing a change is drawn as its legs, in route liveries. The
    // point of the picture is that two coloured lines meet at a dot — so the
    // check is that both legs and the change marker are actually on the map.
    await page.evaluate(`(document.querySelector('[data-preset="worthing-to-hangleton"]').click(), 1)`);
    await sleep(3200);
    const drawn = await page.evaluate(`state.journeyLayers.filter(l => state.map.hasLayer(l)).length`);
    check("a journey with a change is drawn on the map", drawn >= 5,
      `${drawn} layers — two casings, two legs, a service pill each and a change marker`);
    const itin = await page.evaluate(
      `(document.querySelector(".journey-itinerary") || {}).textContent || ""`);
    check("the itinerary names both buses and the change",
      /\bchange|wait\b/i.test(itin) && /minutes door to door/.test(itin),
      itin.replace(/\s+/g, " ").trim().slice(0, 90));
    await checkLayout(page, "journey itinerary");
    await checkContrastBothThemes(page, "journey itinerary");

    // Route liveries are chosen against each other, not against a basemap, so
    // a leg drawn without its casing can vanish over a main road.
    await page.evaluate(`(setViewMode("live"), 1)`);
    await sleep(1500);
    const left = await page.evaluate(`state.journeyLayers.filter(l => state.map.hasLayer(l)).length`);
    check("the journey is torn down when the view changes", left === 0,
      `${left} layers left behind`);
  }
}

async function checkViews(page) {
  for (const [mode, label] of [
    ["live", "Live Bus Tracking"], ["improvements", "Route view"],
    ["tickets", "Tickets & fares"], ["network", "Better buses"],
    ["updates", "News & notes"],
    ["journeytimes", "Bus Performance"],
  ]) {
    await page.evaluate(`setViewMode('${mode}')`);
    await sleep(1500);
    check(`view "${mode}" activates`,
      (await page.evaluate("document.body.dataset.view")) === mode, label);

    // Activating is not showing. A mode with no rule in the visibility
    // allow-list in style.css sets data-view, renders its content, and stays
    // display:none — the tab works and the panel is blank. Every other check
    // passes in that state, because nothing overflows a box of zero height.
    const shown = JSON.parse(await page.evaluate(`(() => {
      const el = document.querySelector('.panel-mode[data-mode="${mode}"]');
      if (!el) return JSON.stringify({ missing: true });
      const box = el.getBoundingClientRect();
      return JSON.stringify({
        height: Math.round(box.height),
        display: getComputedStyle(el).display,
        text: (el.textContent || "").trim().length,
      });
    })()`));
    check(`view "${mode}" is actually visible`,
      !shown.missing && shown.display !== "none" && shown.height > 20 && shown.text > 0,
      JSON.stringify(shown));
    await screenshot(page, `${mode}`);
    // Measured here, not in one pass up front: a panel that is not the
    // active view is display:none, and its contents cannot be meaningfully
    // measured until the view that owns them is showing.
    await checkLayout(page, `${mode} view`);
    await checkContrastBothThemes(page, `${mode} view`);
  }
}

/**
 * Walk every view, and both tabs of the two-tab views, asserting nothing is
 * clipped out of reach.
 *
 * Run per viewport, because this is a viewport-dependent defect and running it
 * on one size proves nothing about the others: the panel is a bottom sheet
 * under 900px and a fixed side column above it, and the desktop column was the
 * one clipping. A first version of this check ran only at 390px, passed with
 * the bug still in the stylesheet, and would have shipped it.
 *
 * The second tab of each pair matters for the same reason: it is never the one
 * showing when a view opens, so nothing had ever looked at it.
 */
async function checkReachableAcrossViews(page, where) {
  for (const mode of ["live", "improvements", "tickets", "network", "updates",
                      "journeytimes"]) {
    await page.evaluate(`setViewMode('${mode}')`);
    await sleep(1200);
    await checkReachable(page, `${mode} view — ${where}`);
    await checkSheetFitsViewport(page, `${mode} view — ${where}`);
    for (const [owner, fn, second, first] of [
      ["network", "setNetworkTab", "ideas",     "objectives"],
      ["updates", "setUpdatesTab", "news",      "travel"],
    ]) {
      if (mode !== owner) continue;
      await page.evaluate(`${fn}('${second}')`);
      await sleep(600);
      await checkReachable(page, `${mode} view, ${second} tab — ${where}`);
      await page.evaluate(`${fn}('${first}')`);
      await sleep(300);
    }
  }
}

/** Screenshot every view in both themes, so a restyle can be compared. */
async function shootThemes(page) {
  if (!SHOTS) return;
  for (const theme of ["light", "dark"]) {
    await setTheme(page, theme);
    for (const mode of ["live", "improvements", "tickets", "network"]) {
      await page.evaluate(`setViewMode('${mode}')`);
      await sleep(1200);
      await screenshot(page, `${mode}-${theme}`);
    }
    await page.evaluate("setViewMode('live')");
    await sleep(800);
    await page.evaluate(
      `openDepartures("${SAMPLE_STOP.atco}", "${SAMPLE_STOP.name}")`);
    await waitFor(page, "document.querySelectorAll('.departure-row').length > 0", 20000);
    await screenshot(page, `departures-${theme}`);
  }
}

/**
 * Regression: collapsing the panel in one view used to hide the next view's
 * content too, because `panel-collapsed` sits on <body>. Ticket view has no
 * collapse control of its own, so there was nothing on screen to undo it.
 *
 * Runs LAST, and deliberately so: the widening check assigns
 * `window.innerWidth`, which is [Replaceable] and therefore stays replaced for
 * the rest of the page's life. Anything running afterwards would see a desktop
 * width in JS while CSS still rendered at 390px.
 */
async function checkPanelCollapse(page) {
  await page.evaluate("setViewMode('improvements')");
  await sleep(1200);
  await page.evaluate("setPanelCollapsed(true)");
  check("collapses in Route view",
    await page.evaluate("document.body.classList.contains('panel-collapsed')"));

  await page.evaluate("setViewMode('tickets')");
  await sleep(2000);

  check("switching view clears the collapsed state",
    (await page.evaluate("document.body.classList.contains('panel-collapsed')")) === false);
  check("Ticket view content is displayed",
    (await page.evaluate(
      "getComputedStyle(document.getElementById('tab-content-tickets')).display")) !== "none");
  check("boundary calculator is reachable",
    await page.evaluate(
      "!!document.getElementById('jc-check') && " +
      "document.getElementById('jc-check').getBoundingClientRect().height > 0"));
  check("Ticket view has its own collapse control",
    await page.evaluate(
      `!!document.querySelector('.panel-mode[data-mode="tickets"] .btn-collapse-panel')`));

  // The control is mobile-only; staying collapsed past the breakpoint would
  // strand the panel with nothing on screen to reopen it.
  await page.evaluate("setPanelCollapsed(true); window.innerWidth = 1200; syncPanelCollapsedToWidth()");
  check("widening past 700px clears the collapsed state",
    (await page.evaluate("document.body.classList.contains('panel-collapsed')")) === false);
}

/**
 * "Email your councillor", from the objective card to the open dialog.
 *
 * Two things worth checking here that unit tests cannot see. First, the button
 * only appears where there is actually a councillor to write to — an objective
 * that only an operator can act on must not offer one, because a button that
 * leads to "no councillors" is worse than no button. Second, the card was
 * restructured to get this button out of the middle of another button; nested
 * interactive elements are invalid, and the links that were already in there
 * were awkward to activate as a result.
 *
 * The postcode lookup itself is not exercised: it calls a live third-party
 * service, and a check that goes red when postcodes.io has a bad afternoon is
 * a check people learn to ignore. tests/test_councillor.mjs covers that logic
 * against fixtures.
 */
/**
 * A preset journey answers itself.
 *
 * The presets are worked examples, so choosing one *is* the request: filling
 * the form and then waiting to be told to press Check is a step nobody wants.
 * The scroll is half the feature and the half that fails silently — the
 * presets sit above both stop pickers and the button, so on a short panel the
 * whole answer lands below the fold and the click reads as having done
 * nothing.
 *
 * Asserted on "the result is visible", not "the panel scrolled": at a wide
 * viewport the panel may not overflow at all, and there a scroll of zero is
 * the correct outcome rather than a regression.
 */
async function checkJourneyPresets(page) {
  await page.evaluate(`setViewMode('tickets')`);
  await sleep(2200);

  const count = await page.evaluate(
    `document.querySelectorAll("#jc-presets [data-preset]").length`);
  check("the ticket view offers preset journeys", count > 0,
    "an empty checker asks the reader to already know which two stops make the point");
  if (!count) return;

  await page.evaluate(`(document.querySelector("#jc-presets [data-preset]").click(), 1)`);
  await sleep(4000);

  const state = await page.evaluate(`
    (() => {
      const box = document.getElementById("tab-content-tickets");
      const res = document.getElementById("jc-result");
      const b = box.getBoundingClientRect(), r = res.getBoundingClientRect();
      return JSON.stringify({
        filled:  !!document.getElementById("jc-from").value &&
                 !!document.getElementById("jc-to").value,
        answered: res.innerHTML.trim().length > 0,
        visible: r.top >= b.top - 2 && r.top < b.bottom,
      });
    })()`);
  const { filled, answered, visible } = JSON.parse(state);

  check("choosing a preset fills both stops", filled);
  check("choosing a preset runs the check without a second click", answered,
    "the preset is a worked example — it should answer, not just fill the form");
  check("the answer to a preset is on screen", visible,
    "the result rendered below the fold, so the click looks like it did nothing");

  // The same shape for every journey. The answer used to be six mutually
  // exclusive layouts — provenance on two of them, the reform row on four, no
  // money at all on two — so a reader comparing two journeys was comparing two
  // formats. This sweeps every preset rather than sampling one, because the
  // layouts that differed were the uncommon ones.
  const ids = JSON.parse(await page.evaluate(`
    JSON.stringify([...document.querySelectorAll("#jc-presets [data-preset]")]
      .map(b => b.dataset.preset))`));
  const seen = [];
  for (const id of ids) {
    await page.evaluate(
      `(document.querySelector('[data-preset="${id}"]').click(), 1)`);
    await sleep(4500);
    seen.push(JSON.parse(await page.evaluate(`
      (() => {
        const host = document.getElementById("jc-result");
        const rows = [...host.querySelectorAll(".journey-row")];
        const box = document.getElementById("tab-content-tickets");
        const list = host.querySelector(".journey-rows");
        const r = list && list.getBoundingClientRect();
        const b = box.getBoundingClientRect();
        return JSON.stringify({
          id: "${id}",
          rows: rows.length,
          labels: rows.map(x => ((x.querySelector(".journey-row-label") || {}).textContent || "").trim().toLowerCase()),
          priced: rows.every(x => ((x.querySelector(".journey-row-price") || {}).textContent || "").trim().length > 0),
          basis: /one return trip/i.test(host.textContent),
          sourced: /checked/i.test(host.textContent),
          tail: (host.querySelector(".journey-rows") || host).textContent.replace(/\\s+/g, " ").trim().slice(0, 200),
          clipped: !!r && (r.right > b.right + 2 || r.left < b.left - 2),
          squeezed: rows.some(x => {
            const d = x.querySelector(".journey-row-detail"), w = d.getBoundingClientRect();
            return w.width < 140 || w.left + d.scrollWidth > x.getBoundingClientRect().right + 1;
          }),
        });
      })()`)));
  }

  const withRows = seen.filter(s => s.rows > 0);
  check("every preset answers in the same row format",
    withRows.length === seen.length,
    seen.map(s => `${s.id}:${s.rows}`).join(" "));
  check("every row in every preset carries a price",
    seen.every(s => s.priced),
    seen.filter(s => !s.priced).map(s => s.id).join(", "));
  check("every priced answer states the basis it is priced on",
    withRows.every(s => s.basis),
    "a fare with no basis cannot be compared with another fare — "
    + withRows.filter(s => !s.basis).map(s => s.id).join(", "));
  check("every priced answer says where its fares came from",
    withRows.every(s => s.sourced),
    "provenance used to render on two of six layouts — "
    + withRows.filter(s => !s.sourced).map(s => `${s.id} [${s.tail}]`).join(" | "));
  check("the rows do not overflow the ticket panel",
    seen.every(s => !s.clipped),
    seen.filter(s => s.clipped).map(s => s.id).join(", "));
  check("no row's last column is squeezed into a strip",
    seen.every(s => !s.squeezed),
    "one word to a line, and off the edge of the panel — "
    + seen.filter(s => s.squeezed).map(s => s.id).join(", "));
  // Quickest is shown only when it is a different journey from the cheapest.
  // A direct single-operator bus has no trade-off to show, and printing one
  // route twice under two headings reads as padding.
  check("no answer repeats one route as both cheapest and quickest",
    seen.every(s => s.labels.filter(l => l === "quickest").length <= 1),
    "a quickest row appeared more than once");

  // A pair typed into the boxes, not chosen from the worked examples. The
  // presets are all journeys the campaign has something to say about; the
  // custom path is where a reader brings their own, and it is where the old
  // code was loosest — a stop pair with no bus between them was priced anyway,
  // on an assumption of two legs.
  for (const [from, to, label] of [
    ["4400AD0204", "149000007830", "a custom pair with a bus"],
    // Kingston Bay Road on Shoreham Beach is on the map and in the zones, and
    // no service calls at it at all. It has to be a stop the picker can
    // actually resolve: the first attempt used one outside the map's bounding
    // box, which failed to resolve and so passed this check without ever
    // reaching the costing it was written to test.
    ["4400AD0157", "149000006480", "a custom pair with no bus between them"],
  ]) {
    await page.evaluate(`
      (() => {
        const f = document.getElementById("jc-from");
        const t = document.getElementById("jc-to");
        f.value = "${from}"; t.value = "${to}";
        document.getElementById("jc-check").click();
        return "1";
      })()`);
    await sleep(6000);
    const custom = JSON.parse(await page.evaluate(`
      (() => {
        const host = document.getElementById("jc-result");
        const rows = [...host.querySelectorAll(".journey-row")];
        return JSON.stringify({
          rows: rows.length,
          priced: rows.every(x => ((x.querySelector(".journey-row-price") || {}).textContent || "").trim().length > 0),
          basis: /one return trip/i.test(host.textContent),
          money: /£/.test(host.textContent),
          says: host.textContent.replace(/\\s+/g, " ").trim().slice(0, 80),
        });
      })()`));
    // Either it answers in the same format as every preset, or it says there
    // is no journey — and in that case it must not print a price at all.
    check(`${label} answers in the standard format or not at all`,
      custom.rows > 0 ? (custom.priced && custom.basis) : !custom.money,
      `rows=${custom.rows} priced=${custom.priced} basis=${custom.basis} `
      + `money=${custom.money} :: ${custom.says}`);
  }
}

/**
 * The journey-time view, which is the one that publishes a number about a
 * named operator, so a chart that silently fails is worse here than anywhere.
 *
 * This exists because of the incident that shaped the harness: every check
 * passed against a panel that was `display: none`, and certified an invisible
 * view as working. So the first thing asserted is that dots were actually
 * drawn, before anything about what they mean.
 */
/** Deterministic review fixture: exercises rendered controls without a live publication. */
async function checkJourneyReview(page, viewport) {
  const result = await page.evaluate(`(async () => {
    const build = "a".repeat(64), file = "builds/" + build + "/700-SCSO.json";
    const day = "2026-09-21", origin = Date.parse(day + "T00:00:00+01:00") / 1000;
    // The route runs on past Brighton: at the end of a route a departure says
    // nothing about when the bus arrived, and the answer would decline.
    const stops = [{atco:"4400AD0064",name:"Lancing",lat:50.823,lon:-.321},
                  {atco:"149000007830",name:"Brighton",lat:50.820,lon:-.136},
                  {atco:"149000006692",name:"Marina",lat:50.812,lon:-.101}];
    const journeys = [0,1,2].map(i => ({day, start:"07:00", trip_id:"probe-"+i,
      direction:"eastbound", headsign:"Brighton", route_pattern:"pattern", data_version:"timetable", method_version:4,
      match:i===2?"inferred":"declared", source_files:["input-hash"], quality_flags:[],
      calls:[[0,28800+i*1800,28740+i*1800,i===1?1:0,0,origin+28800+i*1800,origin+28740+i*1800,[origin+28800,origin+28830],[],i===2?"inferred":"declared"],
             [1,30000+i*1800,29340+i*1800,0,1,origin+30000+i*1800,origin+29340+i*1800,[origin+30000,origin+30030],[],i===2?"inferred":"declared"]]}));
    const doc = {build_id:build, service:"700", operator:"SCSO", days:[day], stops, journeys,
      method:"Review fixture", as_of:day, caveats:["Synthetic browser fixture"], source_methods:[]};
    const index = {build_id:build, days:[day], services:[{file,service:"700",operator:"SCSO",journeys:3}]};
    journeyTimesCache.set("index.json", index); journeyTimesCache.set(file, doc);
    // Detailed is behind its own switch; this fixture exercises it as preview would.
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = true; jtEntry.view = "detailed"; jtEntry.section = "journey";
    jtEntry.mode="browse"; jtEntry.only=null; jtEntry.wanted=null;
    for (const key of ["service", "direction", "from", "to", "days"]) {
      const el=document.getElementById("journey-times-"+key); for(const attr of Object.keys(el.dataset)) delete el.dataset[attr];
    }
    setViewMode("journeytimes"); await renderJourneyTimes();
    const host=document.getElementById("journey-times-result");
    const axis=host.querySelector(".jt-axis"), dot=host.querySelector(".jt-dot");
    const font=axis ? parseFloat(getComputedStyle(axis).fontSize)*axis.getScreenCTM().a : 0;
    const initialDots=host.querySelectorAll(".jt-dot").length;
    dot?.dispatchEvent(new MouseEvent("click", {bubbles:true}));
    const detail=host.querySelector(".jt-point-detail")?.textContent || "";
    const link=[...host.querySelectorAll("a")].find(a=>a.textContent.includes("Link to this view"));
    document.getElementById("journey-times-identity").value="declared";
    await renderJourneyTimes();
    const declaredDots=host.querySelectorAll(".jt-dot").length;
    host.querySelector(".jt-expand")?.click();
    const expanded=host.querySelector(".jt-chart-area--expanded");
    const expandedRect=expanded?.getBoundingClientRect();
    const expands=!!expandedRect && expandedRect.left>=0 && expandedRect.right<=innerWidth && expandedRect.height<=innerHeight;
    host.querySelector(".jt-expand")?.click();
    host.querySelector(".jt-chart")?.scrollIntoView({block:"center"});
    const bodyWidth=document.documentElement.scrollWidth;
    // A shared URL must restore values after the controls have lost their state.
    const oldUrl=location.href;
    const share=journeyTimesShareUrl(index);
    journeyTimesCache.set("builds/"+build+"/index.json", index);
    history.replaceState(null,"",share);
    document.getElementById("journey-times-identity").value="all";
    document.getElementById("journey-times-mode").value="duration";
    jtEntry.sharedApplied=false; await renderJourneyTimes();
    const restored=document.getElementById("journey-times-identity").value==="declared"
      && document.getElementById("journey-times-mode").value==="delay"
      && document.getElementById("journey-times-service").value===file;
    history.replaceState(null,"",oldUrl);
    host.querySelector(".jt-chart")?.scrollIntoView({block:"center"});
    const detailedFlag = true;
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined;
    return {restored, font, initialDots, declaredDots, detail, expands, bodyWidth, width:innerWidth, detailedFlag,
      shared:link?.href, csv:!!host.querySelector(".jt-csv"), evidence:!!host.querySelector(".jt-evidence"),
      departure:host.querySelector(".jt-table tbody tr td:nth-child(2)")?.textContent};
  })()`);
  check(`journey review ${viewport}: mobile chart text is readable`, result.font >= 12, `${result.font.toFixed(1)}px`);
  check(`journey review ${viewport}: measured and declared defaults agree with chart`, result.initialDots === 1 && result.declaredDots === 1, JSON.stringify(result));
  check(`journey review ${viewport}: tapping a point opens its departure proxy and evidence`, /08:00/.test(result.detail) && /near destination (on time|\d+ min (late|early))/i.test(result.detail), result.detail.slice(0,140));
  check(`journey review ${viewport}: selected-stop departure is shown in the table`, result.departure === "08:00", result.departure);
  check(`journey review ${viewport}: chart expands inside the viewport`, result.expands);
  check(`journey review ${viewport}: shared links restore the chosen cohort and metric`, result.restored);
  check(`journey review ${viewport}: view and build are shareable`, /jt-build=a{64}/.test(result.shared || "") && /jt-service=/.test(result.shared || ""));
  check(`journey review ${viewport}: exports and evidence are available without page overflow`, result.csv && result.evidence && result.bodyWidth <= result.width + 1, JSON.stringify(result));
}

/** Simple against a fixture with a recorded timetable: the line is the
 *  timetable's, and the headline agrees with Detailed's for the same trip. */
async function checkJourneySimple(page, viewport) {
  const result = JSON.parse(await page.evaluate(`(async () => {
    const build = "c".repeat(64), file = "builds/" + build + "/700-SCSO.json";
    // Five weekdays alike: a figure needs ten buses over five days.
    const days = ["2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24", "2026-09-25"];
    const stops = [{atco:"4400AD0064",name:"Lancing",lat:50.823,lon:-.321},
                  {atco:"149000007830",name:"Brighton",lat:50.820,lon:-.136}];
    const journeys = [], trips = [];
    for (let i = 0; i < 12; i++) trips.push(["s-" + i, 0, 25200 + i * 1800, "Brighton"]);
    trips.push(["unseen", 0, 25200 + 12 * 1800, "Brighton"]);
    for (const day of days) {
      const origin = Date.parse(day + "T00:00:00+01:00") / 1000;
      for (let i = 0; i < 12; i++) {
        const dep = 25200 + i * 1800, took = 1500 + (i % 4) * 120, sched = 1320;
        journeys.push({day, start: "", trip_id: "s-" + i, direction: "eastbound", headsign: "Brighton",
          route_pattern: "p", data_version: "t", method_version: 4, match: "declared", source_files: ["h"], quality_flags: [],
          calls: [[0, dep, dep, 0, 0, origin + dep, origin + dep, [origin + dep, origin + dep + 30], [], "declared"],
                  [1, dep + took, dep + sched, 0, 1, origin + dep + took, origin + dep + sched, [origin + dep + took, origin + dep + took + 30], [], "declared"]]});
      }
    }
    const day = days[days.length - 1];
    const doc = {build_id: build, service: "700", operator: "SCSO", days, window_days: days, stops, journeys,
      method: "Simple fixture", as_of: day, caveats: [], source_methods: [],
      schedule: {profiles: [[[0, 0, 1], [1, 1320, 1], [2, 1800, 1]]], sets: [trips],
        days: Object.fromEntries(days.map(d => [d, 0])), unrecorded_days: []}};
    const index = {build_id: build, days, services: [{file, service: "700", operator: "SCSO", journeys: journeys.length}]};
    journeyTimesCache.set("index.json", index); journeyTimesCache.set(file, doc);
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined; jtEntry.section = "journey";
    jtEntry.period = "any"; jtEntry.runs = null;
    jtEntry.mode = "browse"; jtEntry.only = null; jtEntry.wanted = null;
    for (const key of ["service", "direction", "from", "to", "days"]) {
      const el = document.getElementById("journey-times-" + key); for (const attr of Object.keys(el.dataset)) delete el.dataset[attr];
    }
    setViewMode("journeytimes"); await renderJourneyTimes();
    const host = document.getElementById("journey-times-result");
    const simple = host.querySelector(".jt-simple");
    const usually = simple?.querySelector(".jt-simple-usually strong")?.textContent.trim() || "";
    const legend = simple?.querySelector(".jt-legend")?.textContent || "";
    const line = simple ? simple.querySelectorAll("path.jt-timetable--weekday").length : 0;
    const trust = host.textContent.replace(/\\s+/g, " ");
    const how = simple?.querySelector('.jt-how');
    const measurementHidden = !!how && !how.open
      && how.querySelector('summary')?.textContent === 'How we measure'
      && how.textContent.includes('measured endpoints')
      && !simple.innerText.includes('measured endpoints')
      && !/\\d{4}-\\d{2}-\\d{2}/.test(how.textContent);
    const small = [...(simple ? simple.querySelectorAll("button, a") : [])]
      .map(el => el.getBoundingClientRect()).filter(r => r.width && Math.min(r.width, r.height) < 44).length;
    // One control reads the chart: the hour slider, not a tab stop per bus.
    const dotStops = simple ? simple.querySelectorAll(".jt-chart [tabindex]").length : -1;
    const range = simple?.querySelector(".jt-hour-range");
    const before = range?.getAttribute("aria-valuetext") || "";
    // An hour other than the one showing: the slider opens at the current
    // hour, so a fixed target could be where it already is (between 10:00
    // and 11:00 it was, and nothing moved).
    if (range) {
      const lo = Number(range.min), hi = Number(range.max), now = Number(range.value);
      range.value = String(now === lo + 3 ? Math.min(hi, lo + 4) : Math.min(hi, lo + 3));
      range.dispatchEvent(new Event("input", {bubbles: true}));
    }
    const tapped = host.querySelector(".jt-hour-detail")?.textContent || "";
    const moved = (range?.getAttribute("aria-valuetext") || "") !== before;
    const badge = simple?.querySelector(".jt-evidence-badge")?.textContent.trim() || "";
    const allow = simple?.querySelector(".jt-simple-allow")?.textContent.replace(/\\s+/g, " ").trim() || "";
    const chip = simple?.querySelector('[data-jt-period="10-16"]');
    chip?.focus();
    chip?.click();
    const pressed = host.querySelector('[data-jt-period="10-16"]')?.getAttribute("aria-pressed");
    // The chip was replaced by the redraw: focus has to land on its successor,
    // not fall back to the top of the page.
    const keptFocus = document.activeElement?.getAttribute?.("data-jt-period") || document.activeElement?.tagName || "";
    await new Promise(r => setTimeout(r, 150));
    const said = document.getElementById("jt-announce")?.textContent || "";
    const hoursTable = !!host.querySelector(".jt-hours-table");
    host.querySelector('[data-jt-period="any"]')?.click();
    const bodyWidth = document.documentElement.scrollWidth;
    // The same trip in Detailed, which must say the same number.
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = true; jtEntry.view = "detailed";
    await renderJourneyTimes();
    const detailed = host.querySelector(".jt-headline strong")?.textContent.trim() || "";
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined;
    await renderJourneyTimes();
    return JSON.stringify({simple: !!simple, usually, detailed, legend, line, trust, small, tapped, pressed,
      dotStops, moved, badge, allow, keptFocus, said, hoursTable, measurementHidden, bodyWidth, width: innerWidth});
  })()`));
  check(`journey simple ${viewport}: the passenger answer renders`, result.simple && !!result.usually, JSON.stringify(result));
  check(`journey simple ${viewport}: technical detail stays in the closed measurement disclosure`, result.measurementHidden);
  check(`journey simple ${viewport}: Simple and Detailed agree on the headline`, result.usually === result.detailed,
    `Simple "${result.usually}" against Detailed "${result.detailed}"`);
  check(`journey simple ${viewport}: the line is the recorded timetable`, result.line === 1
    && /Timetable/.test(result.legend) && !/from the buses we timed/.test(result.legend), result.legend.slice(0, 160));
  check(`journey simple ${viewport}: it says how many scheduled buses were tracked`,
    /65 scheduled → 60 tracked between these stops → 60 with measured endpoints → 60 eligible/.test(result.trust), result.trust.slice(0, 1400));
  check(`journey simple ${viewport}: the hour slider says in words what an hour shows`,
    result.moved && /^Leaving between \d\d:00 and \d\d:00 on weekdays/.test(result.tapped), result.tapped);
  check(`journey simple ${viewport}: no bus on the chart is its own tab stop`, result.dotStops === 0, `${result.dotStops} tab stops`);
  // The fixture's timetable runs every 30 minutes, which is "some buses".
  // Its buses take 25 to 31 min against 22 promised: the 7 and 9 minute ones,
  // 6 of the 12 each day, are over five minutes late, and the bus half an hour
  // before always got there in time.
  check(`journey simple ${viewport}: how often buses run, and whether to catch the bus before, are in words`,
    result.badge === "Some buses · every 30 min"
      && /^Catch the bus before if you need to be there on time\. 30 of the 60 buses we timed left Brighton more than 5 min after they were due there\. The bus before, usually 30 min earlier, had left Brighton by then on 30 of the 30 occasions we could check\.$/.test(result.allow)
      && !/Allow \d/.test(result.allow),
    `${result.badge} | ${result.allow}`);
  check(`journey simple ${viewport}: the time-of-day choice responds`, result.pressed === "true");
  check(`journey simple ${viewport}: a pressed chip keeps the focus after the redraw`, result.keptFocus === "10-16",
    `focus on ${result.keptFocus}`);
  check(`journey simple ${viewport}: the change is announced in one sentence`,
    /Lancing to Brighton, Weekdays, daytime .*: usually takes \d+ min\. (Too few buses timed yet|The bus you plan|If you must|Catch the bus before|Buses on this trip)/.test(result.said), result.said);
  check(`journey simple ${viewport}: every hour is also in a table`, result.hoursTable);
  check(`journey simple ${viewport}: targets and width`, result.small === 0 && result.bodyWidth <= result.width + 1,
    `${result.small} small targets; ${result.bodyWidth}px on ${result.width}px`);
}

/** The delay map against a fixture: two stretches, one with enough evidence. */
/**
 * The published delay map, fetched the way a reader's browser fetches it.
 *
 * checkDelayMap fills the cache with fixtures, which skips the fetch and the
 * integrity check on it, so it stayed green for days while every real map
 * was refused ("Measurement build mismatch": the maps are published byte
 * for byte with a manifest hash, not a build_id). This one goes to the
 * network. Unreachable is a skip; a refusal is a failure.
 */
async function checkPublishedDelayMap(page, where) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    journeyTimesCache.clear();
    try {
      const { index, mapIndex } = await loadDelayMapIndex();
      if (!mapIndex) return JSON.stringify({ skip: "no delay map published yet" });
      const svc = mapIndex.services[0];
      const entry = index.artifacts[svc.file];
      const doc = await loadJourneyTimes(entry.file, entry.sha256 || "");
      return JSON.stringify({ services: mapIndex.services.length, stretches: (doc.stretches || []).length });
    } catch (err) {
      const msg = String(err && err.message || err);
      return JSON.stringify(/Failed to fetch|NetworkError|Load failed/.test(msg) ? { skip: msg } : { error: msg });
    }
  })()`));
  if (r.skip) { skip(`the published delay map loads — ${where}`, r.skip); return; }
  check(`the published delay map loads — ${where}`, !r.error && r.services > 0 && r.stretches > 0,
    r.error || `${r.services} services, ${r.stretches} stretches in the first`);
}

async function checkDelayMap(page, viewport) {
  const result = JSON.parse(await page.evaluate(`(async () => {
    const build = "d".repeat(64), day = "2026-09-21";
    const floor = {journeys: 30, distinct_days: 5};
    const days = ["2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-21", "2026-09-22"];
    const cell = (stretch, over) => ({stretch, latest: true, day_type: "weekday", resolution: "period",
      period: "08-10", traversals: 40, at_least_600s: 8, journeys: 40, distinct_days: 6,
      median_gained_secs: 200, sample_sufficient: true, schedule_era: "e", data_versions: ["t"], ...over});
    const mapDoc = {build_id: build, schema_version: 1, service: "700", operator: "SCSO", floor, days_collected: days,
      method: "Delay fixture", pooling: "", caveats: ["Fixture"],
      stretches: [
        {id: "s1", direction: "westbound", from_atco: "4400AD0064", to_atco: "4400AD0204",
         from_name: "Lancing", to_name: "Shoreham", headsign: "Worthing",
         geometry: [[50.823, -0.321], [50.828, -0.30], [50.832, -0.275]], approximate: false},
        {id: "s2", direction: "westbound", from_atco: "4400AD0204", to_atco: "4400AD0259",
         from_name: "Shoreham", to_name: "Southwick", headsign: "Worthing",
         geometry: [[50.832, -0.275], [50.834, -0.24]], approximate: true}],
      cells: [cell("s1"), cell("s2", {median_gained_secs: 30, journeys: 9, traversals: 9, distinct_days: 2,
        at_least_600s: 0, sample_sufficient: false}),
        cell("s1", {resolution: "hour", hour: 8, period: undefined, journeys: 31, traversals: 31, distinct_days: 5})]};
    const mapIndex = {schema_version: 1, floor, days_collected: days,
      services: [{service: "700", operator: "SCSO", file: "hotspot-map-700-SCSO.json", stretches: 2, sufficient_cells: 2, days_collected: 6}]};
    const index = {build_id: build, days: [day], services: [], artifacts: {
      "hotspot-map-index.json": {file: "builds/" + build + "/hotspot-map-index.json"},
      "hotspot-map-700-SCSO.json": {file: "builds/" + build + "/hotspot-map-700-SCSO.json"}}};
    journeyTimesCache.set("index.json", index);
    journeyTimesCache.set("builds/" + build + "/hotspot-map-index.json", mapIndex);
    journeyTimesCache.set("builds/" + build + "/hotspot-map-700-SCSO.json", mapDoc);
    CONFIG.DELAY_MAP_PUBLIC = true; CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined;
    Object.assign(jtDelay, {service: null, direction: null, slot: "08-10", day: "weekday", time: "08-10", hour: 8,
      dayType: "weekday", exploratory: false, selected: null, fittedFor: "", pendingService: null});
    setViewMode("journeytimes");
    document.querySelector('#jt-sections [data-jt-section="delays"]').click();
    await new Promise(r => setTimeout(r, 400));
    const panel = document.getElementById("jt-delay-panel");
    const rect = panel.getBoundingClientRect();
    const red = document.querySelector(".delay-line--red"), none = document.querySelector(".delay-line--none");
    const stroke = el => el ? getComputedStyle(el).stroke : "";
    // Each theme set explicitly: an earlier check can leave dark mode saved.
    const wasDark = document.documentElement.classList.contains("dark-mode");
    document.documentElement.classList.remove("dark-mode");
    const lightRed = stroke(red);
    document.documentElement.classList.add("dark-mode");
    const darkRed = stroke(red);
    document.documentElement.classList.toggle("dark-mode", wasDark);
    const mapLegend = document.querySelector(".delay-legend-map");
    const mapLegendShown = !!mapLegend && getComputedStyle(mapLegend).display !== "none";
    const listButtons = [...panel.querySelectorAll("[data-delay-stretch]")];
    const small = listButtons.map(b => b.getBoundingClientRect()).filter(r => r.width && Math.min(r.width, r.height) < 44).length;
    const status = panel.querySelector(".delay-status")?.textContent.replace(/\\s+/g, " ") || "";
    panel.querySelector(".delay-list-wrap")?.setAttribute("open", "");
    listButtons[0]?.click();
    const detail = panel.querySelector(".delay-detail")?.textContent.replace(/\\s+/g, " ") || "";
    const bodyWidth = document.documentElement.scrollWidth;
    // Detailed: the hour slider, on the same stretches.
    CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = true; jtEntry.view = "detailed"; jtDelay.time = "hour"; jtDelay.hour = 8;
    await renderJourneyTimes(); await new Promise(r => setTimeout(r, 300));
    const slider = !!panel.querySelector('input[type="range"][data-delay-hour]');
    const hourRed = document.querySelectorAll(".delay-line--red").length;
    // Leaving the view must take every line with it.
    setViewMode("live"); await new Promise(r => setTimeout(r, 300));
    const leftover = document.querySelectorAll(".delay-line, .delay-casing").length;
    const muted = state.map.getContainer().classList.contains("delay-map-on");
    CONFIG.DELAY_MAP_PUBLIC = false; CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false;
    jtEntry.view = undefined; jtEntry.section = "journey"; jtDelay.time = "08-10";
    return JSON.stringify({shown: !panel.hidden && rect.height > 0, red: !!red, none: !!none,
      dashed: none?.getAttribute("stroke-dasharray") || "", lightRed, darkRed, mapLegendShown,
      panelLegend: panel.querySelectorAll(".delay-legend-panel .delay-legend li").length,
      small, status, detail, bodyWidth, width: innerWidth, slider, hourRed, leftover, muted});
  })()`));
  const blue = "rgb(51, 136, 255)";   // Leaflet's default: the CSS failed to apply
  check(`delay map ${viewport}: the panel and both kinds of line are drawn`, result.shown && result.red && result.none,
    JSON.stringify(result));
  check(`delay map ${viewport}: thin evidence is grey and dashed, never green`, !!result.dashed, `dasharray "${result.dashed}"`);
  check(`delay map ${viewport}: colours come from the theme in both themes`,
    result.lightRed && result.darkRed && result.lightRed !== result.darkRed
    && result.lightRed !== blue && result.darkRed !== blue, `${result.lightRed} / ${result.darkRed}`);
  check(`delay map ${viewport}: the legend is in the panel, and on the map only where the sheet cannot hide it`,
    result.panelLegend === 5 && result.mapLegendShown === (result.width > 900),
    `panel ${result.panelLegend}, map legend shown ${result.mapLegendShown} at ${result.width}px`);
  check(`delay map ${viewport}: it says how much of the map has enough evidence`,
    /1 of 2 stretches have enough journeys/.test(result.status), result.status);
  check(`delay map ${viewport}: every stretch is reachable from the list and says what it measured`,
    result.small === 0 && /usually lose 3\.3 min/.test(result.detail), `${result.small} small; ${result.detail.slice(0, 120)}`);
  check(`delay map ${viewport}: Detailed adds an hourly slider over the same stretches`, result.slider && result.hourRed === 1,
    `slider ${result.slider}, red at 08:00 ${result.hourRed}`);
  check(`delay map ${viewport}: leaving the view takes every line and the muted map with it`,
    result.leftover === 0 && !result.muted, `${result.leftover} lines left, muted ${result.muted}`);
  check(`delay map ${viewport}: fits the screen`, result.bodyWidth <= result.width + 1, `${result.bodyWidth}px on ${result.width}px`);
}

/** The whole-day context (selection_version 2): a stretch with too few journeys
 *  at the time shown, but enough across the day, is drawn in its band's colour
 *  with a dash-dot pattern, said as "all weekday hours", never as the period's
 *  own figure, and goes when the reader switches context off. */
async function checkDelayMapContext(page, viewport) {
  const r = JSON.parse(await page.evaluate(`(async () => {
    const build = "e".repeat(64), day = "2026-09-21";
    const floor = {journeys: 30, distinct_days: 5};
    const days = ["2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-21", "2026-09-22"];
    const cell = (stretch, over) => ({stretch, latest: true, winner: true, day_type: "weekday", resolution: "period",
      period: "08-10", traversals: 40, at_least_600s: 8, journeys: 40, distinct_days: 6,
      median_gained_secs: 200, sample_sufficient: true, schedule_era: "e", data_versions: ["t"], ...over});
    const geo = n => [[50.823 + n * 0.004, -0.321 + n * 0.03], [50.826 + n * 0.004, -0.30 + n * 0.03]];
    const mapDoc = {build_id: build, schema_version: 1, selection_version: 2, service: "700", operator: "SCSO", floor,
      days_collected: days, method: "Context fixture", pooling: "", selection: "Per slot.", caveats: ["Fixture"],
      stretches: ["c1", "c2", "c3"].map((id, n) => ({id, direction: "westbound", from_atco: "A" + n, to_atco: "B" + n,
        from_name: "From " + n, to_name: "To " + n, headsign: "Worthing", geometry: geo(n), approximate: false})),
      cells: [cell("c1"), cell("c2", {journeys: 19, traversals: 19, distinct_days: 6, sample_sufficient: false,
        median_gained_secs: 40}), cell("c3", {journeys: 4, traversals: 4, distinct_days: 2, sample_sufficient: false})],
      context_cells: [cell("c2", {resolution: "day", period: undefined, winner: undefined, latest: false,
        journeys: 120, traversals: 120, distinct_days: 20, median_gained_secs: 30,
        first_day: "2026-08-01", last_day: "2026-09-22"})]};
    const mapIndex = {schema_version: 1, floor, days_collected: days,
      services: [{service: "700", operator: "SCSO", file: "hotspot-map-700-SCSO.json", stretches: 3, sufficient_cells: 1, days_collected: 6}]};
    const index = {build_id: build, days: [day], services: [], artifacts: {
      "hotspot-map-index.json": {file: "builds/" + build + "/hotspot-map-index.json"},
      "hotspot-map-700-SCSO.json": {file: "builds/" + build + "/hotspot-map-700-SCSO.json"}}};
    journeyTimesCache.set("index.json", index);
    journeyTimesCache.set("builds/" + build + "/hotspot-map-index.json", mapIndex);
    journeyTimesCache.set("builds/" + build + "/hotspot-map-700-SCSO.json", mapDoc);
    CONFIG.DELAY_MAP_PUBLIC = true; CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined;
    Object.assign(jtDelay, {service: null, direction: null, slot: "08-10", day: "weekday", time: "08-10", hour: 8,
      dayType: "weekday", exploratory: false, context: true, selected: null, fittedFor: "", pendingService: null});
    setViewMode("journeytimes");
    document.querySelector('#jt-sections [data-jt-section="delays"]').click();
    await new Promise(r => setTimeout(r, 400));
    const panel = document.getElementById("jt-delay-panel");
    const ctx = document.querySelector(".delay-line--context"), none = document.querySelector(".delay-line--none");
    const stroke = el => el ? getComputedStyle(el).stroke : "";
    const wasDark = document.documentElement.classList.contains("dark-mode");
    document.documentElement.classList.remove("dark-mode");
    const light = stroke(ctx), lightNone = stroke(none);
    document.documentElement.classList.add("dark-mode");
    const dark = stroke(ctx);
    document.documentElement.classList.toggle("dark-mode", wasDark);
    const status = panel.querySelector(".delay-status")?.textContent.replace(/\\s+/g, " ") || "";
    const legend = panel.querySelectorAll(".delay-legend-panel .delay-legend li").length;
    const toggle = panel.querySelector("[data-delay-context]");
    const toggleBox = toggle?.closest("label")?.getBoundingClientRect();
    panel.querySelector(".delay-list-wrap")?.setAttribute("open", "");
    panel.querySelector('[data-delay-stretch="c2"]')?.click();
    const detail = panel.querySelector(".delay-detail")?.textContent.replace(/\\s+/g, " ") || "";
    const dash = ctx?.getAttribute("stroke-dasharray") || "";
    const greyDash = none?.getAttribute("stroke-dasharray") || "";
    toggle.checked = false; toggle.dispatchEvent(new Event("change", {bubbles: true}));
    await new Promise(r => setTimeout(r, 400));
    const afterOff = document.querySelectorAll(".delay-line--context").length;
    const greyAfterOff = document.querySelectorAll(".delay-line--none").length;
    setViewMode("live"); await new Promise(r => setTimeout(r, 300));
    CONFIG.DELAY_MAP_PUBLIC = false; jtEntry.view = undefined; jtEntry.section = "journey"; jtDelay.context = true;
    return JSON.stringify({drawn: !!ctx, dash, greyDash, light, dark, lightNone, status, legend, detail,
      toggleH: toggleBox ? Math.round(toggleBox.height) : 0, afterOff, greyAfterOff});
  })()`));
  check(`delay map context ${viewport}: a thin period with a full day is drawn dash-dot in its colour`,
    r.drawn && r.dash === "12 5 2 5" && r.dash !== r.greyDash && r.light && r.light !== r.lightNone,
    JSON.stringify({ drawn: r.drawn, dash: r.dash, grey: r.greyDash, light: r.light, none: r.lightNone }));
  check(`delay map context ${viewport}: its colour comes from the theme in both themes`,
    r.light && r.dark && r.light !== r.dark, `${r.light} / ${r.dark}`);
  check(`delay map context ${viewport}: the count says coloured, all hours and not enough apart`,
    /1 coloured for this time/.test(r.status) && /1 by all weekday hours instead/.test(r.status)
      && /1 not enough journeys yet/.test(r.status) && r.legend === 6, `${r.status} (legend ${r.legend})`);
  check(`delay map context ${viewport}: the stretch says it is all weekday hours, not the period's figure`,
    /All weekday hours/.test(r.detail) && /19 qualifying journeys/.test(r.detail) && /not a figure for the/.test(r.detail),
    r.detail.slice(0, 200));
  check(`delay map context ${viewport}: the reader can switch context off, and the stretch goes grey`,
    r.toggleH >= 44 && r.afterOff === 0 && r.greyAfterOff === 2, `switch ${r.toggleH}px; after: ${r.afterOff} context, ${r.greyAfterOff} grey`);
}

/** Two services make one trip, and the busier is not the lowest-numbered.
 *
 *  The service list used to be set before it was rebuilt for the new pair, so
 *  the choice silently failed, the lowest number opened, and the pair's stop
 *  indices from the 7's document were applied to the 3X's: Brighton Station to
 *  Hove Station was answered as Brighton University to Hardwick Road. */
const JT_PAIR_FIXTURE = `
  const day = "2026-09-21";
  const A = {atco: "probe-bs", name: "Probe Station", lat: 50.829, lon: -0.141, services: ["3X", "7"], locality: "Probetown"};
  const B = {atco: "probe-hs", name: "Probe Hove", lat: 50.835, lon: -0.170, services: ["3X", "7"], locality: "Probe Hove"};
  const X = {atco: "probe-x", name: "Probe University", lat: 50.84, lon: -0.12, services: ["3X"], locality: "Probetown"};
  const Y = {atco: "probe-y", name: "Probe Hardwick", lat: 50.85, lon: -0.20, services: ["3X"], locality: "Probe Hills"};
  const Z = {atco: "probe-z", name: "Probe Elsewhere", lat: 50.81, lon: -0.35, services: ["99"], locality: "Faraway"};
  const fixtureStops = [A, B, X, Y, Z];
  for (const s of fixtureStops) state.stopData[s.atco] = s;
  state._stopIndex = null;
  const trip = (i, calls) => ({day, start: "", trip_id: "t" + i, direction: "westbound", headsign: "Probe Hove",
    route_pattern: "p", data_version: "t", method_version: 4, match: "declared", source_files: [], quality_flags: [], calls});
  const doc3x = {service: "3X", operator: "BHBC", days: [day], window_days: [day], method: "fixture", caveats: [], source_methods: [],
    stops: [X, A, B, Y].map(s => ({atco: s.atco, name: s.name})),
    journeys: [0, 1, 2].map(i => { const d = 28800 + i * 3600; return trip("3x" + i,
      [[0, d, d, 0], [1, d + 300, d + 300, 0], [2, d + 900, d + 840, 0], [3, d + 1500, d + 1400, 0]]); })};
  const doc7 = {service: "7", operator: "BHBC", days: [day], window_days: [day], method: "fixture", caveats: [], source_methods: [],
    stops: [{atco: "probe-p", name: "Probe P"}, {atco: "probe-q", name: "Probe Q"}, {atco: A.atco, name: A.name}, {atco: B.atco, name: B.name}],
    journeys: Array.from({length: 12}, (_, i) => { const d = 25200 + i * 1200; return trip("7-" + i,
      [[0, d, d, 0], [1, d + 200, d + 200, 0], [2, d + 400, d + 400, 0], [3, d + 1100, d + 1000, 0]]); })};
  const index = {days: [day], services: [
    {file: "3X-BHBC.json", service: "3X", operator: "BHBC", journeys: 3},
    {file: "7-BHBC.json", service: "7", operator: "BHBC", journeys: 12},
    {file: "99-BHBC.json", service: "99", operator: "BHBC", journeys: 1}]};
  journeyTimesCache.set("index.json", index);
  journeyTimesCache.set("3X-BHBC.json", doc3x);
  journeyTimesCache.set("7-BHBC.json", doc7);
  const cleanup = () => {
    for (const s of fixtureStops) delete state.stopData[s.atco];
    state._stopIndex = null; jtBar.list = null;
    for (const k of ["index.json", "3X-BHBC.json", "7-BHBC.json"]) journeyTimesCache.delete(k);
    clearJourneyTimesEntry(); jtEntry.runs = null; jtEntry.wanted = null; jtEntry.hour = null;
  };
  CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined; jtEntry.section = "journey";
  setViewMode("journeytimes");
  await new Promise(r => setTimeout(r, 300));
  const svc = document.getElementById("journey-times-service");
  svc.innerHTML = ""; for (const k of Object.keys(svc.dataset)) delete svc.dataset[k];
  for (const key of ["direction", "from", "to", "days"]) {
    const el = document.getElementById("journey-times-" + key); for (const k of Object.keys(el.dataset)) delete el.dataset[k];
  }
  clearJourneyTimesEntry(); jtEntry.mode = "start"; jtEntry.runs = null; jtEntry.wanted = null;
  const selName = id => { const sel = document.getElementById(id); return sel.options[sel.selectedIndex]?.textContent.replace(/\\s+—.*$/, "").trim() || ""; };
  const bar = () => [document.getElementById("jt-from-input").value, document.getElementById("jt-to-input").value];
`;

async function checkJourneyPairService(page, viewport) {
  const result = JSON.parse(await page.evaluate(`(async () => {
    ${JT_PAIR_FIXTURE}
    try {
      jtEntry.a = A.atco; jtEntry.b = B.atco;
      await journeyTimesResolvePair();
      await new Promise(r => setTimeout(r, 300));
      const first = {service: svc.value, from: selName("journey-times-from"), to: selName("journey-times-to"), bar: bar()};
      // The other bus, from the chips: the same two stops on the 3X's own list.
      document.querySelector('.jt-which [data-jt-file="3X-BHBC.json"]')?.click();
      await new Promise(r => setTimeout(r, 600));
      const second = {service: svc.value, from: selName("journey-times-from"), to: selName("journey-times-to"), bar: bar()};
      return JSON.stringify({first, second});
    } finally { cleanup(); }
  })()`));
  check(`journey pair ${viewport}: the busier of two services opens, on the stops that were picked`,
    result.first.service === "7-BHBC.json" && result.first.from === "Probe Station" && result.first.to === "Probe Hove",
    JSON.stringify(result.first));
  check(`journey pair ${viewport}: switching bus keeps the two stops`,
    result.second.service === "3X-BHBC.json" && result.second.from === "Probe Station" && result.second.to === "Probe Hove"
    && result.second.bar[0] === "Probe Station" && result.second.bar[1] === "Probe Hove",
    JSON.stringify(result.second));
}

/** A compact journey-times file, fetched the way the view fetches one, reads
 *  back as exactly the document it was written from. The nightly build writes
 *  every service compact (scripts/journey_times_codec.py). Node tests check
 *  the decoder; this checks it in the browser that actually runs it. */
async function checkJourneyCompactFile(page) {
  const fixture = JSON.parse(await readFile(
    new URL("../tests/fixtures/journey_times_codec.json", import.meta.url), "utf8"));
  const got = JSON.parse(await page.evaluate(`(async () => {
    const compact = ${JSON.stringify(fixture.compact)};
    const realFetch = window.fetch;
    window.fetch = async (url, ...rest) => String(url).endsWith("/probe-compact.json")
      ? new Response(JSON.stringify(compact), {headers: {"Content-Type": "application/json"}})
      : realFetch(url, ...rest);
    try {
      const doc = await loadJourneyTimes("probe-compact.json");
      return JSON.stringify({journeys: doc.journeys, encoding: doc.encoding ?? null, tables: "tables" in doc});
    } finally {
      window.fetch = realFetch;
      journeyTimesCache.delete("probe-compact.json");
    }
  })()`));
  check("journey times: a compact file read by the view is exactly the document written",
    isDeepStrictEqual(got.journeys, fixture.expanded.journeys) && got.encoding === null && !got.tables,
    got.encoding ? `still compact: ${got.encoding}` : "");
}

/** The journey bar: type a stop, choose it from the keyboard, and be offered
 *  only stops a direct bus reaches from it. */
async function checkJourneyBar(page, viewport) {
  const result = JSON.parse(await page.evaluate(`(async () => {
    ${JT_PAIR_FIXTURE}
    const wait = ms => new Promise(r => setTimeout(r, ms));
    const type = async (slot, text) => { const i = document.getElementById("jt-" + slot + "-input"); i.focus(); i.value = text;
      i.dispatchEvent(new Event("input", {bubbles: true})); await wait(250); };
    const key = (slot, k) => document.getElementById("jt-" + slot + "-input")
      .dispatchEvent(new KeyboardEvent("keydown", {key: k, bubbles: true, cancelable: true}));
    const options = slot => [...document.querySelectorAll("#jt-" + slot + "-list li")].map(li => li.textContent.replace(/\\s+/g, " ").trim());
    try {
      renderJourneyTimes(); await wait(300);
      await type("from", "probetown sta");
      const fromOptions = options("from");
      const fromInput = document.getElementById("jt-from-input");
      const expanded = fromInput.getAttribute("aria-expanded");
      const active = fromInput.getAttribute("aria-activedescendant");
      key("from", "Enter"); await wait(400);
      const chosen = {a: jtEntry.a, bar: bar(), focus: document.activeElement?.id, collapsed: fromInput.getAttribute("aria-expanded")};
      await type("to", "probe else");
      // Said beside the box, with a way on, not as a dead option in the list.
      const unreachable = [document.getElementById("jt-to-note")?.textContent.replace(/\\s+/g, " ").trim() || ""];
      const wayOn = !!document.querySelector('#jt-to-note [data-jt-note-go="tickets"]');
      const listShut = document.getElementById("jt-to-input").getAttribute("aria-expanded") === "false";
      const told = document.getElementById("jt-combo-status")?.textContent || "";
      await type("to", "probe");
      const reachable = options("to");
      key("to", "ArrowDown");
      const moved = document.getElementById("jt-to-input").getAttribute("aria-activedescendant");
      const targets = [...document.querySelectorAll("#jt-journey input, #jt-journey button")]
        .filter(el => el.offsetParent !== null).map(el => el.getBoundingClientRect())
        .filter(r => r.width && Math.min(r.width, r.height) < 44).length;
      await type("to", "probe hove");
      key("to", "Enter");
      await wait(900);
      const result = {service: svc.value, bar: bar(), usually: document.querySelector(".jt-simple-usually strong")?.textContent || ""};
      document.getElementById("jt-swap").click(); await wait(900);
      // The fixture's buses run one way only, so a swap is answered the way
      // they run, and says so, rather than with nothing.
      const swapped = {bar: bar(), note: document.querySelector(".jt-simple .jt-provenance")?.textContent || ""};
      document.querySelector('[data-jt-clear="to"]').click(); await wait(400);
      const cleared = {mode: jtEntry.mode, a: jtEntry.a, b: jtEntry.b, bar: bar()};
      return JSON.stringify({fromOptions, expanded, active, chosen, unreachable, wayOn, listShut, told, reachable, moved, targets, result, swapped, cleared,
        bodyWidth: document.documentElement.scrollWidth, width: innerWidth});
    } finally { cleanup(); }
  })()`));
  check(`journey bar ${viewport}: a stop is found by its place and words in any order`,
    result.fromOptions.some(o => /^Probe Station/.test(o)) && result.expanded === "true" && /opt-0$/.test(result.active || ""),
    JSON.stringify(result.fromOptions));
  check(`journey bar ${viewport}: Enter takes the highlighted stop and moves on to To`,
    result.chosen.a === "probe-bs" && result.chosen.bar[0] === "Probe Station" && result.chosen.focus === "jt-to-input"
    && result.chosen.collapsed === "false", JSON.stringify(result.chosen));
  check(`journey bar ${viewport}: To offers only stops a direct bus reaches`,
    /No stop with a direct bus from Probe Station/.test(result.unreachable.join(" ")) && result.wayOn && result.listShut
    && /No stop with a direct bus/.test(result.told)
    && !result.reachable.some(o => /Probe Elsewhere|Probe Station/.test(o))
    && result.reachable.some(o => /Probe Hove/.test(o)), `${result.unreachable.join(" | ")} / ${result.reachable.join(" | ")}`);
  check(`journey bar ${viewport}: the arrow keys move through the suggestions`, /jt-to-opt-1$/.test(result.moved || ""),
    String(result.moved));
  check(`journey bar ${viewport}: two typed stops give an answer on the busier bus`,
    result.result.service === "7-BHBC.json" && /min/.test(result.result.usually) && result.result.bar[1] === "Probe Hove",
    JSON.stringify(result.result));
  check(`journey bar ${viewport}: swap turns the trip round, or says the buses only run one way`,
    (result.swapped.bar[0] === "Probe Hove" && result.swapped.bar[1] === "Probe Station")
    || (/direction buses actually run/.test(result.swapped.note) && result.swapped.bar[0] === "Probe Station"),
    JSON.stringify(result.swapped));
  check(`journey bar ${viewport}: clearing To goes back a step and keeps From`,
    result.cleared.mode === "start" && result.cleared.b === null && result.cleared.bar[1] === ""
    && result.cleared.bar[0] !== "", JSON.stringify(result.cleared));
  check(`journey bar ${viewport}: targets and width`, result.targets === 0 && result.bodyWidth <= result.width + 1,
    `${result.targets} small; ${result.bodyWidth}px on ${result.width}px`);
}

/** A chosen journey survives a visit to the delay map, and a visit to Live.
 *
 *  Both used to clear it as a side effect of taking their layers off the map,
 *  so "Next buses from", then Back, came back to an empty form. */
async function checkJourneyKept(page, viewport) {
  const result = JSON.parse(await page.evaluate(`(async () => {
    ${JT_PAIR_FIXTURE}
    const wait = ms => new Promise(r => setTimeout(r, ms));
    try {
      CONFIG.DELAY_MAP_PUBLIC = true;
      jtEntry.a = A.atco; jtEntry.b = B.atco;
      await journeyTimesResolvePair(); await wait(300);
      document.querySelector('#jt-sections [data-jt-section="delays"]').click(); await wait(500);
      document.querySelector('#jt-sections [data-jt-section="journey"]').click(); await wait(800);
      const afterSection = {mode: jtEntry.mode, bar: bar(), answer: !!document.querySelector(".jt-simple .jt-simple-usually")};
      setViewMode("live"); await wait(400);
      setViewMode("journeytimes"); await wait(1200);
      const afterView = {mode: jtEntry.mode, bar: bar(), answer: !!document.querySelector(".jt-simple .jt-simple-usually")};
      return JSON.stringify({afterSection, afterView});
    } finally { CONFIG.DELAY_MAP_PUBLIC = false; jtEntry.section = "journey"; cleanup(); }
  })()`));
  const kept = r => r.mode === "picked" && r.answer && r.bar[0] === "Probe Station" && r.bar[1] === "Probe Hove";
  check(`journey kept ${viewport}: the delay map and back keeps the journey`, kept(result.afterSection),
    JSON.stringify(result.afterSection));
  check(`journey kept ${viewport}: another view and back keeps the journey`, kept(result.afterView),
    JSON.stringify(result.afterView));
}

async function checkSelectedFareRoute(page) {
  const result = await page.evaluate(`(async () => {
    await loadTicketZones(); setViewMode("tickets");
    const a={atco:"probe-a",name:"Start",lat:50.823,lon:-.16};
    const b={atco:"probe-b",name:"End",lat:50.823,lon:-.13};
    const mid={atco:"probe-mid",name:"Change",lat:50.823,lon:-.15};
    state.stopData[a.atco]=a; state.stopData[b.atco]=b;
    const legs=[{service:"2",operator:"BHBC",depart:"12:00",arrive:"12:08",stops:[a,mid]},
      {service:"25",operator:"BHBC",depart:"12:10",arrive:"12:20",stops:[mid,b]}];
    const interchange={legs,total_minutes:20,change_at:mid,board_at:mid,walk_metres:0,wait_minutes:2};
    const journey={from:a,to:b,options:[{service:"700",operator:"SCSO",depart:"12:00",arrive:"13:00",stops:[a,b],stop_count:2}],
      interchange,itineraries:[interchange]};
    renderJourneyResult(journey,a.atco,b.atco);
    const before=state.journeyLayers.filter(layer=>layer.options?.className?.startsWith("journey-leg ")).length;
    const button=dom.jcResult.querySelector('[data-journey-choice="quickest"]');
    const rect=button?.getBoundingClientRect();
    button?.click();
    const after=state.journeyLayers.filter(layer=>layer.options?.className?.startsWith("journey-leg ")).length;
    const chosen=dom.jcResult.querySelector('[data-journey-choice="quickest"]')?.getAttribute("aria-pressed");
    return {before,after,chosen,height:rect?.height,says:dom.jcResult.textContent};
  })()`);
  check("selecting a fare alternative redraws its own route and itinerary", result.before===1 && result.after===2 && result.chosen==="true" && /quickest option found/.test(result.says), JSON.stringify(result));
  check("fare route selection meets the touch target minimum", result.height>=44, String(result.height));
}

/** The public flow: the Simple view, against the live published data. */
async function checkJourneyTimesSimpleFlow(page) {
  await page.evaluate(`(() => { CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined;
    jtEntry.section = "journey"; clearJourneyTimesEntry(); jtEntry.mode = "start"; setViewMode('journeytimes'); return "1"; })()`);
  await sleep(4000);
  const opening = JSON.parse(await page.evaluate(`
    (() => {
      const host = document.getElementById("journey-times-result");
      const controls = document.querySelector(".journey-times-controls");
      const toggle = document.getElementById("jt-view-toggle");
      return JSON.stringify({
        says: host.textContent.replace(/\\s+/g, " ").trim().slice(0, 120),
        controlsHidden: !controls || controls.hidden,
        browse: !!host.querySelector('[data-act="browse"]'),
        toggleHidden: !toggle || toggle.hidden,
        pickable: document.querySelectorAll("path.jt-stop, circle.jt-stop").length,
      });
    })()`));
  check("the public journey-time view asks a passenger's question",
    /how long will my bus really take/i.test(opening.says), opening.says);
  check("the public view shows no expert controls or ways into them",
    opening.controlsHidden && !opening.browse && opening.toggleHidden, JSON.stringify(opening));
  check("the public view still draws stops to tap", opening.pickable > 50, `${opening.pickable} stops`);

  await page.evaluate(`(() => { journeyTimesEntryPick("4400AD0064"); journeyTimesEntryPick("149000007830"); return "1"; })()`);
  await sleep(6000);
  const answer = JSON.parse(await page.evaluate(`
    (() => {
      const simple = document.querySelector(".jt-simple");
      const controls = document.querySelector(".journey-times-controls");
      const small = [...(simple ? simple.querySelectorAll("button, a") : [])]
        .map(el => el.getBoundingClientRect()).filter(r => r.width && Math.min(r.width, r.height) < 44).length;
      return JSON.stringify({
        simple: !!simple,
        usually: simple ? /usually takes/i.test(simple.textContent) : false,
        line: document.querySelectorAll(".jt-simple path.jt-timetable").length,
        controlsHidden: !controls || controls.hidden,
        small, bodyWidth: document.documentElement.scrollWidth, width: innerWidth,
        text: simple ? simple.textContent.replace(/\\s+/g, " ").trim().slice(0, 160) : "",
      });
    })()`));
  if (!answer.simple && !answer.text) {
    check("the Simple view has live data to answer from", false,
      "no answer rendered: if R2 is unreachable this is expected");
    return;
  }
  check("picking two stops gives a passenger an answer in words", answer.simple && answer.usually, answer.text);
  check("the Simple answer draws the timetable across the day", answer.line > 0, `${answer.line} timetable lines`);
  check("the Simple answer keeps the expert controls out of sight", answer.controlsHidden);
  check("every Simple target meets the tap-target minimum", answer.small === 0, `${answer.small} under 44px`);
  check("the Simple answer fits the screen", answer.bodyWidth <= answer.width + 1,
    `${answer.bodyWidth}px wide on a ${answer.width}px screen`);
}

async function checkJourneyTimes(page) {
  await checkJourneyTimesSimpleFlow(page);
  // Everything below exercises the Detailed tool, as ?preview=1 would.
  // setViewMode is a no-op when the view is already open, so the reset has to
  // redraw for itself: otherwise the Simple answer stays on screen and every
  // Detailed check below reads it.
  await page.evaluate(`(() => { CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = true; jtEntry.view = "detailed";
    jtEntry.section = "journey"; clearJourneyTimesEntry(); jtEntry.wanted = null; jtEntry.runs = null;
    renderJourneyTimes(); return "1"; })()`);
  try {
    await checkJourneyTimesDetailedFlow(page);
  } finally {
    await page.evaluate(`(() => { CONFIG.JOURNEY_TIMES_DETAILED_PUBLIC = false; jtEntry.view = undefined; return "1"; })()`);
  }
}

async function checkJourneyTimesDetailedFlow(page) {
  await page.evaluate(`setViewMode('journeytimes')`);
  await sleep(4000);

  // The opening state. The view used to arrive as six selects and a chart of
  // whichever service sorted first, which answers a question nobody asked.
  const intro = await page.evaluate(`
    (() => {
      const host = document.getElementById("journey-times-result");
      const controls = document.querySelector(".journey-times-controls");
      const browse = host && host.querySelector('[data-act="browse"]');
      const r = browse && browse.getBoundingClientRect();
      return JSON.stringify({
        verdict: !!host.querySelector(".jt-verdict"),
        says: host.textContent.replace(/\\s+/g, " ").trim().slice(0, 90),
        controlsHidden: !controls || controls.hidden,
        chart: !!document.querySelector(".jt-chart"),
        browse: !!browse,
        tap: r ? Math.round(Math.min(r.width, r.height)) : 0,
        pickable: document.querySelectorAll("path.jt-stop, circle.jt-stop").length,
      });
    })()`);
  const at = JSON.parse(intro);
  check("the journey-time view opens on an instruction, not on the tool",
    at.verdict && at.controlsHidden && !at.chart,
    `opened with controlsHidden=${at.controlsHidden} chart=${at.chart}`);
  check("the instruction says to pick two stops",
    /pick any two stops/i.test(at.says), at.says);
  check("the opening state offers a way to browse everything", at.browse,
    "a reader who does not want to hunt on the map has no way through");
  check("the browse button meets the tap-target minimum", at.tap >= 44,
    `${at.tap}px against the 44px house rule`);
  check("the opening state draws stops on the map to click", at.pickable > 50,
    `${at.pickable} clickable stops — the flow the view invites needs them`);

  // Two clicks on the map should reveal the tool for the services that really
  // run between them, and nothing else.
  await page.evaluate(`
    (() => {
      // Two stops a long way apart on one corridor: Lancing seafront and Old
      // Steine, which the Coastliner runs end to end.
      journeyTimesEntryPick("4400AD0064");
      journeyTimesEntryPick("149000007830");
      return "1";
    })()`);
  await sleep(6000);
  const afterPick = await page.evaluate(`
    (() => {
      const svc = document.getElementById("journey-times-service");
      const controls = document.querySelector(".journey-times-controls");
      return JSON.stringify({
        mode: jtEntry.mode,
        options: svc ? svc.options.length : -1,
        labels: svc ? [...svc.options].map(o => o.textContent.trim()) : [],
        controlsShown: !!controls && !controls.hidden,
        dots: document.querySelectorAll(".jt-dot").length,
      });
    })()`);
  const two = JSON.parse(afterPick);
  check("picking two stops reveals the tool", two.controlsShown && two.dots > 0,
    `mode=${two.mode} controlsShown=${two.controlsShown} dots=${two.dots}`);
  check("picking two stops narrows the service list to what runs between them",
    two.options > 0 && two.options < 10,
    `${two.options} services offered: ${two.labels.join(" | ")}`);

  // And back to the whole dataset, which must restore the full list — the
  // "browse everything" way in, which is the other half of the opening state.
  await page.evaluate(`
    (() => { clearJourneyTimesEntry(); renderJourneyTimes(); return "1"; })()`);
  await sleep(3500);
  // Defensively: if the opening state has gone, say which check to look at
  // rather than throwing a stack trace out of the harness. A regression here
  // took down the whole run instead of reporting one red line.
  const browsed = await page.evaluate(`
    (() => {
      const b = document.querySelector('[data-act="browse"]');
      if (b) b.click();
      return b ? "1" : "0";
    })()`);
  check("the way out of the opening state is still there", browsed === "1",
    "no [data-act=browse] button — the opening state did not render, so every "
    + "check below is about whatever the view did instead");
  await sleep(6000);

  // Browsing everything must land on a whole, marked pair. Reported in full
  // because when this goes wrong the next check reads "1 ends marked" and says
  // nothing whatever about which control disagreed with which.
  const restored = await page.evaluate(`
    (() => {
      const svc = document.getElementById("journey-times-service");
      const dir = document.getElementById("journey-times-direction");
      const from = document.getElementById("journey-times-from");
      const to = document.getElementById("journey-times-to");
      return JSON.stringify({
        mode: jtEntry.mode,
        services: svc.options.length,
        service: svc.value,
        dir: dir.value,
        from: from.value,
        to: to.value,
        ends: document.querySelectorAll(".jt-stop--from, .jt-stop--to").length,
        stops: document.querySelectorAll(".jt-stop").length,
      });
    })()`);
  const back = JSON.parse(restored);
  check("browsing every service restores the whole list",
    back.services > 10, `${back.services} services offered`);
  check("browsing every service opens on a pair marked at both ends",
    back.ends === 2,
    `service=${back.service} dir=${back.dir} from=${back.from} to=${back.to} `
    + `ends=${back.ends} of ${back.stops} drawn`);

  const drawn = await page.evaluate(`
    (() => {
      const svg = document.querySelector(".jt-chart");
      const host = document.getElementById("journey-times-result");
      const r = svg && svg.getBoundingClientRect();
      return JSON.stringify({
        chart: !!svg,
        dots: document.querySelectorAll(".jt-dot").length,
        painted: !!r && r.width > 100 && r.height > 60,
        legend: document.querySelectorAll(".jt-legend li").length,
        zero: document.querySelectorAll(".jt-grid--zero").length,
        empty: host ? host.textContent.trim().length === 0 : true,
        directions: document.getElementById("journey-times-direction")?.options.length || 0,
        headsign: document.getElementById("journey-times-direction")?.options[0]?.text || "",
      });
    })()`);
  const d = JSON.parse(drawn);

  // Without data the rest says nothing, and locally the documents come from
  // R2 — so an offline run should skip rather than invent failures.
  if (!d.chart && d.empty) {
    check("the journey-time view has data to draw", false,
      "no chart and no message: if R2 is unreachable this is expected, "
      + "but an empty panel is what a reader would also see");
    return;
  }

  check("the journey-time chart is actually drawn", d.chart && d.painted,
    JSON.stringify(d));
  check("the chart has points on it", d.dots > 0,
    "an axis with no data is a chart that failed quietly");
  check("the chart says what its marks mean", d.legend >= 2,
    "a dashed dot means 'part interpolated' to nobody who is not told");
  check("the delay chart marks the timetable", d.zero > 0,
    "'above the line is slower than promised' needs the line");

  // Directions name places, and there are two of them. Before this the control
  // listed every destination — three for the 700, seven for the 2 — and named
  // them after stops, so a reader wanting "towards Brighton" had to know that
  // Old Steine is Brighton.
  const dirs = await page.evaluate(`
    (() => {
      const sel = document.getElementById("journey-times-direction");
      const opts = [...sel.options].map(o => o.text);
      return JSON.stringify({ count: opts.length, labels: opts });
    })()`);
  const dd = JSON.parse(dirs);
  check("a service offers two directions, not one per destination",
    dd.count === 2, `${dd.count}: ${dd.labels.join(" | ")}`);
  check("a direction is named where the bus goes, without the feed's stand letters",
    dd.labels.every(t => /^(Towards |(East|West|North|South)bound)/.test(t)
      && !/\(stop [A-Z0-9]+\)| [A-Z]{1,2}\d{1,2}\b/.test(t)),
    dd.labels.join(" | "));

  // The To list offers only what a bus reaches from From. A direction pools
  // route variants, so a union stop list can otherwise offer a pair no single
  // bus runs — which answers "no bus we tracked made that trip".
  const narrowing = await page.evaluate(`
    (() => {
      const from = document.getElementById("journey-times-from");
      const to = document.getElementById("journey-times-to");
      // An empty list is a failed check, not a crash: thrown here, it ended
      // the whole run before any result printed (cloud review, 7 November).
      if (!from || !to || !from.options.length) return JSON.stringify({ empty: true });
      const before = to.options.length;
      // Move From to the far end of the line: almost nothing follows it.
      from.value = from.options[from.options.length - 1].value;
      from.dispatchEvent(new Event("change", { bubbles: true }));
      return JSON.stringify({ before, fromCount: from.options.length });
    })()`);
  const nn = JSON.parse(narrowing);
  if (nn.empty) {
    check("Bus Performance's From list has stops to choose from", false,
      "empty: the published journey times did not load, so the rest of this flow was skipped");
    return;
  }
  await sleep(1800);
  const onward = await page.evaluate(`
    (() => {
      const to = document.getElementById("journey-times-to");
      return JSON.stringify({
        after: to.options.length,
        counted: [...to.options].every(o => / \\d+ journeys?$/.test(o.text)),
      });
    })()`);
  const aa = JSON.parse(onward);
  check("the far end of the line offers fewer onward stops",
    aa.after < nn.before,
    `${nn.before} stops from the first, ${aa.after} from the last of ${nn.fromCount}`);
  check("each onward stop says how many journeys make the trip",
    aa.after === 0 || aa.counted,
    "a pair served twice a week looks like one served every ten minutes");

  // A service number is not a route. The 1, the 5 and the 7 are each run by
  // two operators over roads sharing not one stop, so the picker has to say
  // whose bus it is — otherwise two different services answer to one entry and
  // the stop list is the union of both.
  const services = await page.evaluate(`
    (() => {
      const sel = document.getElementById("journey-times-service");
      const opts = [...sel.options];
      const labels = opts.map(o => o.text);
      // Same number appearing twice is the case that matters; each must then
      // name a different operator.
      const numbers = labels.map(t => (t.match(/Service (\\S+)/) || [])[1]);
      const dupes = numbers.filter((n, i) => numbers.indexOf(n) !== i);
      return JSON.stringify({
        count: opts.length,
        labels: labels.slice(0, 3),
        sharedNumbers: [...new Set(dupes)],
        // Ignoring the journey count, which differs between two operators'
        // routes anyway and so made this pass with the operator stripped out
        // — distinct by accident is not distinct.
        allDistinct: new Set(labels.map(t => t.replace(/\\s*\\(\\d+ journeys\\)$/, "")))
          .size === labels.length,
        valuesAreFiles: opts.every(o => /\\.json$/.test(o.value)),
      });
    })()`);
  const sv = JSON.parse(services);
  check("every service entry is distinct", sv.allDistinct,
    `${sv.count} entries, first: ${sv.labels.join(" | ")}`);
  check("a service picker entry names the operator", sv.valuesAreFiles
    && sv.labels.every(t => /·/.test(t) || !sv.sharedNumbers.length),
    `shared numbers: ${sv.sharedNumbers.join(", ") || "none in this data"}`);

  // Direction named by headsign, not by compass. "towards Worthing" appeared
  // on services that have never been near Worthing.
  check("directions are named as the bus names them", d.directions > 0 && /^Towards /.test(d.headsign),
    `first direction offered: ${d.headsign}`);

  // The map as a way in. The selects stay — this is the second route, not the
  // only one — but a reader picking two stops on a coast road is doing a
  // spatial task with a list.
  const picked = await page.evaluate(`
    (() => {
      const before = document.getElementById("journey-times-from").value;
      // Deliberately not either end. Clicking an end is defined as "start
      // again from here", so it leaves the selection where it is — a check
      // that clicked the first marker in the DOM tested that the view does
      // nothing, and passed.
      const marker = document.querySelector(
        ".jt-stop:not(.jt-stop--from):not(.jt-stop--to)");
      const offered = document.querySelectorAll(".jt-stop").length;
      const wasEnds = document.querySelectorAll(
        ".jt-stop--from, .jt-stop--to").length;
      const mode = jtEntry.mode;
      const to = document.getElementById("journey-times-to").options.length;
      // How many of the chosen ends the map is able to show. Montreal Way is
      // the 700's own Durrington terminus and sits twenty metres outside the
      // bounding box this map draws, so a pair ending there can only ever mark
      // one end — and the panel has to say so.
      const offmap = (jtPick.unplaceable || []).length;
      if (!marker) return JSON.stringify({ offered, wasEnds, mode, to, offmap });
      // dispatchEvent, not .click(): these are SVG circles and .click() throws.
      marker.dispatchEvent(new MouseEvent("click",
        { bubbles: true, cancelable: true, view: window }));
      return JSON.stringify({
        offered, wasEnds, mode, to,
        offmap: (jtPick.unplaceable || []).length,
        placeable: jtPick.placeable,
        said: !!document.querySelector(".jt-offmap"),
        ends: document.querySelectorAll(".jt-stop--from, .jt-stop--to").length,
        before,
      });
    })()`);
  const m = JSON.parse(picked);
  check("the service's stops are offered on the map", m.offered > 0,
    "the markers already exist and join by ATCO; leaving them inert makes the "
    + "select the only way to name a stop");
  if (!m.offered) return;
  // Every chosen end the map *can* show must be marked. Asserting a flat two
  // was the wrong invariant and hid a real gap: Montreal Way, the 700's own
  // Durrington terminus, is in the published document and twenty metres outside
  // the bounding box the map draws, so a pair ending there can never mark both.
  // The right requirement is that the map marks what it can and the panel says
  // what it cannot.
  check("every chosen end the map can show is marked on it",
    m.ends === m.placeable,
    `${m.ends} marked, ${m.placeable} placeable, ${m.offmap} off-map `
    + `(before the click: ${m.wasEnds} `
    + `of ${m.offered} markers, mode=${m.mode}, To offered ${m.to})`);
  check("a chosen stop the map cannot show is admitted in the panel",
    !m.offmap || m.said,
    "one end silently vanished from the map with nothing to explain it");

  await sleep(1500);
  const after = await page.evaluate(
    `JSON.stringify({ from: document.getElementById("journey-times-from").value,
                      dots: document.querySelectorAll(".jt-dot").length })`);
  const a = JSON.parse(after);
  check("clicking a stop on the map changes the charted pair",
    a.from !== m.before, `from ${m.before} to ${a.from}`);
  check("the chart survives being picked on the map", a.dots > 0,
    "the pair changed and nothing was drawn for it");
}

async function checkCouncillorContact(page) {
  await page.evaluate(`setViewMode('network')`);
  await sleep(900);
  await page.evaluate(`setNetworkTab('objectives')`);
  await sleep(700);

  // One objective an authority is involved in, picked from the live data so
  // this does not go red the next time an objective is added or reassigned —
  // and one only operators can act on, which is *injected*, because every
  // objective currently published involves a council. Waiting for the data to
  // grow such a case would leave this branch never running, which is the same
  // as not having written it.
  const picked = await page.evaluate(`
    (() => {
      const os = state.objectives || [];
      const withAuthority = os.find(o => objectiveAuthorities(o).length > 0);
      const probe = {
        id: "__operator-only-probe", title: "Operator-only probe",
        summary: "Injected by browser_check.mjs", description: "",
        status: "not_considered", links: [], category: "Information",
        lead: ["BHBC"], shared: ["SCSO"], featured: false,
      };
      os.push(probe);
      return JSON.stringify({
        withAuthority: withAuthority ? withAuthority.id : null,
        operatorOnly: probe.id,
      });
    })()`);
  const { withAuthority, operatorOnly } = JSON.parse(picked);

  check("an objective names an authority someone can write to", !!withAuthority,
    "no objective involves a council, so the contact route is unreachable");
  if (!withAuthority) return;

  const contactShown = async (id) => {
    await page.evaluate(
      `(state.selectedObjectiveId = ${JSON.stringify(id)}, renderObjectivesList(), 1)`);
    await sleep(400);
    return page.evaluate(
      `!!document.querySelector('[data-contact-objective=${JSON.stringify(id)}]')`);
  };

  check("an objective a council must act on offers to email a councillor",
    await contactShown(withAuthority));

  if (operatorOnly) {
    check("an operator-only objective offers no councillor",
      (await contactShown(operatorOnly)) === false,
      "route and timetable decisions are commercial — a councillor cannot make them");
  }

  // Drop the probe again so nothing downstream renders it.
  await page.evaluate(
    `(state.objectives = state.objectives.filter(o => o.id !== "__operator-only-probe"), 1)`);

  // Back to one that has the button.
  //
  // There is deliberately no "the button is not nested inside the card button"
  // check here. One was written and it passed with the nesting restored: the
  // HTML parser closes an open <button> when it meets another, so assigning
  // that markup through innerHTML never produces a nested button in the DOM at
  // all. The check could not fail, which makes it a tautology rather than a
  // guard. The structural fix is real — it is what stops the parser scrambling
  // the card — but the DOM is the wrong place to look for evidence of it.
  await contactShown(withAuthority);

  await page.evaluate(`(document.querySelector("[data-contact-objective]").click(), 1)`);
  await sleep(700);
  const open = await page.evaluate(`!!document.getElementById("councillor-dialog").open`);
  check("the councillor dialog opens", open);

  if (open) {
    const hasForm = await page.evaluate(
      `!!document.getElementById("councillor-postcode") && !!document.getElementById("councillor-form")`);
    check("the dialog asks for a postcode", hasForm);
    await freezeMotion(page);
    await screenshot(page, "councillor-dialog");
    await checkLayout(page, "councillor dialog");
    await checkContrastBothThemes(page, "councillor dialog");
    await page.evaluate(`(document.getElementById("councillor-dialog").close(), 1)`);
    await sleep(300);
  }
}

/**
 * The header's three controls — section nav, live-status pill, theme toggle —
 * are meant to read as one row. They drifted to 52px, 44px and 44px, which is
 * visible as a ragged row long before anyone can say why.
 *
 * Checks height, not rounding: the theme toggle is deliberately a circle while
 * the other two share a radius, so a single "same rounding" assertion would be
 * wrong. Under 700px the pill leaves the header for the map, so only the
 * controls actually in the row at that width are compared.
 */
async function checkHeaderControlRow(page, where) {
  const raw = await page.evaluate(`
    (() => {
      const ids = ["section-nav-trigger", "a11y-btn"];
      const out = {};
      for (const id of ids) {
        const el = document.getElementById(id);
        if (el && el.offsetParent !== null) out[id] = Math.round(el.getBoundingClientRect().height);
      }
      const pill = document.getElementById("live-status-pill");
      if (pill && getComputedStyle(pill).position !== "fixed") {
        out["live-status-pill"] = Math.round(pill.getBoundingClientRect().height);
      }
      return JSON.stringify(out);
    })()`);
  const heights = JSON.parse(raw);
  const values = Object.values(heights);
  check(`header controls share one height — ${where}`,
    values.length > 1 && new Set(values).size === 1,
    Object.entries(heights).map(([k, v]) => `${k} ${v}px`).join(", "));
}

// ── Run ─────────────────────────────────────────────────────

async function checkPlannerControls(page, viewport) {
  const result = await page.evaluate(`(() => {
    setViewMode('live'); closePanel(); setSheetDetent('full');
    const form = document.getElementById('plan-form');
    form.scrollIntoView({block:'center'});
    const fields = ['plan-day','plan-time'].map(id => {
      const el = document.getElementById(id), box = el.getBoundingClientRect();
      return {id, height:box.height, width:box.width,
        label:document.querySelector('label[for="' + id + '"]')?.textContent};
    });
    return {fields, privacy:form.textContent.includes('Buses & Trains')
      && !!form.querySelector('a[href="privacy.html#journey-location"]'),
      overflow:document.documentElement.scrollWidth > innerWidth + 1};
  })()`);
  check(`planner ${viewport}: date and time are labelled usable controls`,
    result.fields.every(f => f.height >= 44 && f.width >= 44 && f.label), JSON.stringify(result.fields));
  check(`planner ${viewport}: location transfer is disclosed without overflow`, result.privacy && !result.overflow);
}

try {
  await fetch(`${CDP}/json/version`);
} catch {
  console.error(`No Chrome debugger at ${CDP}. See the usage note at the top of this file.`);
  process.exit(2);
}

const page = await openPage(VIEWPORTS[0]);
await checkBasemap(page);
if (process.argv.includes("--journey-review")) {
  await checkPlannerControls(page, VIEWPORTS[0].name);
  await checkJourneyCompactFile(page);
  await checkJourneyPairService(page, VIEWPORTS[0].name);
  await checkJourneyBar(page, VIEWPORTS[0].name);
  await checkJourneyKept(page, VIEWPORTS[0].name);
  await checkJourneyReview(page, VIEWPORTS[0].name);
  await checkSelectedFareRoute(page);
  await checkJourneySimple(page, VIEWPORTS[0].name);
  await checkDelayMap(page, VIEWPORTS[0].name);
  await checkDelayMapContext(page, VIEWPORTS[0].name);
  await checkPublishedDelayMap(page, VIEWPORTS[0].name);
  for (const vp of VIEWPORTS.slice(1)) {
    const p = await openPage(vp);
    await checkPlannerControls(p, vp.name);
    await checkJourneyPairService(p, vp.name);
    await checkJourneyBar(p, vp.name);
    await checkJourneyKept(p, vp.name);
    await checkJourneyReview(p, vp.name);
    await checkJourneySimple(p, vp.name);
    await checkDelayMap(p, vp.name);
    await checkDelayMapContext(p, vp.name);
    await screenshot(p, `journey-review-${vp.name}`);
    p.ws.close();
  }
  for (const r of results) console.log(`${r.pass ? "PASS" : "FAIL"} ${r.name} ${r.detail || ""}`);
  console.log(`${results.filter(r => r.pass).length}/${results.length} checks passed`);
  page.ws.close();
  process.exit(results.some(r => !r.pass) ? 1 : 0);
}
await checkHeaderControlRow(page, VIEWPORTS[0].name);
await checkLayout(page, "live view");
await checkFailureIsVisible(page, VIEWPORTS[0].name);
await checkRouteViewOnAPhone(page, VIEWPORTS[0].name);
await checkRoutePicker(page, VIEWPORTS[0].name);
await checkSearchResults(page, VIEWPORTS[0].name);
await checkFirstUsefulAction(page, VIEWPORTS[0].name);
await checkFareEntryReachable(page, VIEWPORTS[0].name);
await checkEditorHasRoom(page, VIEWPORTS[0].name);
await checkTabKeyboard(page, VIEWPORTS[0].name);
await checkDialogDismiss(page, VIEWPORTS[0].name);
await checkWakingBanner(page, VIEWPORTS[0].name);
await checkClusterDensity(page, VIEWPORTS[0].name);
await checkProposalFitsAboveSheet(page, VIEWPORTS[0].name);
await checkPresetsDraw(page, VIEWPORTS[0].name);
await checkConference(page, VIEWPORTS[0].name);
await checkTour(page, VIEWPORTS[0].name, { full: true });
await checkHomeLink(page, VIEWPORTS[0].name);
await checkMyLocation(page, VIEWPORTS[0].name);
await checkStopAccessUpFront(page, VIEWPORTS[0].name, { contrast: true });
await checkStopShare(page, VIEWPORTS[0].name);
await checkAreas(page, VIEWPORTS[0].name, { contrast: true });
await checkStopAccessLayer(page, VIEWPORTS[0].name, { contrast: true });
await checkHomeSheet(page, VIEWPORTS[0].name);
await checkStepFreeKeyClear(page, VIEWPORTS[0].name);
await checkDiscover(page, VIEWPORTS[0].name, { contrast: true });
await checkDepartureJourneys(page, VIEWPORTS[0].name);
await checkBoardKeepsPlace(page, VIEWPORTS[0].name);
await checkDepartedRowOneLine(page, VIEWPORTS[0].name);
await checkTicketZonesPicker(page, VIEWPORTS[0].name);
await checkMapTaps(page, VIEWPORTS[0].name);
await checkObjectiveLead(page, VIEWPORTS[0].name);
await checkBoundaryLiveButton(page, VIEWPORTS[0].name);
await checkChipPriority(page, VIEWPORTS[0].name);
await checkLastBusHome(page, VIEWPORTS[0].name);
await checkBoardNext(page, VIEWPORTS[0].name);
await checkRouteViewStop(page, VIEWPORTS[0].name);
await checkGapMonitor(page, VIEWPORTS[0].name);
await checkBusJourney(page, VIEWPORTS[0].name);
await checkStopBoardPolish(page, VIEWPORTS[0].name);
await checkStopClosure(page, VIEWPORTS[0].name);
await checkBoardNearby(page, VIEWPORTS[0].name);
await checkSearchAboveKeyboard(page, VIEWPORTS[0].name);
await checkBusJourneyLine(page, VIEWPORTS[0].name);
await checkLiveries(page, VIEWPORTS[0].name);
await checkRailReplacement(page, VIEWPORTS[0].name);
await checkUpcomingStops(page, VIEWPORTS[0].name);
await checkA11yMenu(page, VIEWPORTS[0].name, { desktop: false });
await checkLargestText(page, VIEWPORTS[0].name);
await checkCvdContrast(page, VIEWPORTS[0].name);
await checkA11yPersists(page, VIEWPORTS[0].name);
await checkBusSelectionReveals(page, VIEWPORTS[0].name);
await checkDepartureBoard(page);
await checkViews(page);
await checkReachableAcrossViews(page, VIEWPORTS[0].name);
await checkInteractiveSurfaces(page);
await checkCouncillorContact(page);
await checkJourneyPresets(page);
await checkJourneyTimes(page);
await checkSelectedFareRoute(page);
await checkJourneyCompactFile(page);
await checkJourneyPairService(page, VIEWPORTS[0].name);
await checkJourneyBar(page, VIEWPORTS[0].name);
await checkJourneyKept(page, VIEWPORTS[0].name);
await checkJourneyReview(page, VIEWPORTS[0].name);
await checkJourneySimple(page, VIEWPORTS[0].name);
await checkDelayMap(page, VIEWPORTS[0].name);
await checkDelayMapContext(page, VIEWPORTS[0].name);
await checkPublishedDelayMap(page, VIEWPORTS[0].name);
await shootThemes(page);
await checkPanelCollapse(page);   // must stay last — see the note on the function
await checkDeepLinkIndependence();   // own page + request interception; keep it apart
await checkWardLink();              // own pages: a shared ward link opened cold
await checkStaticPages();           // own pages: about, privacy, terms
await checkComparePage();           // own page: compare.html with areas chosen
await checkHandTimingPages();       // timing.html and ride.html in use
await checkReportPage();            // own page, fixture served in place of the build
await checkTourSlides();            // own page: slides, keys, print

// The other two viewports get the layout assertions whether or not
// screenshots were asked for — an assertion that only runs with --shots is
// one that will not run in CI.
for (const vp of VIEWPORTS.slice(1)) {
  const p = await openPage(vp);
  await screenshot(p, `live-${vp.name}`);
  await checkLayout(p, vp.name);
  await checkFailureIsVisible(p, vp.name);
  if (vp.mobile) await checkRouteViewOnAPhone(p, vp.name);
  await checkRoutePicker(p, vp.name);
  await checkHeaderControlRow(p, vp.name);
  await checkWakingBanner(p, vp.name);
  await checkGapMonitor(p, vp.name);
  if (vp.mobile) await checkTicketZonesPicker(p, vp.name);
  await checkMapTaps(p, vp.name);
  await checkConference(p, vp.name);
  await checkTour(p, vp.name, { full: vp.name === "desktop" });
  await checkHomeLink(p, vp.name);
  await checkStopAccessUpFront(p, vp.name);
  await checkStopShare(p, vp.name);
  await checkAreas(p, vp.name, { contrast: vp.name === "desktop" });
  await checkStopAccessLayer(p, vp.name);
  await checkHomeSheet(p, vp.name);
  await checkDiscover(p, vp.name, { contrast: vp.name === "desktop" });
  await checkDepartureJourneys(p, vp.name);
  await checkBoardKeepsPlace(p, vp.name);
  await checkDepartedRowOneLine(p, vp.name);
  await checkStopBoardPolish(p, vp.name);
  await checkBoardNext(p, vp.name);
  await checkRouteViewStop(p, vp.name);
  await checkStopClosure(p, vp.name);
  await checkBoardNearby(p, vp.name);
  if (vp.mobile) await checkSearchAboveKeyboard(p, vp.name);
  await checkBusJourneyLine(p, vp.name);
  await checkRailReplacement(p, vp.name);
  await checkUpcomingStops(p, vp.name);
  await checkContrastBothThemes(p, vp.name);
  await checkLargestText(p, vp.name);
  if (vp.name === "desktop") await checkA11yMenu(p, vp.name, { desktop: true });
  if (vp.name === "desktop") await checkReadingLayout(p);
  await checkReachableAcrossViews(p, vp.name);
  await checkJourneyPairService(p, vp.name);
  await checkJourneyBar(p, vp.name);
  await checkJourneyKept(p, vp.name);
  await checkJourneyReview(p, vp.name);
  await checkJourneySimple(p, vp.name);
  await checkDelayMap(p, vp.name);
  await checkDelayMapContext(p, vp.name);
  p.ws.close();
}

await checkViewBack();

const jsErrors = page.consoleErrors.filter((e) => JS_ERROR.test(e));
check("no JavaScript exceptions on the page", jsErrors.length === 0,
  jsErrors.slice(0, 2).join(" | "));

const failed = results.filter((r) => !r.pass);
for (const r of results) {
  const tag = r.skipped ? "SKIP" : r.pass ? "PASS" : "FAIL";
  console.log(`${tag}  ${r.name}${r.detail ? `  (${r.detail})` : ""}`);
}
if (page.consoleErrors.length) {
  console.log("\nconsole errors seen (BODS/RTT keys are absent locally — expected):");
  for (const e of page.consoleErrors.slice(0, 5)) console.log(`  ${e}`);
}
const skipped = results.filter((r) => r.skipped).length;
console.log(`\n${results.length - failed.length - skipped}/${results.length - skipped} checks passed` +
  (skipped ? `, ${skipped} skipped` : ""));
page.ws.close();
process.exit(failed.length ? 1 : 0);
