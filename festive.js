/* ============================================================
 * CHRISTMAS
 *
 * Three small seasonal touches on the live view, each on its own dates (UK
 * time) and none in the way of the times:
 *
 * - Snow over the map, from 1 December until 6am on New Year's Day. Faint and small, below the
 *   map's buttons, and every tap and drag passes straight through it.
 *   Settings has a switch. The site's Reduce motion setting always stops it;
 *   a device that asks for less motion starts with it off, and the switch
 *   can turn it on (snowDecision).
 * - At midnight on Christmas Eve every stop board shows one extra row, "XMAS
 *   to North Pole", from 8pm until a quarter past midnight. It is drawn apart
 *   from the real departures (its own badge and a striped row), opens
 *   nothing, and is left out of the count and the route filters.
 * - On Christmas Day the buses on the map are sleighs. The route number, the
 *   direction and everything a screen reader hears stay the same.
 *
 * ?festive=preview turns all three on at once, on any date, to see them.
 * ============================================================ */
(function () {
  "use strict";

  const SNOW_KEY = "festiveSnow";
  const SLEIGH_URL = "media/festive/sleigh.png";

  function preview() {
    try { return new URLSearchParams(location.search).get("festive") === "preview"; }
    catch { return false; }
  }

  function now() {
    return typeof nowMs === "function" ? nowMs() : Date.now();
  }

  /** {month, day, hour, minute} in UK time. */
  function london(ms) {
    const parts = {};
    for (const p of new Intl.DateTimeFormat("en-GB", {
      timeZone: "Europe/London", month: "numeric", day: "numeric",
      hour: "numeric", minute: "numeric", hourCycle: "h23",
    }).formatToParts(new Date(ms))) parts[p.type] = Number(p.value);
    return parts;
  }

  function snowSeason(ms = now()) {
    if (preview()) return true;
    const t = london(ms);
    return t.month === 12 || (t.month === 1 && t.day === 1 && t.hour < 6);
  }

  function sleighDay(ms = now()) {
    if (preview()) return true;
    const t = london(ms);
    return t.month === 12 && t.day === 25;
  }

  /** The next UK midnight after `ms`, as a Date. */
  function nextMidnight(ms) {
    const t = london(ms);
    const secs = new Date(ms).getUTCSeconds();
    return new Date(ms + ((24 - t.hour) * 60 - t.minute) * 60_000 - secs * 1000);
  }

  /** When the North Pole row is due, or null when it is not shown: from 8pm
   *  on Christmas Eve until a quarter past midnight. */
  function santaDue(ms = now()) {
    // In the preview it is due in a few minutes, so it shows near the top.
    if (preview()) return new Date(Math.ceil((ms + 6 * 60_000) / 60_000) * 60_000);
    const t = london(ms);
    if (t.month === 12 && t.day === 24 && t.hour >= 20) return nextMidnight(ms);
    if (t.month === 12 && t.day === 25 && t.hour === 0 && t.minute < 15) {
      return new Date(ms - t.minute * 60_000 - new Date(ms).getUTCSeconds() * 1000);
    }
    return null;
  }

  /** When the North Pole row goes: a quarter of an hour after it is due. */
  function santaUntil(due) {
    return new Date(due.getTime() + 15 * 60_000);
  }

  function esc(s) {
    return String(s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  /** The board's extra row, or "" when it is not shown. */
  function santaRowHtml(ms = now()) {
    const due = santaDue(ms);
    if (!due) return "";
    const iso = due.toISOString();
    const dueText = due.getTime() <= ms ? "Due"
      : typeof formatDueTime === "function" ? formatDueTime(iso, new Date(ms), false) : "00:00";
    return `
    <tr class="festive-row" data-aimed="${esc(iso)}" data-festive-until="${esc(santaUntil(due).toISOString())}">
      <td><span class="service-badge festive-badge" aria-hidden="true">XMAS</span></td>
      <td><span class="destination-text">North Pole</span>
          <span class="festive-note">Calling at every stop tonight. Merry Christmas!</span></td>
      <td><span class="due-cell"><span class="due-time" data-due-at="${esc(iso)}" data-live="0"
          >${esc(dueText)}</span></span><span class="due-clock"><span class="due-clock-sched">Midnight</span></span></td>
      <td><span class="status-chip status-on-time festive-chip">Ho ho ho</span></td>
    </tr>`;
  }

  /** `rows` (HTML strings, one per departure, soonest first) with the North
   *  Pole row put in its place by time. `aimed` gives each row's time in ms. */
  function withSantaRow(rows, aimed, ms = now()) {
    const html = santaRowHtml(ms);
    if (!html) return rows;
    const due = santaDue(ms).getTime();
    const at = aimed.findIndex(t => Number.isFinite(t) && t > due);
    const out = rows.slice();
    out.splice(at === -1 ? out.length : at, 0, html);
    return out;
  }

  function sleighIconUrl() {
    return sleighDay() ? SLEIGH_URL : null;
  }

  /* ---------- Snow ---------- */

  /** Whether snow falls, and why. Pure, for the tests.
   *  `stored` is the reader's choice in Settings ("1", "0" or null). The
   *  site's own Reduce motion switch always stops it. Otherwise the reader's
   *  choice wins; without one it falls, unless the device asks for less
   *  motion (17 December 2026: the owner's desktop has animations off, so the
   *  snow could never be seen; the switch now lets a reader choose it). */
  function snowDecision({ stored = null, deviceReduced = false, siteReduced = false,
                          inSeason = true, previewing = false } = {}) {
    if (!inSeason) return { on: false, why: "season" };
    if (siteReduced) return { on: false, why: "site-motion" };
    if (stored === "0") return { on: false, why: "chosen" };
    if (stored === "1") return { on: true, why: "chosen" };
    if (deviceReduced && !previewing) return { on: false, why: "device" };
    return { on: true, why: "default" };
  }

  // The reader's choice this visit. Kept here as well as in storage, so a
  // browser that blocks storage still lets the switch stop the snow.
  let chosen = null;

  function storedChoice() {
    if (chosen !== null) return chosen;
    try { return localStorage.getItem(SNOW_KEY); } catch { return null; }
  }

  function currentSnow() {
    const stored = storedChoice();
    return snowDecision({
      stored,
      deviceReduced: !!(window.matchMedia && matchMedia("(prefers-reduced-motion: reduce)").matches),
      siteReduced: typeof state !== "undefined" && !!(state.a11y && state.a11y.reduceMotion),
      inSeason: snowSeason(),
      previewing: preview(),
    });
  }

  function snowWanted() {
    return currentSnow().on;
  }

  let canvas = null, ctx = null, flakes = [], frame = 0, last = 0, watcher = null;

  function sizeCanvas() {
    if (!canvas) return;
    const host = canvas.parentElement;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(host.clientWidth * dpr);
    canvas.height = Math.round(host.clientHeight * dpr);
    canvas.style.width = host.clientWidth + "px";
    canvas.style.height = host.clientHeight + "px";
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    // About one flake per 9,000 square pixels: a light fall, not a blizzard.
    const want = Math.round(host.clientWidth * host.clientHeight / 9000);
    while (flakes.length < want) flakes.push(newFlake(host, true));
    flakes.length = want;
  }

  function newFlake(host, anywhere) {
    return {
      x: Math.random() * host.clientWidth,
      y: anywhere ? Math.random() * host.clientHeight : -6,
      r: 1.4 + Math.random() * 2.4,
      vy: 14 + Math.random() * 22,          // pixels a second
      drift: Math.random() * Math.PI * 2,
      a: 0.6 + Math.random() * 0.35,
    };
  }

  function draw(t) {
    frame = requestAnimationFrame(draw);
    if (t - last < 33) return;              // about 30 frames a second is plenty
    const dt = Math.min((t - last) / 1000, 0.1);
    last = t;
    const host = canvas.parentElement;
    const w = host.clientWidth, h = host.clientHeight;
    ctx.clearRect(0, 0, w, h);
    for (const f of flakes) {
      f.y += f.vy * dt;
      f.drift += dt * 0.8;
      f.x += Math.sin(f.drift) * 10 * dt;
      if (f.y > h + 6) Object.assign(f, newFlake(host, false));
      // A soft blue-grey halo under a white middle: white alone vanished on
      // the light map's white streets and grey buildings, and showed only
      // over the sea.
      ctx.beginPath();
      ctx.arc(f.x, f.y, f.r + 1.6, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(80,105,140,${f.a * 0.38})`;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(f.x, f.y, f.r, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(255,255,255,${f.a})`;
      ctx.fill();
    }
  }

  function startSnow() {
    const host = document.getElementById("map");
    if (!host || canvas) return;
    canvas = document.createElement("canvas");
    canvas.className = "festive-snow";
    canvas.setAttribute("aria-hidden", "true");
    host.appendChild(canvas);
    ctx = canvas.getContext ? canvas.getContext("2d") : null;
    if (!ctx) { canvas.remove && canvas.remove(); canvas = null; return; }
    sizeCanvas();
    // The map's box changes without the window resizing (the panel opening,
    // the phone sheet dragged), and a canvas sized at 0 would never snow.
    if (typeof ResizeObserver === "function") {
      watcher = new ResizeObserver(sizeCanvas);
      watcher.observe(host);
    }
    last = performance.now();
    frame = requestAnimationFrame(draw);
  }

  function stopSnow() {
    cancelAnimationFrame(frame);
    if (watcher) { watcher.disconnect(); watcher = null; }
    if (canvas) canvas.remove();
    canvas = null; ctx = null; flakes = [];
  }

  function syncSnow() {
    if (snowWanted() && !document.hidden) startSnow();
    else stopSnow();
  }

  /* ---------- The settings switch ---------- */

  let syncSwitch = () => {};

  function wireSetting() {
    const group = document.getElementById("festive-group");
    const box = document.getElementById("festive-snow");
    if (!group || !box) return;
    const note = document.getElementById("festive-snow-note");
    // The switch shows whether snow is falling, and the note says why not
    // when it is the device's setting or the site's that stopped it.
    syncSwitch = () => {
      group.hidden = !snowSeason();
      const d = currentSnow();
      box.checked = d.on;
      box.disabled = d.why === "site-motion";
      if (note) {
        note.hidden = !(d.why === "device" || d.why === "site-motion");
        note.textContent = d.why === "site-motion"
          ? "Off while Reduce motion is on."
          : "Off because your device asks for less motion. Switch it on to see it anyway.";
      }
    };
    syncSwitch();
    box.addEventListener("change", () => {
      chosen = box.checked ? "1" : "0";
      try { localStorage.setItem(SNOW_KEY, chosen); } catch { /* storage blocked: kept in memory */ }
      if (typeof track === "function") track(`festive-snow-${box.checked ? "on" : "off"}`);
      syncAll();
    });
    // The reduce-motion switch in the same dialog stops the snow at once.
    const motion = document.getElementById("a11y-motion");
    if (motion) motion.addEventListener("change", () => setTimeout(syncAll, 0));
    const reset = document.getElementById("a11y-reset");
    if (reset) reset.addEventListener("click", () => {
      chosen = null;
      try { localStorage.removeItem(SNOW_KEY); } catch { /* storage blocked */ }
      setTimeout(syncAll, 0);
    });
  }

  /** The snow and its switch, together: a change to either, to the device's
   *  motion setting or to the date, updates both. */
  function syncAll() {
    syncSnow();
    syncSwitch();
  }

  function init() {
    wireSetting();
    syncSnow();
    window.addEventListener("resize", sizeCanvas);
    document.addEventListener("visibilitychange", syncAll);
    if (window.matchMedia) {
      const mq = matchMedia("(prefers-reduced-motion: reduce)");
      if (mq.addEventListener) mq.addEventListener("change", syncAll);
    }
    // The season starts and ends at set times (6am on New Year's Day): a tab
    // left open across one changes with it.
    if (typeof setInterval === "function") setInterval(syncAll, 60_000);
  }

  window.WBBFestive = { santaRowHtml, withSantaRow, sleighIconUrl, santaDue, snowSeason, sleighDay, snowDecision };

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
  else setTimeout(init, 0);
})();
