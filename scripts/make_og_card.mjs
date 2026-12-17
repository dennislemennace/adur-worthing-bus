#!/usr/bin/env node
/**
 * Renders brand/og-card.png, the 1200x630 picture shown when a page of the
 * site is shared (Open Graph and Twitter large card), from the site's own
 * fonts (fonts/: Fraunces and Outfit, SIL OFL) and mark (brand/mark-512.png).
 * Made 17 December 2026 for the forum posts: the 512px square mark it
 * replaced showed as a thumbnail. It carries no figures, so it never dates.
 *
 * Needs the site served locally and headless Chrome, as browser_check.mjs:
 *   python -m http.server 8765 --bind 127.0.0.1 &
 *   flatpak run --share=network com.google.Chrome --headless=new --remote-debugging-port=9222 about:blank &
 *   node scripts/make_og_card.mjs [brand/og-card.png]
 * SITE_URL and CDP_URL override http://127.0.0.1:8765/ and http://127.0.0.1:9222.
 */
import { writeFile } from "node:fs/promises";
const out = process.argv[2] || "brand/og-card.png";
const SITE = (process.env.SITE_URL || "http://127.0.0.1:8765/").replace(/[^/]*$/, "");
const CDP = process.env.CDP_URL || "http://127.0.0.1:9222";
const list = await (await fetch(`${CDP}/json/new?about:blank`, { method: "PUT" })).json();
const ws = new WebSocket(list.webSocketDebuggerUrl);
await new Promise(r => ws.addEventListener("open", r, { once: true }));
let id = 0; const wait = new Map();
ws.addEventListener("message", e => { const m = JSON.parse(e.data); if (m.id && wait.has(m.id)) { wait.get(m.id)(m); wait.delete(m.id); } });
const send = (method, params = {}) => new Promise(r => { const i = ++id; wait.set(i, r); ws.send(JSON.stringify({ id: i, method, params })); });
await send("Page.enable");
await send("Emulation.setDeviceMetricsOverride", { width: 1200, height: 630, deviceScaleFactor: 1, mobile: false });
await send("Page.navigate", { url: `${SITE}404.html` });
await new Promise(r => setTimeout(r, 1500));
const html = `<!DOCTYPE html><html><head><link rel="stylesheet" href="fonts/fonts.css"><style>
html,body{margin:0;width:1200px;height:630px;overflow:hidden}
body{background:#1a4b82;color:#fff;font-family:Outfit,system-ui,sans-serif;display:flex;align-items:center;gap:64px;padding:0 80px;box-sizing:border-box;position:relative}
img{width:300px;height:300px;border-radius:50%;flex:0 0 auto;box-shadow:0 0 0 10px rgba(255,255,255,.12)}
h1{font-family:Fraunces,Georgia,serif;font-weight:700;font-size:76px;line-height:1.02;margin:0 0 24px}
p{font-size:34px;line-height:1.3;margin:0;color:#e9eef6;max-width:640px}
.url{position:absolute;left:80px;right:80px;bottom:44px;font-size:26px;letter-spacing:.02em;color:#ffffff;border-top:6px solid #e6a820;padding-top:18px}
</style></head><body><img src="brand/mark-512.png" alt=""><div><h1>Worthing Brighton Bus</h1>
<p>Live buses, what a journey really costs, and the evidence for better coastal buses.</p></div>
<div class="url">worthingbrightonbus.co.uk</div></body></html>`;
await send("Runtime.evaluate", { expression: `document.open(); document.write(${JSON.stringify(html)}); document.close(); "ok"` });
await send("Runtime.evaluate", { expression: "document.fonts.ready.then(() => 1)", awaitPromise: true });
await new Promise(r => setTimeout(r, 1200));
const shot = await send("Page.captureScreenshot", { format: "png", clip: { x: 0, y: 0, width: 1200, height: 630, scale: 1 } });
await writeFile(out, Buffer.from(shot.result.data, "base64"));
await fetch(`${CDP}/json/close/${list.id}`);
ws.close(); console.log("wrote", out);
