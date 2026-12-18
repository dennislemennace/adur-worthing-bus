// The Christmas touches (festive.js): each on its own dates, in UK time.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import vm from "node:vm";
import { ROOT } from "./load_app.mjs";

function loadFestive(search = "") {
  const noop = () => {};
  const sandbox = {
    window: { addEventListener: noop, matchMedia: () => ({ matches: false }) },
    document: { readyState: "complete", hidden: false, getElementById: () => null, addEventListener: noop },
    location: { search },
    localStorage: { getItem: () => null, setItem: noop, removeItem: noop },
    URLSearchParams, Intl, Date, Math, Number, String,
    setTimeout: noop, requestAnimationFrame: noop, cancelAnimationFrame: noop,
    matchMedia: () => ({ matches: false }),
  };
  vm.createContext(sandbox);
  vm.runInContext(readFileSync(join(ROOT, "festive.js"), "utf8"), sandbox);
  return sandbox.window.WBBFestive;
}

const at = (iso) => new Date(iso).getTime();

test("snow falls from 1 December until 6am on New Year's Day", () => {
  const f = loadFestive();
  assert.equal(f.snowSeason(at("2026-11-30T23:59:00Z")), false);
  assert.equal(f.snowSeason(at("2026-12-01T00:00:00Z")), true);
  assert.equal(f.snowSeason(at("2027-01-01T05:59:00Z")), true);
  assert.equal(f.snowSeason(at("2027-01-01T06:00:00Z")), false);
  assert.equal(f.snowSeason(at("2027-01-06T12:00:00Z")), false);
});

test("the North Pole row shows from 8pm on Christmas Eve until 00:15, due at midnight", () => {
  const f = loadFestive();
  assert.equal(f.santaDue(at("2026-12-24T19:59:00Z")), null);
  assert.equal(f.santaDue(at("2026-12-24T20:00:00Z")).toISOString(), "2026-12-25T00:00:00.000Z");
  assert.equal(f.santaDue(at("2026-12-25T00:14:30Z")).toISOString(), "2026-12-25T00:00:00.000Z");
  assert.equal(f.santaDue(at("2026-12-25T00:15:00Z")), null);
  const row = f.santaRowHtml(at("2026-12-24T23:30:00Z"));
  assert.match(row, /North Pole/);
  assert.match(row, /XMAS/);
  assert.doesNotMatch(row, /real bus/i, "the owner asked for it not to say so");
  assert.doesNotMatch(row, /departure-row/, "never picked up as a departure: it opens nothing and is not counted");
  assert.match(row, /data-festive-until="2026-12-25T00:15:00.000Z"/);
  assert.match(f.santaRowHtml(at("2026-12-25T00:05:00Z")), />Due</, "after midnight it says Due, not a countdown");
});

test("the row goes in its place by time among the departures", () => {
  const f = loadFestive();
  const ms = at("2026-12-24T23:30:00Z");
  const rows = ["a", "b", "c"];
  const times = [at("2026-12-24T23:40:00Z"), at("2026-12-24T23:55:00Z"), at("2026-12-25T00:20:00Z")];
  const out = f.withSantaRow(rows, times, ms);
  assert.equal(out.length, 4);
  assert.equal(out[0], "a"); assert.equal(out[1], "b"); assert.match(out[2], /North Pole/); assert.equal(out[3], "c");
  assert.deepEqual(f.withSantaRow(rows, times, at("2026-12-23T23:30:00Z")), rows, "any other night, nothing");
});

test("buses are sleighs on Christmas Day only", () => {
  const f = loadFestive();
  assert.equal(f.sleighDay(at("2026-12-24T23:59:00Z")), false);
  assert.equal(f.sleighDay(at("2026-12-25T00:00:00Z")), true);
  assert.equal(f.sleighDay(at("2026-12-25T23:59:00Z")), true);
  assert.equal(f.sleighDay(at("2026-12-26T00:00:00Z")), false);
});

test("?festive=preview turns everything on, on any date", () => {
  const f = loadFestive("?festive=preview");
  const june = at("2027-06-15T12:00:00Z");
  assert.equal(f.snowSeason(june), true);
  assert.equal(f.sleighDay(june), true);
  assert.ok(f.santaDue(june));
});

test("the snow switch wins over a device that asks for less motion; the site's own switch always stops it", () => {
  const d = loadFestive().snowDecision;
  assert.deepEqual({ ...d({}) }, { on: true, why: "default" });
  assert.deepEqual({ ...d({ deviceReduced: true }) }, { on: false, why: "device" }, "off at first on such a device");
  assert.deepEqual({ ...d({ deviceReduced: true, stored: "1" }) }, { on: true, why: "chosen" }, "the reader can choose it");
  assert.deepEqual({ ...d({ stored: "0" }) }, { on: false, why: "chosen" });
  assert.deepEqual({ ...d({ stored: "1", siteReduced: true }) }, { on: false, why: "site-motion" });
  assert.deepEqual({ ...d({ stored: "1", inSeason: false }) }, { on: false, why: "season" });
  assert.equal(d({ deviceReduced: true, previewing: true }).on, true, "the preview shows it");
  assert.equal(d({ deviceReduced: true, previewing: true, stored: "0" }).on, false);
});

// ── On a real board ─────────────────────────────────────────

import { loadApp } from "./load_app.mjs";

function boardWith(cells) {
  const app = loadApp();
  const doc = vm.runInContext("document", app);
  const dom = vm.runInContext("dom", app);
  doc.querySelectorAll = (sel) => (sel === ".due-time[data-due-at]" ? cells : []);
  doc.querySelector = () => cells.length ? {} : null;
  const counts = [];
  dom.departuresCount = { set textContent(v) { counts.push(v); }, get textContent() { return counts.at(-1) || ""; } };
  dom.departuresTbody = { querySelectorAll: () => [], insertAdjacentHTML() {} };
  return { app, counts };
}

function fakeCell(dueAt, { festive = false, until = null } = {}) {
  const row = {
    removed: false,
    classList: { contains: (c) => (festive ? c === "festive-row" : c === "departure-row") },
    dataset: festive ? { festiveUntil: until } : { service: "7", operator: "BHBC", dest: "Somewhere", aimed: dueAt },
    remove() { this.removed = true; },
    insertAdjacentHTML() {},
    nextElementSibling: null,
  };
  const cell = { dataset: { dueAt, live: "0" }, textContent: "", closest: () => row, classList: { toggle() {} } };
  return { cell, row };
}

test("the board's ticker keeps the North Pole row until a quarter past midnight, and never counts it", () => {
  const santa = fakeCell("2026-12-25T00:00:00.000Z", { festive: true, until: "2026-12-25T00:15:00.000Z" });
  const bus = fakeCell("2026-12-25T00:40:00.000Z");
  const { app, counts } = boardWith([santa.cell, bus.cell]);
  const removedAt1 = app.ageDepartureBoard(new Date("2026-12-25T00:01:00Z"));
  assert.equal(santa.row.removed, false, "gone 30 seconds after midnight, not at 00:15");
  assert.equal(removedAt1, 0);
  assert.deepEqual(counts, [], "the count is not touched for it");
  app.ageDepartureBoard(new Date("2026-12-25T00:15:00Z"));
  assert.equal(santa.row.removed, true);
  assert.equal(bus.row.removed, false);
  assert.deepEqual(counts, [], "taking it away changes no departure count");
});

test("an empty board at midnight still shows the North Pole row", () => {
  const app = loadApp();
  app.location.search = "?festive=preview";
  app.setInterval = () => 0;          // no real timers left running after the test
  app.requestAnimationFrame = () => 0;
  vm.runInContext(readFileSync(join(ROOT, "festive.js"), "utf8"), app);
  const dom = vm.runInContext("dom", app);
  let html = "";
  dom.departuresTbody = { set innerHTML(v) { html = v; }, get innerHTML() { return html; }, querySelectorAll: () => [] };
  app.renderDepartures({ stop_name: "High Street", departures: [], services_here: [] });
  assert.match(html, /North Pole/);
  assert.match(html, /No services from this stop/);
});

test("the snow switch keeps its setting when the browser blocks storage", () => {
  const noop = () => {};
  const handlers = {};
  const box = { checked: true, disabled: false, addEventListener: (t, f) => { handlers[t] = f; } };
  const group = { hidden: true };
  const els = { "festive-snow": box, "festive-group": group };
  const blocked = { getItem() { throw new Error("blocked"); }, setItem() { throw new Error("blocked"); }, removeItem() { throw new Error("blocked"); } };
  const sandbox = {
    window: { addEventListener: noop, matchMedia: () => ({ matches: false }) },
    document: { readyState: "complete", hidden: false, getElementById: (id) => els[id] || null, addEventListener: noop, createElement: () => ({ setAttribute: noop }) },
    location: { search: "?festive=preview" },
    localStorage: blocked,
    URLSearchParams, Intl, Date, Math, Number, String,
    setTimeout: (f) => f(), setInterval: noop, requestAnimationFrame: noop, cancelAnimationFrame: noop, performance: { now: () => 0 },
    matchMedia: () => ({ matches: false }),
  };
  vm.createContext(sandbox);
  vm.runInContext(readFileSync(join(ROOT, "festive.js"), "utf8"), sandbox);
  assert.equal(box.checked, true);
  box.checked = false;
  handlers.change();
  assert.equal(box.checked, false, "unchecking it must not snap back on");
});
