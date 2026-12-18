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
