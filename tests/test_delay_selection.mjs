// app.js delayResolve on the same cases as tests/test_delay_selection.py: the
// map and the offline audit choose the same figure for every stretch and slot.
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import { loadApp } from "./load_app.mjs";

const app = loadApp();
const resolve = vm.runInContext("delayResolve", app);
const cases = JSON.parse(fs.readFileSync(new URL("./fixtures/delay_selection_cases.json", import.meta.url)));

for (const c of cases.cases) {
  test(`app.js: ${c.name}`, () => {
    const slot = c.slot.resolution === "hour"
      ? { dayType: c.slot.day_type, resolution: "hour", hour: c.slot.hour }
      : { dayType: c.slot.day_type, resolution: "period", period: c.slot.period };
    const got = resolve(cases.docs[c.doc], c.stretch, slot);
    assert.equal(got.kind, c.kind);
    assert.equal(got.cell ? got.cell.id : null, c.cell);
    assert.equal(got.context ? got.context.id : null, c.context);
  });
}

test("app.js: the CSV keeps the requested period apart from the whole-day evidence shown", () => {
  const csv = vm.runInContext("delayCsv", app);
  const stretch = { id: "c2", direction: "westbound", from_atco: "A", from_name: "From", to_atco: "B", to_name: "To" };
  const slot = { dayType: "weekday", resolution: "period", period: "08-10" };
  const text = csv([{ stretch, band: "green", kind: "context",
    cell: { journeys: 19, distinct_days: 6, median_gained_secs: 40 },
    context: { journeys: 120, distinct_days: 20, median_gained_secs: 30, first_day: "2026-08-01", last_day: "2026-09-22" } }],
  { service: "700", operator: "SCSO" }, slot);
  const [header, row] = text.trim().split("\n").map(l => l.split(",").map(v => v.replace(/^"|"$/g, "")));
  const at = name => row[header.indexOf(name)];
  assert.equal(at("time"), "08-10");
  assert.equal(at("evidence"), "context");
  assert.equal(at("evidence_period"), "all hours");
  assert.equal(at("journeys"), "120");
  assert.equal(at("first_day"), "2026-08-01");
});
