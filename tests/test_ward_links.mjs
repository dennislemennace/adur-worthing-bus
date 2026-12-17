/** Ward cards and stops that can be shared: a ward's card, and the ward it
 *  is compared with, live in the address; a stop's link is the stop alone;
 *  and a card gives its figures per resident as well as per stop, naming
 *  what is divided by what (asked for 17 December 2026, for the forum posts). */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import vm from "node:vm";
import { loadApp, ROOT } from "./load_app.mjs";

const app = loadApp();
const state = vm.runInContext("state", app);
const DOC = JSON.parse(readFileSync(join(ROOT, "data/localities.json"), "utf8"));
const CENSUS = JSON.parse(readFileSync(join(ROOT, "data/ward_census.json"), "utf8"));
const [A, B] = DOC.wards;

function inRouteView(over = {}) {
  Object.assign(state, { viewMode: "improvements", serviceMode: "day", tourDemo: null,
    selectedProposalId: null, areasOn: true, areaSelected: A.code, areaCompare: null, ...over });
}

test("an open ward card is in the address, with the ward it is compared with", () => {
  inRouteView({ areaCompare: B.code });
  assert.equal(app.buildUrlHash(), `#view=i&ward=${A.code}&vs=${B.code}`);
  inRouteView();
  assert.equal(app.buildUrlHash(), `#view=i&ward=${A.code}`);
});

test("no ward in the address once Areas is closed, or outside Route view", () => {
  inRouteView({ areasOn: false });
  assert.equal(app.buildUrlHash(), "#view=i");
  inRouteView({ viewMode: "tickets" });
  assert.equal(app.buildUrlHash(), "#view=t");
});

test("a ward compared with itself is not a comparison", () => {
  inRouteView({ areaCompare: A.code });
  assert.equal(app.buildUrlHash(), `#view=i&ward=${A.code}`);
});

test("only a ward code is taken from an address", () => {
  assert.equal(app.wardCodeFromAddress(A.code), A.code);
  for (const bad of ["", "E0500756", "E05007562x", "<b>", "javascript:alert(1)", null, undefined]) {
    assert.equal(app.wardCodeFromAddress(bad), null, String(bad));
  }
});

test("buses at a ward's stops per 1,000 residents, and residents per stop, from Census 2021", () => {
  const c = CENSUS.wards[A.code];
  const r = app.areaPerResident(A, CENSUS);
  assert.equal(r.residents, c.residents);
  assert.equal(r.per1000.monday, Math.round(A.days.monday.departures * 10000 / c.residents) / 10);
  assert.equal(r.per1000.sunday, Math.round(A.days.sunday.departures * 10000 / c.residents) / 10);
  assert.equal(r.residentsPerStop, Math.round(c.residents / A.stops));
  assert.equal(app.areaPerResident(A, null), null, "no census, no figure");
  assert.equal(app.areaPerResident({ ...A, code: "E05999999" }, CENSUS), null, "a ward the census lacks");
  assert.equal(app.areaPerResident(A, { wards: { [A.code]: { ...c, residents: 0 } } }), null, "no residents, no ratio");
});

test("the card gives the per-resident figures, names the denominator, and offers its link", () => {
  state.wardCensus = CENSUS;
  const html = app.areaCardHtml(A, DOC);
  assert.match(html, /per 1,000 residents/);
  assert.match(html, /Residents per stop/);
  assert.match(html, /Census 2021/);
  assert.match(html, /counts once at each stop/, "a bus calling at several stops is counted at each: say so");
  assert.match(html, /data-area-share/);
  state.wardCensus = null;
  const without = app.areaCardHtml(A, DOC);
  assert.doesNotMatch(without, /per 1,000 residents/, "no census, no per-resident table");
  assert.match(without, /data-area-share/, "the link does not wait for the census");
});

test("the two-ward table adds the per-resident rows and links to the full comparison", () => {
  state.wardCensus = CENSUS;
  const cmp = app.areaCompareHtml(A, B);
  assert.match(cmp, /per 1,000 residents/);
  assert.match(cmp, /Residents per stop/);
  assert.match(cmp, new RegExp(`href="compare\\.html\\?a=${A.code}&amp;b=${B.code}"`));
  state.wardCensus = null;
});

test("a stop's link is the stop alone, encoded", () => {
  assert.equal(app.stopShareHash("4400AD0203"), "#stop=4400AD0203");
  assert.equal(app.stopShareHash("a b&c"), "#stop=a%20b%26c");
});
