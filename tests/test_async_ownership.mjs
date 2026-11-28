/**
 * Tests for who owns the panel when a slow response finally arrives.
 *
 * Reproduced in production during the pre-release audit: open a bus stop,
 * then a rail station while the bus board is still loading. The bus response
 * lands 19 seconds later and paints bus departures underneath the heading
 * "Worthing / CRS: WRH". At that moment `selectedStop` is null and
 * `selectedRailStation` is Worthing — the data on screen belongs to neither.
 *
 * The panel is one place, and two different loaders write to it. These tests
 * pin the rule that a response may only render if it is still the most recent
 * request for the slot it is writing into.
 *
 * Run with:  node --test "tests/*.mjs"
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import vm from "node:vm";
import { loadApp } from "./load_app.mjs";

/** A fresh app with `apiFetch` under our control.
 *
 *  Returns `release(url, value)` so a test can decide the order responses
 *  come back in, which is the whole subject here. */
function appWithControlledFetch() {
  const app = loadApp();
  const state = vm.runInContext("state", app);
  const pending = new Map();

  app.apiFetch = (url) => new Promise((resolve, reject) => {
    pending.set(url, { resolve, reject });
  });

  const findPending = (fragment) => {
    for (const [url, ctl] of pending) if (url.includes(fragment)) return { url, ctl };
    throw new Error(`no in-flight request matching ${fragment}; `
                    + `have: ${[...pending.keys()].join(", ") || "(none)"}`);
  };

  return {
    app, state,
    pendingCount: () => pending.size,
    resolve(fragment, value) {
      const { url, ctl } = findPending(fragment);
      pending.delete(url);
      ctl.resolve(value);
      return new Promise(r => setTimeout(r, 0));   // let continuations run
    },
    resolveExact(url, value) {
      const ctl = pending.get(url);
      if (!ctl) throw new Error(`no in-flight request ${url}; have: ${[...pending.keys()].join(", ")}`);
      pending.delete(url);
      ctl.resolve(value);
      return new Promise(r => setTimeout(r, 0));
    },
    reject(fragment, err) {
      const { url, ctl } = findPending(fragment);
      pending.delete(url);
      ctl.reject(err);
      return new Promise(r => setTimeout(r, 0));
    },
  };
}

const BUS_BOARD = { stop_name: "Marine Parade", departures: [{ service: "700" }] };

// ── The panel belongs to one selection at a time ────────────

test("a late bus board does not paint over a rail station", async () => {
  const h = appWithControlledFetch();
  let rendered = 0;
  h.app.renderDepartures = () => { rendered += 1; };
  h.app.renderRailBoard = () => {};

  h.state.viewMode = "live";
  h.state.selectedStop = { atcoCode: "A", stopName: "Marine Parade" };
  const busLoad = h.app.fetchDepartures("A");

  // The reader gives up and opens a rail station instead.
  h.state.selectedStop = null;
  h.state.selectedRailStation = { crs: "WRH", name: "Worthing" };

  await h.resolve("/api/departures", BUS_BOARD);
  await busLoad;

  assert.equal(rendered, 0,
    "bus departures were rendered while a rail station was selected");
});

test("a late board for the previous stop does not replace the current one", async () => {
  const h = appWithControlledFetch();
  const painted = [];
  h.app.renderDepartures = (d) => { painted.push(d.stop_name); };

  h.state.viewMode = "live";
  h.state.selectedStop = { atcoCode: "A", stopName: "A" };
  const first = h.app.fetchDepartures("A");

  h.state.selectedStop = { atcoCode: "B", stopName: "B" };
  const second = h.app.fetchDepartures("B");

  // B answers first, then A — the order the audit reproduced.
  await h.resolve("stopId=B", { stop_name: "B", departures: [] });
  await h.resolve("stopId=A", { stop_name: "A", departures: [] });
  await Promise.all([first, second]);

  assert.deepEqual(painted, ["B"],
    `the panel ended up showing ${painted[painted.length - 1]} while B was selected`);
});

test("an error from a superseded request does not replace a good board", async () => {
  const h = appWithControlledFetch();
  const states = [];
  h.app.renderDepartures = () => { states.push("ok"); };
  h.app.showPanelState = (k) => { if (k === "error") states.push("error"); };

  h.state.viewMode = "live";
  h.state.selectedStop = { atcoCode: "A", stopName: "A" };
  const first = h.app.fetchDepartures("A");
  h.state.selectedStop = { atcoCode: "B", stopName: "B" };
  const second = h.app.fetchDepartures("B");

  await h.resolve("stopId=B", { stop_name: "B", departures: [] });
  await h.reject("stopId=A", new Error("network"));
  await Promise.all([first, second]);

  assert.ok(!states.includes("error"),
    "an obsolete request's failure put the panel into an error state");
});

// ── Leaving a section during its first load ─────────────────

test("a journey result does not appear after the reader has left the view", async () => {
  const h = appWithControlledFetch();
  let rendered = 0;
  h.app.renderJourneyResult = () => { rendered += 1; };
  h.app.loadTicketZones = async () => [];
  h.app.clearJourneyLayers = () => {};
  h.app.setJourneyStatus = () => {};
  h.app.atcoFromPickerValue = (v) => v;

  h.state.viewMode = "tickets";
  const dom = vm.runInContext("dom", h.app);
  dom.jcFrom = { value: "A" };
  dom.jcTo   = { value: "B" };
  dom.jcResult = { innerHTML: "" };

  const check = h.app.checkJourney();
  // Let the request actually go out before the reader moves on, so this
  // exercises the late-response window rather than the earlier guard that
  // stops the request being made at all.
  await new Promise(r => setTimeout(r, 0));
  h.state.viewMode = "network";          // reader moves to Network Objectives

  await h.resolve("/api/journey", { from: {}, to: {}, options: [] });
  await check;

  assert.equal(rendered, 0,
    "a journey result was rendered into a view the reader had left");
});


test("a journey the reader has already left is not even requested", async () => {
  // The cheaper half of the same rule: if the view changes while the ticket
  // zones are still loading, there is no reason to ask the API at all.
  // Asserted separately so the test above cannot be passing for this reason.
  const h = appWithControlledFetch();
  let releaseZones;
  h.app.loadTicketZones = () => new Promise(r => { releaseZones = r; });
  h.app.clearJourneyLayers = () => {};
  h.app.setJourneyStatus = () => {};
  h.app.atcoFromPickerValue = (v) => v;
  h.app.renderJourneyResult = () => { throw new Error("should not render"); };

  h.state.viewMode = "tickets";
  const dom = vm.runInContext("dom", h.app);
  dom.jcFrom = { value: "A" };
  dom.jcTo   = { value: "B" };
  dom.jcResult = { innerHTML: "" };

  const check = h.app.checkJourney();
  h.state.viewMode = "network";     // reader leaves while zones are loading
  releaseZones([]);
  await check;

  assert.equal(h.pendingCount(), 0,
    "an API request was sent for a view the reader had already left");
});

// ── Leaving a view while its layers are loading ─────────────

test("route layers do not appear on the map of a view the reader has left", async () => {
  // Reproduced by the audit: delay the Route view load, switch to Network
  // Objectives, then release it — and 35 route layers appear over a section
  // that has no map content of its own.
  const h = appWithControlledFetch();
  let shown = 0;
  let releaseLines;
  h.app.loadRouteLines = () => new Promise(r => { releaseLines = r; });
  h.app.loadProposals = async () => [];
  h.app.loadCouncilBoundaries = async () => [];
  h.app.showRouteLines = () => { shown += 1; };
  h.app.reconcileCouncilBoundaries = () => {};
  h.app.reconcileProposalLayers = () => {};
  h.app.hideTicketZones = () => {};
  h.app.clearJourneyLayers = () => {};
  h.app.ensureMapOverlayControls = () => {};
  h.app.setSheetDetent = () => {};
  h.app.isSheetLayout = () => false;
  h.app.stopVehicleRefresh = () => {};
  h.app.hideVehicleMarkers = () => {};
  h.app.hideRailStations = () => {};
  h.app.clearAllSelectedRailServices = () => {};
  h.app.closePanel = () => {};

  // applyViewMode touches the map directly before any await.
  h.state.map = { closePopup() {}, hasLayer: () => false, getContainer: () => ({}) };

  h.state.viewMode = "improvements";
  const applying = h.app.applyViewMode();
  await new Promise(r => setTimeout(r, 0));

  h.state.viewMode = "network";        // reader moves on
  releaseLines([]);
  await applying;

  assert.equal(shown, 0,
    "route lines were added to the map after the reader left Route view");
});

// ── A board that has been open a while ──────────────────────

test("a due-time label is re-derived from the row, not frozen at render", async () => {
  // The audit advanced the clock and the board still read "5 mins". The label
  // has to be recomputable from something the row carries, or it can only
  // ever describe the moment it was drawn.
  const app = loadApp();
  const at = "2026-09-08T12:05:00+01:00";
  const fiveToGo = new Date("2026-09-08T12:00:00+01:00");
  const gone     = new Date("2026-09-08T12:10:00+01:00");

  assert.equal(app.formatDueTime(at, fiveToGo), "5 mins");
  assert.equal(app.formatDueTime(at, gone), "Departed",
    "the same row still read as upcoming after its bus had left");
});

test("a rendered departure row carries the time its label was derived from", () => {
  const app = loadApp();
  const html = app.buildDepartureRow({
    service: "700", destination: "Brighton",
    aimed_departure: "2026-09-08T12:05:00+01:00",
    expected_departure: null, status: "Scheduled", delay_seconds: null,
  });
  assert.match(html, /data-due-at="2026-09-08T12:05:00\+01:00"/,
    "the row has no time to re-derive its label from");
});

// ── A failed load can be tried again ────────────────────────

test("a failed objectives load does not become a permanent empty list", async () => {
  // The catch set `state.objectives = []`, and the guard at the top of the
  // loader is `if (state.objectives) return`. An empty array is truthy, so one
  // transient failure showed "No objectives published yet" for the rest of the
  // page's life — a wrong answer, presented as a fact about the campaign.
  const app = loadApp();
  const state = vm.runInContext("state", app);
  let attempts = 0;
  app.fetch = async () => {
    attempts += 1;
    if (attempts === 1) throw new Error("network");
    return { ok: true, json: async () => ({ objectives: [{ id: "a", title: "A" }] }) };
  };
  app.renderObjectivesList = () => {};
  app.populateObjectiveSelect = () => {};

  await app.loadObjectives();
  assert.equal(state.objectives, null,
    "a failure was recorded as an empty list, which reads as an answer");
  assert.ok(state.objectivesError, "nothing records that the load failed");

  await app.loadObjectives();
  assert.equal(attempts, 2, "the second attempt never happened");
  assert.equal(state.objectives.length, 1);
});

// ── A board that has run out ────────────────────────────────

test("ageing every row out leaves an honest count, not a positive one", () => {
  // The count described the API response, not the table: ten rows under
  // "16 departures · as of 21:07", and advancing the clock removed all ten
  // while the count stayed. An empty table under a positive number reads as
  // a broken board rather than a finished one.
  const app = loadApp();
  const state = vm.runInContext("state", app);
  const dom = vm.runInContext("dom", app);

  let countText = "";
  let bodyHtml = "";
  dom.departuresCount = {
    set textContent(v) { countText = v; }, get textContent() { return countText; },
  };
  dom.departuresTbody = {
    set innerHTML(v) { bodyHtml = v; }, get innerHTML() { return bodyHtml; },
  };

  state.departuresAsOf = new Date("2026-09-10T21:07:00+01:00");
  // How many rows show, not "of 16" (26 October 2026): the route chips say
  // what else there is, and the shorter line fits beside the refresh icon.
  app.updateDepartureCount(10, 16);
  assert.equal(countText, "10 departures · as of 21:07");

  app.updateDepartureCount(0, 16);
  assert.doesNotMatch(countText, /\b16 departures\b/,
    "an emptied board still claimed sixteen departures");
  assert.match(countText, /Nothing further due/);
});

test("a board showing everything it has does not say 'of'", () => {
  const app = loadApp();
  const dom = vm.runInContext("dom", app);
  let countText = "";
  dom.departuresCount = {
    set textContent(v) { countText = v; }, get textContent() { return countText; },
  };
  app.updateDepartureCount(4, 4);
  assert.match(countText, /^4 departures/);
  assert.doesNotMatch(countText, / of /);
});


// ── Whose clock the page shows ──────────────────────────────

test("times are shown in London, not in the visitor's time zone", () => {
  // Every time on this page is a London time: the feeds publish them that way,
  // and a bus leaves Shoreham when it leaves Shoreham. Six formatters used the
  // device's own zone instead, which put two zones in one line — "next bus
  // 21:15 · as of 16:07" for a reader abroad, or on a device with its clock
  // set wrong.
  //
  // This test only bites where the runner is not on London time. That is
  // exactly how the bug survived: it passed on a BST machine and failed in CI,
  // which runs in UTC — and it blocked a timetable rebuild to say so. Run it
  // both ways:  TZ=UTC node --test tests/test_async_ownership.mjs
  const app = loadApp();
  const state = vm.runInContext("state", app);
  const dom = vm.runInContext("dom", app);
  const formatTimeOfDay = vm.runInContext("formatTimeOfDay", app);
  const londonClockSeconds = vm.runInContext("londonClockSeconds", app);

  // 20:07 UTC is 21:07 in Shoreham in September.
  assert.equal(formatTimeOfDay(new Date("2026-09-10T20:07:00Z")), "21:07");
  // And in January there is no shift, so the same wall clock reads through.
  assert.equal(formatTimeOfDay(new Date("2027-01-10T09:30:00Z")), "09:30");
  assert.match(londonClockSeconds(new Date("2026-09-10T20:07:09Z")), /^21:07:09$/);

  let countText = "";
  dom.departuresCount = {
    set textContent(v) { countText = v; }, get textContent() { return countText; },
  };
  state.departuresAsOf = new Date("2026-09-10T20:07:00Z");
  vm.runInContext("updateDepartureCount", app)(10, 16);
  assert.match(countText, /as of 21:07/,
    "the as-of stamp followed the viewer's clock instead of London's");
});

// ── One stop, two choices of route (Codex review, 28 November 2026) ─────

test("an older route-37 board does not replace All, nor become the saved whole board", async () => {
  const h = appWithControlledFetch();
  const painted = [];
  h.app.renderDepartures = (d) => { painted.push(d.tag); };
  h.state.viewMode = "live";
  h.state.selectedStop = { atcoCode: "A", stopName: "A" };

  h.state.boardFilter = "37";
  const refresh = h.app.fetchDepartures("A");          // the refresh button, on the 37
  h.state.boardFilter = null;
  const all = h.app.refreshBoardForFilter();            // then All chosen

  await h.resolveExact("/api/departures?stopId=A", { tag: "all", departures: [] });
  await h.resolve("service=37", { tag: "37", departures: [{ service: "37" }] });
  await Promise.all([refresh, all]);

  assert.deepEqual(painted, ["all"], `the board ended up showing ${painted.at(-1)} under All`);
  assert.equal(h.state.boardAll?.data?.tag, "all", "the 37's board was saved as the whole board");
});

test("a hint asked for at 200 m does not replace the one asked for on the spot", async () => {
  const h = appWithControlledFetch();
  const shown = [];
  h.app.previewEnabled = () => true;
  h.app.patchHtml = (_host, html) => { shown.push(html); };
  h.app.overtakenHtml = (found, _svc, walk) => `walk=${walk}:${found?.service || "none"}`;
  let walk = "200";
  h.app.walkLimit = () => walk;
  const host = { isConnected: true, dataset: {} };

  const wide = h.app.fillOvertaken(host, "T1", "S1", "6");
  walk = "0";
  const near = h.app.fillOvertaken(host, "T1", "S1", "6");

  await h.resolve("walk=0", { overtaken: null });
  await h.resolve("walk=200", { overtaken: { service: "1X" } });
  await Promise.all([wide, near]);

  assert.deepEqual(shown, ["walk=0:none"], `the hint ended up as ${shown.at(-1)}`);
});
