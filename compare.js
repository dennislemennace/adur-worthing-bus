/* compare.html: up to six wards or districts side by side, from
 * data/comparisons.json (scripts/build_comparisons.py). Asked for on 16 and
 * 17 December 2026 ("regional statistical comparison tool"); a standalone
 * page so a forum post or a reporter can link straight to a comparison.
 *
 * Every figure names what it divides by what; the bars start at zero and
 * carry their numbers, so nothing rests on colour or length alone; the week
 * and the census are stated, and which way each known bias runs
 *. Plain script, no build step. */
"use strict";

const COMPARE_MAX = 6;
const COMPARE_KEYS = "abcdef";

function cEsc(value) {
  return String(value ?? "").replace(/[&<>"']/g, c =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function cNum(v, decimals = 0) {
  return Number(v).toLocaleString("en-GB", { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
}

function cDate(iso) {
  if (!iso) return "";
  const d = new Date(`${iso}T12:00:00Z`);
  return isNaN(d) ? String(iso) : d.toLocaleDateString("en-GB",
    { day: "numeric", month: "long", year: "numeric", timeZone: "Europe/London" });
}

/** The areas a link names, in order: known ids only, each once, at most six.
 *  Anything else is dropped and reported, never shown as an empty column. */
function compareSelection(search, areas) {
  const known = new Set((areas || []).map(a => a.id));
  const params = new URLSearchParams(search || "");
  const ids = [], dropped = [];
  for (const key of COMPARE_KEYS) {
    const v = params.get(key);
    if (v == null || v === "") continue;
    if (known.has(v) && !ids.includes(v) && ids.length < COMPARE_MAX) ids.push(v);
    else if (!known.has(v)) dropped.push(v);
  }
  return { ids, dropped };
}

/** The query string that names these areas, for the address and the link. */
function compareSearch(ids) {
  return ids.length ? "?" + ids.slice(0, COMPARE_MAX).map((id, i) =>
    `${COMPARE_KEYS[i]}=${encodeURIComponent(id)}`).join("&") : "";
}

function compareValueText(m, v) {
  if (v == null) return "None";
  if (m.kind === "time") return String(v);
  if (m.kind === "percent") return `${cNum(v, m.decimals || 0)}%`;
  return cNum(v, m.decimals || 0);
}

/** Where a figure sits among every area of the same level, highest first.
 *  "Highest", not "best": for residents per stop, high is not good. */
function compareRank(areas, area, m) {
  const v = area.values[m.id];
  // England and the like are yardsticks, not competitors: no rank.
  if (v == null || m.kind === "time" || area.level === "comparator") return null;
  const peers = areas.filter(a => a.level === area.level && a.values[m.id] != null);
  return { rank: peers.filter(a => a.values[m.id] > v).length + 1, of: peers.length };
}

function ordinal(n) {
  const s = ["th", "st", "nd", "rd"], v = n % 100;
  return n + (s[(v - 20) % 10] || s[v] || s[0]);
}

function compareAreaTitle(a) {
  if (a.level === "district") return `${a.name}: all ${a.wards} wards`;
  if (a.level === "council") return `${a.name}: the whole council area (DfT)`;
  if (a.level === "comparator") return `${a.name}: for comparison (DfT)`;
  return `${a.name}, ${a.district}`;
}

const LEVEL_WORD = { ward: "ward", district: "district", council: "council", comparator: "comparator" };

/** Whether a figure is measured for an area's level: ward figures come from
 *  the timetable, council figures from DfT's statistics. */
function measuredFor(m, a) {
  return !m.levels || m.levels.includes(a.level);
}

/** The figures worth a row: those measured for at least one area chosen. */
function compareMeasures(doc, chosen) {
  return doc.measures.filter(m => chosen.some(a => measuredFor(m, a)));
}

/** One measure as bars. Zero-based: a bar's length is its value over the
 *  largest shown, and the number is printed beside it. */
function compareBarsHtml(m, chosen) {
  const values = chosen.map(a => a.values[m.id]).filter(v => v != null);
  const max = Math.max(0, ...values);
  return `<figure class="bars">
    <figcaption>${cEsc(m.label)} <span class="unit">(${cEsc(m.unit)})</span></figcaption>
    ${chosen.map(a => {
      const v = a.values[m.id];
      const pct = v == null || !(max > 0) ? 0 : (v / max) * 100;
      return `<div class="bar-row"><span class="bar-name">${cEsc(a.name)}</span>
        <span class="bar-track" aria-hidden="true"><span class="bar" style="width:${pct.toFixed(1)}%"></span></span>
        <span class="bar-value">${cEsc(compareValueText(m, v))}</span></div>`;
    }).join("")}
  </figure>`;
}

function compareTableHtml(doc, chosen) {
  const where = a => a.level === "district" ? `all ${a.wards} wards`
    : a.level === "council" ? "whole council area" : a.level === "comparator" ? "for comparison" : a.district;
  const head = chosen.map(a => `<th scope="col">${cEsc(a.name)}<span class="sub">${cEsc(where(a))}</span></th>`).join("");
  const rows = compareMeasures(doc, chosen).map(m => `<tr><th scope="row">${cEsc(m.label)}<span class="sub">${cEsc(m.unit)}</span></th>${
    chosen.map(a => {
      if (!measuredFor(m, a)) return `<td>–<span class="sub">${cEsc(`not measured for a ${LEVEL_WORD[a.level] || a.level}`)}</span></td>`;
      const r = compareRank(doc.areas, a, m);
      return `<td>${cEsc(compareValueText(m, a.values[m.id]))}${r ? `<span class="sub">${cEsc(
        `${ordinal(r.rank)} highest of ${r.of} ${LEVEL_WORD[a.level]}s`)}</span>` : ""}</td>`;
    }).join("")}</tr>`).join("");
  const councils = chosen.some(a => a.level === "council" || a.level === "comparator");
  const wards = chosen.some(a => a.level === "ward" || a.level === "district");
  // The week measured, not when it was worked out; and the DfT release with
  // the day it was read.
  const week = (doc.measured_week && doc.measured_week.monday) || doc.as_of;
  const when = [wards ? `Buses in the week of ${cDate(week)}; people at Census 2021` : "",
    councils && doc.data_version.dft ? doc.data_version.dft : ""].filter(Boolean).join(". ");
  // The caption is said by a screen reader and shown above the box: inside a
  // table wider than a phone it was cut off at the edge.
  return `<p class="table-note" aria-hidden="true">${cEsc(when)}</p>
    <div class="table-wrap" role="region" aria-label="The figures, area by area" tabindex="0">
    <table><caption class="vh">${cEsc(when)}</caption>
      <thead><tr><td></td>${head}</tr></thead><tbody>${rows}</tbody></table></div>`;
}

function compareMethodHtml(doc) {
  return `<details class="method"><summary>How each figure is made</summary><dl>${doc.measures.map(m =>
    `<dt>${cEsc(m.label)}</dt><dd>${m.numerator ? `Counts ${cEsc(m.numerator)}${m.denominator
      ? `, divided by ${cEsc(m.denominator)}` : ""}. ` : ""}${cEsc(m.method)}</dd>`).join("")}</dl></details>
    <h2>What could make these wrong</h2>
    <ul class="caveats">${doc.caveats.map(c => `<li>${cEsc(c.text)} <span class="lean">Which way it leans:
      ${cEsc(c.direction)}.</span></li>`).join("")}</ul>
    <p class="source">Data: ${cEsc(doc.data_version.timetable)}; ${cEsc(doc.data_version.census)}${
      doc.data_version.dft ? `; ${cEsc(doc.data_version.dft)}` : ""}. Worked out on
      ${cEsc(cDate(doc.generated_on))} by <a href="https://github.com/dennislemennace/adur-worthing-bus/blob/main/scripts/build_comparisons.py">scripts/build_comparisons.py</a>
      from the published timetable and the census. The figures themselves:
      <a href="data/comparisons.json">data/comparisons.json</a>.</p>`;
}

function comparePickerHtml(doc, ids) {
  const free = doc.areas.filter(a => !ids.includes(a.id));
  const districts = free.filter(a => a.level === "district");
  const councils = free.filter(a => a.level === "council");
  const comparators = free.filter(a => a.level === "comparator");
  const byDistrict = {};
  for (const a of free.filter(x => x.level === "ward")) (byDistrict[a.district] = byDistrict[a.district] || []).push(a);
  const opt = a => `<option value="${cEsc(a.id)}">${cEsc(a.name)}</option>`;
  const full = ids.length >= COMPARE_MAX;
  return `<form class="picker" id="compare-add">
    <label for="compare-pick">Add an area${full ? ` (up to ${COMPARE_MAX}: remove one first)` : ""}</label>
    <div class="picker-row">
      <select id="compare-pick"${full ? " disabled" : ""}>
        ${councils.length ? `<optgroup label="Councils: DfT bus statistics">${councils.map(opt).join("")}</optgroup>` : ""}
        ${comparators.length ? `<optgroup label="For comparison: DfT">${comparators.map(opt).join("")}</optgroup>` : ""}
        ${districts.length ? `<optgroup label="Districts and boroughs: all their wards">${districts.map(opt).join("")}</optgroup>` : ""}
        ${Object.keys(byDistrict).sort().map(d => `<optgroup label="${cEsc(`${d} wards`)}">${byDistrict[d].map(opt).join("")}</optgroup>`).join("")}
      </select>
      <button type="submit"${full ? " disabled" : ""}>Add</button>
    </div>
  </form>`;
}

/** Comparisons worth a single tap, offered while nothing is chosen. */
function compareSuggestions(doc) {
  const has = id => doc.areas.some(a => a.id === id);
  return [
    ["district-adur", "district-brighton-and-hove", "Adur and Brighton & Hove"],
    ["district-worthing", "district-brighton-and-hove", "Worthing and Brighton & Hove"],
    ["district-adur", "district-worthing", "Adur and Worthing"],
    ["council-west-sussex", "council-east-sussex", "comparator-england-outside-london", "West Sussex, East Sussex and England outside London"],
  ].filter(s => s.slice(0, -1).every(has));
}

function compareBodyHtml(doc, ids, dropped) {
  const chosen = ids.map(id => doc.areas.find(a => a.id === id)).filter(Boolean);
  const note = dropped.length ? `<p class="note" role="status">${dropped.length === 1 ? "One area" : `${dropped.length} areas`}
    in the link ${dropped.length === 1 ? "is" : "are"} not in these figures, so ${dropped.length === 1 ? "it was" : "they were"} left out.</p>` : "";
  const list = chosen.length ? `<ul class="chosen">${chosen.map(a => `<li><span>${cEsc(compareAreaTitle(a))}${a.level === "ward"
    ? ` · <a href="./#view=i&amp;ward=${encodeURIComponent(a.id)}">on the map</a>` : ""}</span>
      <button type="button" class="remove" data-remove="${cEsc(a.id)}" aria-label="${cEsc(`Remove ${a.name}`)}">Remove</button></li>`).join("")}</ul>` : "";
  const suggest = chosen.length ? "" : `<p>Or start with one of these:</p><div class="suggest">${compareSuggestions(doc).map(s =>
    `<button type="button" data-suggest="${cEsc(s.slice(0, -1).join(","))}">${cEsc(s[s.length - 1])}</button>`).join("")}</div>`;
  const share = chosen.length >= 2 ? `<div class="share"><button type="button" id="compare-share">Share this comparison</button>
    <span id="compare-status" role="status"></span></div>` : "";
  const figures = chosen.length >= 2 ? `${compareTableHtml(doc, chosen)}
    ${chartsHtml(doc, chosen)}` :
    chosen.length === 1 ? `<p class="note">Add at least one more area to compare.</p>` : "";
  return `${note}${list}${comparePickerHtml(doc, ids)}${suggest}${share}${figures}${compareMethodHtml(doc)}`;
}

/** Bars for each figure two or more chosen areas have: one bar alone is not
 *  a comparison. Each chart shows only the areas the figure is measured for. */
function chartsHtml(doc, chosen) {
  const charts = compareMeasures(doc, chosen).filter(m => m.chart).map(m => {
    const have = chosen.filter(a => measuredFor(m, a) && a.values[m.id] != null);
    return have.length >= 2 ? compareBarsHtml(m, have) : "";
  }).filter(Boolean);
  return charts.length ? `<h2>Side by side</h2>${charts.join("")}` : "";
}

async function compareShare(status) {
  const url = location.href;
  const phone = typeof matchMedia === "function" && matchMedia("(pointer: coarse)").matches;
  if (phone && navigator.share) {
    try { await navigator.share({ title: document.title, url }); return; }
    catch (err) { if (err && err.name === "AbortError") return; }
  }
  try { await navigator.clipboard.writeText(url); status.textContent = "Link copied."; }
  catch {
    status.innerHTML = `<label>Copy this link: <input type="text" readonly value="${cEsc(url)}"></label>`;
    status.querySelector("input")?.select();
  }
}

async function compareInit() {
  const main = document.getElementById("compare");
  let doc;
  try {
    const res = await fetch("data/comparisons.json");
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    doc = await res.json();
  } catch {
    main.innerHTML = "<p>The figures could not be loaded. Try again in a moment.</p>";
    return;
  }
  let { ids, dropped } = compareSelection(location.search, doc.areas);
  const render = (focus) => {
    try { history.replaceState(null, "", location.pathname + compareSearch(ids)); } catch { /* sandboxed */ }
    main.innerHTML = compareBodyHtml(doc, ids, dropped);
    main.querySelector("#compare-add")?.addEventListener("submit", (e) => {
      e.preventDefault();
      const v = main.querySelector("#compare-pick").value;
      if (v && !ids.includes(v) && ids.length < COMPARE_MAX) { ids = [...ids, v]; dropped = []; render("#compare-pick"); }
    });
    main.querySelectorAll("[data-remove]").forEach(b => b.addEventListener("click", () => {
      ids = ids.filter(id => id !== b.dataset.remove); dropped = []; render("#compare-pick");
    }));
    main.querySelectorAll("[data-suggest]").forEach(b => b.addEventListener("click", () => {
      ids = b.dataset.suggest.split(","); dropped = []; render("#compare-share");
    }));
    main.querySelector("#compare-share")?.addEventListener("click", () => compareShare(main.querySelector("#compare-status")));
    if (focus) main.querySelector(focus)?.focus();
  };
  render();
}

if (typeof document !== "undefined" && document.getElementById("compare")) compareInit();
