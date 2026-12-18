/**
 * compare.html's script (17 December 2026): which areas a link names, bars
 * that start at zero and carry their numbers, a rank that says "highest"
 * rather than "best", every figure's unit on the page, and names escaped.
 *
 * Run with:  node --test "tests/*.mjs"
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import vm from "node:vm";
import { ROOT } from "./load_app.mjs";

const SRC = process.env.COMPARE_JS || join(ROOT, "compare.js");
const context = vm.createContext({ console, URLSearchParams });
vm.runInContext(readFileSync(SRC, "utf8"), context);
const fn = name => vm.runInContext(name, context);
const DOC = JSON.parse(readFileSync(join(ROOT, "data/comparisons.json"), "utf8"));
const NUM = { id: "x", label: "Buses per stop", unit: "departures per stop", kind: "number", decimals: 1 };
const area = (id, v, extra = {}) => ({ id, name: id, level: "ward", district: "D", wards: 1, values: { x: v }, ...extra });

test("a link's areas: known ones only, each once, in order, at most six", () => {
  const areas = "abcdefgh".split("").map(c => area(`W${c}`, 1));
  const sel = fn("compareSelection");
  const r = sel("?a=Wb&b=nope&c=Wa&d=Wb&e=Wc&f=Wd", areas);
  assert.deepEqual([...r.ids], ["Wb", "Wa", "Wc", "Wd"]);
  assert.deepEqual([...r.dropped], ["nope"]);
  assert.deepEqual([...sel("?g=Wa", areas).ids], [], "only a to f name areas");
  assert.deepEqual([...sel("", areas).ids], []);
  assert.equal(fn("compareSearch")(["Wa", "district-adur"]), "?a=Wa&b=district-adur");
  assert.equal(fn("compareSearch")([]), "");
});

test("bars start at zero: the largest fills its track, half the largest fills half, nought is empty", () => {
  // No nought among them: a bar measured from the smallest value would draw
  // 20 as empty and 30 as half, and only a zero-based bar gives 50 and 75.
  const widths = (areas) => [...fn("compareBarsHtml")(NUM, areas).matchAll(/width:([\d.]+)%/g)].map(m => Number(m[1]));
  assert.deepEqual(widths([area("A", 40), area("B", 20), area("C", 30)]), [100, 50, 75]);
  assert.deepEqual(widths([area("A", 40), area("C", 0)]), [100, 0]);
  assert.deepEqual(widths([area("A", 0), area("C", 0)]), [0, 0], "all nought draws no bars, not a division by zero");
  const html = fn("compareBarsHtml")(NUM, [area("A", 40), area("B", 20)]);
  for (const v of ["40.0", "20.0"]) assert.match(html, new RegExp(`>${v}<`), `the number ${v} is printed`);
  assert.match(html, /departures per stop/, "the unit is on the chart");
});

test("a rank says how many are higher, ties share a place, and a time has none", () => {
  const areas = [area("A", 30), area("B", 50), area("C", 30), area("D", null)];
  const rank = fn("compareRank");
  assert.deepEqual({ ...rank(areas, areas[1], NUM) }, { rank: 1, of: 3 });
  assert.deepEqual({ ...rank(areas, areas[0], NUM) }, { rank: 2, of: 3 });
  assert.deepEqual({ ...rank(areas, areas[2], NUM) }, { rank: 2, of: 3 });
  assert.equal(rank(areas, areas[3], NUM), null);
  assert.equal(rank(areas, areas[0], { ...NUM, kind: "time" }), null);
  assert.deepEqual([1, 2, 3, 4, 11, 12, 13, 21, 22, 43].map(n => fn("ordinal")(n)),
    ["1st", "2nd", "3rd", "4th", "11th", "12th", "13th", "21st", "22nd", "43rd"]);
});

test("the table names every figure's unit, ranks as 'highest', marks partial areas, and escapes names", () => {
  const chosen = DOC.areas.filter(a => a.level === "district").slice(0, 2);
  chosen[0] = { ...chosen[0], name: "<img src=x onerror=alert(1)>" };
  const html = fn("compareTableHtml")(DOC, chosen);
  assert.doesNotMatch(html, /<img src=x/);
  for (const m of DOC.measures.filter(x => !x.levels || x.levels.includes("district"))) {
    assert.ok(html.includes(fn("cEsc")(m.unit)), `the unit of ${m.id} is shown`);
  }
  assert.match(html, /highest of \d+ districts/);
  assert.doesNotMatch(html, /best|worst/i, "a rank is a position, not a verdict");
  // A district is all of its wards now (17 December 2026), never "the wards covered".
  assert.match(html, new RegExp(`all ${chosen[1].wards} wards`));
  assert.doesNotMatch(html, /covered|partly outside/);
  assert.doesNotMatch(html, /NaN|undefined/);
});

test("every charted figure in the published file draws for two areas", () => {
  const chosen = DOC.areas.filter(a => a.level === "district").slice(0, 2);
  for (const m of DOC.measures.filter(x => x.chart)) {
    const html = fn("compareBarsHtml")(m, chosen);
    assert.doesNotMatch(html, /NaN|undefined|Infinity/, m.id);
  }
  const body = fn("compareBodyHtml")(DOC, chosen.map(a => a.id), ["E05999999"]);
  assert.match(body, /One area\s+in the link is not in these figures/);
  assert.match(body, /Which way it leans/);
  assert.match(body, /Share this comparison/);
});

test("councils and wards side by side: each row only where it is measured, comparators unranked", () => {
  const pick = ids => ids.map(id => DOC.areas.find(a => a.id === id));
  const ward = DOC.areas.find(a => a.level === "ward");
  const chosen = pick(["council-west-sussex", "comparator-england-outside-london"]).concat([ward]);
  assert.ok(chosen.every(Boolean), "the published file has the councils and comparators");
  const html = fn("compareTableHtml")(DOC, chosen);
  assert.match(html, /Bus journeys per resident a year/);
  assert.match(html, /Buses per stop, weekday/);
  assert.match(html, /not measured for a ward/);
  assert.match(html, /not measured for a council/);
  assert.match(html, /highest of 3 councils/);
  assert.doesNotMatch(html, /of \d+ comparators/, "England is a yardstick, not a competitor");
  const rank = fn("compareRank");
  const england = DOC.areas.find(a => a.id === "comparator-england");
  assert.equal(rank(DOC.areas, england, DOC.measures.find(m => m.id === "journeys_per_head")), null);
  // Councils alone: no ward rows at all.
  const councils = fn("compareTableHtml")(DOC, pick(["council-west-sussex", "council-east-sussex"]));
  assert.doesNotMatch(councils, /Buses per stop/);
  // A chart only where two or more chosen areas have the figure.
  const body = fn("compareBodyHtml")(DOC, ["council-west-sussex", ward.id], []);
  assert.doesNotMatch(body, /<figure class="bars">/, "one value per chart is not a comparison");
});

test("council figures say which DfT release and when it was read, and every caveat says which way it leans", () => {
  const pick = ids => ids.map(id => DOC.areas.find(a => a.id === id));
  const html = fn("compareTableHtml")(DOC, pick(["council-west-sussex", "council-east-sussex"]));
  assert.match(html, /read \d{1,2} [A-Z][a-z]+ \d{4}|read \d{4}-\d{2}-\d{2}/, "the DfT read date was cut off");
  const method = fn("compareMethodHtml")(DOC);
  assert.match(method, /DfT bus statistics/, "the council figures' source is not credited");
  assert.ok(DOC.caveats.every(c => !/^see the text$/i.test(c.direction)), "a caveat leaving its lean to the reader");
  assert.ok(DOC.measured_week && DOC.measured_week.monday, "the week measured, apart from when it was worked out");
});
