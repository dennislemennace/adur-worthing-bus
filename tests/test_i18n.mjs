// The live view's translations (i18n.js, i18n/*.json; 30 November 2026).
//
// English is written where each message is used; a language file holds only
// its own words for those keys. These pin what keeps that safe: a missing
// message shows English, a translation is text and never markup, every
// {placeholder} a translation uses is one the English has, and a key means
// one message wherever it appears.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync, existsSync } from "node:fs";
import { join } from "node:path";
import vm from "node:vm";
import { ROOT } from "./load_app.mjs";

function loadI18n() {
  const ctx = vm.createContext({ console, Intl, fetch: async () => ({ ok: false, status: 404 }) });
  vm.runInContext(readFileSync(join(ROOT, "i18n.js"), "utf8"), ctx);
  return ctx;
}

const run = (ctx, src) => vm.runInContext(src, ctx);

test("a message missing from a language is shown in English, never as its key", () => {
  const c = loadI18n();
  assert.equal(run(c, `t("board.departed", "Departed {time}", { time: "14:33" })`), "Departed 14:33");
  run(c, `i18n.lang = "pl"; i18n.messages = { "board.departed": "Odjechał {time}" };`);
  assert.equal(run(c, `t("board.departed", "Departed {time}", { time: "14:33" })`), "Odjechał 14:33");
  assert.equal(run(c, `t("board.due", "Due", {})`), "Due", "a missing key went blank");
  run(c, `i18n.messages["board.blank"] = "";`);
  assert.equal(run(c, `t("board.blank", "Scheduled")`), "Scheduled", "an empty translation went blank");
});

test("a translation is text: it and everything put into it are escaped", () => {
  const c = loadI18n();
  run(c, `i18n.lang = "fr"; i18n.messages = { "x": "L'arrêt <b>{name}</b> & {n}" };`);
  assert.equal(run(c, `t("x", "Stop {name}", { name: "<img onerror=1>", n: "\\"q\\"" })`),
    "L&#39;arrêt &lt;b&gt;&lt;img onerror=1&gt;&lt;/b&gt; &amp; &quot;q&quot;");
  assert.equal(run(c, `tText("x", "Stop {name}", { name: "A & B", n: 2 })`), "L'arrêt <b>A & B</b> & 2",
    "tText is for textContent, which escapes by itself");
  assert.equal(run(c, `t("y", "Stop {missing}", {})`), "Stop {missing}", "an unknown placeholder vanished");
});

test("counts take the language's own plural forms", () => {
  const c = loadI18n();
  const english = `{ one: "{n} bus", other: "{n} buses" }`;
  assert.equal(run(c, `t("stats.buses", ${english}, { n: 1 })`), "1 bus");
  assert.equal(run(c, `t("stats.buses", ${english}, { n: 4 })`), "4 buses");
  // Polish: 1 autobus, 2–4 autobusy, 5+ autobusów.
  run(c, `i18n.lang = "pl"; i18n.rules = null; i18n.messages = { "stats.buses":
    { one: "{n} autobus", few: "{n} autobusy", many: "{n} autobusów", other: "{n} autobusu" } };`);
  assert.equal(run(c, `t("stats.buses", ${english}, { n: 1 })`), "1 autobus");
  assert.equal(run(c, `t("stats.buses", ${english}, { n: 3 })`), "3 autobusy");
  assert.equal(run(c, `t("stats.buses", ${english}, { n: 12 })`), "12 autobusów");
});

test("every language is offered in its own words, with Arabic right to left", () => {
  const c = loadI18n();
  const langs = JSON.parse(run(c, "JSON.stringify(I18N_LANGUAGES)"));
  assert.deepEqual(langs.map(l => l.code), ["en", "pl", "ar", "es", "pt", "fr", "de", "zh-Hans"]);
  assert.equal(langs.find(l => l.code === "ar").dir, "rtl");
  assert.ok(langs.filter(l => l.code !== "ar").every(l => l.dir === "ltr"));
  assert.equal(run(c, `i18nLanguage("xx").code`), "en", "an unknown code is English");
});

test("a language that cannot be fetched leaves the page in English", async () => {
  const c = loadI18n();
  assert.equal(await run(c, `i18nUse("pl")`), "en");
  assert.equal(run(c, `i18n.lang`), "en");
});

// ── The messages in the code and in each language file ──────

const APP = readFileSync(join(ROOT, "app.js"), "utf8");
const STRING = String.raw`"(?:[^"\\]|\\.)*"`;
const CALL = new RegExp(String.raw`\bt(?:Text)?\(\s*"([a-z0-9_.-]+)"\s*,\s*(${STRING}|\{[^{}]*\})`, "g");

function englishMessages() {
  const seen = new Map();
  for (const m of APP.matchAll(CALL)) {
    const [, key, english] = m;
    const text = english.startsWith("{") ? english.replace(/\s+/g, " ") : JSON.parse(english);
    if (seen.has(key)) assert.equal(seen.get(key), text, `"${key}" means two different messages`);
    seen.set(key, text);
  }
  return seen;
}

const placeholders = (s) => new Set([...String(s).matchAll(/\{([a-zA-Z0-9_]+)\}/g)].map(m => m[1]));

test("a key is one message wherever it is used", () => {
  englishMessages();
});

const DIR = join(ROOT, "i18n");
const FILES = existsSync(DIR) ? readdirSync(DIR).filter(f => f.endsWith(".json")) : [];

test("each language file says what it is and whether a person has checked it", () => {
  for (const f of FILES) {
    const doc = JSON.parse(readFileSync(join(DIR, f), "utf8"));
    assert.ok(doc.meta && doc.meta.language, `${f} has no meta.language`);
    assert.equal(typeof doc.meta.reviewed, "boolean", `${f} does not say whether it was reviewed`);
    assert.ok(doc.messages && typeof doc.messages === "object", `${f} has no messages`);
  }
});

test("a translation uses only the placeholders its English has, and carries no markup", () => {
  const english = englishMessages();
  for (const f of FILES) {
    const doc = JSON.parse(readFileSync(join(DIR, f), "utf8"));
    for (const [key, value] of Object.entries(doc.messages)) {
      assert.ok(english.has(key), `${f}: "${key}" is not a message the site uses`);
      const forms = typeof value === "string" ? [value] : Object.values(value);
      const allowed = placeholders(english.get(key));
      for (const form of forms) {
        assert.equal(typeof form, "string", `${f}: "${key}" has a form that is not text`);
        assert.doesNotMatch(form, /[<>&]/, `${f}: "${key}" carries markup or an entity`);
        for (const p of placeholders(form)) {
          assert.ok(allowed.has(p), `${f}: "${key}" uses {${p}}, which its English does not have`);
        }
      }
      if (typeof value !== "string") assert.ok("other" in value, `${f}: "${key}" has no "other" form`);
    }
  }
});

test("the picker offers only languages whose file is installed, and English when none is", () => {
  // All seven listed languages pointed at files that did not exist: choosing
  // Polish fell back to English while Settings still said Polish.
  const code = readFileSync(join(ROOT, "i18n.js"), "utf8");
  const ctx = vm.createContext({ console, fetch: async () => ({ ok: false }) });
  vm.runInContext(code + "\nthis.LANGS = I18N_LANGUAGES; this.installed = i18nInstalled;", ctx);
  const offered = ctx.installed().map(l => l.code);
  assert.ok(offered.includes("en"));
  for (const c of offered.filter(c => c !== "en")) {
    assert.ok(existsSync(join(DIR, `${c}.json`)), `${c} is offered with no i18n/${c}.json`);
  }
  for (const f of FILES) {
    const c = f.replace(/\.json$/, "");
    assert.ok(offered.includes(c), `i18n/${f} exists but ${c} is not marked installed`);
  }
});
