/*
 * Translations for the live view (asked for 30 November 2026).
 *
 * The live bus tracking screens can be read in English or seven other
 * languages, chosen in the accessibility settings. Everything else (Route
 * view, Tickets, Better buses, News, Bus Performance and the static pages)
 * stays in English, and says so. Stop and place names, route numbers,
 * destinations and operator names are never translated, nor are the
 * operators' own notices: they are their authors' words.
 *
 * English is written where it is used, as the second argument of t(), so a
 * message missing from a language shows in English, never as a blank or a
 * key. A language's messages are in i18n/<code>.json, fetched only when it is
 * chosen. Loaded before app.js; no build step and no library.
 *
 *   t("board.departed", "Departed {time}", { time: "14:33" })
 *   t("stats.buses", { one: "{n} bus", other: "{n} buses" }, { n: 3 })
 *
 * t() returns text that is safe inside HTML, in an element or an attribute:
 * the message and every value put into it are escaped, so a translation is
 * always text and can never carry markup. tText() is the same unescaped, for
 * textContent and setAttribute.
 */
"use strict";

/* Each written in its own language, as the picker shows it. `dir` is the
   reading direction: Arabic runs right to left. `installed`: its file,
   i18n/<code>.json, is in the site. Only installed languages are offered:
   one without its file showed English under its own name. Set it to true in
   the same change that adds the file (tests/test_i18n.mjs checks both ways). */
const I18N_LANGUAGES = [
  { code: "en", name: "English", dir: "ltr", installed: true },
  { code: "pl", name: "Polski", dir: "ltr", installed: false },
  { code: "ar", name: "العربية", dir: "rtl", installed: false },
  { code: "es", name: "Español", dir: "ltr", installed: false },
  { code: "pt", name: "Português", dir: "ltr", installed: false },
  { code: "fr", name: "Français", dir: "ltr", installed: false },
  { code: "de", name: "Deutsch", dir: "ltr", installed: false },
  { code: "zh-Hans", name: "简体中文", dir: "ltr", installed: false },
];

/** The languages that can be offered: English, and those whose file is in the site. */
function i18nInstalled() {
  return I18N_LANGUAGES.filter(l => l.installed);
}

const i18n = { lang: "en", messages: {}, meta: null, rules: null };

function i18nLanguage(code) {
  return I18N_LANGUAGES.find(l => l.code === code) || I18N_LANGUAGES[0];
}

function i18nEscape(value) {
  return String(value == null ? "" : value).replace(/[&<>"']/g, ch =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch]);
}

/* The plural form a count takes in the chosen language (Polish and Arabic
   have several), falling back to "other", then to the English form. */
function i18nPick(forms, vars) {
  if (typeof forms === "string") return forms;
  if (!forms || typeof forms !== "object") return "";
  const n = Number(vars && (vars.n ?? vars.count));
  let form = "other";
  try {
    if (!i18n.rules || i18n.rules.lang !== i18n.lang) {
      i18n.rules = { lang: i18n.lang, select: new Intl.PluralRules(i18n.lang === "zh-Hans" ? "zh" : i18n.lang) };
    }
    if (Number.isFinite(n)) form = i18n.rules.select.select(n);
  } catch { /* an old browser: "other" */ }
  return forms[form] ?? forms.other ?? "";
}

function i18nFill(template, vars, escape) {
  const text = escape ? i18nEscape(template) : template;
  return text.replace(/\{([a-zA-Z0-9_]+)\}/g, (whole, name) =>
    vars && Object.prototype.hasOwnProperty.call(vars, name)
      ? (escape ? i18nEscape(vars[name]) : String(vars[name])) : whole);
}

function i18nMessage(key, english, vars) {
  const own = i18n.lang !== "en" && i18n.messages ? i18n.messages[key] : undefined;
  const englishText = i18nPick(english, vars);
  if (own === undefined) return englishText;
  const picked = i18nPick(own, vars);
  return picked === "" ? englishText : picked;
}

/** The message for `key`, escaped for HTML. */
function t(key, english, vars) {
  return i18nFill(i18nMessage(key, english, vars), vars, true);
}

/** The message for `key`, as plain text (textContent, setAttribute). */
function tText(key, english, vars) {
  return i18nFill(i18nMessage(key, english, vars), vars, false);
}

/** A date or time in the chosen language, on London's clock. */
function i18nDate(date, options) {
  const locale = i18n.lang === "en" ? "en-GB" : i18n.lang;
  try {
    return new Intl.DateTimeFormat(locale, { timeZone: "Europe/London", ...options }).format(date);
  } catch {
    return new Intl.DateTimeFormat("en-GB", { timeZone: "Europe/London", ...options }).format(date);
  }
}

/** Text and attributes marked in the page itself:
 *  data-i18n="key" for an element's text, and
 *  data-i18n-attr="aria-label:key; placeholder:key2" for attributes.
 *  The English in the page is kept the first time, so switching back to
 *  English restores it exactly. */
function i18nApplyStatic(root) {
  const scope = root || (typeof document !== "undefined" ? document : null);
  if (!scope || !scope.querySelectorAll) return;
  for (const el of scope.querySelectorAll("[data-i18n]")) {
    if (el.dataset.i18nEn === undefined) el.dataset.i18nEn = el.textContent;
    el.textContent = tText(el.dataset.i18n, el.dataset.i18nEn);
  }
  for (const el of scope.querySelectorAll("[data-i18n-attr]")) {
    for (const pair of el.dataset.i18nAttr.split(";")) {
      const [attr, key] = pair.split(":").map(s => s && s.trim());
      if (!attr || !key) continue;
      const store = `i18nEn${attr.replace(/(^|-)([a-z])/g, (_, __, c) => c.toUpperCase())}`;
      if (el.dataset[store] === undefined) el.dataset[store] = el.getAttribute(attr) || "";
      el.setAttribute(attr, tText(key, el.dataset[store]));
    }
  }
}

/** Switch language: fetch its messages (English needs none), and say so on
 *  the page. Resolves to the language in force, which is English if the file
 *  could not be had. */
async function i18nUse(code) {
  const lang = i18nLanguage(code);
  if (lang.code === "en") {
    i18n.lang = "en"; i18n.messages = {}; i18n.meta = null;
  } else {
    try {
      const res = await fetch(`i18n/${lang.code}.json`, { cache: "force-cache" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const doc = await res.json();
      i18n.lang = lang.code; i18n.messages = doc.messages || {}; i18n.meta = doc.meta || null;
    } catch (err) {
      console.warn(`Could not load the ${lang.name} translation:`, err);
      i18n.lang = "en"; i18n.messages = {}; i18n.meta = null;
    }
  }
  if (typeof document !== "undefined") {
    document.documentElement.lang = i18n.lang === "en" ? "en-GB" : i18n.lang;
    document.documentElement.dataset.dir = i18nLanguage(i18n.lang).dir;
    i18nApplyStatic(document);
  }
  return i18n.lang;
}
