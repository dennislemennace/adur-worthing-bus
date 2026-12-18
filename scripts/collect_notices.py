"""Collect the operators' service notices, as facts and a link, every hour.

The plan of 26 November 2026 (batch 4) was to copy each operator's notice in
its own words. The source check of 27 November found that Brighton & Hove
Buses' website terms allow a personal print copy and say "All other use is
prohibited" (Metrobus runs on the same Go-Ahead site), and that Stagecoach's
allow personal use only and put no notice in the page's HTML. So the words
stay on the operator's page. What is collected is what a reader needs to
know a notice exists and to find it: its title, the routes and stops it
names, the in-force window it states, and a link to it. Each notice keeps
when we first and last saw it.

    python scripts/collect_notices.py --out notices.json --previous old.json

Two requests an hour in all, named, to pages whose robots.txt asks nothing.
"""

import argparse
import json
import re
import sys
import urllib.request
from datetime import date, datetime, time, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")
USER_AGENT = "worthingbrightonbus.co.uk notice check (+https://worthingbrightonbus.co.uk)"
SCHEMA_VERSION = 1

# Go-Ahead's sites share one layout: each notice a div.disruption-item, its
# title an h3 with a stable id, its routes a.line-block[data-name].
SOURCES = [
    {"id": "buses.co.uk", "noc": "BHBC", "publisher": "Brighton & Hove Buses",
     "url": "https://www.buses.co.uk/service-updates", "layout": "go-ahead"},
    {"id": "metrobus.co.uk", "noc": "METR", "publisher": "Metrobus",
     "url": "https://www.metrobus.co.uk/service-updates", "layout": "go-ahead"},
]

# A page counts as read only if it is recognisably a service-updates page:
# notices in the layout, or the page saying it has none. Anything else (a
# maintenance page, a challenge, a redesign) returned with HTTP 200 parsed as
# no notices and deleted them (review, 28 November 2026).
EMPTY_STATE = re.compile(r"\bno (?:current |active |planned )?(?:service updates|disruptions|travel updates)\b", re.I)
# Hours a source may go unread before an issue is opened: one bad hour is
# not worth a notification.
WARN_AFTER = timedelta(hours=3)


class PageNotRecognised(ValueError):
    """The page came back, but not as a service-updates page."""


MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}


class _GoAheadPage(HTMLParser):
    """The notices on a Go-Ahead service-updates page, as facts."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.items = []
        self._item = None        # the notice being read
        self._depth = 0          # div nesting inside it
        self._grab = None        # "title", "meta", "li", "a"
        self._text = []
        self._li_is_route = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        cls = a.get("class") or ""
        if tag == "div" and "disruption-item" in cls.split() and self._item is None:
            kind = "network" if "disruption-item--network" in cls else "line"
            self._item = {"kind": kind, "title": "", "anchor": "", "when_text": "", "routes": [],
                          "stops": [], "more_url": ""}
            self._depth = 1
            return
        if self._item is None:
            return
        if tag == "div":
            self._depth += 1
        if tag == "h3" and "disruption-item__title" in cls:
            self._item["anchor"] = a.get("id") or ""
            self._grab, self._text = "title", []
        elif tag == "p" and "disruption-item__meta" in cls:
            self._grab, self._text = "meta", []
        elif tag == "a" and "line-block" in cls.split():
            name = (a.get("data-name") or "").strip()
            if name:
                # "Regency 28" is the 28: the route number is the last word.
                self._item["routes"].append(name.split()[-1])
            self._li_is_route = True
        elif tag == "a" and "c-disruption__link" in cls and a.get("href", "").startswith("https://"):
            self._item["more_url"] = a["href"]
        elif tag == "li":
            self._grab, self._text, self._li_is_route = "li", [], False

    def handle_endtag(self, tag):
        if self._item is None:
            return
        if tag == "h3" and self._grab == "title":
            self._item["title"] = " ".join("".join(self._text).split())
            self._grab = None
        elif tag == "p" and self._grab == "meta":
            self._item["when_text"] = " ".join("".join(self._text).split())
            self._grab = None
        elif tag == "li" and self._grab == "li":
            text = " ".join("".join(self._text).split())
            # A list item that is neither a route nor the "Affected routes:"
            # label is a stop the notice names: a fact, kept as named.
            if text and not self._li_is_route and not text.lower().startswith("affected"):
                self._item["stops"].append(text)
            self._grab = None
        elif tag == "div":
            self._depth -= 1
            if self._depth == 0:
                if self._item["title"]:
                    self.items.append(self._item)
                self._item = None

    def handle_data(self, data):
        if self._grab:
            self._text.append(data)


def parse_go_ahead(html: str) -> list:
    page = _GoAheadPage()
    page.feed(html)
    if not page.items and not EMPTY_STATE.search(re.sub(r"<[^>]+>", " ", html)):
        raise PageNotRecognised("no notices in the expected layout, and no 'no service updates' either")
    return page.items


def _day(token: str, today: date):
    t = token.strip().lower()
    if t.startswith("today"):
        return today
    if t.startswith("tomorrow"):
        return today + timedelta(days=1)
    m = re.match(r"(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]{3})[a-z]*\s*(\d{4})?", t)
    if not m or m.group(2) not in MONTHS:
        return None
    year = int(m.group(3)) if m.group(3) else today.year
    try:
        d = date(year, MONTHS[m.group(2)], int(m.group(1)))
        # "5th Jan" written in December is next year's; "28th Dec" written on
        # 2 January is last year's.
        if not m.group(3) and d < today - timedelta(days=180):
            d = date(year + 1, d.month, d.day)
        elif not m.group(3) and d > today + timedelta(days=180):
            d = date(year - 1, d.month, d.day)
    except ValueError:
        return None
    return d


def _moment(token: str, today: date, end: bool):
    d = _day(token, today)
    if d is None:
        return None
    m = re.search(r"(\d{1,2}):(\d{2})", token)
    at = time(int(m.group(1)), int(m.group(2))) if m else (time(23, 59) if end else time(0, 0))
    return datetime.combine(d, at, LONDON).isoformat()


def window(when_text: str, today: date) -> dict:
    """The in-force window a notice states ("Today 18:00 - 20th Dec 2026"),
    read on the day it was collected. Either end may be unknown."""
    parts = [p for p in re.split(r"\s+-\s+", when_text or "") if p.strip()]
    if not parts:
        return {"from": None, "to": None}
    start = _moment(parts[0], today, end=False)
    end = None
    if len(parts) > 1:
        end = _moment(parts[1], today, end=True)
        # "Today 11:00 - 21:00": an end with only a time is the start's day.
        m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", parts[1])
        if end is None and m and start:
            end = datetime.fromisoformat(start).replace(hour=int(m.group(1)), minute=int(m.group(2))).isoformat()
    if start and end and datetime.fromisoformat(end) < datetime.fromisoformat(start):
        # Read as a range: an end with no year written runs into the next
        # year ("28th Dec - 5th Jan"). Still backwards, it is misread: neither
        # end is believed, and the notice keeps its own words in `when_text`.
        e = datetime.fromisoformat(end)
        if not re.search(r"\d{4}", parts[1]):
            try:
                end = e.replace(year=e.year + 1).isoformat()
            except ValueError:
                end = None
        if end is None or datetime.fromisoformat(end) < datetime.fromisoformat(start):
            return {"from": None, "to": None}
    return {"from": start, "to": end}


def notices_from(source: dict, html: str, now: datetime) -> list:
    today = now.astimezone(LONDON).date()
    out = []
    for item in parse_go_ahead(html):
        anchor = item["anchor"] or re.sub(r"[^a-z0-9]+", "-", item["title"].lower()).strip("-")
        out.append({
            "id": f"{source['id']}:{anchor}",
            "source": source["id"], "noc": source["noc"], "publisher": source["publisher"],
            "title": item["title"], "kind": item["kind"],
            "routes": sorted(set(item["routes"]), key=lambda r: (len(r), r)),
            "stops": item["stops"],
            "when_text": item["when_text"], **window(item["when_text"], today),
            "url": f"{source['url']}#{anchor}" if item["anchor"] else source["url"],
            **({"more_url": item["more_url"]} if item["more_url"] else {}),
        })
    return out


def merge(previous: dict, collected: list, now: datetime, failed: set) -> dict:
    """Today's notices, each keeping when we first saw it. A source that could
    not be read keeps its last notices, marked stale, rather than losing them."""
    stamp = now.astimezone(timezone.utc).isoformat(timespec="seconds")
    before = {n["id"]: n for n in previous.get("notices") or []}
    out = []
    for n in collected:
        old = before.get(n["id"], {})
        # The same words as last time keep the dates first read from them:
        # "Today 18:00" read again tomorrow would move the start a day.
        if old and old.get("when_text") == n["when_text"]:
            n = {**n, "from": old.get("from"), "to": old.get("to")}
        out.append({**n, "first_seen": old.get("first_seen", stamp), "last_seen": stamp})
    for n in previous.get("notices") or []:
        if n.get("source") in failed:
            out.append({**n, "stale": True})
    was = {s.get("id"): s for s in previous.get("sources") or []}

    def since(sid):
        # When this run of failures began, carried from hour to hour.
        return (was.get(sid) or {}).get("failing_since") or stamp
    return {"schema_version": SCHEMA_VERSION, "as_of": stamp,
            "sources": [{"id": s["id"], "noc": s["noc"], "publisher": s["publisher"], "url": s["url"],
                         "read": s["id"] not in failed,
                         **({"failing_since": since(s["id"])} if s["id"] in failed else {})}
                        for s in SOURCES],
            "method": ("Each operator's service-updates page, read hourly. Kept: each notice's title, the "
                       "routes and stops it names, the window it states and a link to it. The notice's own "
                       "words stay on the operator's page, whose terms do not allow copying them."),
            "notices": out}


def warning_lines(doc: dict, now: datetime, why: dict) -> str:
    """notify_warnings.py lines: `notices-collect:<noc>` warns once a source
    has gone WARN_AFTER unread, and clears when it is read again."""
    out = []
    for s in doc.get("sources") or []:
        key = f"notices-collect:{s['noc'].lower()}"
        if s.get("read"):
            out.append(f"{key}\tclear\n")
            continue
        began = datetime.fromisoformat(s["failing_since"])
        if now - began >= WARN_AFTER:
            hours = int((now - began).total_seconds() // 3600)
            out.append(f"{key}\twarn\t{s['publisher']}'s service-updates page has not been readable for "
                       f"{hours} hours ({why.get(s['id'], 'unknown error')}). Its last notices are still "
                       "shown, marked stale.\n")
    return "".join(out)


def fetch(url: str, opener=urllib.request.urlopen) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with opener(request, timeout=30) as response:
        return response.read().decode("utf-8", "replace")


def main(argv=None, opener=urllib.request.urlopen, now=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--previous", help="the last published notices.json, to keep first-seen times")
    ap.add_argument("--warnings", help="append notify_warnings.py lines here: a source unread for three hours")
    args = ap.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    # A named previous file that can't be read is a failed download, not a
    # first run: starting from nothing would drop every notice of a source
    # that is down, and publish that over the last good file.
    try:
        previous = json.loads(Path(args.previous).read_text(encoding="utf-8")) if args.previous else {}
    except (OSError, ValueError) as exc:
        print(f"::error::The last published notices could not be read ({exc!r}); nothing written.")
        return 2
    if not isinstance(previous, dict):
        print("::error::The last published notices are not a notices document; nothing written.")
        return 2
    collected, failed, why = [], set(), {}
    for source in SOURCES:
        try:
            collected += notices_from(source, fetch(source["url"], opener), now)
        except Exception as exc:                          # noqa: BLE001 — one source down is not all
            print(f"::warning::{source['publisher']} notices unavailable: {exc!r}")
            failed.add(source["id"])
            why[source["id"]] = repr(exc)[:200]
    doc = merge(previous, collected, now, failed)
    Path(args.out).write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    if args.warnings:
        with open(args.warnings, "a", encoding="utf-8") as fh:
            fh.write(warning_lines(doc, now, why))
    print(f"{len(doc['notices'])} notices from {len(SOURCES) - len(failed)} of {len(SOURCES)} sources")
    return 0 if len(failed) < len(SOURCES) else 1


if __name__ == "__main__":
    sys.exit(main())
