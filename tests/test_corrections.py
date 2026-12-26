"""corrections.html: the public log of what was wrong and what changed.

A log like this fails by falling behind without anyone noticing: an article is
corrected and the log is not, or the count above the list stops matching it.
So the page's own structure is checked, and a dated "Corrected ..." line in an
article and an entry in the log have to go together, in both directions."""
import datetime
import html
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGE = re.sub(r"<!--.*?-->", "", (ROOT / "corrections.html").read_text(), flags=re.S)
ABOUT = (ROOT / "about.html").read_text()
ARTICLES = json.loads((ROOT / "data" / "updates.json").read_text())["updates"]
# What each kind of entry calls the row that says what is right.
THIRD_ROW = {"Correction": "Corrected to", "Clarification": "Now says", "Withdrawn": "What happened"}
SITE_OPENED = datetime.date(2026, 9, 7)
NOTE = re.compile(r"^(Corrected|Clarified|Updated) (\d{1,2} [A-Z][a-z]+ \d{4}): ", re.M)


def text(fragment: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", fragment))).strip()


def long_date(day: datetime.date) -> str:
    return f"{day.day} {day:%B %Y}"


def entries(page: str = PAGE) -> list[dict]:
    out = []
    for m in re.finditer(r'<article class="entry" id="([^"]+)">(.*?)</article>', page, re.S):
        body = m[2]
        when = re.search(r'<time datetime="([^"]+)">([^<]+)</time> <span class="kind">([^<]+)</span>', body)
        rows = re.findall(r"<dt>([^<]+)</dt>\s*<dd[^>]*>(.*?)</dd>", body, re.S)
        out.append({"id": m[1], "date": datetime.date.fromisoformat(when[1]), "shown": when[2], "kind": when[3],
                    "title": text(re.search(r"<h3>(.*?)</h3>", body, re.S)[1]),
                    "rows": {k: text(v) for k, v in rows}, "order": [k for k, _ in rows]})
    return out


def test_every_entry_says_where_what_was_wrong_what_is_right_and_why():
    log = entries()
    assert log and len(log) == PAGE.count("<article"), "an entry is not written the way the others are"
    for e in log:
        assert e["kind"] in THIRD_ROW, f"{e['id']}: unknown kind {e['kind']!r}"
        assert e["order"] == ["Where", "We said", THIRD_ROW[e["kind"]], "Why"], f"{e['id']}: rows are {e['order']}"
        assert e["title"] and all(e["rows"].values()), f"{e['id']} has an empty part"


def test_entries_are_dated_newest_first_and_can_be_linked_to():
    log = entries()
    dates = [e["date"] for e in log]
    assert dates == sorted(dates, reverse=True), "the list is not newest first"
    assert len({e["id"] for e in log}) == len(log), "two entries share an id, so a link to one opens the other"
    today = datetime.datetime.now(datetime.timezone.utc).date()
    for e in log:
        assert e["id"].startswith(f"{e['date'].isoformat()}-"), f"{e['id']} does not start with its date"
        assert e["shown"] == long_date(e["date"]), f"{e['id']} shows {e['shown']}"
        assert SITE_OPENED <= e["date"] <= today, f"{e['id']} is dated before the site opened, or in the future"


def test_the_count_and_the_last_change_match_the_list():
    log = entries()
    said = text(re.search(r'<p class="count">(.*?)</p>', PAGE, re.S)[1])
    numbers = [int(n) for n in re.findall(r"\b(\d+) (?:entries|corrections?|clarifications?|withdrawn)", said)]
    kinds = [sum(e["kind"] == k for e in log) for k in ("Correction", "Clarification", "Withdrawn")]
    assert numbers == [len(log), *kinds], f"the page says {said!r}; the list has {[len(log), *kinds]}"
    assert f"Last changed {long_date(log[0]['date'])}." in text(PAGE)


def test_an_article_that_changed_and_the_log_agree():
    log = entries()
    titles = {a["title"]: a for a in ARTICLES}
    noted = {(a["title"], m[2]) for a in ARTICLES for m in NOTE.finditer(a["body"])}
    assert noted, "no article carries a dated note, so this test is checking nothing"
    logged = {(e["title"], long_date(e["date"])) for e in log if e["title"] in titles}
    assert noted - logged == set(), f"changed in an article but not in the log: {sorted(noted - logged)}"
    assert logged - noted == set(), f"in the log, with no dated note on the article: {sorted(logged - noted)}"
    for e in log:
        if e["rows"]["Where"].startswith("Article of "):
            assert (e["title"] in titles) != (e["kind"] == "Withdrawn"), f"{e['id']}: is the article still up?"


def test_the_log_is_only_for_reading_and_can_be_found():
    assert not re.search(r"<(form|input|button|textarea|select)\b", PAGE), "the log is a record, not a way to report"
    assert 'href="contact.html"' in PAGE[:PAGE.index('id="log"')], "the page does not say where to report a mistake"
    section = ABOUT[ABOUT.index('id="corrections"'):ABOUT.index("<h2>Privacy and terms</h2>")]
    assert 'href="corrections.html"' in section, "About's corrections section does not link to the log"
    assert "https://worthingbrightonbus.co.uk/corrections.html" in (ROOT / "sitemap.xml").read_text()


def test_links_on_the_log_go_somewhere():
    for link in re.findall(r'href="([^"]+)"', PAGE):
        if link.startswith("https://"):
            continue
        path, _, anchor = html.unescape(link).partition("#")
        target = ROOT / ("index.html" if path in ("", "./") else path)
        assert target.exists(), f"corrections.html links to {link}, which is not in the site"
        if anchor and target.suffix == ".html" and "=" not in anchor:
            assert f'id="{anchor}"' in target.read_text(), f"{link}: nothing on that page has that id"
