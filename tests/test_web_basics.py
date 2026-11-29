"""The small things every page needs (audit problem 18, 27 November 2026):
its language, a way for search engines to find it, a page for a wrong
address, and an accessibility statement people can reach."""
import re
from pathlib import Path
from xml.etree import ElementTree as ET

ROOT = Path(__file__).resolve().parent.parent
PAGES = sorted(p.name for p in ROOT.glob("*.html"))
SITE = "https://worthingbrightonbus.co.uk/"


def test_every_page_says_it_is_in_british_english():
    # Screen readers choose a voice and spellcheckers a dictionary from this.
    for name in PAGES:
        head = (ROOT / name).read_text()[:300]
        assert '<html lang="en-GB">' in head, f"{name} does not declare lang=\"en-GB\""


def test_the_sitemap_lists_real_pages_and_robots_points_at_it():
    robots = (ROOT / "robots.txt").read_text()
    assert f"Sitemap: {SITE}sitemap.xml" in robots
    ns = {"s": "http://www.sitemaps.org/schemas/sitemap/0.9"}
    locs = [e.text for e in ET.parse(ROOT / "sitemap.xml").getroot().findall("s:url/s:loc", ns)]
    assert SITE in locs and f"{SITE}accessibility.html" in locs
    for loc in locs:
        assert loc.startswith(SITE), loc
        page = loc[len(SITE):] or "index.html"
        assert (ROOT / page).exists(), f"the sitemap lists {loc}, which is not in the site"


def test_the_not_found_page_works_at_any_depth():
    # Pages serves 404.html at the address that was asked for, so a relative
    # link from /a/b/c would point into a folder that does not exist.
    html = (ROOT / "404.html").read_text()
    links = re.findall(r'(?:href|src)="([^"]+)"', html)
    assert links, "the 404 page links nowhere"
    for link in links:
        assert link.startswith("/") or link.startswith("https://"), f"404.html has a relative link: {link}"
    assert 'name="robots" content="noindex"' in html


def test_the_accessibility_statement_is_reachable_and_says_how_to_report():
    statement = (ROOT / "accessibility.html").read_text()
    for heading in ("How it is checked", "What is known not to work yet", "Tell us about a problem"):
        assert f"<h2>{heading}</h2>" in statement, f"the statement lost its section: {heading}"
    assert 'href="mailto:privacy@worthingbrightonbus.co.uk"' in statement
    assert 'href="./#accessibility"' in statement, "the statement does not link to the settings"
    index = (ROOT / "index.html").read_text()
    dialog = index[index.index('id="a11y-dialog"'):index.index("</dialog>", index.index('id="a11y-dialog"'))]
    assert 'href="accessibility.html"' in dialog, "the settings do not link to the statement"
    footer = index[index.index('<footer class="site-footer">'):index.index("</footer>")]
    assert 'href="accessibility.html"' in footer, "the footer does not link to the statement"
    assert 'href="accessibility.html"' in (ROOT / "about.html").read_text()
