"""DfT's BUS09 table: the reader, and the committed data file's provenance."""

import importlib.util
import io
import json
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("fetch_dft_bus09", ROOT / "scripts" / "fetch_dft_bus09.py")
bus09 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bus09)

NS = ('xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
      'xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" '
      'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"')


def cell(v):
    if isinstance(v, (int, float)):
        return f'<table:table-cell office:value-type="float" office:value="{v}"><text:p>{v}</text:p></table:table-cell>'
    return f"<table:table-cell><text:p>{v}</text:p></table:table-cell>"


def sheet(name, rows):
    body = "".join("<table:table-row>" + "".join(cell(v) for v in r)
                   + '<table:table-cell table:number-columns-repeated="16000"/></table:table-row>'
                   for r in rows)
    return f'<table:table table:name="{name}">{body}</table:table>'


def ods(drop=None):
    years = [str(y) for y in range(2019, 2027)]
    a = [["Estimated percentage of non-frequent bus services running on time"],
         ["Area code", "Area name [note 4]"] + years]
    b = [["Estimated average excess waiting time for frequent services"],
         ["Local authority code", "Region", "Local authority [note 4]"] + years]
    for code, name in bus09.AREAS.items():
        if code == drop:
            continue
        a.append([code, name, 83.2, "[x]", 76.599999999999994, 80, 81, 82, 83, 84])
        if code != "E92000001":
            b.append([code, "South East", name, "[x]", 0.7, "[x]", "[x]", "[x]", 2.2999999999999998, "[x]", "[x]"])
    a.append(["E06000999", "Elsewhere", 1, 2, 3, 4, 5, 6, 7, 8])
    content = (f'<office:document-content {NS}><office:body><office:spreadsheet>'
               + sheet("Cover_Sheet", [["Bus reliability and punctuality"], ["Last updated: November 2026"]])
               + sheet("Notes", [["Note number", "Note text"],
                                 ["1", "On time is defined as between 1.00 minute early and 5.59 minutes late."]])
               + sheet("BUS09a", a) + sheet("BUS09b", b)
               + "</office:spreadsheet></office:body></office:document-content>")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("content.xml", content)
    return buf.getvalue()


def test_reads_both_tables_keeping_not_available_as_null():
    doc = bus09.build(ods(), "https://example.test/page", "https://example.test/bus09.ods", "2026-12-11")
    a = doc["tables"]["BUS09a"]["areas"]
    assert list(a) == list(bus09.AREAS)                       # England first, nothing else
    ws = a["E10000032"]
    assert ws["name"] == "West Sussex"
    assert ws["by_year_ending_march"] == {"2019": 83.2, "2020": None, "2021": 76.6, "2022": 80.0,
                                          "2023": 81.0, "2024": 82.0, "2025": 83.0, "2026": 84.0}
    b = doc["tables"]["BUS09b"]["areas"]
    assert "E92000001" not in b                               # BUS09b is by authority only
    assert b["E06000043"]["name"] == "Brighton and Hove"      # the name sits after the region column
    assert b["E06000043"]["by_year_ending_march"]["2024"] == 2.3
    assert doc["published"] == "November 2026"
    assert doc["notes"]["1"].startswith("On time is defined as between 1.00 minute early")


def test_a_missing_authority_stops_the_run_rather_than_writing_a_gap():
    with pytest.raises(SystemExit, match="layout has changed"):
        bus09.build(ods(drop="E10000032"), "p", "f", "2026-12-11")


def test_committed_table_carries_its_provenance():
    doc = json.loads((ROOT / "data" / "dft_bus09.json").read_text(encoding="utf-8"))
    for key in ("source", "page_url", "file_url", "file_sha256", "published", "checked_on",
                "licence", "attribution", "caveats", "notes"):
        assert doc[key], key
    assert doc["file_url"].startswith("https://assets.publishing.service.gov.uk/") and doc["file_url"].endswith("bus09.ods")
    assert len(doc["file_sha256"]) == 64
    assert doc["licence"] == "Open Government Licence v3.0"
    assert set(doc["tables"]["BUS09a"]["areas"]) == set(bus09.AREAS)
    assert "—" not in json.dumps(doc, ensure_ascii=False)


def test_a_run_of_blank_cells_inside_a_row_keeps_every_later_value_in_its_year():
    """Two blank cells written once with a repeat count read as one, so 4 moved
    from its year into the year before."""
    row = ('<table:table-row><table:table-cell office:value-type="float" office:value="1"><text:p>1</text:p></table:table-cell>'
           '<table:table-cell table:number-columns-repeated="2"/>'
           '<table:table-cell office:value-type="float" office:value="4"><text:p>4</text:p></table:table-cell>'
           '<table:table-cell table:number-columns-repeated="16000"/></table:table-row>')
    content = (f'<office:document-content {NS}><office:body><office:spreadsheet>'
               f'<table:table table:name="S">{row}</table:table></office:spreadsheet></office:body></office:document-content>')
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("content.xml", content)
    assert bus09.read_ods(buf.getvalue())["S"] == [["1", "", "", "4"]]
