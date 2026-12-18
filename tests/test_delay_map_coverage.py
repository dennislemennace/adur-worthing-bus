"""The delay-map coverage report's own arithmetic.

A review on 28 November 2026 found three faults behind its headline
48.0% and 2.2-10.4%: the slot took the last cell in the file, not the one the
map colours it by; the projection ignored the 5-day floor; and the window was
63 collected days, not calendar days. These pin each fix. The figures
themselves are recomputed from the published maps, not here.
"""

import datetime as dt
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
HERE = ROOT / "docs" / "reliability" / "delay-map-coverage-2026-11"  # a one-off analysis, kept off the repository
if not HERE.exists():
    pytest.skip("the delay-map coverage analysis is kept off the repository", allow_module_level=True)
sys.path.insert(0, str(HERE))

import coverage as cv                                             # noqa: E402

TODAY = dt.date(2026, 11, 27)


def test_the_slot_is_judged_by_the_cell_the_map_colours_it_by():
    big = {"journeys": 40, "distinct_days": 9, "sample_sufficient": True, "latest": True}
    small = {"journeys": 2, "distinct_days": 1, "sample_sufficient": False, "latest": True}
    assert cv.choose_cell([big, small]) is big, "the last cell in the file spoke for the slot"
    assert cv.choose_cell([small, big]) is big
    more = {**small, "journeys": 12}
    assert cv.choose_cell([small, more]) is more, "below the floor, the one with most journeys"
    assert cv.choose_cell([{**big, "latest": False}]) is None, "an old era's cell coloured the map"


def test_one_busy_day_is_not_projected_to_meet_the_floor_the_next():
    collected = [TODAY - dt.timedelta(days=i) for i in range(10)][::-1]
    one_day = {"day_type": "weekday", "journeys": 20, "distinct_days": 1}
    era = TODAY                                       # its era began today
    fill, _rate, _ceil = cv.projected_fill(one_day, era, collected, TODAY)
    weekdays_needed = 5
    assert fill is not None and (fill - TODAY).days >= weekdays_needed, \
        f"projected sufficient on {fill}, with fewer than five days of evidence"


def test_the_window_is_63_calendar_days_not_63_collected():
    # Every other day collected for 126 days: 63 collected days span twice the
    # pipeline's window. Counted as 63 collected days, this cell's 40 journeys
    # filled it tomorrow; in 63 calendar days it holds about half of them.
    collected = [TODAY - dt.timedelta(days=2 * i) for i in range(63)][::-1]
    cell = {"day_type": "weekday", "journeys": 40, "distinct_days": 40}
    fill, _rate, _ = cv.projected_fill(cell, collected[0], collected, TODAY)
    assert fill is not None and (fill - TODAY).days > 14, f"filled on {fill}, from days outside the window"
