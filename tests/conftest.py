"""Settings every test run starts from.

The API reads last night's diversion allowances from the published build
(`PUBLISHED_INDEX_URL`). A test that reaches an endpoint must not fetch them
from the live site: switched off here, before api.main is imported, and a test
of the allowances sets them itself.
"""
import os

os.environ["PUBLISHED_INDEX_URL"] = ""

# Nor the timetable: with no local copy, opening one would download the whole
# live database (about 170 MB) and the results would follow whatever release
# was live that day (audit problem 8). A test that needs the real timetable
# skips without a local data/timetable.sqlite instead.
os.environ["TIMETABLE_URL"] = ""
