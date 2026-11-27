"""The operators' own notices, collected hourly as facts and a link.

scripts/collect_notices.py reads Brighton & Hove Buses' and Metrobus's
service-updates pages each hour and publishes the release asset
notices-latest/notices.json: each notice's title, the routes and stops it
names, the window it states and a link to it. The notice's words stay on
the operator's page, whose terms do not allow copying them
(docs/reliability/notice-sources-2026-11.md).

Here they become notices in the shape api/disruptions.py uses, so boards,
rows and Bus tabs show them as they show every other notice: a route's
notice on that route's rows, a network notice (a strike) on all of that
operator's.
"""

from datetime import datetime, timezone
from typing import Iterable, Optional

RELEASE_URL = ("https://github.com/dennislemennace/adur-worthing-bus/releases/download/"
               "notices-latest/notices.json")


def _when(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def here(doc: Optional[dict], routes: Optional[Iterable[tuple]] = None) -> list:
    """The collected notices that touch this area: a network notice from one
    of our operators, or a route notice naming a route our timetable has.
    `routes` is `{(noc, route)}`; without it every notice is kept."""
    wanted = None if routes is None else {(noc, str(r).upper()) for noc, r in routes}
    out = []
    for n in (doc or {}).get("notices") or []:
        if n.get("kind") == "network" or wanted is None:
            out.append(n)
        elif any((n.get("noc"), str(r).upper()) in wanted for r in n.get("routes") or []):
            out.append(n)
    return out


def as_situations(notices: list) -> list:
    """Collected notices as api/disruptions.py situations."""
    out = []
    for n in notices:
        start, end = _when(n.get("from")), _when(n.get("to"))
        noc = n.get("noc") or ""
        out.append({
            "id": f"collected:{n['id']}",
            "progress": "open",
            # Listed on the operator's page now: in force from what it states
            # (or since we first saw it) to what it states, if anything.
            "periods": [(start, end)],
            "publication": [],
            "planned": True,
            "reason": "",
            "severity": "",
            "summary": n.get("title") or "",
            "description": "",
            "advice": "",
            "link": n.get("url") or "",
            "publisher": n.get("publisher") or "",
            "lines": [{"operator": noc, "line": r, "line_ref": r} for r in n.get("routes") or []],
            "stops": [],
            "operators": [{"operator": noc}] if n.get("kind") == "network" else [],
            "extra": {
                "source": "collected",
                "collected_at": n.get("last_seen") or "",
                "first_seen": n.get("first_seen") or "",
                **({"stops_named": list(n["stops"])} if n.get("stops") else {}),
                **({"more_url": n["more_url"]} if n.get("more_url") else {}),
                **({"stale": True} if n.get("stale") else {}),
            },
        })
    return out
