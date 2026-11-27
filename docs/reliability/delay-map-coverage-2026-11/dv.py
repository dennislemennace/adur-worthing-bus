import json, re, sys, zlib, urllib.request
B = "https://adur-worthing-submissions.dennislemennace.workers.dev/journey-times"
index = json.load(open(sys.argv[1]))
out = {}
for day in index["days"]:
    name = f"observations-{day}.json.gz"
    art = index["artifacts"].get(name)
    if not art:
        continue
    req = urllib.request.Request(f"{B}/{art['file']}", headers={"User-Agent": "bus-reliability-build", "Range": "bytes=0-400000"})
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read(400001)
        status = r.status
    text = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(raw).decode("utf-8", "replace")
    m = re.search(r'"data_version":\s*"timetable\.sqlite sha256:([0-9a-f]{16})', text)
    out[day] = m.group(1) if m else None
    print(day, status, len(raw), out[day], flush=True)
json.dump(out, open("day_versions.json", "w"), indent=1)
