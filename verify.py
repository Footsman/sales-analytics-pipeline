import gzip, json, pathlib

p = pathlib.Path("out/lead_activites_raw/dt=2026-12-15/part_000.json.gz")

print("gz size :", f"{p.stat().st_size:,} bytes")

raw = gzip.decompress(p.read_bytes())
print("raw size:", f"{len(raw):,} bytes")
print("CR      :", raw.count(b"\r"))
print("LF      :", raw.count(b"\n"))

with gzip.open(p, "rt", encoding="utf-8") as f:
    first = json.loads(f.readline())

print("type    :", type(first))
print("keys    :", sorted(first.keys()))