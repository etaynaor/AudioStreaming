#!/usr/bin/env python3
"""run.py stations.json out.jsonl rounds old-binary new-binary: old and new take turns on every station."""
import json, random, statistics as st, subprocess, sys
stations = json.load(open(sys.argv[1]))["stations"]
rows = []
with open(sys.argv[2], "w") as out:
    for rnd in range(int(sys.argv[3])):
        random.shuffle(stations)
        for s in stations:
            pair = [("old", sys.argv[4]), ("new", sys.argv[5])]
            random.shuffle(pair)
            for label, binary in pair:
                need = "6" if s["id"] == "radio-raheem" else "1"
                try:
                    p = subprocess.run([binary, label, s["id"], s["primary_stream_url"], need],
                                       capture_output=True, text=True, timeout=30)
                    row = json.loads(p.stdout.strip().splitlines()[-1])
                except Exception as e:
                    row = {"label": label, "id": s["id"], "start_s": None, "error": repr(e)[:300]}
                row["round"] = rnd
                rows.append(row)
                out.write(json.dumps(row) + "\n")
                out.flush()
        print("round", rnd + 1, "done", flush=True)
for label in ("old", "new"):
    v = sorted(r["start_s"] for r in rows if r["label"] == label and r["start_s"] is not None)
    bad = sum(r["start_s"] is None for r in rows if r["label"] == label)
    print(label, "starts", len(v), "failed", bad, "median %.2f p75 %.2f p90 %.2f" % (st.median(v), v[int(.75*len(v))], v[int(.9*len(v))]),
          "over 1 s", sum(x > 1 for x in v), "over 2 s", sum(x > 2 for x in v), "over 3 s", sum(x > 3 for x in v))
for sid in sorted({r["id"] for r in rows}):
    m = [[r["start_s"] for r in rows if r["id"] == sid and r["label"] == l] for l in ("old", "new")]
    f = [["%.2f" % st.median([x for x in v if x is not None]) if any(x is not None for x in v) else "none",
          sum(x is None for x in v)] for v in m]
    print(f"{sid:24} old {f[0]} new {f[1]}")
