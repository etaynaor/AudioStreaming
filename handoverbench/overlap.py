#!/usr/bin/env python3
"""overlap.py <stations.json> <out.jsonl> [rounds] [gaps]

Can a new connection to a station continue exactly where the old one stopped?
Reads a connection for a while, drops it, opens another after each gap (seconds),
and looks for the end of the old audio in the new audio. No player involved.
"""
import http.client, json, sys, time
from concurrent.futures import ThreadPoolExecutor

from run import Relay

HEADERS = {"Icy-MetaData": "1", "Accept": "*/*", "Accept-Encoding": "identity", "User-Agent": "handoverbench"}
FIRST, SECOND, ANCHOR = 15.0, 8.0, 512


def read(url, seconds):
    """Audio bytes without ICY metadata, and when they arrived."""
    asked = time.time()
    c, r = Relay.open(type("U", (), {"url": url})(), HEADERS)
    step = int(r.getheader("icy-metaint") or 0)
    raw, first, burst = bytearray(), None, None
    while time.time() < asked + seconds:
        data = r.read1(8192)
        if not data:
            break
        first = first or time.time()
        raw += data
        if burst is None and time.time() - first > 0.5:
            burst = len(raw)
    ended = time.time()
    kind, bitrate = r.getheader("Content-Type"), r.getheader("icy-br")
    c.close()
    if not step:
        return bytes(raw), kind, bitrate, burst, ended, (first or ended) - asked
    audio, i = bytearray(), 0
    while i < len(raw):
        audio += raw[i:i + step]
        i += step
        if i < len(raw):
            i += 1 + raw[i] * 16
    return bytes(audio), kind, bitrate, burst, ended, (first or ended) - asked


def one(station, gap):
    row = {"id": station["id"], "gap": gap}
    try:
        old, kind, bitrate, burst, ended, _ = read(station["url"], FIRST)
        time.sleep(gap)
        new, *_, wait = read(station["url"], SECOND)
        rate = len(old) and (len(old) - (burst or 0)) / (FIRST - 0.5)
        tail = new.find(old[-ANCHOR:])
        starts = [old.find(new[k:k + ANCHOR]) for k in (0, 2048, 8192)]
        row.update(type=kind, bitrate=bitrate, rate=round(rate), burst=burst, old=len(old), new=len(new),
                   wait=round(wait, 2),
                   # Where the old audio ends in the new audio; -1 when it isn't there.
                   end_in_new=tail,
                   # Where the new audio starts in the old audio, tried at three places.
                   start_in_old=starts,
                   repeats=old.count(old[-ANCHOR:]),
                   head=new[:8].hex())
    except (OSError, RuntimeError, http.client.HTTPException) as e:
        row["error"] = repr(e)
    return row


def main():
    data = json.load(open(sys.argv[1]))
    data = data if isinstance(data, list) else data["stations"]
    stations = [{"id": s["id"], "url": s["primary_stream_url"]} for s in data]
    rounds = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    gaps = [float(g) for g in (sys.argv[4] if len(sys.argv) > 4 else "1,3").split(",")]
    with open(sys.argv[2], "a") as f, ThreadPoolExecutor(8) as pool:
        for n in range(rounds):
            for gap in gaps:
                for row in pool.map(lambda s: one(s, gap), stations):
                    f.write(json.dumps(dict(row, round=n)) + "\n"); f.flush()
                    print(row["id"], gap, row.get("end_in_new"), row.get("start_in_old"), row.get("error", ""))


if __name__ == "__main__":
    main()
