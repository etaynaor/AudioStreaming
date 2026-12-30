#!/usr/bin/env python3
"""run.py <old-binary> <new-binary> <stations.json> <out.jsonl> [rounds] [modes]

Plays every curated station through a local relay that imitates leaving Wi-Fi:
  dead    the connection goes quiet with no error; new ones get through after GAP s
  reset   the connection is cut with an error; new ones get through after GAP s
  none    nothing happens (start time, false alarms and data use)
Connections made after the cut get RTT seconds of extra delay, like mobile data.
Old and new player take turns.
"""
import http.client, json, socket, ssl, struct, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin, urlsplit

CUT, GAP, RTT, RUN = 25.0, 1.0, 0.3, 60.0

# Like the player does, avoid waiting on an IPv6 address that does not answer.
_resolve = socket.getaddrinfo


def ipv4_first(*args, **kwargs):
    return sorted(_resolve(*args, **kwargs), key=lambda r: r[0] != socket.AF_INET)


socket.getaddrinfo = ipv4_first


class Relay:
    """One upstream station, one player."""

    def __init__(self, url, mode):
        self.url, self.mode, self.requests, self.bytes = url, mode, [], 0
        self.cut_at = None
        self.stopped = False
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                client, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(client,), daemon=True).start()

    def is_cut(self):
        return self.mode != "none" and self.cut_at and time.time() >= self.cut_at

    def open(self, headers):
        url = self.url
        for _ in range(6):
            u = urlsplit(url)
            cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
            kw = {"context": ssl.create_default_context()} if u.scheme == "https" else {}
            c = cls(u.hostname, u.port, timeout=20, **kw)
            c.request("GET", (u.path or "/") + ("?" + u.query if u.query else ""), headers=headers)
            r = c.getresponse()
            if r.status in (301, 302, 303, 307, 308):
                url = urljoin(url, r.getheader("Location")); c.close(); continue
            return c, r
        raise RuntimeError("redirects")

    def serve(self, client):
        try:
            head = b""
            while b"\r\n\r\n" not in head:
                part = client.recv(4096)
                if not part:
                    return
                head += part
            first = self.cut_at is None
            if first:
                self.cut_at = time.time() + CUT
            opened = time.time()
            self.requests.append(round(opened - self.cut_at, 2))
            if self.is_cut():
                time.sleep(max(0, self.cut_at + GAP - opened) + RTT)
            wanted = {"user-agent", "icy-metadata", "accept", "accept-encoding", "range"}
            headers = {k.strip(): v.strip() for k, _, v in
                       (l.partition(":") for l in head.decode("latin1").split("\r\n")[1:]) if k.strip().lower() in wanted}
            upstream, r = self.open(headers)
            out = f"HTTP/1.1 {r.status} OK\r\nConnection: close\r\n"
            for k, v in r.getheaders():
                if k.lower() in ("content-type", "content-length", "accept-ranges", "server") or k.lower().startswith("ic"):
                    out += f"{k}: {v}\r\n"
            client.sendall((out + "\r\n").encode("latin1"))
            before = time.time() < self.cut_at
            if before and self.mode == "reset":
                # From its own thread: a station that sends in bursts would
                # otherwise be cut only when its next burst arrives.
                threading.Timer(self.cut_at - time.time(), self.reset, (client,)).start()
            while not self.stopped:
                data = r.read1(8192)
                if before and self.is_cut():
                    if self.mode == "dead":
                        while not self.stopped:
                            time.sleep(0.2)
                    return
                if not data:
                    return
                client.sendall(data)
                self.bytes += len(data)
            upstream.close()
        except (OSError, RuntimeError, http.client.HTTPException):
            pass
        finally:
            client.close()

    @staticmethod
    def reset(client):
        try:
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        except OSError:
            pass
        client.close()

    def stop(self):
        self.stopped = True
        self.sock.close()


def one(binary, station, mode):
    relay = Relay(station["url"], mode)
    need = "6" if station["id"] == "radio-raheem" else "1"
    try:
        p = subprocess.run([binary, f"http://127.0.0.1:{relay.port}/s", need, str(RUN)],
                           capture_output=True, text=True, timeout=RUN + 30)
        row = json.loads(p.stdout.strip().splitlines()[-1])
    except Exception as e:
        row = {"error": repr(e)}
    relay.stop()
    row.update(bytes=relay.bytes, requests=relay.requests)
    return row


def main():
    old, new, path, out = sys.argv[1:5]
    rounds = int(sys.argv[5]) if len(sys.argv) > 5 else 1
    modes = (sys.argv[6] if len(sys.argv) > 6 else "dead,reset,none").split(",")
    data = json.load(open(path))
    data = data if isinstance(data, list) else data["stations"]
    stations = [{"id": s["id"], "url": s["primary_stream_url"]} for s in data]
    with open(out, "a") as f:
        for n in range(rounds):
            for mode in modes:
                for label, binary in ((("old", old), ("new", new)) if n % 2 == 0 else (("new", new), ("old", old))):
                    # Eight at a time: each is one muted player, light on the Mac.
                    with ThreadPoolExecutor(8) as pool:
                        rows = pool.map(lambda s: (s, one(binary, s, mode)), stations)
                        for s, row in rows:
                            row.update(id=s["id"], mode=mode, label=label, round=n)
                            f.write(json.dumps(row) + "\n"); f.flush()


if __name__ == "__main__":
    main()
