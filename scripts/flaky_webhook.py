#!/usr/bin/env python3
"""Webhook receiver for validation runs that fails on purpose.

Returns 503 for a share of requests, hangs on a smaller share (to hit the client timeout), and
records the Idempotency-Key of every request it accepted, one per line.

    python3 scripts/flaky_webhook.py --port 8765 --fail 0.3 --hang 0.02 --out out/webhook_keys.txt
"""

import argparse
import random
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

lock = threading.Lock()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--fail", type=float, default=0.3, help="share of requests answered with 503")
    p.add_argument("--hang", type=float, default=0.0, help="share of requests that sleep past the timeout")
    p.add_argument("--hang-secs", type=float, default=8.0)
    p.add_argument("--out", required=True)
    p.add_argument("--seed", type=int, default=7)
    args = p.parse_args()
    rng = random.Random(args.seed)
    out = open(args.out, "a", buffering=1)
    stats = {"ok": 0, "fail": 0, "hang": 0}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("content-length", 0)))
            with lock:
                r = rng.random()
            if r < args.hang:
                stats["hang"] += 1
                time.sleep(args.hang_secs)
                self.send_response(503)
                self.end_headers()
                return
            if r < args.hang + args.fail:
                stats["fail"] += 1
                self.send_response(503)
                self.end_headers()
                return
            with lock:
                out.write(self.headers["idempotency-key"] + "\n")
                stats["ok"] += 1
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    # Background jobs ignore SIGINT in non-interactive shells, so stop on SIGTERM as well.
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        print(f"accepted {stats['ok']}, failed {stats['fail']}, hung {stats['hang']}", flush=True)


if __name__ == "__main__":
    main()
