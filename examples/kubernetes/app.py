"""A small web app with three worker processes that share one podcache.

GET /users/42     read a user, from the cache if possible
DELETE /users/42  pretend the user changed, so every pod forgets it
GET /stats        cache counters
"""

import json
import os
import signal
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from podcache import PodCache

WORKERS = 3


def slow_database(user_id):
    time.sleep(0.5)
    return {"id": user_id, "loaded_at": time.time(), "loaded_by": f"{os.uname().nodename}/{os.getpid()}"}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/stats":
            return self.reply(200, cache.stats())
        if self.path.startswith("/users/"):
            user_id = self.path.rsplit("/", 1)[1]
            return self.reply(200, cache.get_or_load(f"user:{user_id}", lambda: slow_database(user_id), ttl=300))
        self.reply(404, {"error": "not found"})

    def do_DELETE(self):
        cache.delete("user:" + self.path.rsplit("/", 1)[1])
        self.reply(200, {"deleted": True})

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("", 8080), Handler)
cache = PodCache.open(max_memory="64mb", bus_url=os.environ.get("BUS_URL", ""))
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
for _ in range(WORKERS - 1):
    if os.fork() == 0:
        break
server.serve_forever()
