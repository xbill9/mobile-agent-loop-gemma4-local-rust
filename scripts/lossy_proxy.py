#!/usr/bin/env python3
"""Forward HTTP to a host, but lose the reply to one 'arrive' request.

    lossy_proxy.py PORT TARGET_PORT FLAG_FILE

While FLAG_FILE exists, the next arrival is delivered and its reply dropped;
the file is then removed. This is the case where the sender cannot know
whether the agent got there.
"""
import http.client
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, TARGET, FLAG = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]


class Proxy(BaseHTTPRequestHandler):
    def forward(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        up = http.client.HTTPConnection("127.0.0.1", TARGET, timeout=30)
        try:
            up.request(self.command, self.path, body, dict(self.headers))
            r = up.getresponse()
            data = r.read()
        except OSError:
            self.close_connection = True
            return
        if b'"arrive"' in body and os.path.exists(FLAG):
            os.remove(FLAG)
            self.close_connection = True
            return
        self.send_response(r.status)
        for k, v in r.getheaders():
            if k.lower() not in ("transfer-encoding", "content-length", "connection", "date"):
                self.send_header(k, v)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = forward

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Proxy).serve_forever()
