#!/usr/bin/env python3
"""
LurraLab - Development HTTP Server with HTTP Range Requests support.
Required for local testing of PMTiles and GeoParquet.
"""

import http.server
import os
import re
import sys

RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")


class RangeRequestHandler(http.server.SimpleHTTPRequestHandler):
    """HTTP Handler with support for single Range: bytes=... (RFC 7233)."""

    def end_headers(self):
        # Runs after the status line has been written, so it's safe for all responses.
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Range, Content-Type")
        self.send_header("Access-Control-Expose-Headers",
                         "Content-Range, Content-Length, Accept-Ranges")
        super().end_headers()

    def do_OPTIONS(self):
        self.send_response(204)
        self.end_headers()

    def send_head(self):
        if self.path.split("?", 1)[0] == "/":
            self.send_response(302)
            self.send_header("Location", "/web/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return None

        range_header = self.headers.get("Range")
        if not range_header:
            return super().send_head()

        path = self.translate_path(self.path)
        if not os.path.isfile(path):
            return super().send_head()  # dirs / 404 handled by base class

        m = RANGE_RE.match(range_header.strip())
        if not m or (m.group(1) == "" and m.group(2) == ""):
            return super().send_head()  # unsupported/multi-range: send full file (allowed by RFC)

        file_size = os.path.getsize(path)
        start_str, end_str = m.groups()
        if start_str == "":                      # suffix range: last N bytes
            start = max(0, file_size - int(end_str))
            end = file_size - 1
        else:
            start = int(start_str)
            end = int(end_str) if end_str else file_size - 1
        end = min(end, file_size - 1)            # clamp per RFC 7233

        if start >= file_size or start > end:
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{file_size}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return None

        content_length = end - start + 1
        f = open(path, "rb")
        f.seek(start)
        self.send_response(206)
        self.send_header("Content-Type", self.guess_type(path))
        self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
        self.send_header("Content-Length", str(content_length))
        self.end_headers()
        return HTTPRangeFile(f, content_length)


class HTTPRangeFile:
    def __init__(self, file_obj, length):
        self.file = file_obj
        self.remaining = length

    def read(self, size=-1):
        if self.remaining <= 0:
            return b""
        if size < 0 or size > self.remaining:
            size = self.remaining
        data = self.file.read(size)
        self.remaining -= len(data)
        return data

    def close(self):
        self.file.close()


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8090
    root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    os.chdir(root_dir)

    httpd = http.server.ThreadingHTTPServer(("", port), RangeRequestHandler)
    print(f"[*] Serving '{root_dir}' on http://localhost:{port} with Byte Range support...")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n[+] Server stopped.")
