import http.server
import os
from pathlib import Path
import socketserver
import sys
import threading


def watch_parent():
    sys.stdin.buffer.read()
    os._exit(0)


threading.Thread(target=watch_parent, daemon=True).start()

# Static files need no hostname lookup while binding the local test server.
with socketserver.ThreadingTCPServer(("127.0.0.1", 0), http.server.SimpleHTTPRequestHandler) as server:
    Path(sys.argv[1]).write_text(str(server.server_address[1]), encoding="ascii")
    server.serve_forever()
