"""Serve only the project folder, bound to localhost."""
import http.server,os
from pathlib import Path
os.chdir(Path(__file__).resolve().parents[1])
print('Open http://127.0.0.1:8055/web/',flush=True)
http.server.ThreadingHTTPServer(('127.0.0.1',8055),http.server.SimpleHTTPRequestHandler).serve_forever()
