"""Serve the built demo and its sample-data API on the local machine."""

from argparse import ArgumentParser
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from api.demo import handler


DIST = Path(__file__).resolve().parents[1] / "frontend" / "dist"


class DemoServer(handler, SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(DIST), **kwargs)

    def do_GET(self):
        if urlsplit(self.path).path == "/api/demo":
            super().do_GET()
        else:
            SimpleHTTPRequestHandler.do_GET(self)

    def do_POST(self):
        if urlsplit(self.path).path != "/api/demo":
            self.send_error(404)
            return
        super().do_POST()


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    if not (DIST / "index.html").is_file():
        parser.error("Build the dashboard first with npm --prefix frontend run build:web")
    with ThreadingHTTPServer(("127.0.0.1", args.port), DemoServer) as server:
        print(f"Open the Util demo at http://127.0.0.1:{args.port}/", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
