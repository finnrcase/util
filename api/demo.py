"""Same-origin web demo, using the Util engine and bundled sample inputs."""

import base64
import json
import logging
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from src.api.schemas import ExportRequest, OptimizeRequest
from src.api.service import build_export_response, build_optimize_response, execute_optimization


class handler(BaseHTTPRequestHandler):
    def reply(self, status, payload):
        body = json.dumps(payload, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def action(self):
        return parse_qs(urlsplit(self.path).query).get("action", [""])[0]

    def do_GET(self):
        if self.action() == "health":
            self.reply(200, {"status": "ok", "service": "util-api"})
        else:
            self.reply(404, {"detail": "Unknown demo endpoint."})

    def do_POST(self):
        action = self.action()
        if action not in {"optimize", "export"}:
            self.reply(404, {"detail": "Unknown demo endpoint."})
            return

        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 4096:
                raise ValueError("Send a JSON request up to 4 KB.")
            inputs = json.loads(self.rfile.read(length))
            if not isinstance(inputs, dict):
                raise ValueError("Expected a JSON object.")
            inputs.update(forecast_mode="demo", carbon_estimation_mode="forecast_only", current_time_override=None)
            request = OptimizeRequest.model_validate(inputs)
            if request.compute_hours_required > 23 or request.machine_watts > 500_000:
                raise ValueError("The sample supports up to 23 compute hours and 500,000 watts.")

            if action == "optimize":
                result = execute_optimization(request)
                response = build_optimize_response(request, result).model_dump(mode="json", exclude_none=True)
            else:
                with TemporaryDirectory(prefix="util-demo-") as directory:
                    export = ExportRequest(**request.model_dump(), export_root=directory)
                    response = build_export_response(export).model_dump(mode="json")
                    response["export_dir"] = ""
                    for artifact in response["artifacts"]:
                        csv_bytes = Path(artifact["path"]).read_bytes()
                        artifact["content_base64"] = base64.b64encode(csv_bytes).decode("ascii")
                        artifact["path"] = artifact["reference_path"] = artifact["filename"]
        except ValueError as error:
            self.reply(422, {"detail": str(error)})
            return
        except Exception:
            logging.exception("Util web demo request failed")
            self.reply(500, {"detail": "The sample scenario could not be processed."})
            return

        self.reply(200, response)
