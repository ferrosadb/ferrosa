# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Replay the recorded Elasticsearch exchange and verify every nmbrs request."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread

import gate
import search


def replay(binary):
    gate.check_fixtures()
    rows = search.reference()
    errors = []
    pending = iter(rows)

    class Handler(BaseHTTPRequestHandler):
        def dispatch(self):
            row = next(pending, None)
            if row is None:
                errors.append(f"unexpected {self.command} {self.path}")
                self.send_error(400)
                return
            fields = row["fields"]
            path = (
                fields["uri"].removeprefix("{endpoint}").replace("{idx}", search.INDEX)
            )
            body = fields.get("body", "").replace("{idx}", search.INDEX)
            body = body.replace(r"\{", "{").replace(r"\}", "}")
            size = int(self.headers.get("Content-Length", 0))
            if (
                self.command != fields["method"]
                or self.path != path
                or size != len(body.encode())
                or self.rfile.read(size) != body.encode()
                or (body and self.headers.get_content_type() != fields["content_type"])
            ):
                errors.append(
                    f"{row['op']}: unexpected request {self.command} {self.path}"
                )
                self.send_error(400)
                return
            payload = (
                b"" if self.command == "HEAD" else json.dumps(row["body"]).encode()
            )
            self.send_response(int(fields["ok_status"]))
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = dispatch

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            actual = search.run(
                binary, f"http://127.0.0.1:{server.server_port}", search.INDEX
            )
        finally:
            server.shutdown()
            thread.join()
    errors.extend(f"missing {row['op']}" for row in pending)
    errors.extend(search.compare(actual, rows))
    if errors:
        raise ValueError("\n".join(errors))
    print(f"Verified {len(rows)} HTTP requests and replayed responses")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nmbrs-bin", required=True, type=Path)
    replay(parser.parse_args().nmbrs_bin)
