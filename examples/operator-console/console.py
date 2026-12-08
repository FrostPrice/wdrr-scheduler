#!/usr/bin/env python3
"""Serve a workstation-only browser client for the WDRR management API."""

import argparse
import getpass
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
from threading import Thread
import warnings
import webbrowser
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

HERE = Path(__file__).resolve().parent
ASSETS = {
    "/": ("index.html", "text/html"),
    "/console.css": ("console.css", "text/css"),
    "/console.js": ("console.js", "text/javascript"),
}
SEGMENT = r"(?:[a-zA-Z0-9._~-]|%[a-fA-F0-9]{2})+"
PARTITION = rf"/v1/partitions/{SEGMENT}/{SEGMENT}/{SEGMENT}"
QUEUE = rf"{PARTITION}/queues/{SEGMENT}"
READ_PATH = re.compile(
    rf"{PARTITION}/(?:health|eligibility|queues)|{QUEUE}/(?:dispatch|jobs/{SEGMENT})"
)
HOLD_PATH = re.compile(rf"{QUEUE}/hold")
PARTITION_QUERY = re.compile(rf"{PARTITION}/(eligibility|queues)")
READ_QUERY = {
    "eligibility": re.compile(r"limit=100"),
    "queues": re.compile(r"limit=50(?:&after_ring_position=[1-9][0-9]{0,18})?"),
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ConsoleServer(ThreadingHTTPServer):
    def __init__(self, url, token, read_only):
        super().__init__(("127.0.0.1", 0), ConsoleHandler)
        self.host = f"127.0.0.1:{self.server_port}"
        self.origin = f"http://{self.host}"
        self.url = url
        self.token = token
        self.read_only = read_only
        self.session = secrets.token_hex(32)
        self.upstream = build_opener(ProxyHandler({}), NoRedirect())


class ConsoleHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Request paths can contain operator-scoped identifiers.
        pass

    def reply(self, status, mime, body):
        self.send_response(status)
        self.send_header("Content-Type", f"{mime}; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'self'; style-src 'self'; "
            "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        )
        self.end_headers()
        self.wfile.write(body)

    def json_reply(self, status, payload):
        self.reply(status, "application/json", json.dumps(payload).encode())

    def do_GET(self):
        if self.headers.get_all("Host") != [self.server.host]:
            self.json_reply(403, {"error": "invalid_local_host"})
            return

        if self.path in ASSETS:
            name, mime = ASSETS[self.path]
            data = (HERE / name).read_bytes()
            if self.path == "/":
                data = data.replace(b"SESSION_KEY", self.server.session.encode())
            self.reply(200, mime, data)
        elif self.path == "/connection" and self.session_allowed():
            self.json_reply(200, {"url": self.server.url, "read_only": self.server.read_only})
        else:
            self.forward()

    def do_PUT(self):
        self.forward()

    def session_allowed(self):
        return (
            self.headers.get_all("Host") == [self.server.host]
            and self.headers.get_all("X-Console-Session") == [self.server.session]
            and self.headers.get("Origin", self.server.origin) == self.server.origin
        )

    def forward(self):
        if not self.session_allowed():
            self.json_reply(403, {"error": "invalid_local_session"})
            return

        path, _, query = self.path.partition("?")
        route = path.removeprefix("/api")
        read = self.command == "GET"
        query_endpoint = PARTITION_QUERY.fullmatch(route) if read else None
        query_pattern = READ_QUERY[query_endpoint[1]] if query_endpoint else None
        if (
            not path.startswith("/api/")
            or not (READ_PATH if read else HOLD_PATH).fullmatch(route)
            or any(unquote(segment) in (".", "..") for segment in route.split("/"))
            or (not query_pattern.fullmatch(query) if query_pattern else bool(query))
        ):
            self.json_reply(404, {"error": "unsupported_console_route"})
            return

        headers = {"Accept": "application/json", "Authorization": f"Bearer {self.server.token}"}
        body = None
        if not read:
            if self.server.read_only or self.headers.get("Origin") != self.server.origin:
                self.json_reply(403, {"error": "console_write_disabled"})
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError
                command = json.loads(self.rfile.read(size))
                if (
                    not isinstance(command, dict)
                    or command.keys() != {"held", "reason"}
                    or type(command["held"]) is not bool
                    or not isinstance(command["reason"], str)
                    or not command["reason"].strip()
                ):
                    raise ValueError
                body = json.dumps(command).encode()
            except ValueError:
                self.json_reply(400, {"error": "invalid_hold_command"})
                return
            headers["Content-Type"] = "application/json"

        request = Request(self.server.url + route + ("?" + query if query else ""),
                          data=body, headers=headers, method=self.command)
        try:
            with self.server.upstream.open(request, timeout=8) as result:
                data = result.read(1024 * 1024 + 1)
                mime = result.headers.get_content_type()
                status = result.status
        except HTTPError as error:
            with error:
                status = error.code
            self.json_reply(status if 400 <= status < 600 else 502, {"error": "management_api_error"})
        except (URLError, OSError, HTTPException):
            self.json_reply(502, {"error": "management_api_unreachable"})
        else:
            if len(data) > 1024 * 1024 or mime != "application/json":
                self.json_reply(502, {"error": "unexpected_api_response"})
                return
            self.reply(status, mime, data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="Management API base URL")
    parser.add_argument("--read-only", action="store_true", help="Disable queue commands")
    parser.add_argument("--no-browser", action="store_true", help="Print the local URL without opening it")
    args = parser.parse_args()
    url = args.url.rstrip("/")
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        parser.error("Invalid management API URL")
    if (
        not parsed.hostname or parsed.username is not None or parsed.query or parsed.fragment
        or "?" in url or "#" in url or any(c.isspace() for c in url) or port == 0
        or not (parsed.scheme == "https" or (
            parsed.scheme == "http" and parsed.hostname in ("127.0.0.1", "::1", "localhost")
        ))
    ):
        parser.error("Use an HTTPS management URL or an explicit loopback HTTP URL")
    token = os.environ.pop("WDRR_MANAGEMENT_TOKEN", None)
    if not token:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            try:
                token = getpass.getpass("Management bearer token: ")
            except (getpass.GetPassWarning, EOFError):
                parser.error("Use an interactive terminal or set WDRR_MANAGEMENT_TOKEN")
    if not re.fullmatch(r"[A-Za-z0-9._~+/=-]+", token):
        parser.error("Enter a valid bearer token")
    with ConsoleServer(url, token, args.read_only) as server:
        print(f"Open {server.origin} in your browser", flush=True)
        if not args.no_browser:
            Thread(target=webbrowser.open, args=(server.origin,), daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
