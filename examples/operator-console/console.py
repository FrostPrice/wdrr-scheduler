#!/usr/bin/env python3
"""Serve a workstation-only browser client for the WDRR management API."""

import argparse
from contextlib import suppress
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
from urllib.parse import parse_qsl, unquote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

HERE = Path(__file__).resolve().parent
DIST = HERE / "dist"
ASSETS = {
    "/": ("index.html", "text/html"),
    "/console.css": ("console.css", "text/css"),
    "/console.js": ("console.js", "text/javascript"),
}
CONTRACT_PATH = HERE.parent.parent / "crates/wdrr-scheduler-management/openapi.json"
SEGMENT = r"(?:[a-zA-Z0-9._~-]|%[a-fA-F0-9]{2})+"
MAX_BODY = 4096
MAX_RESPONSE = 1024 * 1024


def valid_value(value, schema, query=False):
    kind = schema["type"]
    if isinstance(kind, list):
        return any(valid_value(value, {**schema, "type": item}, query) for item in kind)
    if kind == "null":
        return value is None
    if kind == "integer":
        if query:
            if not re.fullmatch(r"[0-9]{1,10}", value):
                return False
            value = int(value)
        return type(value) is int and schema["minimum"] <= value <= schema["maximum"]
    if kind == "boolean":
        return type(value) is bool
    if kind == "string":
        if not isinstance(value, str) or not value or "\0" in value:
            return False
        if len(value.encode()) > schema.get("maxLength", 255):
            return False
        return "pattern" not in schema or re.fullmatch(schema["pattern"], value) is not None
    return False


def load_routes():
    contract = json.loads(CONTRACT_PATH.read_text())
    schemas = contract["components"]["schemas"]
    routes = []
    for path, methods in contract["paths"].items():
        pattern = "/".join(
            f"({SEGMENT})" if part.startswith("{") else re.escape(part)
            for part in path.split("/")
        )
        for method, operation in methods.items():
            if method not in ("get", "put", "post"):
                continue
            query = {
                param["name"]: param["schema"] for param in operation.get("parameters", [])
                if param["in"] == "query"
            }
            body = operation.get("requestBody")
            schema = None
            if body:
                ref = body["content"]["application/json"]["schema"]["$ref"]
                schema = schemas[ref.rsplit("/", 1)[-1]]
            routes.append((method.upper(), re.compile(pattern), query, schema))
    return routes, frozenset(schemas["ApiErrorCode"]["enum"]), schemas["ErrorDetails"]["properties"]


def resolve_route(routes, method, path, query):
    if query and not re.fullmatch(r"(?:[a-zA-Z0-9._~+&=-]|%[a-fA-F0-9]{2})+", query):
        raise ValueError
    for verb, pattern, params, body in routes:
        match = pattern.fullmatch(path)
        if method != verb or not match:
            continue
        for segment in match.groups():
            decoded = unquote(segment, errors="strict")
            if decoded in (".", "..") or "\0" in decoded or len(decoded.encode()) > 255:
                raise ValueError
        pairs = parse_qsl(query, keep_blank_values=True, strict_parsing=True,
                          errors="strict", max_num_fields=len(params))
        values = dict(pairs)
        if len(values) != len(pairs) or any(
            key not in params or not valid_value(value, params[key], query=True)
            for key, value in pairs
        ):
            raise ValueError
        if ("after_created_at" in values) != ("after_delivery_id" in values):
            raise ValueError
        return body
    raise LookupError


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ConsoleServer(ThreadingHTTPServer):
    def __init__(self, url, token, read_only):
        self.routes, self.error_codes, self.error_fields = load_routes()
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
        # The browser can abort polling requests when the active view changes.
        with suppress(BrokenPipeError, ConnectionResetError, TimeoutError):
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
            data = (DIST / name).read_bytes()
            if self.path == "/":
                data = data.replace(b"SESSION_KEY", self.server.session.encode())
            self.reply(200, mime, data)
        elif self.path == "/connection" and self.session_allowed():
            self.json_reply(200, {"url": self.server.url, "read_only": self.server.read_only})
        else:
            self.forward()

    def do_PUT(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def session_allowed(self):
        return (
            self.headers.get_all("Host") == [self.server.host]
            and self.headers.get_all("X-Console-Session") == [self.server.session]
            and self.headers.get_all("Origin", [self.server.origin]) == [self.server.origin]
        )

    def forward(self):
        if not self.session_allowed():
            self.json_reply(403, {"error": "invalid_local_session"})
            return

        path, _, query = self.path.partition("?")
        if not path.startswith("/api/"):
            self.json_reply(404, {"error": "unsupported_console_route"})
            return
        route = path.removeprefix("/api")
        try:
            schema = resolve_route(self.server.routes, self.command, route, query)
        except LookupError:
            self.json_reply(404, {"error": "unsupported_console_route"})
            return
        except ValueError:
            self.json_reply(400, {"error": "invalid_console_target"})
            return

        headers = {"Accept": "application/json", "Authorization": f"Bearer {self.server.token}"}
        body = None
        if self.command != "GET":
            if self.server.read_only or self.headers.get_all("Origin") != [self.server.origin]:
                self.json_reply(403, {"error": "console_write_disabled"})
                return
            try:
                lengths = self.headers.get_all("Content-Length", [])
                if len(lengths) != 1 or self.headers.get("Transfer-Encoding"):
                    raise ValueError
                size = int(lengths[0])
                if not 0 < size <= MAX_BODY or schema is None:
                    raise ValueError
                self.connection.settimeout(8)
                command = json.loads(self.rfile.read(size))
                if (
                    not isinstance(command, dict)
                    or command.keys() != set(schema["required"])
                    or any(not valid_value(value, schema["properties"][key])
                           for key, value in command.items())
                ):
                    raise ValueError
                body = json.dumps(command).encode()
            except (ValueError, OSError):
                self.json_reply(400, {"error": "invalid_console_command"})
                return
            headers["Content-Type"] = "application/json"

        mime = "text/plain" if route == "/metrics" else "application/json"
        headers["Accept"] = mime
        request = Request(self.server.url + route + ("?" + query if query else ""),
                          data=body, headers=headers, method=self.command)
        try:
            with self.server.upstream.open(request, timeout=8) as result:
                data = result.read(MAX_RESPONSE + 1)
                content_type = result.headers.get_content_type()
                status = result.status
        except HTTPError as error:
            self.upstream_error(error)
        except (URLError, OSError, HTTPException):
            self.json_reply(502, {"error": "management_api_unreachable"})
        else:
            if len(data) > MAX_RESPONSE or content_type != mime:
                self.json_reply(502, {"error": "unexpected_api_response"})
                return
            self.reply(status, mime, data)

    def upstream_error(self, error):
        status = error.code
        reply = {"error": "management_api_error"}
        with error:
            if error.headers.get_content_type() == "application/json":
                try:
                    data = error.read(MAX_BODY + 1)
                    if len(data) <= MAX_BODY:
                        payload = json.loads(data)["error"]
                        code = payload["code"]
                        if isinstance(code, str) and code in self.server.error_codes:
                            reply["error"] = code
                            details = payload.get("details")
                            if isinstance(details, dict):
                                fields = {
                                    key: value for key, value in details.items()
                                    if key in self.server.error_fields
                                    and valid_value(value, self.server.error_fields[key])
                                }
                                if fields:
                                    reply["details"] = fields
                except (ValueError, KeyError, TypeError, OSError, HTTPException):
                    pass
        self.json_reply(status if 400 <= status < 600 else 502, reply)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="Management API base URL")
    parser.add_argument("--read-only", action="store_true", help="Disable all management commands")
    parser.add_argument("--no-browser", action="store_true", help="Print the local URL without opening it")
    args = parser.parse_args()
    if any(not (DIST / name).is_file() for name, _ in ASSETS.values()):
        parser.error("Build the console first with npm ci and npm run build in examples/operator-console")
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
