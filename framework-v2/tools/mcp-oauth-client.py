#!/usr/bin/env python3
"""Verify MCP OAuth discovery, registration, browser PKCE, and refresh."""
import argparse
import base64
import hashlib
import json
import re
import secrets
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen


def read_json(url, **kwargs):
    with urlopen(Request(url, **kwargs), timeout=20) as response:
        return json.load(response)


def rpc(url, payload, token=None, session=None):
    headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if session:
        headers["Mcp-Session-Id"] = session
    return urlopen(Request(url, data=json.dumps(payload).encode(), headers=headers), timeout=20)


def rpc_result(response):
    if response.headers.get_content_type() == "text/event-stream":
        for line in response:
            if line.startswith(b"data:"):
                message = json.loads(line[5:])
                if "id" in message:
                    break
        else:
            raise SystemExit("MCP stream ended without a response")
    else:
        message = json.load(response)
    if "error" in message or "result" not in message:
        raise SystemExit("MCP returned an unsuccessful JSON-RPC response")
    return message["result"]


def discover(url, initialize):
    try:
        with rpc(url, initialize):
            raise SystemExit("Expected an HTTP 401 bearer challenge")
    except HTTPError as error:
        challenge = error.headers.get("WWW-Authenticate", "")
        metadata = re.search(r'resource_metadata="([^"]+)"', challenge)
        if error.code != 401 or not metadata:
            raise SystemExit("Expected HTTP 401 with resource_metadata")
    resource = read_json(metadata[1])
    issuer = resource["authorization_servers"][0]
    parts = urlsplit(issuer)
    for endpoint in [
        f"{parts.scheme}://{parts.netloc}/.well-known/oauth-authorization-server{parts.path.rstrip('/')}",
        f"{issuer.rstrip('/')}/.well-known/openid-configuration",
    ]:
        try:
            server = read_json(endpoint)
        except HTTPError:
            continue
        if server.get("issuer") == issuer:
            print(f"Discovered authorization server {issuer}")
            return resource["resource"], server
    raise SystemExit("Issuer metadata unavailable")


def run(args):
    initialize = {"jsonrpc": "2.0", "method": "initialize", "id": 1, "params": {
        "protocolVersion": "2025-06-18", "capabilities": {},
        "clientInfo": {"name": "emcp-verifier", "version": "1"}}}
    resource, server = discover(args.mcp_url, initialize)
    state = secrets.token_urlsafe(24)
    callback = {}

    class Callback(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # The callback URL contains a one-time code.

        def do_GET(self):
            parts = urlsplit(self.path)
            query = parse_qs(parts.query)
            if parts.path != "/callback" or query.get("state") != [state]:
                self.send_error(400)
                return
            callback.update(query)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"Return to the terminal.")

    with HTTPServer(("127.0.0.1", 0), Callback) as listener:
        redirect = f"http://127.0.0.1:{listener.server_port}/callback"
        registration = {"client_name": args.client_name, "redirect_uris": [redirect],
                        "grant_types": ["authorization_code", "refresh_token"],
                        "response_types": ["code"], "token_endpoint_auth_method": "none"}
        client = read_json(server["registration_endpoint"], data=json.dumps(registration).encode(),
                           headers={"Content-Type": "application/json"})
        client_id = client["client_id"]
        print(f"Registered public client {client_id}")
        if args.stop_before_login:
            return
        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        params = {"client_id": client_id, "redirect_uri": redirect, "response_type": "code",
                  "scope": args.scope, "resource": resource, "state": state,
                  "code_challenge": challenge, "code_challenge_method": "S256"}
        if not webbrowser.open(server["authorization_endpoint"] + "?" + urlencode(params)):
            raise SystemExit("Could not open a browser")
        print("Sign in in the browser.")
        deadline = time.monotonic() + 420
        listener.timeout = 1
        while not callback and time.monotonic() < deadline:
            listener.handle_request()
    if not callback.get("code"):
        raise SystemExit("Browser sign-in did not complete")

    def exchange(**form):
        form.update(client_id=client_id, resource=resource)
        return read_json(server["token_endpoint"], data=urlencode(form).encode())

    tokens = exchange(grant_type="authorization_code", code=callback["code"][0],
                      code_verifier=verifier, redirect_uri=redirect)
    with rpc(args.mcp_url, initialize, tokens["access_token"]) as response:
        rpc_result(response)
        session = response.headers.get("Mcp-Session-Id")
    for method in ["notifications/initialized", "tools/list"]:
        payload = {"jsonrpc": "2.0", "method": method}
        if method == "tools/list":
            payload["id"] = 2
        with rpc(args.mcp_url, payload, tokens["access_token"], session) as response:
            if method == "tools/list":
                rpc_result(response)
            print(f"{method} HTTP {response.status}")
    if not tokens.get("refresh_token"):
        raise SystemExit("Provider did not issue a refresh token")
    refreshed = exchange(grant_type="refresh_token", refresh_token=tokens["refresh_token"])
    with rpc(args.mcp_url, initialize, refreshed["access_token"]) as response:
        rpc_result(response)
        print(f"Refreshed access token accepted (HTTP {response.status})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mcp_url")
    parser.add_argument("--scope", default="openid profile email offline_access")
    parser.add_argument("--client-name", default="emcp verification client")
    parser.add_argument("--stop-before-login", action="store_true")
    try:
        run(parser.parse_args())
    except HTTPError as error:
        raise SystemExit(f"HTTP request failed ({error.code})") from None
    except (URLError, ValueError, KeyError, TimeoutError):
        raise SystemExit("Invalid provider response or connection failure") from None
