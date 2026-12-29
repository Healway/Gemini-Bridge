import asyncio
import base64
import http.server
import json
import os
import sys
import threading
import types
import unittest
from unittest.mock import patch

from gemini_bridge.relay_client import RelayTunnelHandle


class _ReadyHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        return

    def do_GET(self):
        if self.path == "/healthz":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "6")
            self.end_headers()
            self.wfile.write(b"ready\n")
            return
        self.send_response(404)
        self.end_headers()


class _FakeWebSocket:
    def __init__(self, incoming, stop_event):
        self._incoming = list(incoming)
        self._stop_event = stop_event
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def recv(self):
        if self._incoming:
            return json.dumps(self._incoming.pop(0))
        await asyncio.sleep(0.05)
        self._stop_event.set()
        raise asyncio.TimeoutError()

    async def send(self, data):
        self.sent.append(json.loads(data))


class RelayClientLoopbackTests(unittest.TestCase):
    def test_serve_bypasses_system_proxy_for_local_loopback(self):
        server = http.server.HTTPServer(("127.0.0.1", 0), _ReadyHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        handle = RelayTunnelHandle.__new__(RelayTunnelHandle)
        handle.relay_url = "wss://relay.example.test/ws/tunnel"
        handle.relay_token = "gbr_test_token"
        handle.local_port = port
        handle.origin = ""
        handle.error = ""
        handle._stop_event = threading.Event()
        handle._ready_event = threading.Event()
        handle._exit_code = None
        handle._loop = None

        fake_ws = _FakeWebSocket(
            [
                {"type": "ready", "origin": "https://abc.relay.example.test"},
                {"type": "req", "id": "r1", "method": "GET", "path": "/healthz", "query": "", "headers": []},
            ],
            handle._stop_event,
        )

        fake_client_mod = types.ModuleType("websockets.asyncio.client")
        fake_client_mod.connect = lambda *args, **kwargs: fake_ws
        fake_asyncio_mod = types.ModuleType("websockets.asyncio")
        fake_asyncio_mod.client = fake_client_mod
        fake_ws_mod = types.ModuleType("websockets")
        fake_ws_mod.asyncio = fake_asyncio_mod

        import httpx
        seen_trust_env = []
        orig_async_client = httpx.AsyncClient

        def tracking_async_client(*args, **kwargs):
            seen_trust_env.append(kwargs.get("trust_env", True))
            return orig_async_client(*args, **kwargs)

        broken_proxy = "http://127.0.0.1:1"
        env_patch = {
            "HTTP_PROXY": broken_proxy,
            "http_proxy": broken_proxy,
            "HTTPS_PROXY": broken_proxy,
            "https_proxy": broken_proxy,
            "NO_PROXY": "",
            "no_proxy": "",
        }
        with (
            patch.dict(
                sys.modules,
                {
                    "websockets": fake_ws_mod,
                    "websockets.asyncio": fake_asyncio_mod,
                    "websockets.asyncio.client": fake_client_mod,
                },
            ),
            patch.dict(os.environ, env_patch),
            patch("gemini_bridge.relay_client.httpx.AsyncClient", side_effect=tracking_async_client),
        ):
            asyncio.run(handle._serve())

        self.assertEqual(seen_trust_env, [False])
        self.assertEqual(handle.origin, "https://abc.relay.example.test")
        res_start = next(m for m in fake_ws.sent if m.get("type") == "res_start" and m.get("id") == "r1")
        self.assertEqual(res_start["status"], 200)
        chunks = [base64.b64decode(m["data"]) for m in fake_ws.sent if m.get("type") == "res_chunk" and m.get("id") == "r1"]
        self.assertEqual(b"".join(chunks), b"ready\n")
        self.assertTrue(any(m.get("type") == "res_end" and m.get("id") == "r1" for m in fake_ws.sent))


if __name__ == "__main__":
    unittest.main()
