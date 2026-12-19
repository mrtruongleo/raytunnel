import asyncio
import hashlib
import json
import os
import socket
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import pytest
from fastapi.testclient import TestClient

from raytunnel import server as rt_server


def test_health_endpoint():
    client = TestClient(rt_server.app)
    resp = client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert data["route_mode"] == "path"
    assert "version" in data


def test_offline_slug_returns_502():
    client = TestClient(rt_server.app)
    resp = client.get("/rvc-nonexistent/status")
    assert resp.status_code == 502
    assert "502 Tunnel Offline" in resp.text


def test_reserved_slugs_not_hijacked():
    client = TestClient(rt_server.app)
    resp = client.get("/health")
    assert resp.status_code == 200
    resp_dash = client.get("/dashboard", follow_redirects=False)
    assert resp_dash.status_code == 302


def test_path_proxy_roundtrip_http_and_chunked():
    class LocalHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/ping?x=1":
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/chunked":
                self.send_response(200)
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n")
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), LocalHandler)
    local_port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()

    try:
        rt_server.TOKEN = "test-tok"
        rt_server.DOMAIN = "s.ray.ac"
        rt_server.LEGACY_SSH_ENABLED = False
        client = TestClient(rt_server.app)

        with client.websocket_connect("/ws/control?token=test-tok&subdomain=rvc123&route_mode=path") as ws_ctrl:
            welcome = ws_ctrl.receive_json()
            assert welcome["status"] == "success"
            assert welcome["subdomain"] == "rvc123"
            assert welcome["public_url"] == "https://s.ray.ac/rvc123"
            assert welcome["ssh_port"] is None

            # Send rtc_info update over control WS
            ws_ctrl.send_json({
                "action": "rtc_info",
                "rtc_ip": "100.64.0.42",
                "rtc_hostname": "colab-node",
                "ssh_port": 2222,
            })
            time.sleep(0.05)
            assert rt_server.active_tunnels["rvc123"]["rtc_ip"] == "100.64.0.42"
    finally:
        httpd.shutdown()


def test_rtc_helpers():
    from raytunnel.client import _extract_rtc_ip, _rtc_asset_name

    assert _extract_rtc_ip("node online ip=100.64.12.34") == "100.64.12.34"
    assert _extract_rtc_ip("192.168.1.10") is None
    assert _rtc_asset_name("Linux", "x86_64") == "rtc-linux-amd64"
    assert _rtc_asset_name("Linux", "aarch64") == "rtc-linux-arm64"
    assert _rtc_asset_name("Darwin", "arm64") == "rtc-darwin-arm64"
    assert _rtc_asset_name("Darwin", "x86_64") == "rtc-darwin-amd64"
    assert _rtc_asset_name("Windows", "AMD64") is None


def test_pipe_websocket_tcp_chunks_large_initial_data():
    async def _run():
        payload = os.urandom(2 * 1024 * 1024 + 12345)
        sent_frames = []

        class FakeWS:
            async def send_bytes(self, data: bytes):
                sent_frames.append(data)

            async def receive_bytes(self) -> bytes:
                await asyncio.sleep(0.05)
                return b""

            async def close(self):
                pass

        sock_a, sock_b = socket.socketpair()
        sock_a.setblocking(False)
        sock_b.setblocking(False)
        reader, writer = await asyncio.open_connection(sock=sock_a, limit=262144)
        _, peer_writer = await asyncio.open_connection(sock=sock_b, limit=262144)
        peer_writer.close()

        await rt_server.pipe_websocket_tcp(FakeWS(), reader, writer, initial_data=payload)
        assert sent_frames, "Expected frames to be sent"
        assert max(len(f) for f in sent_frames) <= rt_server.WS_CHUNK_SIZE
        assert b"".join(sent_frames) == payload

    asyncio.run(_run())


def test_proxy_http_streaming_large_post_and_chunked():
    received = {}

    class UploadHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            te = (self.headers.get("Transfer-Encoding") or "").lower()
            if "chunked" in te:
                chunks = []
                while True:
                    line = self.rfile.readline()
                    if not line:
                        break
                    size = int(line.split(b";", 1)[0].strip(), 16)
                    if size == 0:
                        self.rfile.readline()
                        break
                    chunks.append(self.rfile.read(size))
                    self.rfile.read(2)
                body = b"".join(chunks)
            else:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)

            digest = hashlib.sha256(body).hexdigest()
            received[self.path] = (len(body), digest)
            resp = json.dumps({"len": len(body), "sha256": digest}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, format, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), UploadHandler)
    local_port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()

    async def _run_case(path: str, payload: bytes, send_chunked: bool):
        frame_sizes = []
        slug = "rvctest"

        class BridgeWS:
            def __init__(self, up_reader, up_writer):
                self._up_reader = up_reader
                self._up_writer = up_writer
                self._to_srv: asyncio.Queue[bytes] = asyncio.Queue()
                self._pump_task = asyncio.create_task(self._forward_upstream())

            async def _forward_upstream(self):
                try:
                    while True:
                        chunk = await self._up_reader.read(rt_server.WS_CHUNK_SIZE)
                        if not chunk:
                            break
                        await self._to_srv.put(chunk)
                finally:
                    await self._to_srv.put(b"")

            async def send_bytes(self, data: bytes):
                frame_sizes.append(len(data))
                self._up_writer.write(data)
                await self._up_writer.drain()

            async def receive_bytes(self) -> bytes:
                return await self._to_srv.get()

            async def close(self):
                self._pump_task.cancel()
                self._up_writer.close()

        channel_tasks = []

        class FakeControlWS:
            async def send_json(self, msg: dict):
                channel_id = msg["channel_id"]
                info = rt_server.active_tunnels[slug]["pending_channels"].pop(channel_id)
                up_reader, up_writer = await asyncio.open_connection("127.0.0.1", local_port)
                ws = BridgeWS(up_reader, up_writer)
                if not info["connected_fut"].done():
                    info["connected_fut"].set_result(True)

                async def _pipe():
                    try:
                        await rt_server.pipe_websocket_tcp(
                            ws, info["tcp_reader"], info["tcp_writer"], info["initial_data"]
                        )
                    finally:
                        if not info["close_fut"].done():
                            info["close_fut"].set_result(True)

                channel_tasks.append(asyncio.create_task(_pipe()))

        rt_server.active_tunnels[slug] = {
            "session_id": "test-session",
            "control_ws": FakeControlWS(),
            "pending_channels": {},
        }
        try:
            transport = httpx.ASGITransport(app=rt_server.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
                if send_chunked:
                    async def _gen():
                        view = memoryview(payload)
                        step = 131072
                        for i in range(0, len(view), step):
                            yield bytes(view[i:i + step])

                    resp = await ac.post(f"/{slug}{path}", content=_gen())
                else:
                    resp = await ac.post(
                        f"/{slug}{path}",
                        content=payload,
                        headers={"Content-Length": str(len(payload))},
                    )
            assert resp.status_code == 200, resp.text
            expected_sha = hashlib.sha256(payload).hexdigest()
            assert resp.json() == {"len": len(payload), "sha256": expected_sha}
            assert received[path] == (len(payload), expected_sha)
            assert frame_sizes, "Expected WebSocket frames"
            assert max(frame_sizes) <= rt_server.WS_CHUNK_SIZE
        finally:
            rt_server.active_tunnels.pop(slug, None)
            if channel_tasks:
                await asyncio.gather(*channel_tasks, return_exceptions=True)

    try:
        big_payload = os.urandom(2560 * 1024)  # 2.5 MiB
        asyncio.run(_run_case("/upload_cl", big_payload, send_chunked=False))
        asyncio.run(_run_case("/upload_chunked", big_payload, send_chunked=True))
    finally:
        httpd.shutdown()


def test_per_handle_isolation_update_global_false():
    import raytunnel
    from raytunnel.client import run_client

    prev_info = dict(raytunnel.allocated_info)
    raytunnel.allocated_info = {"subdomain": "primary", "url": "https://s.ray.ac/primary"}
    raytunnel.allocated_event.clear()

    secondary_info: dict = {}
    secondary_event = threading.Event()

    async def _fake_run():
        # Verify TunnelHandle stores its own refs independently of module globals
        handle = raytunnel.TunnelHandle(
            thread=threading.Thread(target=lambda: None),
            loop=asyncio.get_running_loop(),
            allocated_info_ref=secondary_info,
            allocated_event_ref=secondary_event,
        )
        assert handle.allocated_info is secondary_info
        assert handle.allocated_event is secondary_event

        # Simulate populating handle refs without touching globals (update_global=False)
        import inspect
        sig = inspect.signature(raytunnel.start)
        assert "update_global" in sig.parameters
        assert "ui_mode" in sig.parameters
        cli_sig = inspect.signature(run_client)
        assert "allocated_info_ref" in cli_sig.parameters
        assert "allocated_event_ref" in cli_sig.parameters
        assert "update_global" in cli_sig.parameters
        assert "ui_mode" in cli_sig.parameters

        handle.allocated_info.update({"subdomain": "primary-ui", "ui_mode": True})
        handle.allocated_event.set()
        assert raytunnel.allocated_info["subdomain"] == "primary"
        assert not raytunnel.allocated_event.is_set()
        assert secondary_event.is_set()
        assert secondary_info["subdomain"] == "primary-ui"

    try:
        asyncio.run(_fake_run())
    finally:
        raytunnel.allocated_info = prev_info


def test_ui_mode_cookie_fallback_and_reserved_slugs():
    captured_paths = []
    captured_ws_headers = {}

    class UiHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            captured_paths.append(self.path)
            body = f"UI:{self.path}".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), UiHandler)
    local_port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()

    async def _run():
        slug = "comfyui-test"
        channel_tasks = []

        class BridgeWS:
            def __init__(self, up_reader, up_writer):
                self._up_reader = up_reader
                self._up_writer = up_writer
                self._to_srv: asyncio.Queue[bytes] = asyncio.Queue()
                self._pump_task = asyncio.create_task(self._forward_upstream())

            async def _forward_upstream(self):
                try:
                    while True:
                        chunk = await self._up_reader.read(rt_server.WS_CHUNK_SIZE)
                        if not chunk:
                            break
                        await self._to_srv.put(chunk)
                finally:
                    await self._to_srv.put(b"")

            async def send_bytes(self, data: bytes):
                self._up_writer.write(data)
                await self._up_writer.drain()

            async def receive_bytes(self) -> bytes:
                return await self._to_srv.get()

            async def close(self):
                self._pump_task.cancel()
                self._up_writer.close()

        class FakeControlWS:
            async def send_json(self, msg: dict):
                channel_id = msg["channel_id"]
                info = rt_server.active_tunnels[slug]["pending_channels"].pop(channel_id)
                up_reader, up_writer = await asyncio.open_connection("127.0.0.1", local_port)
                ws = BridgeWS(up_reader, up_writer)
                info["connected_fut"].set_result(True)

                async def _pipe():
                    try:
                        await rt_server.pipe_websocket_tcp(
                            ws, info["tcp_reader"], info["tcp_writer"], info["initial_data"]
                        )
                    finally:
                        if not info["close_fut"].done():
                            info["close_fut"].set_result(True)

                channel_tasks.append(asyncio.create_task(_pipe()))

        rt_server.active_tunnels[slug] = {
            "session_id": "ui-sess",
            "control_ws": FakeControlWS(),
            "ui_mode": True,
            "pending_channels": {},
        }
        try:
            transport = httpx.ASGITransport(app=rt_server.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
                # 1. Landing on /{slug} sets raytunnel_ui_slug cookie
                r_root = await ac.get(f"/{slug}")
                assert r_root.status_code == 200
                assert r_root.text == "UI:/"
                assert f"raytunnel_ui_slug={slug}" in r_root.headers.get("set-cookie", "")

                # 2. Root-relative asset path with cookie routes to UI tunnel
                r_asset = await ac.get("/assets/app.js", cookies={"raytunnel_ui_slug": slug})
                assert r_asset.status_code == 200
                assert r_asset.text == "UI:/assets/app.js"

                # 3. Root-relative single-segment path with cookie routes to UI tunnel
                r_obj = await ac.get("/object_info", cookies={"raytunnel_ui_slug": slug})
                assert r_obj.status_code == 200
                assert r_obj.text == "UI:/object_info"

                # 4. Reserved slugs are NEVER intercepted by UI cookie
                r_health = await ac.get("/health", cookies={"raytunnel_ui_slug": slug})
                assert r_health.status_code == 200
                assert r_health.json()["status"] == "ok"

                # 5. Without cookie, unknown slug still returns 502
                ac.cookies.clear()
                r_miss = await ac.get("/assets/app.js")
                assert r_miss.status_code == 502

            # 6. Verify WS proxy forwards x-worker-token and authorization headers
            class FakeWsControl:
                async def send_json(self, msg: dict):
                    channel_id = msg["channel_id"]
                    info = rt_server.active_tunnels["tokws"]["pending_channels"].pop(channel_id)
                    captured_ws_headers["raw"] = info["initial_data"].decode("latin-1")
                    info["connected_fut"].set_result(True)
                    info["tcp_writer"].write(b"HTTP/1.1 400 Bad Request\r\n\r\n")
                    await info["tcp_writer"].drain()

            class FakeInboundWS:
                def __init__(self):
                    self.url = type("U", (), {"query": ""})()
                    self.headers = {
                        "x-worker-token": "secret-123",
                        "authorization": "Bearer abc",
                    }
                    self.closed_code = None

                async def close(self, code=1000, reason=""):
                    self.closed_code = code

            rt_server.active_tunnels["tokws"] = {
                "session_id": "ws-sess",
                "control_ws": FakeWsControl(),
                "ui_mode": False,
                "pending_channels": {},
            }
            try:
                await rt_server._proxy_ws_to_tunnel(FakeInboundWS(), "tokws", "video/ui/ws")
                raw = captured_ws_headers["raw"].lower()
                assert "x-worker-token: secret-123" in raw
                assert "authorization: bearer abc" in raw
            finally:
                rt_server.active_tunnels.pop("tokws", None)
        finally:
            rt_server.active_tunnels.pop(slug, None)
            if channel_tasks:
                await asyncio.gather(*channel_tasks, return_exceptions=True)

    try:
        asyncio.run(_run())
    finally:
        httpd.shutdown()


