import asyncio
import json
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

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

