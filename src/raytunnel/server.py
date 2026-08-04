import asyncio
import hashlib
import logging
import os
import re
import secrets
import uuid
from pathlib import Path
from typing import Any, Dict, Optional

import uvicorn
from fastapi import Cookie, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect, status
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

logger = logging.getLogger("raytunnel.server")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

# ---------------------------------------------------------------------------
# In-memory storage for active tunnels
# ---------------------------------------------------------------------------
# {
#     "subdomain": {
#         "session_id": str,
#         "control_ws": WebSocket,
#         "ssh_port": int,
#         "ssh_server": asyncio.Server,
#         "pending_channels": {
#              "channel_id": { tcp_reader, tcp_writer, ... }
#         }
#     }
# }
active_tunnels: Dict[str, Dict[str, Any]] = {}
used_ssh_ports: set = set()

# ---------------------------------------------------------------------------
# Config (overridden at runtime by run_server())
# ---------------------------------------------------------------------------
SSH_PORT_START = 2200
SSH_PORT_END = 2300
TOKEN = "secret-tunnel-token"
DOMAIN = "s.yourdomain.com"

# ---------------------------------------------------------------------------
# Dashboard auth — password stored as a bcrypt-compatible PBKDF2 hash.
# File: <server working dir>/.raytunnel_dashboard_secret
# ---------------------------------------------------------------------------
_DASHBOARD_SECRET_FILE = Path(
    os.environ.get(
        "RAYTUNNEL_SECRET_FILE",
        Path.home() / ".raytunnel_dashboard_secret",
    )
)
_DASHBOARD_SESSION_TOKENS: set = set()  # In-memory valid session tokens


def _hash_password(password: str) -> str:
    """Hash password using PBKDF2-HMAC-SHA256 (hex digest)."""
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), 260_000)
    return f"pbkdf2$sha256${salt}${dk.hex()}"


def _verify_password(password: str, stored: str) -> bool:
    """Verify a password against a stored PBKDF2 hash."""
    try:
        _, algo, salt, dk_hex = stored.split("$")
        dk = hashlib.pbkdf2_hmac(algo, password.encode(), salt.encode(), 260_000)
        return secrets.compare_digest(dk.hex(), dk_hex)
    except Exception:
        return False


def _dashboard_password_set() -> bool:
    return _DASHBOARD_SECRET_FILE.exists() and _DASHBOARD_SECRET_FILE.read_text(encoding="utf-8").strip() != ""


def _load_dashboard_hash() -> str:
    return _DASHBOARD_SECRET_FILE.read_text(encoding="utf-8").strip()


def _save_dashboard_hash(pw_hash: str) -> None:
    _DASHBOARD_SECRET_FILE.parent.mkdir(parents=True, exist_ok=True)
    _DASHBOARD_SECRET_FILE.write_text(pw_hash, encoding="utf-8")
    _DASHBOARD_SECRET_FILE.chmod(0o600)


def _is_dashboard_authenticated(request: Request) -> bool:
    session_token = request.cookies.get("dashboard_session")
    return session_token is not None and session_token in _DASHBOARD_SESSION_TOKENS


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
app = FastAPI(title="Raytunnel Server")

# ---------------------------------------------------------------------------
# Helper: extract subdomain from HTTP Host header
# ---------------------------------------------------------------------------

def get_subdomain_from_host(host: str) -> Optional[str]:
    """Extracts subdomain label from the Host header."""
    host_clean = host.split(":")[0].strip().lower()

    root_domain = DOMAIN.lower()
    if root_domain.startswith("s."):
        root_domain = root_domain[2:]

    base_domains = (DOMAIN.lower(), root_domain, "localhost", "127.0.0.1")
    if host_clean in base_domains:
        return None

    for suffix in (f".{DOMAIN.lower()}", f".{root_domain}"):
        if host_clean.endswith(suffix):
            sub = host_clean[: -len(suffix)]
            if "." not in sub:
                return sub
            return sub.split(".")[0]

    parts = host_clean.split(".")
    if len(parts) > 1:
        return parts[0]
    return None


# ---------------------------------------------------------------------------
# Helper: resolve a collision-free subdomain
# ---------------------------------------------------------------------------

def _resolve_subdomain(requested: str) -> str:
    """Return *requested* if free, otherwise rvc → rvc-2 → rvc-3 → …"""
    if requested not in active_tunnels:
        return requested
    counter = 2
    while True:
        candidate = f"{requested}-{counter}"
        if candidate not in active_tunnels:
            return candidate
        counter += 1


# ---------------------------------------------------------------------------
# SSH port allocator
# ---------------------------------------------------------------------------

async def allocate_ssh_port() -> int:
    """Finds an available TCP port in the configured SSH port range."""
    for port in range(SSH_PORT_START, SSH_PORT_END):
        if port in used_ssh_ports:
            continue
        try:
            server = await asyncio.start_server(lambda r, w: w.close(), "0.0.0.0", port)
            server.close()
            await server.wait_closed()
            used_ssh_ports.add(port)
            return port
        except OSError:
            continue
    raise RuntimeError("No available SSH ports in the configured range.")


# ---------------------------------------------------------------------------
# Bidirectional WebSocket ↔ TCP pipe
# ---------------------------------------------------------------------------

async def pipe_websocket_tcp(
    ws: WebSocket,
    tcp_reader: asyncio.StreamReader,
    tcp_writer: asyncio.StreamWriter,
    initial_data: bytes = b"",
) -> None:
    """Pipes bytes bidirectionally between a data WebSocket and a TCP socket."""

    async def tcp_to_ws() -> None:
        try:
            if initial_data:
                await ws.send_bytes(initial_data)
            while True:
                data = await tcp_reader.read(4096)
                if not data:
                    break
                await ws.send_bytes(data)
        except Exception as e:
            logger.debug(f"TCP to WS forward error: {e}")

    async def ws_to_tcp() -> None:
        try:
            while True:
                message = await ws.receive_bytes()
                if not message:
                    break
                tcp_writer.write(message)
                await tcp_writer.drain()
        except WebSocketDisconnect:
            pass
        except Exception as e:
            logger.debug(f"WS to TCP forward error: {e}")

    t1 = asyncio.create_task(tcp_to_ws())
    t2 = asyncio.create_task(ws_to_tcp())
    try:
        done, _ = await asyncio.wait([t1, t2], return_when=asyncio.FIRST_COMPLETED)
        if t2 not in done:
            await t2
    finally:
        t1.cancel()
        t2.cancel()
        tcp_writer.close()
        try:
            await tcp_writer.wait_closed()
        except Exception:
            pass
        try:
            await ws.close()
        except Exception:
            pass


# ===========================================================================
# Dashboard routes (with auth)
# ===========================================================================

_LOGIN_HTML = """\
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Raytunnel — Login</title>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; }}
    body {{
      margin: 0; min-height: 100vh;
      display: flex; align-items: center; justify-content: center;
      background: linear-gradient(135deg, #0f0c29, #302b63, #24243e);
      font-family: 'Segoe UI', system-ui, sans-serif;
    }}
    .card {{
      background: rgba(255,255,255,.07);
      backdrop-filter: blur(20px);
      border: 1px solid rgba(255,255,255,.12);
      border-radius: 16px;
      padding: 48px 40px;
      width: 380px;
      box-shadow: 0 32px 64px rgba(0,0,0,.5);
    }}
    h1 {{ color: #fff; margin: 0 0 6px; font-size: 1.6rem; }}
    p.sub {{ color: rgba(255,255,255,.5); margin: 0 0 32px; font-size: .9rem; }}
    label {{ display: block; color: rgba(255,255,255,.7); font-size: .85rem; margin-bottom: 6px; }}
    input[type=password] {{
      width: 100%; padding: 12px 16px; border-radius: 10px;
      border: 1px solid rgba(255,255,255,.15);
      background: rgba(255,255,255,.08); color: #fff;
      font-size: 1rem; outline: none; margin-bottom: 24px;
      transition: border .2s;
    }}
    input[type=password]:focus {{ border-color: #7c6ef7; }}
    button {{
      width: 100%; padding: 13px; border-radius: 10px; border: none;
      background: linear-gradient(90deg, #7c6ef7, #a78bfa);
      color: #fff; font-size: 1rem; font-weight: 600; cursor: pointer;
      transition: opacity .2s;
    }}
    button:hover {{ opacity: .88; }}
    .error {{ color: #ff6b6b; font-size: .88rem; margin-top: 16px; text-align: center; }}
    .first-run {{ background: rgba(99,201,255,.12); border: 1px solid rgba(99,201,255,.3);
      border-radius: 10px; padding: 12px 16px; color: rgba(200,240,255,.85);
      font-size: .85rem; margin-bottom: 24px; line-height: 1.5; }}
  </style>
</head>
<body>
<div class="card">
  <h1>🔒 Raytunnel</h1>
  <p class="sub">Secure Tunnel Dashboard</p>
  {first_run_notice}
  <form method="post" action="{form_action}">
    <label for="password">{label}</label>
    <input type="password" id="password" name="password" placeholder="Enter password…" autofocus autocomplete="current-password">
    <button type="submit">Sign In</button>
  </form>
  {error_block}
</div>
</body>
</html>
"""

_DASHBOARD_HTML = """\
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Raytunnel Dashboard</title>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; }}
    body {{
      margin: 0; min-height: 100vh;
      background: linear-gradient(135deg, #0f0c29, #302b63, #24243e);
      font-family: 'Segoe UI', system-ui, sans-serif; color: #e0e0ff; padding: 40px 24px;
    }}
    h1 {{ margin: 0 0 4px; font-size: 1.7rem; color: #fff; }}
    .meta {{ color: rgba(255,255,255,.45); font-size: .85rem; margin-bottom: 36px; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(320px, 1fr)); gap: 16px; }}
    .card {{
      background: rgba(255,255,255,.07); border: 1px solid rgba(255,255,255,.1);
      border-radius: 14px; padding: 20px 24px;
    }}
    .card h2 {{ margin: 0 0 8px; font-size: 1.05rem; color: #a78bfa; word-break: break-all; }}
    .card p {{ margin: 4px 0; font-size: .88rem; color: rgba(255,255,255,.65); }}
    .badge {{
      display: inline-block; padding: 2px 10px; border-radius: 99px;
      font-size: .78rem; font-weight: 600; background: #22c55e33; color: #4ade80;
      margin-bottom: 10px;
    }}
    .empty {{ text-align: center; padding: 64px; color: rgba(255,255,255,.35); }}
    a.logout {{
      float: right; text-decoration: none; color: rgba(255,255,255,.5); font-size: .85rem;
      border: 1px solid rgba(255,255,255,.15); padding: 6px 14px; border-radius: 8px;
      transition: background .2s;
    }}
    a.logout:hover {{ background: rgba(255,255,255,.08); }}
  </style>
</head>
<body>
  <a class="logout" href="/dashboard/logout">Sign out</a>
  <h1>🚀 Raytunnel Dashboard</h1>
  <p class="meta">Active tunnels: {count} &nbsp;|&nbsp; Domain: {domain}</p>
  <div class="grid">{cards}</div>
</body>
</html>
"""


@app.get("/")
async def root(request: Request):
    """Redirect root to dashboard (which enforces auth)."""
    return RedirectResponse(url="/dashboard", status_code=302)


@app.get("/dashboard")
async def dashboard(request: Request):
    """Protected dashboard — shows active tunnels to authenticated admins."""
    if not _dashboard_password_set():
        return RedirectResponse(url="/dashboard/setup", status_code=302)
    if not _is_dashboard_authenticated(request):
        return RedirectResponse(url="/dashboard/login", status_code=302)

    cards = ""
    for sub, info in active_tunnels.items():
        url = f"https://{sub}.{DOMAIN}"
        ssh_port = info.get("ssh_port", "N/A")
        cards += (
            f'<div class="card">'
            f'<span class="badge">● Online</span>'
            f"<h2>{url}</h2>"
            f'<p>SSH Port: <strong>{ssh_port}</strong></p>'
            f"</div>"
        )
    if not cards:
        cards = '<p class="empty">No active tunnels right now.</p>'

    html = _DASHBOARD_HTML.format(count=len(active_tunnels), domain=DOMAIN, cards=cards)
    return HTMLResponse(content=html)


@app.get("/dashboard/login")
async def login_page(request: Request, error: str = ""):
    if not _dashboard_password_set():
        return RedirectResponse(url="/dashboard/setup", status_code=302)
    if _is_dashboard_authenticated(request):
        return RedirectResponse(url="/dashboard", status_code=302)
    error_block = f'<p class="error">{error}</p>' if error else ""
    html = _LOGIN_HTML.format(
        form_action="/dashboard/login",
        first_run_notice="",
        label="Password",
        error_block=error_block,
    )
    return HTMLResponse(content=html)


@app.post("/dashboard/login")
async def login_submit(request: Request):
    if not _dashboard_password_set():
        return RedirectResponse(url="/dashboard/setup", status_code=302)
    form = await request.form()
    password = form.get("password", "")
    stored = _load_dashboard_hash()
    if not _verify_password(str(password), stored):
        html = _LOGIN_HTML.format(
            form_action="/dashboard/login",
            first_run_notice="",
            label="Password",
            error_block='<p class="error">❌ Incorrect password. Please try again.</p>',
        )
        return HTMLResponse(content=html, status_code=401)

    session_token = secrets.token_urlsafe(32)
    _DASHBOARD_SESSION_TOKENS.add(session_token)
    response = RedirectResponse(url="/dashboard", status_code=302)
    response.set_cookie(
        key="dashboard_session",
        value=session_token,
        httponly=True,
        samesite="lax",
        max_age=86400 * 7,  # 7 days
    )
    return response


@app.get("/dashboard/logout")
async def logout(request: Request):
    session_token = request.cookies.get("dashboard_session")
    if session_token:
        _DASHBOARD_SESSION_TOKENS.discard(session_token)
    response = RedirectResponse(url="/dashboard/login", status_code=302)
    response.delete_cookie("dashboard_session")
    return response


@app.get("/dashboard/setup")
async def setup_page(request: Request, error: str = ""):
    """First-run password setup page (shown only if no password is stored yet)."""
    if _dashboard_password_set():
        return RedirectResponse(url="/dashboard", status_code=302)
    error_block = f'<p class="error">{error}</p>' if error else ""
    first_run_notice = (
        '<div class="first-run">'
        "🔐 <strong>First run detected.</strong><br>"
        "No admin password has been set yet. Please create one below to secure your dashboard."
        "</div>"
    )
    html = _LOGIN_HTML.format(
        form_action="/dashboard/setup",
        first_run_notice=first_run_notice,
        label="Set new admin password",
        error_block=error_block,
    )
    return HTMLResponse(content=html)


@app.post("/dashboard/setup")
async def setup_submit(request: Request):
    if _dashboard_password_set():
        return RedirectResponse(url="/dashboard", status_code=302)
    form = await request.form()
    password = str(form.get("password", "")).strip()
    if len(password) < 8:
        first_run_notice = (
            '<div class="first-run">'
            "🔐 <strong>First run detected.</strong><br>"
            "No admin password has been set yet. Please create one below to secure your dashboard."
            "</div>"
        )
        html = _LOGIN_HTML.format(
            form_action="/dashboard/setup",
            first_run_notice=first_run_notice,
            label="Set new admin password",
            error_block='<p class="error">❌ Password must be at least 8 characters.</p>',
        )
        return HTMLResponse(content=html, status_code=400)

    pw_hash = _hash_password(password)
    _save_dashboard_hash(pw_hash)
    logger.info("Dashboard admin password set and saved to %s", _DASHBOARD_SECRET_FILE)

    # Auto-login after setup
    session_token = secrets.token_urlsafe(32)
    _DASHBOARD_SESSION_TOKENS.add(session_token)
    response = RedirectResponse(url="/dashboard", status_code=302)
    response.set_cookie(
        key="dashboard_session",
        value=session_token,
        httponly=True,
        samesite="lax",
        max_age=86400 * 7,
    )
    return response


# ===========================================================================
# WebSocket: /ws/control — tunnel control channel
# ===========================================================================

@app.websocket("/ws/control")
async def ws_control(websocket: WebSocket, token: str, subdomain: Optional[str] = None):
    """
    Control channel for the tunnel client. Authenticates the client, allocates
    resources, and keeps the channel alive.
    """
    if token != TOKEN:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid token")
        return

    await websocket.accept()

    # Sanitize requested subdomain
    if not subdomain:
        subdomain = f"client-{uuid.uuid4().hex[:6]}"
    else:
        subdomain = re.sub(r"[^a-zA-Z0-9-]", "", subdomain).lower()
        if not subdomain:
            subdomain = f"client-{uuid.uuid4().hex[:6]}"

    # --- Collision-safe subdomain resolution ---
    # Instead of evicting the old session, find an available name variant (rvc → rvc-2 → rvc-3 …)
    original_subdomain = subdomain
    subdomain = _resolve_subdomain(subdomain)
    if subdomain != original_subdomain:
        logger.info(
            f"Subdomain '{original_subdomain}' already active — assigned '{subdomain}' instead."
        )

    try:
        ssh_port = await allocate_ssh_port()
    except Exception as e:
        logger.error(f"Failed to allocate SSH port: {e}")
        await websocket.send_json({"status": "error", "message": "No port available on server"})
        await websocket.close()
        return

    session_id = uuid.uuid4().hex

    # Create dynamic SSH TCP Server (binds on 0.0.0.0 so you can SSH in from outside)
    async def handle_ssh_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        channel_id = str(uuid.uuid4())
        logger.info(f"New SSH connection on port {ssh_port}. Registering channel {channel_id}")

        loop = asyncio.get_running_loop()
        close_fut = loop.create_future()
        connected_fut = loop.create_future()
        active_tunnels[subdomain]["pending_channels"][channel_id] = {
            "tcp_reader": reader,
            "tcp_writer": writer,
            "initial_data": b"",
            "close_fut": close_fut,
            "connected_fut": connected_fut,
        }

        try:
            info = active_tunnels.get(subdomain)
            if not info or info.get("session_id") != session_id:
                logger.debug(f"Session {session_id} for '{subdomain}' already gone; dropping SSH channel")
                writer.close()
                return
            await websocket.send_json({
                "action": "open_channel",
                "channel_id": channel_id,
                "type": "ssh",
            })
            try:
                await asyncio.wait_for(connected_fut, timeout=60.0)
            except asyncio.TimeoutError:
                logger.warning(f"SSH handshake timed out for channel {channel_id}")
                writer.close()
                return
            try:
                await close_fut
            except asyncio.CancelledError:
                pass
        except Exception as err:
            logger.error(f"Error handling SSH connection: {err}")
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
        finally:
            active_tunnels.get(subdomain, {}).get("pending_channels", {}).pop(channel_id, None)

    try:
        ssh_server = await asyncio.start_server(handle_ssh_conn, "0.0.0.0", ssh_port)
    except Exception as e:
        logger.error(f"Failed to start SSH server on port {ssh_port}: {e}")
        used_ssh_ports.discard(ssh_port)
        await websocket.send_json({"status": "error", "message": "Failed to open SSH port on server"})
        await websocket.close()
        return

    # Register tunnel
    active_tunnels[subdomain] = {
        "session_id": session_id,
        "control_ws": websocket,
        "ssh_port": ssh_port,
        "ssh_server": ssh_server,
        "pending_channels": {},
    }

    logger.info(f"Registered tunnel '{subdomain}' forwarding SSH on port {ssh_port}")

    # Notify client of the (possibly re-named) subdomain
    await websocket.send_json({
        "status": "success",
        "subdomain": subdomain,
        "ssh_port": ssh_port,
        "server": DOMAIN,
    })

    # Keep-alive ping loop
    try:
        while True:
            await asyncio.sleep(30)
            info = active_tunnels.get(subdomain)
            if not info or info.get("session_id") != session_id:
                break
            try:
                await websocket.send_json({"action": "ping"})
            except Exception:
                break
    except WebSocketDisconnect:
        logger.info(f"Client '{subdomain}' disconnected.")
    except Exception as e:
        logger.error(f"Error on control websocket for '{subdomain}': {e}")
    finally:
        info = active_tunnels.get(subdomain)
        if info and info.get("session_id") == session_id:
            active_tunnels.pop(subdomain, None)
            info["ssh_server"].close()
            await info["ssh_server"].wait_closed()
            used_ssh_ports.discard(info["ssh_port"])
            logger.info(f"Cleaned up tunnel '{subdomain}' and released port {info['ssh_port']}.")


# ===========================================================================
# WebSocket: /ws/data — raw data pipe for tunnel channels
# ===========================================================================

@app.websocket("/ws/data")
async def ws_data(websocket: WebSocket, channel_id: str):
    """
    Pipes raw data to/from the local app.
    When a client receives an `open_channel` request, it connects here.
    """
    await websocket.accept()

    channel_info = None
    for sub, tunnel in active_tunnels.items():
        if channel_id in tunnel["pending_channels"]:
            channel_info = tunnel["pending_channels"].pop(channel_id)
            break

    if not channel_info:
        logger.warning(f"Data channel connection received for unknown/expired channel_id: {channel_id}")
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Unknown channel_id")
        return

    tcp_reader = channel_info["tcp_reader"]
    tcp_writer = channel_info["tcp_writer"]
    initial_data = channel_info["initial_data"]
    close_fut = channel_info["close_fut"]
    connected_fut = channel_info.get("connected_fut")

    if connected_fut and not connected_fut.done():
        connected_fut.set_result(True)

    try:
        await pipe_websocket_tcp(websocket, tcp_reader, tcp_writer, initial_data)
    finally:
        if not close_fut.done():
            close_fut.set_result(True)


# ===========================================================================
# TCP Host-Based HTTP Proxy (Port 8000)
# ===========================================================================

async def start_http_routing_server(tcp_port: int):
    """
    Starts a raw TCP server that inspects the HTTP Host header of incoming
    connections and routes them to the correct client tunnel.
    """
    async def handle_http_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername")
        try:
            initial_data = await reader.read(4096)
            if not initial_data:
                writer.close()
                return

            request_line = initial_data.split(b"\r\n")[0].decode("utf-8", errors="ignore")
            logger.info(f"[HTTP-ROUTER] New connection from {peer}: {request_line}")

            host_match = re.search(b"(?i)host:\\s*([a-zA-Z0-9.-]+)", initial_data)
            if not host_match:
                logger.warning(f"[HTTP-ROUTER] No Host header from {peer}")
                writer.write(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\nNo Host Header")
                await writer.drain()
                writer.close()
                return

            host = host_match.group(1).decode("utf-8", errors="ignore")
            subdomain = get_subdomain_from_host(host)
            logger.info(
                f"[HTTP-ROUTER] host={host}  subdomain={subdomain}  "
                f"active_tunnels={list(active_tunnels.keys())}"
            )

            if not subdomain or subdomain not in active_tunnels:
                logger.warning(f"[HTTP-ROUTER] 502 — subdomain '{subdomain}' not in active_tunnels")
                html_resp = (
                    "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/html\r\nConnection: close\r\n\r\n"
                    "<html><head><title>502 Tunnel Not Found</title></head>"
                    '<body style="font-family:sans-serif;text-align:center;padding-top:100px">'
                    '<h1 style="color:#e51c23">502 Tunnel Offline</h1>'
                    f"<p>The tunnel <strong>{subdomain or host}</strong> is offline or not registered.</p>"
                    "</body></html>"
                )
                writer.write(html_resp.encode("utf-8"))
                await writer.drain()
                writer.close()
                return

            tunnel = active_tunnels[subdomain]
            channel_id = str(uuid.uuid4())
            loop = asyncio.get_running_loop()
            close_fut = loop.create_future()
            connected_fut = loop.create_future()

            tunnel["pending_channels"][channel_id] = {
                "tcp_reader": reader,
                "tcp_writer": writer,
                "initial_data": initial_data,
                "close_fut": close_fut,
                "connected_fut": connected_fut,
            }

            logger.info(f"[HTTP-ROUTER] Channel {channel_id[:8]} created for '{subdomain}' — notifying client")

            try:
                await tunnel["control_ws"].send_json({
                    "action": "open_channel",
                    "channel_id": channel_id,
                    "type": "http",
                })
            except Exception as send_err:
                tunnel["pending_channels"].pop(channel_id, None)
                if not close_fut.done():
                    close_fut.cancel()
                logger.warning(
                    f"[HTTP-ROUTER] control_ws send FAILED for '{subdomain}' "
                    f"ch={channel_id[:8]}: {send_err}"
                )
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\nTunnel disconnected")
                try:
                    await writer.drain()
                except Exception:
                    pass
                writer.close()
                return

            logger.info(f"[HTTP-ROUTER] Waiting for client WS handshake ch={channel_id[:8]}")
            try:
                await asyncio.wait_for(connected_fut, timeout=60.0)
                logger.info(f"[HTTP-ROUTER] Handshake OK ch={channel_id[:8]} — piping data")
            except asyncio.TimeoutError:
                logger.warning(f"[HTTP-ROUTER] Handshake TIMEOUT (60s) for ch={channel_id[:8]}")
                tunnel["pending_channels"].pop(channel_id, None)
                writer.close()
                return

            try:
                await close_fut
                logger.info(f"[HTTP-ROUTER] Pipe complete ch={channel_id[:8]}")
            except (asyncio.CancelledError, Exception) as e:
                logger.debug(f"[HTTP-ROUTER] Pipe ended ch={channel_id[:8]}: {e}")

        except Exception as e:
            logger.error(f"[HTTP-ROUTER] Unhandled error from {peer}: {e}")
            writer.close()

    server = await asyncio.start_server(handle_http_conn, "0.0.0.0", tcp_port)
    logger.info(f"HTTP Routing TCP Server listening on 0.0.0.0:{tcp_port}")
    return server


# ===========================================================================
# Entry point
# ===========================================================================

async def run_server(
    host: str,
    api_port: int,
    tcp_port: int,
    token: str,
    domain: str = "s.yourdomain.com",
) -> None:
    """Runs the main server combining FastAPI and the TCP Host Router."""
    global TOKEN, DOMAIN
    TOKEN = token
    DOMAIN = domain

    if not _dashboard_password_set():
        logger.warning(
            "⚠️  No dashboard password set. "
            "Visit http://<server>:%d/dashboard/setup to configure one.",
            api_port,
        )

    http_router = await start_http_routing_server(tcp_port)

    config = uvicorn.Config(
        app, host=host, port=api_port, log_level="info", ws_ping_interval=None
    )
    server = uvicorn.Server(config)

    try:
        await server.serve()
    finally:
        http_router.close()
        await http_router.wait_closed()
        logger.info("Server stopped.")
