import asyncio
import json
import os
import platform
import re
import sys
import tempfile
import subprocess
import shutil
import logging
import threading
import urllib.parse
import urllib.request
from typing import Optional
import websockets
from rich.console import Console

console = Console()
logger = logging.getLogger("raytunnel.client")
WS_CHUNK_SIZE = 65536  # 64 KiB — safely below websockets' default 1 MiB max_size


def _extract_rtc_ip(text: str) -> Optional[str]:
    """Extract a 100.64.x.x CGNAT IP from rtc CLI output."""
    match = re.search(r"\b(100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3})\b", text or "")
    return match.group(1) if match else None


def _rtc_asset_name(system_name: Optional[str] = None, machine: Optional[str] = None) -> Optional[str]:
    """Return the prebuilt rtc binary asset name for the current OS/arch."""
    os_name = (system_name or platform.system()).lower()
    arch = (machine or platform.machine()).lower()
    mapping = {
        ("linux", "x86_64"): "rtc-linux-amd64",
        ("linux", "amd64"): "rtc-linux-amd64",
        ("linux", "aarch64"): "rtc-linux-arm64",
        ("linux", "arm64"): "rtc-linux-arm64",
        ("darwin", "arm64"): "rtc-darwin-arm64",
        ("darwin", "aarch64"): "rtc-darwin-arm64",
        ("darwin", "x86_64"): "rtc-darwin-amd64",
        ("darwin", "amd64"): "rtc-darwin-amd64",
    }
    return mapping.get((os_name, arch))


def _has_usable_tun() -> bool:
    """Return True if kernel TUN is usable (on Linux, requires writable /dev/net/tun)."""
    if platform.system().lower() != "linux":
        return True
    tun_path = "/dev/net/tun"
    return os.path.exists(tun_path) and os.access(tun_path, os.R_OK | os.W_OK)


def _install_rtc_binary() -> Optional[str]:
    """Auto-download the prebuilt rtc binary from f.ray.ac/rtc into ~/.local/bin/rtc."""
    asset = _rtc_asset_name()
    if not asset:
        logger.warning("Unsupported platform %s/%s for rtc auto-install.", platform.system(), platform.machine())
        return None
    base_url = os.environ.get("RTC_FILES_URL", "https://f.ray.ac/rtc").rstrip("/")
    target_dir = os.path.expanduser("~/.local/bin")
    os.makedirs(target_dir, exist_ok=True)
    target_path = os.path.join(target_dir, "rtc")
    tmp_path = target_path + ".tmp"
    url = f"{base_url}/{asset}"
    try:
        logger.info("Downloading rtc binary from %s...", url)
        req = urllib.request.Request(url, headers={"User-Agent": "raytunnel"})
        with urllib.request.urlopen(req, timeout=30) as resp, open(tmp_path, "wb") as out:
            shutil.copyfileobj(resp, out)
        if os.path.getsize(tmp_path) < 100_000:
            os.remove(tmp_path)
            logger.warning("Downloaded rtc binary too small; aborting.")
            return None
        os.chmod(tmp_path, 0o755)
        os.replace(tmp_path, target_path)
        return target_path
    except Exception as e:
        logger.warning("Failed to auto-install rtc binary: %s", e)
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        return None


def setup_rtc_client(apikey: Optional[str] = None, relay: Optional[str] = None) -> Optional[dict]:
    """
    Start or attach to the local rtc (raytc) mesh client if configured.
    Auto-downloads rtc if missing and uses --no-tun in containerised environments
    (e.g. Google Colab / Kaggle) where /dev/net/tun is unavailable.
    Returns {"rtc_ip": str, "rtc_hostname": str} or None if unavailable.
    """
    apikey = apikey or os.environ.get("RTC_APIKEY")
    relay = relay or os.environ.get("RTC_RELAY")
    if not apikey:
        return None

    rtc_bin = shutil.which("rtc") or next(
        (p for p in ("/usr/local/bin/rtc", os.path.expanduser("~/.local/bin/rtc")) if os.path.exists(p)),
        None,
    )
    if not rtc_bin:
        rtc_bin = _install_rtc_binary()
    if not rtc_bin:
        logger.warning("RTC_APIKEY provided but 'rtc' binary unavailable; skipping rtc mesh.")
        return None

    env = os.environ.copy()
    env["RTC_APIKEY"] = apikey
    if relay:
        env["RTC_RELAY"] = relay

    # Check if rtc already has an active IP
    rtc_ip = None
    try:
        res = subprocess.run([rtc_bin, "status"], capture_output=True, text=True, timeout=5, env=env)
        rtc_ip = _extract_rtc_ip(res.stdout + "\n" + res.stderr)
    except Exception:
        pass

    if not rtc_ip:
        cmd = [rtc_bin, "up", "--apikey", apikey, "--role", "client"]
        if relay:
            cmd.extend(["--relay", relay])
        if not _has_usable_tun():
            cmd.append("--no-tun")
        try:
            subprocess.run(cmd, capture_output=True, text=True, timeout=20, env=env)
            import time
            for _ in range(15):
                time.sleep(1.0)
                try:
                    res = subprocess.run([rtc_bin, "status"], capture_output=True, text=True, timeout=5, env=env)
                    rtc_ip = _extract_rtc_ip(res.stdout + "\n" + res.stderr)
                    if rtc_ip:
                        break
                except Exception:
                    pass
        except Exception as e:
            logger.warning("Failed to launch rtc client: %s", e)
            return None

    if not rtc_ip:
        logger.warning("rtc did not report a 100.64.x.x IP within timeout.")
        return None

    import socket
    return {
        "rtc_ip": rtc_ip,
        "rtc_hostname": socket.gethostname(),
    }

def setup_ssh_daemon() -> int:
    """
    Sets up and starts a local SSH daemon (sshd) in user-space if not already running.
    Returns the port the SSH daemon is listening on.
    """
    # 1. Check if sshd is installed
    sshd_path = shutil.which("sshd") or "/usr/sbin/sshd"
    if not os.path.exists(sshd_path):
        console.print("[yellow]WARNING: sshd not found. Attempting to install openssh-server...[/yellow]")
        try:
            subprocess.run(["apt-get", "update", "-qq"], check=True)
            subprocess.run(["apt-get", "install", "-y", "-qq", "openssh-server"], check=True)
            sshd_path = shutil.which("sshd") or "/usr/sbin/sshd"
        except Exception as e:
            console.print(f"[red]Failed to install openssh-server: {e}. SSH function might not work.[/red]")
            return -1

    # 2. Check if we have key pair and add to authorized_keys
    ssh_dir = os.path.expanduser("~/.ssh")
    os.makedirs(ssh_dir, mode=0o700, exist_ok=True)
    authorized_keys_path = os.path.join(ssh_dir, "authorized_keys")

    # Generate a temporary keypair for raytunnel if it doesn't exist
    key_path = os.path.expanduser("~/.ssh/raytunnel_id_ed25519")
    if not os.path.exists(key_path):
        console.print("[cyan]Generating temporary SSH keypair for client terminal access...[/cyan]")
        try:
            subprocess.run([
                "ssh-keygen", "-t", "ed25519", "-f", key_path, "-N", "", "-q"
            ], check=True)
            # Ensure correct permissions
            os.chmod(key_path, 0o600)
        except Exception as e:
            console.print(f"[red]Failed to generate SSH keypair: {e}[/red]")
            return -1

    # Read the public key
    pub_key_path = key_path + ".pub"
    with open(pub_key_path, "r") as f:
        pub_key = f.read().strip()

    # Add public key to authorized_keys if not present
    existing_keys = ""
    if os.path.exists(authorized_keys_path):
        with open(authorized_keys_path, "r") as f:
            existing_keys = f.read()

    if pub_key not in existing_keys:
        with open(authorized_keys_path, "a") as f:
            f.write(f"\n{pub_key}\n")
        os.chmod(authorized_keys_path, 0o600)

    # 3. Create host keys and user-space sshd config
    temp_dir = tempfile.gettempdir()
    host_key_path = os.path.join(temp_dir, "raytunnel_ssh_host_ed25519_key")
    if not os.path.exists(host_key_path):
        try:
            subprocess.run([
                "ssh-keygen", "-t", "ed25519", "-f", host_key_path, "-N", "", "-q"
            ], check=True)
            os.chmod(host_key_path, 0o600)
        except Exception as e:
            console.print(f"[red]Failed to generate host key: {e}[/red]")
            return -1

    # Use a custom port (e.g. 2222) to avoid requiring root privileges
    sshd_port = 2222
    sshd_config_content = f"""
Port {sshd_port}
HostKey {host_key_path}
AuthorizedKeysFile {authorized_keys_path}
ChallengeResponseAuthentication no
PasswordAuthentication no
UsePAM no
PidFile {os.path.join(temp_dir, "raytunnel_sshd.pid")}
Subsystem sftp /usr/lib/openssh/sftp-server
StrictModes no
"""
    sshd_config_path = os.path.join(temp_dir, "raytunnel_sshd_config")
    with open(sshd_config_path, "w") as f:
        f.write(sshd_config_content)

    # 4. Start the sshd daemon
    try:
        # sshd requires /run/sshd to exist on many systems, otherwise it fails to start
        os.makedirs("/run/sshd", exist_ok=True)
    except Exception as e:
        console.print(f"[yellow]Warning: could not create /run/sshd: {e}[/yellow]")

    try:
        # Check if already running by trying to read PID
        pid_file = os.path.join(temp_dir, "raytunnel_sshd.pid")
        if os.path.exists(pid_file):
            with open(pid_file, "r") as f:
                pid = int(f.read().strip())
            # Check if process actually exists
            try:
                os.kill(pid, 0)
                console.print(f"[green]SSH daemon already running on port {sshd_port} (PID {pid})[/green]")
                return sshd_port
            except OSError:
                # PID is stale, remove pid file
                os.remove(pid_file)
    except Exception:
        pass

    try:
        # Start sshd process and redirect output to a log file for diagnostics
        sshd_log_path = os.path.join(temp_dir, "raytunnel_sshd.log")
        log_file = open(sshd_log_path, "w")
        proc = subprocess.Popen(
            [sshd_path, "-f", sshd_config_path, "-D"], 
            stdout=log_file, 
            stderr=log_file
        )
        
        # Give it a short moment to check if it crashed on startup
        import time
        time.sleep(0.8)
        if proc.poll() is not None:
            log_file.close()
            try:
                with open(sshd_log_path, "r") as lf:
                    log_content = lf.read().strip()
            except Exception:
                log_content = ""
            console.print(f"[red]SSH daemon exited immediately with code {proc.poll()}[/red]")
            if log_content:
                console.print(f"[red]sshd error log:\n{log_content}[/red]")
            return -1
            
        console.print(f"[green]SSH daemon started successfully on port {sshd_port}[/green]")
        return sshd_port
    except Exception as e:
        console.print(f"[red]Failed to start SSH daemon: {e}[/red]")
        return -1


async def pipe_streams(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, ws: websockets.WebSocketClientProtocol):
    """Pipes data bidirectionally between a local TCP connection and a remote WebSocket."""
    async def tcp_to_ws():
        try:
            while True:
                data = await reader.read(WS_CHUNK_SIZE)
                if not data:
                    break
                await ws.send(data)
        except Exception as e:
            logger.debug(f"TCP to WS error: {e}")

    async def ws_to_tcp():
        try:
            async for message in ws:
                if isinstance(message, str):
                    message = message.encode('utf-8')
                writer.write(message)
                await writer.drain()
        except Exception as e:
            logger.debug(f"WS to TCP error: {e}")

    t1 = asyncio.create_task(tcp_to_ws())
    t2 = asyncio.create_task(ws_to_tcp())
    try:
        done, pending = await asyncio.wait([t1, t2], return_when=asyncio.FIRST_COMPLETED)
        if t1 not in done:
            # t2 (remote→local) finished first (e.g. finished receiving request body).
            # Wait for t1 (local→remote) so the response can flow back fully.
            await t1
    finally:
        t1.cancel()
        t2.cancel()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        try:
            await ws.close()
        except Exception:
            pass


async def handle_channel(server_url: str, channel_id: str, local_port: int, ssl: bool):
    """Handles an individual tunnel channel by forwarding to the local TCP port."""
    ws_scheme = "wss" if ssl else "ws"
    parsed = urllib.parse.urlparse(server_url)
    # The actual network location of the server (e.g. s.ray.ac:8001 or s.ray.ac)
    netloc = parsed.netloc or parsed.path
    if ":" not in netloc and not ssl:
        # Default ws port if not specified
        netloc = f"{netloc}:8001"

    data_url = f"{ws_scheme}://{netloc}/ws/data?channel_id={channel_id}"
    
    reader, writer = None, None
    ws = None
    try:
        # Connect to local port
        reader, writer = await asyncio.open_connection("127.0.0.1", local_port)
        # Connect to server's data WebSocket (with keepalive pings to survive proxies/Cloudflare)
        ws = await websockets.connect(
            data_url,
            open_timeout=30,
            ping_interval=25,
            ping_timeout=20,
            max_size=None,
        )
        # Pipe them
        await pipe_streams(reader, writer, ws)
    except Exception as e:
        logger.error(f"Error handling channel {channel_id} (port {local_port}): {e}")
        if writer:
            writer.close()
        if ws:
            await ws.close()


async def run_client(
    server: str,
    token: str,
    http_port: int,
    ssh: bool = True,
    subdomain: Optional[str] = None,
    ssl: bool = True,
    rtc_apikey: Optional[str] = None,
    rtc_relay: Optional[str] = None,
    route_mode: str = "path",
    allocated_info_ref: Optional[dict] = None,
    allocated_event_ref: Optional[threading.Event] = None,
    update_global: bool = True,
    ui_mode: bool = False,
):
    """
    Main client loop. Connects to server control channel and listens for incoming connections.
    """
    ws_scheme = "wss" if ssl else "ws"
    # Ensure server doesn't contain scheme
    server_clean = server
    if "://" in server:
        server_clean = server.split("://")[1]

    # Connect to the backend control port (typically 8001 for WS API, unless specified)
    control_netloc = server_clean
    if ":" not in control_netloc and not ssl:
        control_netloc = f"{control_netloc}:8001"

    params = {"token": token, "route_mode": route_mode}
    if subdomain:
        params["subdomain"] = subdomain
    if ui_mode:
        params["ui_mode"] = "1"
    
    query_str = urllib.parse.urlencode(params)
    control_url = f"{ws_scheme}://{control_netloc}/ws/control?{query_str}"

    # Setup SSH daemon if requested
    ssh_local_port = -1
    if ssh:
        ssh_local_port = setup_ssh_daemon()

    # Setup rtc overlay mesh if requested
    rtc_info: Optional[dict] = None
    if rtc_apikey or os.environ.get("RTC_APIKEY"):
        rtc_info = await asyncio.to_thread(setup_rtc_client, rtc_apikey, rtc_relay)

    console.print(f"[cyan]Connecting to tunnel server at {control_url}...[/cyan]")

    _connected_once = False
    _active_tasks: set[asyncio.Task] = set()

    async def _cancel_active_tasks():
        """Cancel all in-flight channel tasks and wait for them to finish."""
        if not _active_tasks:
            return
        for t in list(_active_tasks):
            t.cancel()
        await asyncio.gather(*_active_tasks, return_exceptions=True)
        _active_tasks.clear()

    while True:
        try:
            async with websockets.connect(
                control_url,
                open_timeout=30,
                ping_interval=25,
                ping_timeout=20,
                max_size=None,
            ) as ws:
                # Expect welcome message
                welcome_msg = await ws.recv()
                config = json.loads(welcome_msg)
                
                if config.get("status") == "error":
                    console.print(f"[red]Server error: {config.get('message')}[/red]")
                    return

                allocated_subdomain = config.get("subdomain")
                allocated_ssh_port = config.get("ssh_port")
                server_host = server_clean.split(":")[0]
                if route_mode == "subdomain":
                    public_http_url = (
                        f"https://{allocated_subdomain}.{server_host}"
                        if ssl else f"http://{allocated_subdomain}.{server_host}"
                    )
                else:
                    public_http_url = (
                        f"https://{server_host}/{allocated_subdomain}"
                        if ssl else f"http://{control_netloc}/{allocated_subdomain}"
                    )

                if ssh and (allocated_ssh_port or rtc_info):
                    key_path = os.path.expanduser("~/.ssh/raytunnel_id_ed25519")
                    try:
                        with open(key_path, "r") as kf:
                            private_key_content = kf.read().strip()
                    except Exception as e:
                        private_key_content = f"Error reading key: {e}"
                else:
                    private_key_content = ""

                # Report rtc mesh info to server control channel if available
                if rtc_info:
                    try:
                        await ws.send(json.dumps({
                            "action": "rtc_info",
                            "rtc_ip": rtc_info["rtc_ip"],
                            "rtc_hostname": rtc_info.get("rtc_hostname", ""),
                            "ssh_port": ssh_local_port if ssh_local_port > 0 else 2222,
                        }))
                    except Exception as e:
                        logger.debug("Failed to send rtc_info: %s", e)

                info_payload = {
                    "subdomain": allocated_subdomain,
                    "url": public_http_url,
                    "route_mode": route_mode,
                    "ui_mode": ui_mode,
                    "ssh_port": allocated_ssh_port,
                    "rtc_ip": rtc_info.get("rtc_ip") if rtc_info else None,
                    "rtc_hostname": rtc_info.get("rtc_hostname") if rtc_info else None,
                    "rtc_ssh_port": ssh_local_port if (rtc_info and ssh_local_port > 0) else None,
                    "server": server_host,
                    "key": private_key_content,
                }
                if allocated_info_ref is not None:
                    allocated_info_ref.clear()
                    allocated_info_ref.update(info_payload)
                if allocated_event_ref is not None:
                    allocated_event_ref.set()
                if update_global:
                    import raytunnel
                    raytunnel.allocated_info = info_payload
                    raytunnel.allocated_event.set()

                # Only print the full banner on the very first successful connection.
                # Subsequent reconnects just log quietly to avoid spamming output.
                if not _connected_once:
                    _connected_once = True
                    console.print("\n" + "="*60)
                    console.print("[green]✔ Raytunnel Established Successfully![/green]")
                    console.print(f"  [bold]HTTP Web App URL:[/bold] [underline]{public_http_url}[/underline]")
                    if rtc_info:
                        rtc_port = ssh_local_port if ssh_local_port > 0 else 2222
                        console.print(
                            f"  [bold]RTC Mesh SSH:[/bold]     rtc ssh {rtc_info['rtc_ip']} -p {rtc_port}  (or ssh -p {rtc_port} root@{rtc_info['rtc_ip']})"
                        )
                    elif allocated_ssh_port:
                        console.print(
                            f"  [bold]Legacy TCP SSH:[/bold]   ssh -p {allocated_ssh_port} root@{server_host}"
                        )
                    console.print("="*60 + "\n")
                else:
                    logger.info("Raytunnel reconnected: %s", public_http_url)

                # Listen for control messages
                async for message in ws:
                    event = json.loads(message)
                    action = event.get("action")
                    if action == "open_channel":
                        channel_id = event.get("channel_id")
                        channel_type = event.get("type")
                        
                        target_port = http_port if channel_type == "http" else ssh_local_port
                        if target_port <= 0:
                            logger.error(f"Cannot open channel for type '{channel_type}' as port is invalid.")
                            continue

                        # Track the task so we can cancel it on disconnect.
                        task = asyncio.create_task(
                            handle_channel(
                                server_url=control_url,
                                channel_id=channel_id,
                                local_port=target_port,
                                ssl=ssl
                            )
                        )
                        _active_tasks.add(task)
                        task.add_done_callback(_active_tasks.discard)

        except (websockets.exceptions.ConnectionClosed, OSError) as e:
            await _cancel_active_tasks()
            logger.warning("Connection lost (%s). Reconnecting in 5 seconds...", e)
            await asyncio.sleep(5)
        except Exception as e:
            await _cancel_active_tasks()
            logger.error("Unexpected client error: %s", e)
            await asyncio.sleep(5)
