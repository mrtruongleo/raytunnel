import asyncio
import threading
from typing import Optional
from raytunnel.client import run_client

__version__ = "0.2.3"
allocated_info = {}
# Event that is set once allocated_info has been populated by the client.
# Call allocated_event.wait(timeout=N) in the caller to block until the
# tunnel is established rather than busy-polling.
allocated_event = threading.Event()


def _run_async_loop(
    loop,
    server,
    token,
    http_port,
    ssh,
    subdomain,
    ssl,
    rtc_apikey=None,
    rtc_relay=None,
    route_mode="path",
    allocated_info_ref=None,
    allocated_event_ref=None,
    update_global=True,
    ui_mode=False,
):
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(
            run_client(
                server=server,
                token=token,
                http_port=http_port,
                ssh=ssh,
                subdomain=subdomain,
                ssl=ssl,
                rtc_apikey=rtc_apikey,
                rtc_relay=rtc_relay,
                route_mode=route_mode,
                allocated_info_ref=allocated_info_ref,
                allocated_event_ref=allocated_event_ref,
                update_global=update_global,
                ui_mode=ui_mode,
            )
        )
    except Exception as e:
        print(f"Raytunnel background worker encountered an error: {e}")


class TunnelHandle:
    """Handle to manage a background tunnel worker with isolated per-tunnel state."""
    def __init__(
        self,
        thread: threading.Thread,
        loop: asyncio.AbstractEventLoop,
        allocated_info_ref: Optional[dict] = None,
        allocated_event_ref: Optional[threading.Event] = None,
    ):
        self.thread = thread
        self.loop = loop
        self.allocated_info: dict = allocated_info_ref if allocated_info_ref is not None else {}
        self.allocated_event: threading.Event = (
            allocated_event_ref if allocated_event_ref is not None else threading.Event()
        )

    def stop(self):
        """Stops the background tunnel."""
        if self.loop.is_running():
            self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join()
        print("Raytunnel background worker stopped.")


def start(
    server: str,
    token: str,
    http_port: int,
    ssh: bool = True,
    subdomain: Optional[str] = None,
    ssl: bool = True,
    background: bool = False,
    rtc_apikey: Optional[str] = None,
    rtc_relay: Optional[str] = None,
    route_mode: str = "path",
    update_global: bool = True,
    ui_mode: bool = False,
) -> Optional[TunnelHandle]:
    """
    Starts the raytunnel client.
    
    If background=True, starts it in a separate thread and returns a TunnelHandle
    so it doesn't block the caller (ideal for notebooks). Each handle exposes its
    own ``allocated_info`` dict and ``allocated_event`` threading.Event.
    Set ``update_global=False`` when spawning a secondary tunnel (e.g. a UI port)
    so the module-level ``allocated_info`` stays bound to the primary worker.
    """
    if background:
        info_ref: dict = {}
        event_ref = threading.Event()
        loop = asyncio.new_event_loop()
        thread = threading.Thread(
            target=_run_async_loop,
            args=(
                loop,
                server,
                token,
                http_port,
                ssh,
                subdomain,
                ssl,
                rtc_apikey,
                rtc_relay,
                route_mode,
                info_ref,
                event_ref,
                update_global,
                ui_mode,
            ),
            daemon=True,
        )
        thread.start()
        return TunnelHandle(thread, loop, allocated_info_ref=info_ref, allocated_event_ref=event_ref)
    else:
        asyncio.run(
            run_client(
                server=server,
                token=token,
                http_port=http_port,
                ssh=ssh,
                subdomain=subdomain,
                ssl=ssl,
                rtc_apikey=rtc_apikey,
                rtc_relay=rtc_relay,
                route_mode=route_mode,
                update_global=update_global,
                ui_mode=ui_mode,
            )
        )
        return None
