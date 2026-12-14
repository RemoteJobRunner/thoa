import httpx
from typing import Optional
from thoa.config import settings, get_api_key
from rich import print as rprint
import asyncio, json, websockets
from enum import Enum
from rich.console import Console
from rich.text import Text
from thoa.core.version_check import current_version
from thoa.core.reconnect import (
    JobReconnector,
    TRANSIENT_STATUS_CODES,
    TransientServerError,
)


console = Console()


class StreamOutcome(str, Enum):
    """What the log stream told us about an attempt.

    UNAVAILABLE means the stream broke, not that the attempt failed — the job
    keeps running on the backend, so callers must fall back to polling instead
    of reporting a failure. CANCELLED: callers say why, as Thoa may have
    cancelled the job with a reason for the user.
    """
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    UNAVAILABLE = "unavailable"

class ErrorReadouts: 
    def __init__(self, status_code: int, detail: Optional[str] = None):
        self.status_code = status_code
        self.detail = detail

    def readout(self):
        if self.status_code == 403:
            rprint("[bold red]403 Forbidden: You're not allowed to access this resource.[/bold red]\n\n"
               "[yellow]HINT: Run [bold]thoa login[/bold] to authenticate, or set THOA_API_KEY in your environment.[/yellow]")

        elif self.status_code == 401:
            expired_hint = ""
            if self.detail and "expired" in str(self.detail).lower():
                expired_hint = f"\n[yellow]{self.detail}[/yellow]"
            else:
                expired_hint = "\n[yellow]HINT: Run [bold]thoa login[/bold] to authenticate, or set THOA_API_KEY in your environment.[/yellow]"
            support_url = f"{settings.THOA_UI_URL}/support/cli-issues/login-still-unauthorized"
            rprint(f"[bold red]401 Unauthorized: Authentication is required and has failed or has not yet been provided.[/bold red]{expired_hint}\n[yellow]More help: {support_url}[/yellow]")
            
        elif self.status_code == 400:
            rprint("[bold red]400 Bad Request: The request was invalid or cannot be served.[/bold red]\n\n"
               f"[yellow]SERVER MESSAGE:\n{self.detail}[/yellow]")

        elif self.status_code == 409:
            rprint("[bold red]Error: Two or more inputs map to the same destination path.[/bold red]\n\n"
               f"[yellow]{self.detail}[/yellow]")

        elif self.status_code == 500:
            rprint("[bold red]500 Internal Server Error: The server encountered an unexpected condition that prevented it from fulfilling the request.[/bold red]\n\n"
               "[yellow]HINT: This is likely a server-side issue. Please try again later or contact support.[/yellow]")

        elif self.status_code == 426:
            rprint(
                "[bold red]426 Upgrade Required: Your thoa CLI is outdated.[/bold red]\n\n"
                f"[yellow]SERVER MESSAGE:\n{self.detail}[/yellow]"
            )

        else: 
            rprint(f"[bold red]{self.status_code} Error: An unexpected error occurred.[/bold red]\n\n"
               f"[yellow]SERVER MESSAGE:\n{self.detail}[/yellow]")

class ApiClient:
    def __init__(self, base_url: str, api_key: Optional[str] = None, timeout: int = 10):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout
        # Set while following a job that keeps running without us; transient
        # failures are then retried instead of surfacing (see reconnect.py).
        self.reconnector: Optional[JobReconnector] = None
        self.client = httpx.Client(
            base_url=self.base_url,
            headers={
                "X-API-Key": self.api_key if self.api_key else "",
                "Accept": "application/json",
                "X-Client-Version": current_version(),
            },
            timeout=httpx.Timeout(timeout),
        )

    def _request(
        self,
        method: str,
        path: str,
        *,
        require_auth: bool = True,
        silent_status_codes: set[int] | None = None,
        **kwargs,
    ):
        if require_auth and not self.api_key:
            rprint("[bold red]ERROR: Not authenticated.[/bold red]\n")
            rprint("Run [bold]thoa login[/bold] to authenticate, or set the THOA_API_KEY environment variable.")
            return

        api_path = f"/api{path}"
        reconnector = self.reconnector

        def send():
            response = self.client.request(method, api_path, **kwargs)
            if reconnector is not None and response.status_code in TRANSIENT_STATUS_CODES:
                raise TransientServerError(response.status_code)
            return response

        if reconnector is not None:
            try:
                response = reconnector.call(send)
            except TransientServerError as exc:
                # Off the main thread nothing retries; report it as before.
                ErrorReadouts(exc.status_code).readout()
                return
        else:
            response = send()

        if response.status_code == 200:
            if settings.THOA_API_DEBUG:
                rprint(f"[green]DEBUG: Successful {method} request to {api_path}[/green]")
                rprint(f"[green]Response:[/green] {response.json()}")
            return response.json()
        else:
            if silent_status_codes and response.status_code in silent_status_codes:
                return None
            detail = None
            try:
                payload = response.json()
                if isinstance(payload, dict):
                    detail = payload.get("detail")
                else:
                    detail = str(payload)
            except Exception:
                detail = response.text.strip() or None
            ErrorReadouts(response.status_code, detail).readout()
            return

    def get(self, path: str, *, require_auth: bool = True, silent_status_codes: set[int] | None = None, **kwargs):
        return self._request("GET", path, require_auth=require_auth, silent_status_codes=silent_status_codes, **kwargs)

    def post(self, path: str, *, require_auth: bool = True, silent_status_codes: set[int] | None = None, **kwargs):
        return self._request("POST", path, require_auth=require_auth, silent_status_codes=silent_status_codes, **kwargs)

    def put(self, path: str, *, require_auth: bool = True, silent_status_codes: set[int] | None = None, **kwargs):
        return self._request("PUT", path, require_auth=require_auth, silent_status_codes=silent_status_codes, **kwargs)

    def delete(self, path: str, *, require_auth: bool = True, silent_status_codes: set[int] | None = None, **kwargs):
        return self._request("DELETE", path, require_auth=require_auth, silent_status_codes=silent_status_codes, **kwargs)

    def close(self):
        self.client.close()

    async def stream_logs(self, job_id: str, from_id: str = "$") -> "StreamOutcome":
        """Stream logs for the current attempt of job_id.

        Returns SUCCEEDED/FAILED when the stream reports the attempt's fate, or
        UNAVAILABLE when it never got there. Prints lines as they arrive; the
        caller is responsible for printing the per-attempt message.
        """
        base = self.base_url
        if base.startswith("https://"):
            ws_base = "wss://" + base[len("https://"):]
        elif base.startswith("http://"):
            ws_base = "ws://" + base[len("http://"):]
        else:
            ws_base = "ws://" + base.lstrip("/")

        url = f"{ws_base}/ws/logs/{job_id}?from_id={from_id}"
        headers = {
            "X-API-Key": self.api_key or "",
            "Accept": "application/json",
        }

        outcome = StreamOutcome.UNAVAILABLE
        try:
            async with websockets.connect(
                url,
                additional_headers=headers,
                ping_interval=20,
                ping_timeout=20
            ) as ws:
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        console.print(raw)
                        continue

                    if msg.get("event") == "keepalive":
                        continue

                    if msg.get("event") == "connected":
                        continue

                    if msg.get("event") == "cancelled":
                        outcome = StreamOutcome.CANCELLED
                        await ws.close()
                        break

                    if msg.get("event") == "error":
                        console.print(f"[red]error:[/red] {msg.get('message')}")
                        break

                    if msg.get("event") == "done":
                        outcome = (
                            StreamOutcome.SUCCEEDED if msg.get("success") == 1
                            else StreamOutcome.FAILED
                        )
                        await ws.close()
                        break

                    # Standard log entries
                    stream = msg.get("stream")
                    data = msg.get("data", "")

                    if stream == "stderr":
                        console.print(f"[orange3][remote stderr][/orange3] {data}", end="")
                    else:
                        console.print(f"[blue][remote stdout][/blue] {data}", end="")
        except (OSError, asyncio.TimeoutError, websockets.exceptions.WebSocketException) as e:
            console.print(f"[yellow]Live log stream unavailable:[/yellow] {e}")
            return StreamOutcome.UNAVAILABLE

        return outcome

    def stream_logs_blocking(self, job_id: str, from_id: str = "0-0") -> "StreamOutcome":
        """Convenience wrapper for sync CLIs."""
        return asyncio.run(self.stream_logs(job_id, from_id))

api_client = ApiClient(
    base_url=settings.THOA_API_URL,
    api_key=get_api_key(),
    timeout=settings.THOA_API_TIMEOUT,
)