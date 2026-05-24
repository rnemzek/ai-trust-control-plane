"""Constrained pseudo-terminal backend for the admin browser shell (Task 4.3).

Spawns a restricted login-less shell inside a real pty and bridges it to a
WebSocket so an operator can drive a session natively from the browser (Xterm.js
on the frontend). The session is deliberately constrained:

* runs as the gateway container's unprivileged ``appuser`` (never root),
* is pinned to a dedicated working directory with a trimmed ``PATH``,
* is gated by an optional shared-secret token (``ADMIN_SHELL_TOKEN``),
* dies with the WebSocket — no orphaned interactive processes.

The browser sends keystrokes as raw text frames and viewport changes as a small
JSON control frame (``{"type": "resize", "cols": N, "rows": N}``); pty output is
streamed back as text frames.
"""

import asyncio
import fcntl
import json
import logging
import os
import pty
import signal
import struct
import termios
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from shared.config import settings
from shared.logging_utils import log_event

logger = logging.getLogger("gateway.shell")

# Read chunk size off the pty master fd.
_READ_BYTES = 4096


def _resolve_command() -> list[str]:
    """Pick the shell to spawn: explicit override, else bash, else sh."""
    if settings.admin_shell_command:
        return settings.admin_shell_command.split()
    if os.path.exists("/bin/bash"):
        return ["/bin/bash", "--norc", "--noprofile", "-i"]
    return ["/bin/sh", "-i"]


def _child_env() -> dict[str, str]:
    """A trimmed environment for the constrained session."""
    return {
        "TERM": "xterm-256color",
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": settings.admin_shell_cwd,
        "LANG": "C.UTF-8",
        "PS1": "ai-tcp:\\w$ ",
        "PYTHONUNBUFFERED": "1",
    }


class PtySession:
    """Owns a forked child shell attached to a pty master fd."""

    def __init__(
        self,
        command: list[str] | None = None,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
    ) -> None:
        self.command = command or _resolve_command()
        self.cwd = cwd or settings.admin_shell_cwd
        self.env = env or _child_env()
        self.pid: int | None = None
        self.fd: int | None = None

    def spawn(self) -> None:
        """Fork a child running the shell, keeping the master fd in the parent."""
        pid, fd = pty.fork()
        if pid == 0:  # child process
            try:
                os.chdir(self.cwd)
            except OSError:
                pass
            try:
                os.execvpe(self.command[0], self.command, self.env)
            except OSError:
                os._exit(127)
        # parent process
        self.pid = pid
        self.fd = fd
        os.set_blocking(fd, False)

    def resize(self, cols: int, rows: int) -> None:
        """Propagate a terminal viewport change to the pty."""
        if self.fd is None:
            return
        winsize = struct.pack("HHHH", max(rows, 1), max(cols, 1), 0, 0)
        try:
            fcntl.ioctl(self.fd, termios.TIOCSWINSZ, winsize)
        except OSError:
            pass

    def write(self, data: bytes) -> None:
        if self.fd is not None:
            try:
                os.write(self.fd, data)
            except OSError:
                pass

    def close(self) -> None:
        """Terminate the child and release the master fd."""
        if self.pid is not None:
            try:
                os.kill(self.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                os.waitpid(self.pid, os.WNOHANG)
            except ChildProcessError:
                pass
            self.pid = None
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None


def authorize(token: str | None) -> bool:
    """Gate the session against the optional shared secret.

    When ``ADMIN_SHELL_TOKEN`` is unset the surface is open (local dev); when set,
    the caller must present the matching token.
    """
    expected = settings.admin_shell_token
    if not expected:
        return True
    return token is not None and token == expected


async def attach(websocket: WebSocket) -> None:
    """Accept the WebSocket, spawn a constrained pty, and bridge both ways."""
    if not settings.admin_shell_enabled:
        await websocket.close(code=1013, reason="admin shell disabled")
        return

    token = websocket.query_params.get("token") or websocket.headers.get(
        "x-admin-shell-token"
    )
    if not authorize(token):
        await websocket.close(code=1008, reason="unauthorized")
        log_event(logger, "shell_rejected", reason="unauthorized")
        return

    await websocket.accept()
    session = PtySession()
    session.spawn()
    log_event(logger, "shell_session_started", pid=session.pid, command=session.command)

    loop = asyncio.get_running_loop()
    closed = asyncio.Event()

    def _on_pty_readable() -> None:
        """Drain the pty and forward output; schedule the WS send on the loop."""
        if session.fd is None:
            return
        try:
            data = os.read(session.fd, _READ_BYTES)
        except (OSError, BlockingIOError):
            return
        if not data:  # child exited / EOF
            closed.set()
            return
        loop.create_task(_safe_send(data))

    async def _safe_send(data: bytes) -> None:
        try:
            await websocket.send_text(data.decode(errors="replace"))
        except Exception:
            closed.set()

    if session.fd is not None:
        loop.add_reader(session.fd, _on_pty_readable)

    async def _pump_input() -> None:
        """Forward browser keystrokes / control frames into the pty."""
        try:
            while not closed.is_set():
                message = await websocket.receive_text()
                control = _try_control(message)
                if control is not None:
                    if control.get("type") == "resize":
                        session.resize(
                            int(control.get("cols", 80)),
                            int(control.get("rows", 24)),
                        )
                    continue
                session.write(message.encode())
        except WebSocketDisconnect:
            pass
        except Exception as exc:  # noqa: BLE001 - surface then tear down
            logger.debug("shell_input_closed", extra={"context": {"error": str(exc)}})
        finally:
            closed.set()

    input_task = loop.create_task(_pump_input())
    try:
        await closed.wait()
    finally:
        if session.fd is not None:
            try:
                loop.remove_reader(session.fd)
            except (ValueError, OSError):
                pass
        input_task.cancel()
        session.close()
        try:
            await websocket.close()
        except Exception:
            pass
        log_event(logger, "shell_session_ended")


def _try_control(message: str) -> dict[str, Any] | None:
    """Return a parsed control frame, or ``None`` for ordinary keystroke text."""
    if not message.startswith("{"):
        return None
    try:
        parsed = json.loads(message)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) and "type" in parsed else None
