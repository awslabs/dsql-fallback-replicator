# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One trace line per AWS or database call, under ``--debug`` or ``DFR_DEBUG=1`` (other5 of the
2026-12-09 CLI benchmark, batch D's D21; STYLE rule 40).

An error that says ``out of reach`` names what did not answer; these lines say which host it was,
the address this host resolved it to (private or public: a VPC endpoint, or the internet through
a NAT), the attempt, AWS's status or error code and how long it took:

    debug: these lines name hosts and addresses: keep them out of public posts
    debug: kinesis ListShards · kinesis.ap-northeast-2.amazonaws.com 10.0.12.34 (private) · attempt 1 · 200 · 41 ms
    debug: connect postgresql · orders.cluster-abc.ap-northeast-2.rds.amazonaws.com:5432 10.0.3.21 (private) · attempt 1 · failed: timed out · 10.0 s

A line never gives a call's parameters, its body, its headers, a SQL text or a user name: the
service, the operation and the host only, and of an error its code (AWS's) or its kind (a
connection's ``timed out``, ``refused``, ``login refused``), never its message. The first line of
a process is the warning above, once. The lines are written to standard error itself, past the
activity log's copy of it (``activity.Tee``): the log never keeps a host. They are exempt from the
76 columns (STYLE rule 40): their width is the host's.

Off unless asked (``enabled``): ``main`` sets it from ``--debug``; ``DFR_DEBUG=1`` (the wrapper passes
it on by name) does the same for any command. ``run`` writes only the calls that failed, as
journal records (``call failed``, level warning, with the fields service, operation, host, address,
scope, attempt, status and ms), and nothing for a call that succeeded: its Kinesis reads are
several a second (``failures_only``; inherited by its verification process).

``attach(client)`` is used on every boto3 client the program makes, ``connect(kind, host, port)``
around every database connect (a test finds each site with ``ast``).
"""

from __future__ import annotations

import functools
import ipaddress
import logging
import os
import socket
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Optional, TextIO
from urllib.parse import urlsplit

DEBUG_ENV = "DFR_DEBUG"
# Set by run for itself and the processes it starts (its verification process): failures only.
FAILURES_ENV = "DFR_DEBUG_FAILURES"
WARNING = "debug: these lines name hosts and addresses: keep them out of public posts"
PREFIX = "debug: "
# The journal record of a failed call under run (the fields: service, operation, host, address,
# scope, attempt, status, ms).
FAILED = "call failed"
_STARTED = "dfr_trace_started"         # in botocore's request context: this call's start
_HOST = "dfr_trace_host"
_SERVICE = "dfr_trace_service"

_lock = threading.Lock()
_local = threading.local()              # the attempt of the connect in progress (``attempt``)
_asked = False                          # --debug on this command line
_failures_only = False
_warned = False


def enable(debug: bool = False) -> None:
    """``--debug`` given (main, once the words are parsed); ``DFR_DEBUG=1`` counts without it."""
    global _asked
    _asked = bool(debug)


def enabled() -> bool:
    return _asked or os.environ.get(DEBUG_ENV) == "1"


def failures_only() -> None:
    """run: only failed calls, as journal records, here and in the processes it starts."""
    global _failures_only
    _failures_only = True
    if enabled():
        os.environ[DEBUG_ENV] = "1"
        os.environ[FAILURES_ENV] = "1"


def _only_failures() -> bool:
    return _failures_only or os.environ.get(FAILURES_ENV) == "1"


def on_screen() -> bool:
    """Trace lines go to standard error as this command runs (``enabled``, not run's journal
    records): the screen's in-place lines step aside (the review of batch D, D-UX-2). A live line
    (``live_line``, ``live``) is not painted, so that a trace line starts at column 0 and is never
    wiped by a repaint; ``status --watch`` appends its frames instead of drawing them in place,
    without the slow-refresh footer, which rewrote the line above it."""
    return enabled() and not _only_failures()


def reset() -> None:
    """Tests: as a new process."""
    global _asked, _failures_only, _warned
    _asked = _failures_only = _warned = False
    _address.cache_clear()


# --------------------------------------------------------------------------- the address


@functools.lru_cache(maxsize=64)
def _address(host: str) -> tuple[str, str]:
    """The address ``host`` resolves to here, once per host per process, and ``private`` or
    ``public``; ``("unresolved", "")`` when it does not resolve."""
    try:
        found = socket.getaddrinfo(host, None)[0][4][0]
    except (OSError, IndexError, UnicodeError):
        return "unresolved", ""
    try:
        address = ipaddress.ip_address(str(found).split("%", 1)[0])
    except ValueError:
        return str(found), ""
    return str(found), "private" if address.is_private else "public"


def _place(host: str, port: Optional[int] = None) -> tuple[str, str, str]:
    """``host[:port]``, its address and its scope."""
    address, scope = _address(host) if host else ("unresolved", "")
    return (f"{host}:{port}" if port else host or "?"), address, scope


def _took(seconds: float) -> str:
    ms = max(0, int(round(seconds * 1000)))
    return f"{ms} ms" if ms < 1000 else f"{seconds:.1f} s"


# --------------------------------------------------------------------------- writing


def _stream() -> TextIO:
    """Standard error itself: past the activity log's copy (``activity.Tee``), which must not keep
    a host."""
    stream: Any = sys.stderr
    while hasattr(stream, "kept_only") and hasattr(stream, "target"):
        stream = stream.target
    return stream


def _emit(*, what: str, place: tuple[str, str, str], attempt: int, outcome: str, seconds: float,
          failed: bool, service: str, operation: str, status: str) -> None:
    global _warned
    host, address, scope = place
    if _only_failures():
        if not failed:
            return
        from .logs import event, get_logger

        log = get_logger("calltrace")
        with _lock:
            first, _warned = not _warned, True
        if first:
            event(log, logging.INFO, WARNING[len(PREFIX):])
        event(log, logging.WARNING, FAILED, service=service, operation=operation, host=host, address=address,
              scope=scope or None, attempt=attempt, status=status, ms=int(round(seconds * 1000)))
        return
    where = f"{host} {address}" + (f" ({scope})" if scope else "")
    line = f"{PREFIX}{what} · {where} · attempt {attempt} · {outcome} · {_took(seconds)}"
    try:
        stream = _stream()
        with _lock:
            if not _warned:
                stream.write(WARNING + "\n")
                _warned = True
            stream.write(line + "\n")
            stream.flush()
    except (OSError, ValueError):        # a closed standard error: a trace is never what decides
        pass


# --------------------------------------------------------------------------- AWS (botocore events)


def attach(client: Any) -> Any:
    """``client`` with its calls traced when the trace is on (``enabled``, read when the client is
    made); the same client either way."""
    if not enabled():
        return client
    try:
        events = client.meta.events
        # First: botocore's Stubber answers before-call itself, and the handlers after it do not run.
        events.register_first("before-call.*.*", _before_call, unique_id="dfr-calltrace-before")
        events.register("after-call.*.*", _after_call, unique_id="dfr-calltrace-after")
        events.register("after-call-error.*.*", _after_call_error, unique_id="dfr-calltrace-error")
    except AttributeError:               # a stand-in client (tests): nothing to attach to
        pass
    return client


def _names(event_name: str, context: Any) -> tuple[str, str]:
    """The service as its endpoints name it (``secretsmanager``, ``kinesis``) and the operation
    (``ListShards``), from the event's name (``after-call.secrets-manager.GetSecretValue``)."""
    parts = event_name.split(".")
    service = (context or {}).get(_SERVICE) or (parts[1] if len(parts) > 1 else "?")
    return str(service), parts[2] if len(parts) > 2 else "?"


def _before_call(params: Any = None, model: Any = None, context: Any = None, **_: Any) -> None:
    if isinstance(context, dict):
        context[_STARTED] = time.monotonic()
        url = params.get("url") if isinstance(params, dict) else None
        context[_HOST] = urlsplit(url).hostname if isinstance(url, str) else None
        context[_SERVICE] = getattr(getattr(model, "service_model", None), "service_name", None)


def _attempt(context: Any) -> int:
    retries = context.get("retries") if isinstance(context, dict) else None
    try:
        return int((retries or {}).get("attempt", 1))
    except (TypeError, ValueError):
        return 1


def _seconds(context: Any) -> float:
    started = context.get(_STARTED) if isinstance(context, dict) else None
    return time.monotonic() - started if isinstance(started, float) else 0.0


def _after_call(event_name: str = "", http_response: Any = None, parsed: Any = None, model: Any = None,
                context: Any = None, **_: Any) -> None:
    try:
        service, operation = _names(event_name, context)
        status = int(getattr(http_response, "status_code", 0) or 0)
        code = str(((parsed or {}).get("Error") or {}).get("Code") or "") if isinstance(parsed, dict) else ""
        failed = status >= 300 or not status
        outcome = (code or str(status)) if failed else str(status)
        host = (context or {}).get(_HOST) or ""
        _emit(what=f"{service} {operation}", place=_place(host), attempt=_attempt(context), outcome=outcome,
              seconds=_seconds(context), failed=failed, service=service, operation=operation,
              status=code or str(status))
    except Exception:  # noqa: BLE001 - a trace never fails the call it traces
        pass


def _after_call_error(event_name: str = "", exception: Any = None, context: Any = None, **_: Any) -> None:
    try:
        service, operation = _names(event_name, context)
        kind = type(exception).__name__ if exception is not None else "error"
        host = (context or {}).get(_HOST) or ""
        _emit(what=f"{service} {operation}", place=_place(host), attempt=_attempt(context),
              outcome=f"failed: {kind}", seconds=_seconds(context), failed=True, service=service,
              operation=operation, status=kind)
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------------------------- databases

# What a failed connect was, in a word: never the driver's message, which can name the user.
_KINDS = (("timed out", "timed out"), ("timeout", "timed out"), ("refused", "refused"),
          ("could not translate host name", "does not resolve"), ("name or service not known", "does not resolve"),
          ("nodename nor servname", "does not resolve"), ("failed to resolve", "does not resolve"),
          ("unknown mysql server host", "does not resolve"), ("authentication failed", "login refused"),
          ("access denied", "login refused"), ("password", "login refused"), ("ssl", "TLS"),
          ("certificate", "TLS"), ("no route to host", "no route to host"),
          ("network is unreachable", "network unreachable"), ("too many", "too many connections"),
          ("does not exist", "no such database or role"), ("pg_hba.conf", "not allowed by pg_hba.conf"))


def failure_kind(exc: BaseException) -> str:
    """A connect's failure in a word or two, from the driver's text (never shown)."""
    text = str(exc).lower()
    for marker, kind in _KINDS:
        if marker in text:
            return kind
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "timed out"
    return type(exc).__name__


@contextmanager
def attempt(number: int) -> Iterator[None]:
    """The attempt the connects inside it are (``target.connect.open_target``'s second, after a
    refused login: the secret read again)."""
    before = getattr(_local, "attempt", None)
    _local.attempt = number
    try:
        yield
    finally:
        _local.attempt = before


@contextmanager
def connect(kind: str, host: str, port: Optional[int]) -> Iterator[None]:
    """Around one database connect: ``connect postgresql · host:5432 10.0.3.21 (private) · attempt 1
    · connected · 41 ms``, or ``failed: timed out``. Nothing when the trace is off."""
    if not enabled():
        yield
        return
    attempt = getattr(_local, "attempt", None) or 1
    started = time.monotonic()
    try:
        yield
    except BaseException as exc:
        if not isinstance(exc, (KeyboardInterrupt, SystemExit, GeneratorExit)):
            word = failure_kind(exc)
            _emit(what=f"connect {kind}", place=_place(host, port), attempt=attempt, outcome=f"failed: {word}",
                  seconds=time.monotonic() - started, failed=True, service=kind, operation="connect", status=word)
        raise
    _emit(what=f"connect {kind}", place=_place(host, port), attempt=attempt, outcome="connected",
          seconds=time.monotonic() - started, failed=False, service=kind, operation="connect", status="connected")


__all__ = ["DEBUG_ENV", "FAILED", "FAILURES_ENV", "PREFIX", "WARNING", "attach", "attempt", "connect", "enable", "enabled", "on_screen",
           "failure_kind", "failures_only", "reset"]
