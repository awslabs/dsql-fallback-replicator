# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The supervisor: one thread that runs the periodic jobs of ``run`` (design §7, D13).

Jobs are short and run one at a time. A job that fails with an ordinary error is logged and
tried again at its next interval (8-16), and so is one that finds the target unreachable
(D44). Lease loss, a frozen target and other ``ReplicatorError``s stop ``run`` through
``on_fatal``. The thread registers a watchdog
activity, so a job stuck without a known wait stops ``run`` too (8-15).

The lease heartbeat stays on the main thread: it must keep running while a job is slow, and
the main thread is what systemd's watchdog sees.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Optional

from ..errors import ReplicatorError, TargetUnavailable
from ..logs import event
from ..meta import lease
from ..target.pool import PoolExhausted
from . import watchdog


class StopJobs(Exception):
    """A job learned that run is stopping."""


@dataclass
class Job:
    name: str
    interval: float
    run: Callable[[], None]
    first_delay: float = -1.0       # < 0: one interval after start
    due: float = 0.0
    failures: int = 0
    runs: int = 0
    last_error: Optional[str] = field(default=None)


class Supervisor:
    def __init__(self, jobs: list[Job], *, stop: threading.Event, on_fatal: Callable[[BaseException], None],
                 log: logging.Logger, activity: Optional[watchdog.Activity] = None,
                 monotonic: Callable[[], float] = time.monotonic) -> None:
        self.jobs = jobs
        self._stop = stop
        self._on_fatal = on_fatal
        self.log = log
        self.activity = activity
        self._monotonic = monotonic
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        now = self._monotonic()
        for job in self.jobs:
            job.due = now + (job.interval if job.first_delay < 0 else job.first_delay)
        self._thread = threading.Thread(target=self._loop, name="dfr-supervisor", daemon=True)
        self._thread.start()

    def join(self, timeout: float) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def _loop(self) -> None:
        if self.activity is not None:
            self.activity.register()
        while not self._stop.is_set():
            for job in self.jobs:
                if self._stop.is_set():
                    return
                if self._monotonic() >= job.due:
                    job.due = self._monotonic() + job.interval
                    if not self.run_job(job):
                        return
            wait = min(job.due for job in self.jobs) - self._monotonic() if self.jobs else 1.0
            self._stop.wait(max(0.01, wait))

    def run_job(self, job: Job) -> bool:
        """False when run must stop."""
        try:
            with watchdog.working(f"job {job.name}"):
                job.run()
            job.runs += 1
            job.last_error = None
        except StopJobs:
            return False
        except PoolExhausted as exc:
            job.failures += 1
            event(self.log, logging.WARNING, f"{job.name} job skipped: no free connection", error=str(exc))
        except TargetUnavailable as exc:
            # The target is down or failing over: the workers retry; the job tries at its next interval (D44).
            job.failures += 1
            job.last_error = exc.what[:500]
            event(self.log, logging.WARNING, f"{job.name} job skipped: target unavailable", error=exc.what)
        except (lease.LeaseLostError, lease.FrozenError, ReplicatorError) as exc:
            self._on_fatal(exc)
            return False
        except Exception as exc:  # noqa: BLE001 - a failed job is tried again at its next interval
            job.failures += 1
            job.last_error = str(exc)[:500]
            event(self.log, logging.WARNING, f"{job.name} job failed", error=job.last_error)
        except BaseException as exc:  # noqa: BLE001 - simulated crashes in tests
            self._on_fatal(exc)
            return False
        return True

    def summary(self) -> Mapping[str, Mapping[str, object]]:
        return {job.name: {"runs": job.runs, "failures": job.failures, "last_error": job.last_error}
                for job in self.jobs}
