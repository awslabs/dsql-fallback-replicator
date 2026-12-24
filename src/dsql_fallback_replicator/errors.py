# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Error types the operator can act on.

Every such error carries three parts: what happened, why, and what to do next
(requirement 21-13). What to do is a note in prose (``action``) and the commands that do it
(``commands``), each printed on a line of its own (D108). The CLI prints them; a bug's stack
trace goes to its crash file (``crash``), and to the screen with ``--debug``.

The 2026-12-07 output review (STYLE rules 2 and 6; findings E1, E4, X4) adds two optional parts:

- ``code``: a stable word the callers match on instead of the wording (``aws_denied`` and
  ``aws_not_found`` from ``source.aws``; ``target_secret`` and ``secret_unreachable`` from the
  credential resolver). A subclass may set its own as a class attribute (``host_state.NotYet``);
  None by default.
- ``detail``: the service's whole answer (AWS's text), which the screen sums up in ``why``. The
  error form prints it with ``--verbose`` (and ``--debug``), a check item as a further detail line
  (``--verbose``), the JSON error document as the optional ``error.detail``.

Batch B (rank 3 of the 2026-12-09 CLI benchmark, STYLE rule 32) adds a bug's parts, which
``crash.bug`` sets:

- ``trace``: its crash file's path, or ``not written (<reason>)``; the error form prints it on a
  ``trace:`` line under ``why:``, the JSON error document as ``error.detail`` (``trace: <path>``).
  ``trace_text``: the report a screen prints in the file's place when it was not written.
- ``then_note`` and ``then_commands``: the step after ``next:``, printed right under its block as
  ``then:`` (``attach the trace file and what this prints to a GitHub issue:``, ``dfr --version``);
  the JSON error document lists them after ``next:``'s.

A note (``action``, and ``why``) is a lowercase fragment with no final period (STYLE rule 2):
``check source.region: which file sets it``, never ``Check the region.``.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional

from .exit_codes import ExitCode
from .runnable import Command

# Added to the action of an outage that ends the replicator (an AWS or Kinesis call at start), and
# only there: an admin command or init is not restarted, and does not count crashes. A fragment,
# joined to the note before it with "; " (``with_restarts``; STYLE rule 2).
RUN_RESTARTS = "under systemd the replicator is restarted, and an outage is not counted as a crash"
# What a credential outage's note says in every command (the target's secret, an IAM token: D44,
# E5): the replicator copes. Its own journal says how instead (``with_restarts``), never both.
RUN_RETRIES = "the replicator retries this on its own"

# What kind of "no" an error is, for the reports and their JSON: an invalid configuration, an
# outage (could not check), a refusal by design (the sentinel, a freeze), or anything else.
KINDS = ("config", "unavailable", "refused", "runtime", "internal")
# Classes defined elsewhere (sentinel.py, meta/lease.py) that are refusals: named, not imported,
# because both import this module.
_REFUSALS = frozenset({"SentinelError", "FrozenError"})


def with_restarts(action: Optional[str]) -> str:
    """``action`` with ``RUN_RESTARTS`` after it: ``check …, then run it again; under systemd …``,
    in place of ``RUN_RETRIES`` (the review of K1: advice is never repeated)."""
    action = (action or "").rstrip(". ").removesuffix(f"; {RUN_RETRIES}")
    return f"{action}; {RUN_RESTARTS}" if action else RUN_RESTARTS


class ReplicatorError(Exception):
    """An error with an operator-facing explanation and an exit code."""

    default_exit_code: ExitCode = ExitCode.RUNTIME_ERROR
    # What kind of refusal it is, where a caller decides by it (credentials.secret_error's: the
    # host's own permission, a KMS key's, not found, other; batch F's host_state.access_step).
    detail_kind: Optional[str] = None
    # None: from the class (ConfigError "config", TargetUnavailable "unavailable", SentinelError
    # and FrozenError "refused", otherwise "runtime").
    default_kind: Optional[str] = None
    # False for an exit caused by the target being out of reach: systemd keeps restarting run
    # without counting it toward policy.crash_loop_limit (requirements 8-1, 8-11).
    counts_as_crash: bool = True
    # For a subclass whose __init__ does not call this one's.
    commands: tuple[Command, ...] = ()
    _kind: Optional[str] = None
    # A stable word to match on (the module docstring); a subclass may set its own.
    code: Optional[str] = None
    # The runbook's code when ``code`` is a word the callers match on that is not one (aws_denied on
    # the Kinesis stream: kinesis_denied): the JSON error document's error.code (batch D, D-C1).
    runbook_code: Optional[str] = None
    # The service's whole answer, for --verbose and the JSON document's error.detail.
    detail: Optional[str] = None
    # The other way, a second next: whose note says "or" (as a report's, CRIT-08): configure in a
    # terminal, or its --example into a file. Its own block: two ways in one block were one paste,
    # and a command that asks took the other way's line as its answer. The error's document names
    # both in its one list of commands, this one last.
    alternative_note: Optional[str] = None
    alternative: tuple[Command, ...] = ()
    # A bug's crash file (the module docstring): its path, or "not written (<reason>)"; and the
    # report printed in its place when it was not written.
    trace: Optional[str] = None
    trace_text: Optional[str] = None
    # The step after next:, right under its block (``then:``).
    then_note: Optional[str] = None
    then_commands: tuple[Command, ...] = ()

    def __init__(
        self,
        what: str,
        *,
        why: Optional[str] = None,
        action: Optional[str] = None,
        exit_code: Optional[ExitCode] = None,
        commands: Sequence[Command] = (),
        kind: Optional[str] = None,
        code: Optional[str] = None,
        detail: Optional[str] = None,
        alternative_note: Optional[str] = None,
        alternative: Sequence[Command] = (),
        then_note: Optional[str] = None,
        then_commands: Sequence[Command] = (),
    ) -> None:
        super().__init__(what)
        self.what = what
        self.why = why
        # The note before the commands: what to do, in prose.
        self.action = action
        self.exit_code = exit_code if exit_code is not None else self.default_exit_code
        self.commands = tuple(commands)
        if kind is not None and kind not in KINDS:
            raise ValueError(f"an error's kind is one of {', '.join(KINDS)}, not {kind!r}")
        self._kind = kind
        # Set only when given: a subclass's own (NotYet's) stays.
        if code is not None:
            self.code = code
        if detail is not None:
            self.detail = detail
        if alternative_note is not None or alternative:
            self.alternative_note, self.alternative = alternative_note, tuple(alternative)
        if then_note is not None or then_commands:
            self.then_note, self.then_commands = then_note, tuple(then_commands)

    @property
    def kind(self) -> str:
        if self._kind is not None:
            return self._kind
        for cls in type(self).__mro__:
            if cls.__dict__.get("default_kind"):
                return cls.__dict__["default_kind"]
            if cls.__name__ in _REFUSALS:
                return "refused"
        return "runtime"

    @kind.setter
    def kind(self, value: str) -> None:
        if value not in KINDS:
            raise ValueError(f"an error's kind is one of {', '.join(KINDS)}, not {value!r}")
        self._kind = value


class ConfigError(ReplicatorError):
    """The configuration file, environment overrides or ``--set`` values are invalid.

    Not a crash: systemd does not restart exit code 2 (``RestartPreventExitStatus``), so there is
    no restart loop for the sentinel to stop; starting run by hand until init passes must not
    leave one behind."""

    default_exit_code = ExitCode.CONFIG_ERROR
    default_kind = "config"
    counts_as_crash = False


class TargetUnavailable(ReplicatorError):
    """The target cannot be reached, or answers as a read-only instance (a failover in progress).

    Retried without a limit on the apply path (requirements 8-1, 8-2, 8-13); ``failover`` also
    drops every pooled connection so the next ones resolve the writer endpoint again.

    ``origin``: what did not answer when it is not the target itself, which target/credentials.py
    sets (``SECRETS_MANAGER``, ``HOST_CREDENTIALS`` there): status names it and its own remedy, not
    "the target does not answer" (the 2026-12-07 output review, finding S8). None: the target.
    """

    default_kind = "unavailable"
    counts_as_crash = False

    def __init__(self, what: str, *, why: Optional[str] = None, action: Optional[str] = None,
                 failover: bool = False, commands: Sequence[Command] = (), kind: Optional[str] = None,
                 code: Optional[str] = None, detail: Optional[str] = None, origin: Optional[str] = None) -> None:
        super().__init__(what, why=why, action=action, commands=commands, kind=kind, code=code, detail=detail)
        self.failover = failover
        self.origin = origin
