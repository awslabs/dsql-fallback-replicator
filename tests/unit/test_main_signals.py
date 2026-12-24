# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""SIGHUP and SIGTERM end a person's command as Ctrl-C does (qw15 of the 2026-12-09 CLI
benchmark, D8 of its plan): a Session Manager tab closed or a ``kill`` left no activity line and
no word in the journal before. Now the command's own Ctrl-C path runs (``main.Hangup`` is a
KeyboardInterrupt), the activity line says ``hung up (SIGHUP)`` or ``terminated (SIGTERM)``, one
journal record goes to syslog (``journalctl -t dfr``), and the exit is 128 + the signal's number
(129, 143), as a shell reports it. ``run`` keeps its own handler, and a command without a
terminal (the resync's unit, a script) keeps the default. A terminal that went away with no
SIGHUP (ignored when the command started), found by any write to it (EIO: a live line's, a
question's, the end screen's), ends it as a SIGHUP does: ``hung up (terminal gone)``, exit 129,
never a bug in dfr."""

from __future__ import annotations

import errno
import io
import os
import pty
import re
import select
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import commands, prompt
from dsql_fallback_replicator.cli import main as main_module
from dsql_fallback_replicator.cli.live import Live
from dsql_fallback_replicator.cli.live_line import LiveLine, TerminalStream
from dsql_fallback_replicator.cli.main import Hangup, Hangups, interrupted_text, main, parse_args
from dsql_fallback_replicator.errors import ConfigError

ROOT = Path(__file__).resolve().parents[2]
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
# The command's line: its exit, its time, line 1 as the screen said it (said:), then the error.
LINE = re.compile(r"  → exit (\d+) · [0-9.]+s(?: · said: .*?)? · error: (.+)$")

# The child: a command whose handler says "waiting" and waits, so that a signal reaches it there,
# with the activity log in the test's directory (and its crash files: CHILD_CRASH). Handlers are
# module attributes the parser reads when it is built (as the in-process tests patch them).
CHILD = """\
import os, pathlib, sys, time
from dsql_fallback_replicator import activity, crash
from dsql_fallback_replicator.cli import commands, main

activity.current.path = sys.argv[1]
if os.environ.get("CHILD_CRASH"):
    crash.DIRECTORY = pathlib.Path(os.environ["CHILD_CRASH"])
SLEEP = float(os.environ.get("CHILD_SLEEP", "30"))


def wait(args):
    print("waiting", flush=True)
    time.sleep(SLEEP)
    return 0


# Stays in its Ctrl-C path (CHILD_STUBBORN): a target that never answers.
def stubborn(args):
    print("waiting", flush=True)
    try:
        time.sleep(SLEEP)
    except KeyboardInterrupt:
        print("cleaning", flush=True)
        time.sleep(SLEEP)
    return 0


# Says on its live line every 50 ms (CHILD_LIVE), as status --wait says what each look found.
def live(args):
    from dsql_fallback_replicator.cli.live_line import LiveLine

    with LiveLine(sys.stderr, "waiting for the target to answer") as line:
        print("waiting", flush=True)
        for _ in range(int(SLEEP / 0.05)):
            time.sleep(0.05)
            line.say("waiting for the target to answer")
    return 0


# Writes its end screen after SLEEP (CHILD_SCREEN), once the terminal is gone: a part of a line
# first, which waits in the buffer for its line end, then the screen, which fails with it.
def screen(args):
    print("waiting", flush=True)
    time.sleep(SLEEP)
    sys.stdout.write("starting replication")
    sys.stdout.write("done: replication is on\\n")
    return 0


setattr(commands, sys.argv[2], stubborn if os.environ.get("CHILD_STUBBORN") else
        live if os.environ.get("CHILD_LIVE") else screen if os.environ.get("CHILD_SCREEN") else wait)
sys.exit(main.main(sys.argv[3:]))
"""


class _Terminal(io.StringIO):
    """A standard input that is a terminal, for the in-process tests."""

    def isatty(self) -> bool:
        return True


@pytest.fixture
def in_a_terminal(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """stdin a terminal; the descriptors pytest captures are never pointed elsewhere (they are
    the test run's own, a terminal with -s); the activity log in tmp_path."""
    monkeypatch.setattr(sys, "stdin", _Terminal())
    monkeypatch.setattr(main_module, "_terminal_fd", lambda fd: False)
    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(path=str(log)))
    return log


@pytest.fixture
def journal(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    """What reached syslog: (ident, facility), then (priority, text) per record."""
    import syslog

    records: list[tuple[Any, ...]] = []
    monkeypatch.setattr(syslog, "openlog", lambda ident, option, facility: records.append((ident, facility)))
    monkeypatch.setattr(syslog, "syslog", lambda priority, text: records.append((priority, text)))
    monkeypatch.setattr(syslog, "closelog", lambda: None)
    return records


def _activity(log: Path) -> list[tuple[int, str]]:
    found = [LINE.search(line) for line in (log.read_text().splitlines() if log.exists() else [])]
    return [(int(match[1]), match[2]) for match in found if match]


@pytest.mark.parametrize(("sig", "code", "what"), [(signal.SIGHUP, 129, "hung up (SIGHUP)"),
                                                   (signal.SIGTERM, 143, "terminated (SIGTERM)")])
def test_a_signal_ends_a_person_s_command_with_its_line_and_a_journal_record(
        sig: int, code: int, what: str, in_a_terminal: Path, journal: list[tuple[Any, ...]],
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    import syslog

    before = signal.getsignal(sig)

    def signalled(args: Any) -> int:
        os.kill(os.getpid(), sig)
        time.sleep(5)                   # the handler raises at once: never reached
        return 0

    monkeypatch.setattr(commands, "cmd_transactions_show", signalled)
    started = time.monotonic()
    assert main([CONFIG, "admin", "transactions"]) == code
    assert time.monotonic() - started < 4
    assert _activity(in_a_terminal) == [(code, what)]
    assert journal[0] == ("dfr", syslog.LOG_USER)
    assert journal[1][0] == syslog.LOG_WARNING
    assert re.fullmatch(rf"dfr admin transactions: {re.escape(what)} after [0-9.]+s", journal[1][1]), journal
    # Read-only: the same words as Ctrl-C's, with what ended it.
    assert capsys.readouterr().err.endswith(f"{what}: nothing changed (it only reads)\n")
    assert signal.getsignal(sig) is before          # the previous handler is back


def test_a_hangup_at_a_question_is_on_a_line_of_its_own_in_the_record(
        in_a_terminal: Path, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch) -> None:
    """The retest of 2026-12-24: dfr stop's question, a SIGHUP: the record had ``…keep it running:
    hung up (SIGHUP): nothing changed`` on one line."""
    def stop(args: Any) -> int:
        sys.stdout.write("Type yes to stop it (Enter cancels): ")
        prompt.asked = True
        os.kill(os.getpid(), signal.SIGHUP)
        time.sleep(5)
        return 0

    kept: list[str] = []
    ended = activity.Capture.stop
    monkeypatch.setattr(activity.Capture, "stop", lambda self: (kept.append(ended(self)), kept[-1])[1])
    monkeypatch.setattr(commands, "cmd_teardown", stop)
    assert main([CONFIG, "teardown"]) == 129
    assert kept[0].splitlines()[-2:] == ["Type yes to stop it (Enter cancels): ", "hung up (SIGHUP): nothing changed"]


def test_a_signal_the_command_took_as_its_ctrl_c_still_exits_128_plus_its_number(
        in_a_terminal: Path, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch) -> None:
    """status --watch ends on a KeyboardInterrupt in its sleep and returns its verdict's code:
    the hangup is still the command's end."""
    def watch(args: Any) -> int:
        try:
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(5)
        except KeyboardInterrupt:
            return 0
        return 0

    monkeypatch.setattr(commands, "cmd_transactions_show", watch)
    assert main([CONFIG, "admin", "transactions"]) == 143
    assert _activity(in_a_terminal) == [(143, "terminated (SIGTERM)")]
    assert len(journal) == 2


def test_ctrl_c_stays_130_with_no_journal_record(in_a_terminal: Path, journal: list[tuple[Any, ...]],
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    def stop(args: Any) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(commands, "cmd_transactions_show", stop)
    assert main([CONFIG, "admin", "transactions"]) == 130
    assert journal == []


def test_only_the_first_signal_counts() -> None:
    hangups = Hangups()
    with pytest.raises(Hangup):
        hangups._handler(signal.SIGTERM, None)
    hangups._handler(signal.SIGHUP, None)            # a second one while the first is handled: ignored
    caught = hangups.caught()
    assert caught is not None and caught.signum == signal.SIGTERM and caught.what == "terminated (SIGTERM)"


@pytest.mark.parametrize("first", [signal.SIGHUP, signal.SIGTERM])
def test_after_the_first_signal_a_sigterm_ends_it_at_once_but_while_the_line_is_written(
        first: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """A-S5 of batch A's review: every later SIGTERM was swallowed, so a second ``kill`` no longer
    ended a command stuck in its Ctrl-C path (verify's report on a target that does not answer).
    After the first signal SIGTERM's default is back; a second SIGHUP is still swallowed (a hangup
    comes twice, the shell's and the kernel's); ``hold``, main's finally, swallows a SIGTERM while
    it writes the line, and ``restore`` puts the handlers back."""
    before = {sig: signal.getsignal(sig) for sig in main_module.HANGUPS}
    monkeypatch.setattr(main_module, "_isatty", lambda stream: True)
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "admin", "transactions"]))
    try:
        with pytest.raises(Hangup):
            hangups._handler(first, None)
        assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL
        assert signal.getsignal(signal.SIGHUP) == hangups._handler
        assert hangups._handler(signal.SIGHUP, None) is None
        hangups.hold()
        assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN
    finally:
        hangups.restore()
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before


def test_a_signal_ignored_when_it_started_stays_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """A-S3 of batch A's review: ``trap '' HUP; dfr verify ...`` (or a wrapper that shields a long
    command from hangups and keeps the terminal) ended at the hangup with 129. An ignored signal
    is left ignored, as CPython leaves an ignored SIGINT; the other one is caught."""
    monkeypatch.setattr(main_module, "_isatty", lambda stream: True)
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    before = signal.signal(signal.SIGHUP, signal.SIG_IGN)
    hangups = Hangups()
    try:
        hangups.catch(parse_args([CONFIG, "admin", "transactions"]))
        assert signal.getsignal(signal.SIGHUP) is signal.SIG_IGN
        assert signal.getsignal(signal.SIGTERM) == hangups._handler
    finally:
        hangups.restore()
        signal.signal(signal.SIGHUP, before)


@pytest.mark.parametrize(("name", "value"), [(activity.OFF_ENV, "off"), (prompt.NO_PROMPT_ENV, "1")])
def test_dfr_s_own_children_keep_the_default(name: str, value: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A-S7 of batch A's review: dfr start's check child, the admin verbs' runuser children (their
    stdin the terminal) and the wrapper's ``logs --render`` wrote a journal record and exited 129
    each, beside the person's own process. They run with DFR_ACTIVITY=off or DFR_NO_PROMPT=1, and
    keep the default: the person's process writes the one line and the one record."""
    before = {sig: signal.getsignal(sig) for sig in main_module.HANGUPS}
    monkeypatch.setattr(main_module, "_isatty", lambda stream: True)
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    monkeypatch.setenv(name, value)
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "logs"]))
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before


def test_no_handler_without_a_terminal_nor_for_run_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    """The resync's unit and a script keep the default (the process ends at once, as before); run
    replicating keeps its own graceful stop (run_cmd.stop_on_signals); its dry run and check are a
    person's commands."""
    before = {sig: signal.getsignal(sig) for sig in main_module.HANGUPS}
    monkeypatch.setattr(sys, "stdin", io.StringIO())
    monkeypatch.setattr(main_module, "_isatty", lambda stream: False)
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "admin", "transactions"]))
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before
    monkeypatch.setattr(main_module, "_isatty", lambda stream: True)
    hangups.catch(parse_args([CONFIG, "run"]))
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before
    for words in (["run", "--dry-run"], ["run", "--check"], ["status", "--watch"]):
        hangups.catch(parse_args([CONFIG, *words]))
        assert all(signal.getsignal(sig) == hangups._handler for sig in main_module.HANGUPS), words
        hangups.restore()
        assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before


def test_the_screen_says_what_ended_it_in_ctrl_c_s_words(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-18 phrases with what ended it: ``terminated (SIGTERM): nothing changed`` where
    Ctrl-C's cancel says nothing changed, and no next: (a signal is no person's choice)."""
    prompt.reset()
    stop = "terminated (SIGTERM)"
    assert interrupted_text(parse_args([CONFIG, "configure"]), "write", terminal=True, stop=stop) == \
        "\nterminated (SIGTERM): nothing changed"
    monkeypatch.setattr(prompt, "asked", True)
    assert interrupted_text(parse_args([CONFIG, "admin", "state", "unfreeze"]), "write", terminal=False,
                            stop=stop) == "terminated (SIGTERM): nothing changed"
    monkeypatch.setattr(prompt, "asked", False)
    text = interrupted_text(parse_args([CONFIG, "start"]), "write", terminal=False, stop=stop)
    # The command is not named (the user's decision of 2026-12-24): the record's row names it.
    assert text.startswith("terminated (SIGTERM): it may have changed something\n")



def test_ctrl_c_at_the_rollback_s_checks_says_nothing_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    """D21 of batch B: rollback alone, rollback --wait, its dry run, and --apply in a terminal before
    its word freeze nothing before the word; once it is typed, or --apply asks nothing (--yes, no
    terminal), a Ctrl-C may have changed something."""
    prompt.reset()
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: True)
    checks = "\nstopped (Ctrl-C) at the checks: nothing changed"
    # The real rollback's (canonical 5): the next: to run it again, as typed.
    again = "\n\nnext: [host] to go ahead after all, run it again:\n    dfr rollback"
    for words, tail in ((["rollback"], again), (["rollback", "--wait", "5m"], again + " --wait 5m"),
                        (["rollback", "--dry-run"], ""), (["rollback", "--apply", "--reason", "DSQL incident"], "")):
        monkeypatch.setattr(activity, "words", words)
        assert interrupted_text(parse_args([CONFIG, *words]), "write", terminal=True) == checks + tail, words
    monkeypatch.setattr(activity, "words", ["rollback"])
    assert interrupted_text(parse_args([CONFIG, "rollback"]), "write", terminal=False,
                            stop="terminated (SIGTERM)") == "terminated (SIGTERM) at the checks: nothing changed"
    changed = "\nstopped (Ctrl-C): it may have changed something"
    yes = parse_args([CONFIG, "rollback", "--apply", "--reason", "DSQL incident", "--yes"])
    assert interrupted_text(yes, "write", terminal=True).startswith(changed)
    monkeypatch.setattr(prompt, "went_on", True)            # the word typed: the freeze may have begun
    assert interrupted_text(parse_args([CONFIG, "rollback"]), "write", terminal=True).startswith(changed)
    monkeypatch.setattr(prompt, "went_on", False)
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: False)
    script = parse_args([CONFIG, "rollback", "--apply", "--reason", "DSQL incident"])
    assert interrupted_text(script, "write", terminal=False).startswith(changed[1:])
    # A question asked and not answered (the reason, the word): cancelled, and run it again.
    monkeypatch.setattr(prompt, "asked", True)
    assert interrupted_text(parse_args([CONFIG, "rollback"]), "write", terminal=True) == (
        "\ncancelled (Ctrl-C): nothing changed" + again)
    prompt.reset()


def test_ctrl_c_says_what_it_left_in_the_redesign_s_words(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-18 phrases: a status wait or watch says whether replication goes on; verify
    before its first table compared nothing; a command that printed its own stop (prompt.told)
    gets nothing more; the command's own again (prompt.again) is the one offered."""
    from dsql_fallback_replicator.runnable import dfr

    prompt.reset()
    activity.reset()
    status = parse_args([CONFIG, "status", "--wait"])
    assert interrupted_text(status, "read-only", terminal=True) == "\nstopped (Ctrl-C): nothing changed"
    monkeypatch.setattr(prompt, "replication_on", True)
    assert interrupted_text(status, "read-only", terminal=True) == "\nstopped (Ctrl-C): replication goes on"
    assert activity.said_text() == "stopped (Ctrl-C): replication goes on"
    assert interrupted_text(status, "read-only", terminal=False, stop="terminated (SIGTERM)") == \
        "terminated (SIGTERM): nothing changed (it only reads)"
    # After a look (G09): the same screen, the look's verdict kept as the record's line 1 and the
    # stop a note, a Ctrl-C's and a signal's alike (dfr logs --activity reads DEGRADED, not stopped).
    activity.reset()
    activity.said("DEGRADED  5 tables differ from DSQL")
    watch = parse_args([CONFIG, "status", "--watch"])
    assert interrupted_text(watch, "read-only", terminal=True) == "\nstopped (Ctrl-C): replication goes on"
    assert interrupted_text(watch, "read-only", terminal=False, stop="terminated (SIGTERM)") == \
        "terminated (SIGTERM): nothing changed (it only reads)"
    assert activity.said_text() == "DEGRADED  5 tables differ from DSQL"
    assert activity.result_text(1, 1.0, "interrupted") == (
        "exit 1 · 1.0s · stopped (Ctrl-C): replication goes on · terminated (SIGTERM): nothing changed (it only "
        "reads) · said: DEGRADED  5 tables differ from DSQL · error: interrupted")
    # Another read-only command's line 1 is its stop, as before.
    activity.said("READY  replication is current")
    assert interrupted_text(parse_args([CONFIG, "check"]), "read-only", terminal=False) == \
        "stopped (Ctrl-C): nothing changed (it only reads)"
    assert activity.said_text() == "stopped (Ctrl-C): nothing changed (it only reads)"
    activity.reset()
    prompt.reset()
    monkeypatch.setattr(activity, "words", ["verify", "--tables", "app.t"])
    assert interrupted_text(parse_args([CONFIG, "verify", "--tables", "app.t"]), "write", terminal=True) == (
        "\nstopped (Ctrl-C): nothing compared yet\n\nnext: [host] to go ahead after all, run it again:\n"
        "    dfr verify --tables app.t")
    prompt.tell_own_stop()
    assert interrupted_text(parse_args([CONFIG, "start"]), "write", terminal=True) == ""
    prompt.reset()
    monkeypatch.setattr(prompt, "asked", True)
    prompt.run_again((dfr("teardown"),))
    assert interrupted_text(parse_args([CONFIG, "teardown"]), "write", terminal=False) == (
        "cancelled (Ctrl-C): nothing changed\n\nnext: [host] to go ahead after all, run it again:\n"
        "    dfr teardown")
    prompt.reset()


def test_a_cancel_without_main_s_words_offers_the_parsed_command(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the words main records (``activity.words``: a caller that parsed them itself), the
    command a cancel offers again is the parsed command's own, never ``dfr`` alone."""
    from dsql_fallback_replicator.cli.main import again_commands

    prompt.reset()
    monkeypatch.setattr(activity, "words", [])
    monkeypatch.setattr(prompt, "asked", True)
    again = "cancelled (Ctrl-C): nothing changed\n\nnext: [host] to go ahead after all, run it again:\n    "
    for words, offered in ((["teardown"], "dfr teardown"), (["admin", "state", "unfreeze"], "dfr admin state unfreeze"),
                           (["admin", "dlq"], "dfr admin dlq"), (["configure"], "dfr configure")):
        args = parse_args([CONFIG, *words])
        assert [command.text for command in again_commands(args)] == [offered], words
        assert interrupted_text(args, "write", terminal=False) == again + offered, words
    prompt.reset()
    monkeypatch.setattr(activity, "words", [])
    assert interrupted_text(parse_args([CONFIG, "verify"]), "write", terminal=False) == (
        "stopped (Ctrl-C): nothing compared yet\n\nnext: [host] to go ahead after all, run it again:\n"
        "    dfr verify")
    assert [command.text for command in again_commands(parse_args([CONFIG]))] == ["dfr"]      # dfr alone
    prompt.reset()


# --------------------------------------------------------------------------- a terminal gone, no SIGHUP


class _GoneTerminal(io.StringIO):
    """A terminal that goes away (a Session Manager command that timed out closed it) while SIGHUP
    is ignored: from ``gone`` on, each write fails as a hung-up tty's does, EIO (or ``err``), until
    main points its descriptor at /dev/null (``sunk``: a write goes nowhere, and it is no tty)."""

    def __init__(self, err: int = errno.EIO) -> None:
        super().__init__()
        self.gone = False
        self.sunk = False
        self.err = err

    def isatty(self) -> bool:
        return not self.sunk

    def write(self, text: str) -> int:
        if self.sunk:
            return len(text)
        if self.gone:
            raise OSError(self.err, os.strerror(self.err))
        return super().write(text)


@pytest.fixture
def person_s_hangups(monkeypatch: pytest.MonkeyPatch) -> Iterator[Hangups]:
    """The handlers of a person's command (``Hangups.catch``), the test run's descriptors kept."""
    monkeypatch.setattr(main_module, "_isatty", lambda stream: True)
    monkeypatch.setattr(main_module, "_terminal_fd", lambda fd: False)
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    before = {sig: signal.getsignal(sig) for sig in main_module.HANGUPS}
    streams = (sys.stdout, sys.stderr)
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "status", "--wait"]))
    yield hangups
    hangups.restore()
    assert main_module.Hangups.current is None
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before
    assert (sys.stdout, sys.stderr) == streams


def test_a_live_line_whose_terminal_went_away_ends_as_a_hangup(person_s_hangups: Hangups) -> None:
    """The e2e of 2026-12-23: status --wait's next say met EIO (the session's pty closed, SIGHUP
    ignored), and the OSError became ``a bug in dfr`` with a crash report. Now the write raises
    the Hangup a SIGHUP would (its handlers' end: SIGTERM's default back), and the clear after it
    writes nothing."""
    stream = _GoneTerminal()
    line = LiveLine(stream, "reading the status", enabled=True, every=3600)
    with pytest.raises(Hangup) as caught:
        with line:
            stream.gone = True
            line.say("waiting for the target to answer")
    assert caught.value.signum == signal.SIGHUP and caught.value.what == "hung up (terminal gone)"
    cause = caught.value.__cause__
    assert isinstance(cause, OSError) and cause.errno == errno.EIO
    line.clear()                                        # nothing more is written: no OSError
    with pytest.raises(Hangup):
        line.say("waiting for the target to answer")
    found = person_s_hangups.caught()
    assert found is not None and found.what == "hung up (terminal gone)"
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL       # a second kill ends it at once (A-S5)
    # dfr start's, init's and check's live line (live.Live) the same, at its next show.
    start = _GoneTerminal()
    live = Live(start, interval=3600)
    live.show("checking the clone and DSQL…")
    start.gone = True
    with pytest.raises(Hangup):
        live.show("starting replication…")
    live.clear()


def test_the_tick_that_finds_the_terminal_gone_ends_it_at_the_next_say_or_the_step_s_end(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The second's tick runs in a thread of its own: it keeps the Hangup for the command's thread,
    which raises it at its next say, or at the step's end when nothing said more."""
    monkeypatch.setattr(main_module.Hangups, "current", None)

    def found_gone(line: LiveLine) -> None:
        deadline = time.monotonic() + 10
        while line.hung is None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert line.hung is not None

    for says in (True, False):
        stream = _GoneTerminal()
        with pytest.raises(Hangup) as caught:
            with LiveLine(stream, "comparing app.orders", enabled=True, every=0.01) as line:
                stream.gone = True
                found_gone(line)
                if says:
                    line.say("comparing app.orders")
        assert caught.value.what == "hung up (terminal gone)", says


def test_after_a_tick_found_the_terminal_gone_a_sigterm_still_ends_it(person_s_hangups: Hangups) -> None:
    """Only the main thread sets a handler: the tick's end leaves SIGTERM's in place, and a SIGTERM
    then ends the command with it and gives SIGTERM its default back (A-S5); a SIGHUP after the
    terminal went away is swallowed, as a second one is."""
    import threading

    found: list[Hangup] = []
    tick = threading.Thread(target=lambda: found.append(main_module.terminal_gone()))
    tick.start()
    tick.join()
    assert found[0].what == "hung up (terminal gone)"
    assert signal.getsignal(signal.SIGTERM) == person_s_hangups._handler
    assert person_s_hangups._handler(signal.SIGHUP, None) is None
    with pytest.raises(Hangup) as caught:
        person_s_hangups._handler(signal.SIGTERM, None)
    assert caught.value.what == "terminated (SIGTERM)" and signal.getsignal(signal.SIGTERM) is signal.SIG_DFL


def test_another_write_error_and_a_line_off_a_terminal_stay_as_they_were() -> None:
    """Only EIO on the terminal the line paints is a terminal gone: a full disk stays its error,
    and a line off a terminal writes nothing at all; start's line still says nothing of another."""
    stream = _GoneTerminal(errno.ENOSPC)
    with pytest.raises(OSError) as caught:
        with LiveLine(stream, "reading the status", enabled=True, every=3600) as line:
            stream.gone = True
            line.say("waiting for the target to answer")
    assert caught.value.errno == errno.ENOSPC
    quiet = _GoneTerminal()
    quiet.gone = True
    with LiveLine(quiet, "reading the status", enabled=False) as line:
        line.say("waiting for the target to answer")
    other = _GoneTerminal(errno.ENOSPC)
    other.gone = True
    live = Live(other, interval=3600)
    live.show("checking the clone and DSQL…")
    live.clear()
    assert live.hung is None


def test_status_wait_whose_terminal_went_away_exits_129_and_writes_no_crash_report(
        in_a_terminal: Path, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """status --wait through main and its own handler (cmd_status, whose last resort made the
    OSError ``status could not be determined: a bug in dfr``): exit 129, the activity line's
    ``hung up (terminal gone)``, read as stopped by ``dfr logs --activity``, one journal record,
    and no crash file."""
    import syslog

    from dsql_fallback_replicator import services
    from dsql_fallback_replicator.cli import status_cmd
    from dsql_fallback_replicator.errors import TargetUnavailable

    terminal = _GoneTerminal()
    monkeypatch.setattr(sys, "stderr", terminal)
    monkeypatch.setenv("TERM", "xterm")
    cfg = SimpleNamespace(target=SimpleNamespace(credentials=SimpleNamespace(username="admin")))
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: cfg)
    monkeypatch.setattr(services, "default_services", lambda found: SimpleNamespace())

    def look(*args: Any, **kwargs: Any) -> Any:
        terminal.gone = True                # the session's pty closed during the look
        raise TargetUnavailable("the target does not answer")

    monkeypatch.setattr(status_cmd, "_once", look)
    assert main([CONFIG, "status", "--wait"]) == 129
    assert "◌ reading the status" in terminal.getvalue()           # the line painted before it went
    assert _activity(in_a_terminal) == [(129, "hung up (terminal gone)")]
    [entry] = [found for found in map(activity.parse_line, in_a_terminal.read_text().splitlines()) if found]
    assert activity.outcome(entry) == "stopped"
    assert journal[0] == ("dfr", syslog.LOG_USER)
    assert re.fullmatch(r"dfr status: hung up \(terminal gone\) after [0-9.]+s", journal[1][1]), journal
    assert not crash_directory.exists() or not any(crash_directory.iterdir())
    assert main_module.Hangups.current is None

# --------------------------------------------------------------------------- any write, not a live line's


@dataclass
class _Screens:
    """A person's terminal as standard output and error (``gone_terminal``): ``go`` closes it,
    ``nulled`` the descriptors main pointed at /dev/null, which makes each a sink (``sinks``)."""

    monkeypatch: pytest.MonkeyPatch
    log: Path
    out: _GoneTerminal = field(default_factory=_GoneTerminal)
    err: _GoneTerminal = field(default_factory=_GoneTerminal)
    nulled: list[int] = field(default_factory=list)
    sinks: bool = True

    def go(self) -> None:
        self.out.gone = self.err.gone = True

    def use(self) -> None:
        """Standard output and error are these (in the test itself: pytest's capture puts its own
        back when the test's call begins)."""
        self.monkeypatch.setattr(sys, "stdout", self.out)
        self.monkeypatch.setattr(sys, "stderr", self.err)

    def main(self, words: list[str]) -> int:
        """main with these as its streams, which it puts back."""
        self.use()
        code = main(words)
        assert sys.stdout is self.out and sys.stderr is self.err
        assert main_module.Hangups.current is None
        return code

    def records(self) -> list[activity.Entry]:
        rows = self.log.read_text().splitlines() if self.log.exists() else []
        return [entry for entry in map(activity.parse_line, rows) if entry is not None]

    def kept(self) -> list[str]:
        """The screen the record kept (``dfr logs --activity -n 1 --output``)."""
        rows = self.log.read_text().splitlines() if self.log.exists() else []
        return [row[len(activity.OUTPUT_PREFIX):] for row in rows if row.startswith(activity.OUTPUT_PREFIX)]


@pytest.fixture
def gone_terminal(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[_Screens]:
    """A person's command whose descriptors 1 and 2 are its terminal (``_terminal_fd``), so that
    ``Hangups.catch`` puts its guard (``TerminalStream``) on standard output and error, two
    ``_GoneTerminal`` (``_Screens.main``); stdin a terminal, the activity log in tmp_path, no
    color. main's ``_to_null`` is recorded and turns them into sinks, as /dev/null is."""
    screens = _Screens(monkeypatch, tmp_path / "activity.log")
    monkeypatch.setattr(sys, "stdin", _Terminal())
    monkeypatch.setattr(main_module, "_terminal_fd", lambda fd: fd in (1, 2))
    monkeypatch.setattr(activity, "current", activity.Settings(path=str(screens.log)))
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setenv("TERM", "xterm")
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)

    def to_null(fds: Any) -> None:
        screens.nulled.extend(fds)
        for fd in fds:
            (screens.out if fd == 1 else screens.err).sunk = screens.sinks

    monkeypatch.setattr(main_module, "_to_null", to_null)
    yield screens


def _no_crash(directory: Path) -> bool:
    return not directory.exists() or not any(directory.iterdir())


@pytest.mark.parametrize("read", ["EIO", "end of input"])
def test_a_question_left_when_the_session_closed_ends_as_a_hangup_with_nothing_changed(
        read: str, gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """The likeliest case after 3361eb0: a teardown left at its question when the session closed
    (a Session Manager idle timeout, SIGHUP never reaching dfr under sudo's use_pty). On Linux the
    read that waits at the question fails with EIO (the host's kernel: the 2026-12-24 review);
    only a read begun after the close reads end of input (macOS: both). The read's OSError, or
    the question's line end after end of input, became ``a bug in dfr``, a crash file, exit 120.
    Now either ends as a SIGHUP does: exit 129, ``hung up (terminal gone): nothing changed``, one
    journal record, and the record keeps the preview and the question, then the stop (no blank
    line: the stop is written to /dev/null, no terminal)."""
    class Closed(_Terminal):
        def readline(self, *args: Any) -> str:
            gone_terminal.go()                  # the session closed while it waited
            if read == "EIO":
                raise OSError(errno.EIO, os.strerror(errno.EIO))
            return ""

    def teardown(args: Any) -> int:
        sys.stdout.write("teardown deletes the clone app-fallback and its instance\n\n")
        prompt.ask_word("Type yes to delete them, or press Enter to stop", ["yes"], stdin=sys.stdin,
                        out=sys.stdout)
        raise AssertionError("went on past the question")

    monkeypatch.setattr(sys, "stdin", Closed())
    monkeypatch.setattr(commands, "cmd_teardown", teardown)
    assert gone_terminal.main([CONFIG, "teardown"]) == 129
    [entry] = gone_terminal.records()
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    assert entry.said == "hung up (terminal gone): nothing changed"
    assert activity.outcome(entry) == "stopped"
    assert gone_terminal.kept() == ["teardown deletes the clone app-fallback and its instance", "",
                                    "Type yes to delete them, or press Enter to stop: ",
                                    "hung up (terminal gone): nothing changed"]
    assert gone_terminal.nulled == [1, 2]
    assert len(journal) == 2
    assert re.fullmatch(r"dfr teardown: hung up \(terminal gone\) after [0-9.]+s", journal[1][1]), journal
    assert _no_crash(crash_directory)


@pytest.mark.parametrize("reads", ["a password", "config --file -"])
def test_a_password_or_a_typed_file_left_when_the_session_closed_ends_as_a_hangup(
        reads: str, gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """getpass's read and ``dfr config --file -``'s, past ``prompt.read_answer``: their EIO was still
    ``a bug in dfr`` with a crash file."""
    from dsql_fallback_replicator.cli import config_cmd, password_cmd

    def closed(*args: Any) -> str:
        gone_terminal.go()
        raise OSError(errno.EIO, os.strerror(errno.EIO))

    class Closed(_Terminal):
        read = closed

    def command(args: Any) -> int:
        if reads == "a password":
            password_cmd.ask_password("ADMIN_PASSWORD", getpass=closed, err=sys.stderr)
        else:
            sys.stdout.write(config_cmd._candidate("-", None, sys.stdin)[0] + "\n")
        raise AssertionError("went on past the read")

    monkeypatch.setattr(sys, "stdin", Closed())
    monkeypatch.setattr(commands, "cmd_teardown", command)
    assert gone_terminal.main([CONFIG, "teardown"]) == 129
    [entry] = gone_terminal.records()
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    if reads == "a password":
        assert entry.said == "hung up (terminal gone): nothing changed"
    assert _no_crash(crash_directory)


@pytest.mark.parametrize("typed", [0, 1], ids=["the password", "again"])
@pytest.mark.parametrize("ends", ["SIGHUP", "Ctrl-C"])
def test_set_password_stopped_at_its_question_changed_nothing_and_at_its_write_may_have(
        ends: str, typed: int, in_a_terminal: Path, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """A stop at either password question, before anything is written, said ``it may have changed
    something``; once the write has begun it still does."""
    from dsql_fallback_replicator.cli import password_cmd

    def end() -> None:
        if ends == "Ctrl-C":
            raise KeyboardInterrupt
        os.kill(os.getpid(), signal.SIGHUP)
        time.sleep(5)

    answers = ["s3cret"] * typed

    def getpass(question: str) -> str:
        if not answers:
            end()
        return answers.pop()

    words = ["config", "set-password", "DFR_TARGET_PASSWORD"]
    monkeypatch.setattr(commands, "cmd_config", lambda args: password_cmd.run_password_set(
        args.name, config_path=CONFIG, env_path=str(tmp_path / "env"), out=sys.stdout, err=sys.stderr,
        stdin=sys.stdin, getpass=getpass, read_unit=lambda: None))
    code, said = (130, "cancelled (Ctrl-C)") if ends == "Ctrl-C" else (129, "hung up (SIGHUP)")
    assert main([CONFIG, *words]) == code
    err = capsys.readouterr().err
    assert f"{said}: nothing changed\n" in err and "may have changed" not in err
    assert ("run it again:" in err) is (ends == "Ctrl-C")
    assert not (tmp_path / "env").exists()

    answers = ["s3cret"] * 2
    monkeypatch.setattr(password_cmd.envfile, "set_value", lambda *args: end())
    assert main([CONFIG, *words]) == code
    assert "it may have changed something" in capsys.readouterr().err


def test_unfreeze_stopped_at_its_reason_changed_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The word comes before the reason there, and nothing is lifted before both: a Ctrl-C at the
    reason said ``it may have changed something``."""
    args = parse_args([CONFIG, "admin", "state", "unfreeze"])
    monkeypatch.setattr(activity, "words", ["admin", "state", "unfreeze"])

    class Interrupted(_Terminal):
        def readline(self, *a: Any) -> str:
            raise KeyboardInterrupt

    prompt.reset()
    assert prompt.ask_word("Type yes to lift the freeze (Enter cancels)", ["yes"], stdin=_Terminal("yes\n"),
                           out=io.StringIO()) == "yes"
    with pytest.raises(KeyboardInterrupt):
        prompt.ask_line("Why do you unfreeze?", stdin=Interrupted(), out=io.StringIO())
    assert interrupted_text(args, "write", terminal=False).startswith("cancelled (Ctrl-C): nothing changed\n")
    assert interrupted_text(args, "write", terminal=False, stop="hung up (SIGHUP)") == "hung up (SIGHUP): nothing changed"
    # The reason given, the freeze is being lifted.
    assert prompt.ask_line("Why do you unfreeze?", stdin=_Terminal("it is over\n"), out=io.StringIO()) == "it is over"
    assert "it may have changed something" in interrupted_text(args, "write", terminal=False)
    prompt.reset()


def test_a_configuration_typed_at_the_terminal_and_stopped_changed_nothing() -> None:
    """dfr config --file - only reads."""
    prompt.reset()
    args = parse_args([CONFIG, "config", "--file", "-"])
    assert interrupted_text(args, main_module._class(args), terminal=False, stop="hung up (SIGHUP)") == \
        "hung up (SIGHUP): nothing changed (it only reads)"


def test_configure_s_question_left_when_the_session_closed_ends_as_a_hangup_with_nothing_changed(
        gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """configure asks on standard error (``terminal_ask``), past ``prompt._ask``: the read's EIO at
    a session that closed escaped it as an OSError (``a bug in dfr``). Now it is the input's end,
    whose line end meets the gone terminal: exit 129, ``hung up (terminal gone): nothing
    changed`` (configure writes only after its last answer), not ``the input ended``."""
    from dsql_fallback_replicator.cli import configure_cmd

    class Closed(_Terminal):
        def readline(self, *args: Any) -> str:
            gone_terminal.go()
            raise OSError(errno.EIO, os.strerror(errno.EIO))

    def configure(args: Any) -> int:
        configure_cmd.terminal_ask(sys.stdin, sys.stderr)("Target engine", "aurora-postgresql", lambda a: None)
        raise AssertionError("went on past the question")

    monkeypatch.setattr(sys, "stdin", Closed())
    monkeypatch.setattr(commands, "cmd_configure", configure)
    assert gone_terminal.main([CONFIG, "configure"]) == 129
    [entry] = gone_terminal.records()
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    assert entry.said == "hung up (terminal gone): nothing changed"
    assert "the input ended" not in gone_terminal.log.read_text()
    assert gone_terminal.nulled == [1, 2]
    assert len(journal) == 2 and _no_crash(crash_directory)


def test_eio_at_a_question_whose_terminal_is_still_there_is_no_answer() -> None:
    """A read's EIO at a terminal still there (a background job's): no answer, the line end
    written, as at end of input; any other error stays the caller's."""
    class Failing(_Terminal):
        def __init__(self, err: int) -> None:
            super().__init__()
            self.err = err

        def readline(self, *args: Any) -> str:
            raise OSError(self.err, os.strerror(self.err))

    out = io.StringIO()
    assert prompt.ask_word("Type yes to delete them", ["yes"], stdin=Failing(errno.EIO), out=out) is None
    assert out.getvalue() == "Type yes to delete them: \n"
    assert prompt.last_answer == prompt.Answer(None, None)
    with pytest.raises(OSError) as raised:
        prompt.ask_word("Type yes to delete them", ["yes"], stdin=Failing(errno.EBADF), out=io.StringIO())
    assert raised.value.errno == errno.EBADF
    prompt.reset()


def test_a_write_command_s_end_screen_that_finds_the_terminal_gone_ends_as_a_hangup(
        gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """A ✓ line, then the terminal goes, then the end screen: the screen's write raises the Hangup
    there (nothing after it runs), exit 129, ``hung up (terminal gone): it may have changed
    something`` (the user's decision of 2026-12-24: the record's row names the command), listed as
    stopped. The record keeps the screen the terminal could not take; the descriptors went to
    /dev/null and main put its streams back."""
    def teardown(args: Any) -> int:
        sys.stdout.write("  ✓ saved the final status\n")
        gone_terminal.go()
        sys.stdout.write("done: the clone app-fallback is deleted\n")
        sys.stdout.write("never written\n")
        return 0

    monkeypatch.setattr(commands, "cmd_teardown", teardown)
    assert gone_terminal.main([CONFIG, "teardown"]) == 129
    [entry] = gone_terminal.records()
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    assert entry.said == "hung up (terminal gone): it may have changed something"
    assert activity.outcome(entry) == "stopped"
    assert gone_terminal.kept() == ["  ✓ saved the final status", "done: the clone app-fallback is deleted",
                                    "hung up (terminal gone): it may have changed something", "",
                                    "next: [host] see where it stands and what to run:", "    dfr"]
    assert gone_terminal.out.getvalue() == "  ✓ saved the final status\n"
    assert gone_terminal.nulled == [1, 2]
    assert len(journal) == 2 and _no_crash(crash_directory)


def test_status_wait_whose_verdict_finds_the_terminal_gone_keeps_its_verdict(
        gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """status --wait's verdict written after its look ended (cmd_status's last resort made the
    OSError ``status could not be determined: a bug in dfr``): exit 129, and the record keeps the
    verdict as line 1 with the stop a note (G09), listed as DEGRADED, no crash file."""
    from dsql_fallback_replicator import services
    from dsql_fallback_replicator.cli import status_cmd

    verdict = "DEGRADED  6 tables differ, only in rows replication never wrote (31m 18s)"
    cfg = SimpleNamespace(target=SimpleNamespace(credentials=SimpleNamespace(username="admin")))
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: cfg)
    monkeypatch.setattr(services, "default_services", lambda found: SimpleNamespace())
    monkeypatch.setattr(status_cmd, "_once", lambda *args, **kwargs: SimpleNamespace(
        doc={"process": {"alive": True}}, exit_code=1))
    monkeypatch.setattr(status_cmd, "wait_ended", lambda report: True)

    def render(report: Any, **kwargs: Any) -> str:
        activity.said(verdict)                  # line 1 is recorded as it is made (status_line)
        gone_terminal.go()                      # the session closed between the live line and the screen
        return verdict

    monkeypatch.setattr(status_cmd, "render", render)
    assert gone_terminal.main([CONFIG, "status", "--wait"]) == 129
    [entry] = gone_terminal.records()
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    assert entry.said == verdict
    assert entry.notes == ("hung up (terminal gone): nothing changed (it only reads)",)
    assert activity.outcome(entry) == "DEGRADED"
    assert "could not be determined" not in gone_terminal.log.read_text()
    assert len(journal) == 2 and _no_crash(crash_directory)


@pytest.mark.parametrize("bug", [False, True], ids=["error", "bug"])
def test_main_s_report_that_finds_the_terminal_gone_keeps_the_command_s_own_end(
        bug: bool, gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """An error whose report meets the gone terminal: the report's EIO escaped main (no clause
    caught it), the record lost its error part and the exit was 120. Now the report goes nowhere,
    nothing is raised out of main, and the record keeps the command's own end: an error stays that
    error, a bug stays a bug with its crash file. No hangup ended it: no journal record."""
    def fails(args: Any) -> int:
        gone_terminal.go()
        if bug:
            raise RuntimeError("an unexpected state")
        raise ConfigError("the clone app-fallback is not in the configuration")

    monkeypatch.setattr(commands, "cmd_teardown", fails)
    code = gone_terminal.main([CONFIG, "teardown"])
    [entry] = gone_terminal.records()
    assert entry.exit_code == code != 129
    if bug:
        assert entry.error == "unexpected internal error: a bug in dfr"
        assert not _no_crash(crash_directory)
    else:
        assert (code, entry.error) == (2, "the clone app-fallback is not in the configuration")
        assert _no_crash(crash_directory)
    assert gone_terminal.nulled == [1, 2] and journal == []


def test_only_eio_in_the_command_s_thread_on_its_terminal_ends_it(
        gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch,
        crash_directory: Path) -> None:
    """Another thread's EIO keeps its OSError (the watch's footer ends on it) and the command's
    next write ends it; a full disk (ENOSPC) stays the bug it was; a descriptor that is no terminal
    gets no guard."""
    found: list[BaseException] = []

    def threaded(args: Any) -> int:
        gone_terminal.go()

        def footer() -> None:
            try:
                sys.stdout.write("refreshing\n")
            except OSError as exc:
                found.append(exc)

        thread = threading.Thread(target=footer)
        thread.start()
        thread.join()
        found.append(OSError(len(gone_terminal.nulled)))
        sys.stdout.write("done: the clone app-fallback is deleted\n")
        return 0

    monkeypatch.setattr(commands, "cmd_teardown", threaded)
    assert gone_terminal.main([CONFIG, "teardown"]) == 129
    assert isinstance(found[0], OSError) and found[0].errno == errno.EIO
    assert found[1].args == (0,)                # the footer's EIO pointed nothing at /dev/null
    assert [(entry.exit_code, entry.error) for entry in gone_terminal.records()] == [(129, "hung up (terminal gone)")]

    full = _Screens(monkeypatch, gone_terminal.log, out=_GoneTerminal(errno.ENOSPC))

    def disk_full(args: Any) -> int:
        full.out.gone = True
        sys.stdout.write("done: the clone app-fallback is deleted\n")
        return 0

    monkeypatch.setattr(commands, "cmd_teardown", disk_full)
    assert full.main([CONFIG, "teardown"]) == 1
    assert full.records()[-1].error == "unexpected internal error: a bug in dfr"
    assert not _no_crash(crash_directory) and gone_terminal.nulled == [1, 2]     # the first run's only

    monkeypatch.setattr(main_module, "_terminal_fd", lambda fd: fd == 2)
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "teardown"]))
    try:
        assert sys.stdout is full.out
        assert isinstance(sys.stderr, TerminalStream) and sys.stderr.target is full.err
    finally:
        hangups.restore()
    assert sys.stdout is full.out and sys.stderr is full.err


def test_a_command_s_own_ctrl_c_path_runs_when_its_progress_finds_the_terminal_gone(
        gone_terminal: _Screens, journal: list[tuple[Any, ...]], monkeypatch: pytest.MonkeyPatch) -> None:
    """The resync's progress line after a committed chunk: its OSError ended its run record
    ``stopped: OSError (see the log)`` through ``except BaseException``. Now the write raises the
    Hangup, and its Ctrl-C path runs whole: ``stopped: interrupted`` and its stop screen, kept."""
    ended: list[str] = []

    def resync(args: Any) -> int:
        try:
            sys.stdout.write("  app.orders: copy phase · 1,000 rows copied · 0 deleted\n")
            gone_terminal.go()
            sys.stdout.write("  app.orders: copy phase · 2,000 rows copied · 0 deleted\n")
        except KeyboardInterrupt:
            ended.append("stopped: interrupted")
            sys.stdout.write("stopped (Ctrl-C): 0 of 1 table reloaded\n")
            sys.stdout.write("  to do  app.orders\n")
            prompt.tell_own_stop()
            return 130
        except BaseException as exc:
            ended.append(f"stopped: {type(exc).__name__} (see the log)")
            raise
        return 0

    monkeypatch.setattr(commands, "cmd_resync", resync)
    assert gone_terminal.main([CONFIG, "admin", "resync", "--tables", "app.orders", "--yes"]) == 129
    assert ended == ["stopped: interrupted"]
    assert gone_terminal.kept()[-2:] == ["stopped (Ctrl-C): 0 of 1 table reloaded", "  to do  app.orders"]
    assert [(entry.exit_code, entry.error) for entry in gone_terminal.records()] == [(129, "hung up (terminal gone)")]


@pytest.mark.parametrize(("stop", "code", "what"), [(signal.SIGTERM, 143, "terminated (SIGTERM)"),
                                                    (signal.SIGINT, 129, "hung up (terminal gone)")])
def test_a_stop_under_way_is_never_cut_when_the_terminal_goes(
        stop: int, code: int, what: str, gone_terminal: _Screens, journal: list[tuple[Any, ...]],
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The verifier's case: a SIGTERM came first, or a Ctrl-C's path runs, and then the terminal
    goes. Each write of the stop path fails (no sink here), and none raises again: the path runs
    to its end. The descriptors go to /dev/null the first time, also after the SIGTERM, which
    stays what ended it (143, not 120 at the exit's flush); after a Ctrl-C, which Hangups never
    records, the terminal gone does (as a SIGHUP then would)."""
    gone_terminal.sinks = False
    written: list[str] = []

    def stopping(args: Any) -> int:
        try:
            if stop == signal.SIGTERM:
                os.kill(os.getpid(), signal.SIGTERM)
                time.sleep(5)
            raise KeyboardInterrupt
        except KeyboardInterrupt:
            gone_terminal.go()
            for line in ("stopped (Ctrl-C) at the clone", "  done   5 of 7 deleted", "  to do  the clone"):
                sys.stdout.write(line + "\n")
                written.append(line)
            prompt.tell_own_stop()
        return 130

    monkeypatch.setattr(commands, "cmd_teardown", stopping)
    assert gone_terminal.main([CONFIG, "teardown"]) == code
    assert len(written) == 3
    assert gone_terminal.nulled == [1, 2]
    assert [(entry.exit_code, entry.error) for entry in gone_terminal.records()] == [(code, what)]


def test_a_live_line_paints_past_main_s_guard() -> None:
    """LiveLine and Live take the terminal itself, past the guard as past the record's copy: they
    find a terminal gone on their own (3361eb0's tick and clear)."""
    stream = _GoneTerminal()
    for given in (TerminalStream(stream), activity.Tee(TerminalStream(stream), [])):    # type: ignore[arg-type]
        assert LiveLine(given, "reading the status", enabled=True).stream is stream    # type: ignore[arg-type]
        assert Live(given).stream is stream                                            # type: ignore[arg-type]


# --------------------------------------------------------------------------- a real process


def _child(tmp_path: Path, handler: str, words: list[str], sig: int, *, terminal: bool,
           extra: Optional[dict[str, str]] = None, ignored: Optional[int] = None,
           then: Optional[int] = None) -> tuple[int, str, Path]:
    """The child run with a pseudo-terminal as its stdin, stdout, stderr and controlling terminal
    (or with pipes), ``sig`` sent once it waits: its exit as a shell reports it (-N: the signal
    ended it), what it printed after "waiting", and its activity log. ``extra``: more of its
    environment; ``ignored``: a signal it starts with ignored (``trap '' HUP``); ``then``: a
    second signal, sent once it says "cleaning" (its Ctrl-C path)."""
    script = tmp_path / "child.py"
    script.write_text(CHILD)
    log = tmp_path / "activity.log"
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(ROOT / "src"), "HOME": str(tmp_path),
           "NO_COLOR": "1", "TERM": "xterm", **(extra or {})}
    argv = [sys.executable, str(script), str(log), handler, CONFIG, *words]
    if not terminal:
        child = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 env=env)
        assert child.stdout is not None
        assert child.stdout.readline() == b"waiting\n"
        child.send_signal(sig)
        _, err = child.communicate(timeout=20)
        return child.returncode, err.decode(), log
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            if ignored is not None:
                signal.signal(ignored, signal.SIG_IGN)      # kept across exec, as a shell's trap ''
            os.execve(sys.executable, argv, env)
        finally:
            os._exit(127)
    screen = b""
    sent = again = False
    deadline = time.monotonic() + 30
    try:
        while time.monotonic() < deadline:
            if not sent and b"waiting" in screen:
                time.sleep(0.2)                             # in its sleep
                os.kill(pid, sig)
                sent = True
            if then is not None and not again and b"cleaning" in screen:
                time.sleep(0.2)
                os.kill(pid, then)
                again = True
            if select.select([fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(fd, 4096)
                except OSError:                             # Linux: the terminal's last process left
                    break
                if not chunk:
                    break
                screen += chunk
        else:
            os.kill(pid, signal.SIGKILL)
    finally:
        _, status = os.waitpid(pid, 0)
        os.close(fd)
    text = screen.decode(errors="replace").replace("\r\n", "\n")
    assert sent, text
    return os.waitstatus_to_exitcode(status), text.split("waiting\n", 1)[1], log


def test_sighup_in_a_terminal_exits_129_with_its_activity_line_and_nothing_on_the_gone_terminal(
        tmp_path: Path) -> None:
    code, after, log = _child(tmp_path, "cmd_transactions_show", ["admin", "transactions"], signal.SIGHUP,
                              terminal=True)
    assert code == 129, after
    assert after.strip() == ""                  # the terminal is gone: nothing written to it, no traceback
    assert _activity(log) == [(129, "hung up (SIGHUP)")]


def test_sigterm_in_a_terminal_exits_143_and_says_so(tmp_path: Path) -> None:
    code, after, log = _child(tmp_path, "cmd_transactions_show", ["admin", "transactions"], signal.SIGTERM,
                              terminal=True)
    assert code == 143, after
    assert after.strip() == "terminated (SIGTERM): nothing changed (it only reads)"
    assert _activity(log) == [(143, "terminated (SIGTERM)")]


def test_without_a_terminal_a_signal_ends_it_as_before(tmp_path: Path) -> None:
    code, err, log = _child(tmp_path, "cmd_transactions_show", ["admin", "transactions"], signal.SIGTERM,
                            terminal=False)
    assert code == -signal.SIGTERM and err == ""
    assert _activity(log) == []


def test_a_sighup_ignored_before_it_started_lets_it_finish(tmp_path: Path) -> None:
    """A-S3 of batch A's review: a command shielded from hangups (``trap '' HUP``) ran to its end
    before the batch, and does again: exit 0, its activity line that of a command that ended."""
    code, after, log = _child(tmp_path, "cmd_transactions_show", ["admin", "transactions"], signal.SIGHUP,
                              terminal=True, ignored=signal.SIGHUP, extra={"CHILD_SLEEP": "2"})
    assert code == 0, after
    assert after.strip() == "" and _activity(log) == []


def test_a_second_sigterm_ends_a_command_stuck_in_its_ctrl_c_path(tmp_path: Path) -> None:
    """A-S5 of batch A's review: the first SIGTERM is the command's Ctrl-C (it cleans up, here for
    as long as a target that never answers); a second one ends the process at once."""
    started = time.monotonic()
    code, after, _ = _child(tmp_path, "cmd_transactions_show", ["admin", "transactions"], signal.SIGTERM,
                            terminal=True, extra={"CHILD_STUBBORN": "1"}, then=signal.SIGTERM)
    assert code == -signal.SIGTERM, after
    assert "cleaning" in after and time.monotonic() - started < 20


def test_run_keeps_the_default_for_sighup_and_its_own_stop_for_sigterm(tmp_path: Path) -> None:
    """main installs nothing for run replicating: its own handler (stop_on_signals) takes SIGTERM
    and SIGINT for a graceful stop, which this stub of it does not install."""
    code, _, log = _child(tmp_path, "cmd_run", ["run"], signal.SIGHUP, terminal=True)
    assert code == -signal.SIGHUP
    assert _activity(log) == []


def _gone_child(tmp_path: Path, handler: str, words: list[str], extra: dict[str, str]) -> tuple[int, bytes, Path, Path]:
    """The child in a pseudo-terminal with SIGHUP ignored (as a shell's ``trap ''``), whose terminal
    is closed on its far side once it says "waiting" (as the Session Manager agent closes a
    command's that timed out): its exit as a shell reports it, what it printed, its activity log
    and its crash directory."""
    script = tmp_path / "child.py"
    script.write_text(CHILD)
    log, crashes = tmp_path / "activity.log", tmp_path / "crash"
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(ROOT / "src"), "HOME": str(tmp_path),
           "NO_COLOR": "1", "TERM": "xterm", "CHILD_CRASH": str(crashes), **extra}
    argv = [sys.executable, str(script), str(log), handler, CONFIG, *words]
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            signal.signal(signal.SIGHUP, signal.SIG_IGN)    # kept across exec, as a shell's trap ''
            os.execve(sys.executable, argv, env)
        finally:
            os._exit(127)
    screen = b""
    try:
        deadline = time.monotonic() + 30
        while b"waiting" not in screen and time.monotonic() < deadline:
            if select.select([fd], [], [], 0.1)[0]:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
                screen += chunk
    finally:
        os.close(fd)                                        # the terminal goes away
    deadline = time.monotonic() + 20
    while True:
        ended, status = os.waitpid(pid, os.WNOHANG)
        if ended:
            break
        if time.monotonic() > deadline:
            os.kill(pid, signal.SIGKILL)
            _, status = os.waitpid(pid, 0)
            break
        time.sleep(0.05)
    return os.waitstatus_to_exitcode(status), screen, log, crashes


def test_a_terminal_gone_while_sighup_is_ignored_exits_129_with_its_line_and_no_crash_report(
        tmp_path: Path) -> None:
    """The e2e of 2026-12-23 in a real pseudo-terminal: SIGHUP ignored when it started, the live
    line saying every 50 ms, and the terminal closed on its far side. The next write fails with
    EIO, and the command ends as a SIGHUP ends it: its descriptors at /dev/null, so that neither
    main's words nor the exit's flush fail, exit 129, its line ``hung up (terminal gone)``, no
    crash file."""
    code, screen, log, crashes = _gone_child(tmp_path, "cmd_status", ["status", "--wait"], {"CHILD_LIVE": "1"})
    assert b"waiting" in screen, screen
    assert code == 129
    assert _activity(log) == [(129, "hung up (terminal gone)")]
    assert _no_crash(crashes)


def test_an_end_screen_written_after_the_terminal_went_exits_129_not_120(tmp_path: Path) -> None:
    """Past a live line in a real pseudo-terminal: the terminal closed, then a part of a line
    (left in the buffer) and the end screen, no live line. Before: the OSError became ``a bug in
    dfr``, its report failed too and escaped main, the record said ``exit 1`` with no error and
    the exit's flush made it 120. Now: exit 129, ``hung up (terminal gone)``, no crash file."""
    code, screen, log, crashes = _gone_child(tmp_path, "cmd_start", ["start"],
                                             {"CHILD_SCREEN": "1", "CHILD_SLEEP": "1"})
    assert b"waiting" in screen, screen
    assert code == 129
    [entry] = [found for found in map(activity.parse_line, log.read_text().splitlines()) if found]
    assert (entry.exit_code, entry.error) == (129, "hung up (terminal gone)")
    assert entry.said == "hung up (terminal gone): it may have changed something"
    assert _no_crash(crashes)
