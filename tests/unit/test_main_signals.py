# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""SIGHUP and SIGTERM end a person's command as Ctrl-C does (qw15 of the 2026-12-09 CLI
benchmark, D8 of its plan): a Session Manager tab closed or a ``kill`` left no activity line and
no word in the journal before. Now the command's own Ctrl-C path runs (``main.Hangup`` is a
KeyboardInterrupt), the activity line says ``hung up (SIGHUP)`` or ``terminated (SIGTERM)``, one
journal record goes to syslog (``journalctl -t dfr``), and the exit is 128 + the signal's number
(129, 143), as a shell reports it. ``run`` keeps its own handler, and a command without a
terminal (the resync's unit, a script) keeps the default. A terminal that went away with no
SIGHUP (ignored when the command started), found by a live line's write (EIO), ends it as a
SIGHUP does: ``hung up (terminal gone)``, exit 129, never a bug in dfr."""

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
import time
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import commands, prompt
from dsql_fallback_replicator.cli import main as main_module
from dsql_fallback_replicator.cli.live import Live
from dsql_fallback_replicator.cli.live_line import LiveLine
from dsql_fallback_replicator.cli.main import Hangup, Hangups, interrupted_text, main, parse_args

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


setattr(commands, sys.argv[2], stubborn if os.environ.get("CHILD_STUBBORN") else
        live if os.environ.get("CHILD_LIVE") else wait)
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
    assert text.startswith("terminated (SIGTERM) while dfr start ran: it may have changed something\n")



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
    changed = "\nstopped (Ctrl-C) while dfr rollback ran: it may have changed something"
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
    is ignored: from ``gone`` on, each write fails as a hung-up tty's does, EIO (or ``err``)."""

    def __init__(self, err: int = errno.EIO) -> None:
        super().__init__()
        self.gone = False
        self.err = err

    def isatty(self) -> bool:
        return True

    def write(self, text: str) -> int:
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
    hangups = Hangups()
    hangups.catch(parse_args([CONFIG, "status", "--wait"]))
    yield hangups
    hangups.restore()
    assert main_module.Hangups.current is None
    assert {sig: signal.getsignal(sig) for sig in main_module.HANGUPS} == before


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


def test_a_terminal_gone_while_sighup_is_ignored_exits_129_with_its_line_and_no_crash_report(
        tmp_path: Path) -> None:
    """The e2e of 2026-12-23 in a real pseudo-terminal: SIGHUP ignored when it started, the live
    line saying every 50 ms, and the terminal closed on its far side (as the Session Manager agent
    closes a command's that timed out). The next write fails with EIO, and the command ends as a
    SIGHUP ends it: its descriptors at /dev/null, so that neither main's words nor the exit's
    flush fail, exit 129, its line ``hung up (terminal gone)``, no crash file."""
    script = tmp_path / "child.py"
    script.write_text(CHILD)
    log, crashes = tmp_path / "activity.log", tmp_path / "crash"
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(ROOT / "src"), "HOME": str(tmp_path),
           "NO_COLOR": "1", "TERM": "xterm", "CHILD_LIVE": "1", "CHILD_CRASH": str(crashes)}
    argv = [sys.executable, str(script), str(log), "cmd_status", CONFIG, "status", "--wait"]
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
    assert b"waiting" in screen, screen
    assert os.waitstatus_to_exitcode(status) == 129
    assert _activity(log) == [(129, "hung up (terminal gone)")]
    assert not crashes.exists() or not any(crashes.iterdir())
