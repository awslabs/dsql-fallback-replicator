# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One shape of output for the commands that judge something (init, run --check, the dry run,
rollback, verify, config check, the admin commands that preview): a verdict, the items, the
facts, one ``next:`` block (and a ``then:`` block for the other machine), and a ``More:`` hint.

By default a screen shows only what the operator must know or do (D34): the verdict, the items
that need a look, each with its commands, and ``next:``. The title, the facts, the passed checks
and the items' further detail lines need ``--verbose``; ``--json`` has everything. Every command
is on a line of its own at indent 4, wrapped with `` \\`` past 76 columns (D1, R5).

On the start path's failure screens (``NOTES_WAIT``: init, check, ``run --check``, the dry run,
start), the notes wait for ``--verbose`` and the More line counts them: the first item of a screen
with a ``✗`` is what blocks (R6's exception; the 2026-12-07 output review, findings NS12, X5 and
F3). An error document read back (``from_json``) is one item with no code: the error's kind is no
runbook code (E14). Exit 3 reads ``<subject> cannot tell: <why>`` (X3, STYLE rule 5).
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from .. import __version__
from ..errors import KINDS, ReplicatorError
from ..redact import redact
from ..runnable import HOST_CONFIG, Command, Where, shown
# One test of "the same remedy" for both renderers (``output._remedy``, which Checklist.render uses):
# two items whose remedies differ in any part are never merged (the review of K1).
from .output import (_CHECK_MARKS, GLUE, TRACE_LEAD, WIDTH, Check, _remedy, apart, cells, cited, coded, command_lines,
                     count, glued, is_copy_marker,
                     lead, padded, paint, prose_lines, quiet, section_lines, step_note, steps, title_lines,
                     trace_lines, unglued, wrap)

SCHEMA_VERSION = 1
PROGRAM = "dsql-fallback-replicator"
# The widest label an item's text waits for (R3): a longer one stands alone on its line.
MAX_LABEL = 14
# Report.command values that are not the command an operator types.
_TYPED = {"dry run": "run --dry-run"}
# The label of the one item an error document becomes (from_json).
_ERROR_LABELS = {"config": "configuration", "unavailable": "target"}
# The commands whose failure screens leave the notes to --verbose (R6's exception, NS12): the start
# path's, where the first item of a screen with a ✗ must be what blocks.
NOTES_WAIT = frozenset({"init", "check", "run --check", "dry run", "start", "run"})
# Exit 3's words (X3, STYLE rule 5): "run cannot tell: the target does not answer", after the thing
# judged. service_cmd.could_not_check and dfr start take the reason after them (told_why).
CANNOT_TELL = "cannot tell"
# The "not yet" items (STYLE rule 1): when one is the only item that blocks, its step is the
# screen's next:, as status lifts its own (V2-10 b). The document keeps the item's commands.
LIFTED = frozenset({"no_clone", "no_access", "aws_missing", "cdc_not_active", "state_store"})
# The codes a runbook table explains (the first column of "Status reasons", "Why run does not
# start", and the code tables of the configuration files, Access and sudo, and Reloading tables;
# test_docs reads them there): the only codes an error document carries, as its optional
# ``error.code`` (other25 of the 2026-12-09 CLI benchmark, STYLE rule 42). No new vocabulary: a
# code no row explains helps no one, and is left out.
RUNBOOK_CODES = frozenset({
    "aws_missing", "baseline_mismatch", "baseline_not_loaded", "canary_lag", "canary_stalled", "canary_unmeasured",
    "canary_writer", "catalog_empty", "catalog_other_cluster", "cdc_not_active", "cdc_stream_failed", "check_failed",
    "columns_not_replicated", "config_invalid", "config_not_applied", "config_not_checked", "config_replaced",
    "config_unrecorded", "config_warning", "conversion_failed", "cutback_unfinished", "cutover_ahead",
    "cutover_before_stream", "declared_trim_horizon", "dlq_pending", "dlq_threshold", "drop_marker", "dry_run_overdue",
    "existing_fk_children", "existing_rows", "existing_triggers", "frozen", "headroom_critical", "headroom_expired",
    "headroom_low", "hold", "inactive_slots", "incomplete_tx", "infeasible", "init_not_passed", "init_timeout",
    "kinesis_denied", "kinesis_error", "kinesis_missing", "kinesis_unreachable", "lww_anomaly", "mapping",
    "migration_not_confirmed", "never_read_expired", "new_tables", "no_access", "no_clone", "no_records",
    "not_prepared", "other_setup", "other_setup_existing", "out_of_retention", "password_unused", "process_down",
    "record_balance", "resync_incomplete", "resync_required", "resync_running", "resync_unfinished", "return_to_dsql",
    "running", "sentinel", "shard_behind", "start_soon", "starting", "state_dropped", "state_store", "status_stale",
    "stream_failed", "stream_identity", "stream_impaired", "stream_replaced", "sudo_refused", "table_warnings",
    "taken_down", "target_changed", "target_credentials", "target_existing", "target_login", "target_manual",
    "target_not_clone", "target_secret", "target_unreachable", "target_unrecorded", "target_unsure",
    "trigger_lock_wait", "triggers", "unmapped_new", "unmapped_tables", "unparseable", "verify_down", "verify_failing",
    "verify_incomplete", "verify_mismatch", "verify_stale"})


@dataclass(frozen=True)
class Fact:
    label: str
    value: str


@dataclass
class Report:
    command: str                            # "init", "run --check", "dry run", "rollback", "verify", "config check",
                                            # "admin resync", "admin mapping refresh", "admin checkpoint reset"
    config: str                             # the configuration label
    checks: list[Check]
    facts: list[Fact] = field(default_factory=list)
    next_note: Optional[str] = None
    next: tuple[Command, ...] = ()
    then_note: Optional[str] = None         # a following step on the other machine (R8)
    then: tuple[Command, ...] = ()
    verdict: Optional[str] = None           # None: verdict_text(subject, checks)
    subject: Optional[str] = None           # word of the verdict ("init", "run"); default: command
    exit_code: int = 0
    data: dict[str, Any] = field(default_factory=dict)   # command-specific JSON fields
    sections: list[tuple[str, list[str]]] = field(default_factory=list)   # extra blocks (rollback Plan)
    verbose_option: bool = True             # the command has --verbose (R9)
    json_option: bool = True                # the command has --json (R9)
    # The command the More line names (R9); None: dfr <command> --verbose. A command that needs
    # its options to run (admin resync --tables T) gives them here.
    more_command: Optional[Command] = None
    # What the More line adds after its counts (F7): "target checks not run".
    more_note: Optional[str] = None
    # The More line's words for the passed items, one and many: verify's "(1 table matched)";
    # None: "(1 check passed)" (the 2026-12-07 output review, finding S23).
    passed_words: Optional[tuple[str, str]] = None
    # A screen with nothing to run ends with this sentence, in next:'s place and without its label
    # (V2-10 a: next: always introduces an action): "nothing to start while replication is frozen
    # by rollback (runbook, ...)". The text's only: the document keeps next_note as it was.
    closing: Optional[str] = None
    # The other way on, a second next: after next: and then: whose note says "or" (CRIT-08): the
    # non-terminal preview's confirmed command when standard output is a pipe (prompt.previewed;
    # the benchmark review of 2026-12-09, rank 10). The document's next names both, this one last.
    alternative_note: Optional[str] = None
    alternative: tuple[Command, ...] = ()
    # An error document's ``error.code`` read back (from_json; other25): a runbook code, or None.
    # Never an item's code: start matches the items' codes (``start_cmd._has``), and the kind of
    # error stays no [code] on a screen (E14).
    error_code: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.exit_code == 0

    @property
    def verdict_line(self) -> str:
        """The verdict as printed: the one given, or the one the items make."""
        return self.verdict if self.verdict is not None else verdict_text(self.subject or self.command, self.checks)


def _count(n: int, one: str, many: str) -> str:
    return count(n, one, many)


def cannot_tell(subject: str, why: str) -> str:
    """Exit 3's verdict (X3): ``run cannot tell: the target does not answer``."""
    return f"{subject} {CANNOT_TELL}: {why}"


def told_why(verdict: str) -> Optional[str]:
    """What exit 3's verdict says after its words (``cannot tell: <why>``), or None."""
    _, sep, why = verdict.partition(f"{CANNOT_TELL}: ")
    return why if sep else None


def verdict_text(subject: str, checks: Sequence[Check], *, passed: str = "passed", failed: str = "failed") -> str:
    """``init passed`` | ``init passed: 1 item needs a look`` | ``init failed: 2 items block it``."""
    fails = sum(1 for check in checks if check.state == "fail")
    looks = sum(1 for check in checks if check.state == "warn")
    if fails:
        return f"{subject} {failed}: {_count(fails, 'item blocks it', 'items block it')}"
    if looks:
        return f"{subject} {passed}: {_count(looks, 'item needs a look', 'items need a look')}"
    return f"{subject} {passed}"


def _shown(check: Check, verbose: bool, *, failing: bool = False) -> bool:
    """R6: without --verbose, what needs a look, and the notes that carry commands; on a failure
    screen of ``NOTES_WAIT`` (``failing``) not the notes: the More line counts them (NS12, X5).
    The 2026-12-07 output review's F3 asked instead to keep them there on one line without their
    remedy, as status prints them; NS12 and X5 chose to leave them whole to --verbose, and one form
    serves the three: a failing screen's first item is what blocks, and a note's command never
    reads as the fix."""
    if verbose:
        return True
    if check.state in ("fail", "warn"):
        return True
    return check.state == "info" and bool(check.commands) and not check.verbose and not failing


def _failing(report: Report) -> bool:
    """A start-path screen with a ``✗`` (R6's exception, NS12)."""
    return report.command in NOTES_WAIT and any(check.state == "fail" for check in report.checks)


def _waiting(report: Report) -> int:
    """The notes a failure screen left to --verbose: the More line counts them."""
    if not _failing(report):
        return 0
    return sum(1 for check in report.checks if _shown(check, False) and not _shown(check, False, failing=True))


def looks(report: Report, *, verbose: bool = False) -> bool:
    """Whether the screen of ``report`` shows a ``!`` or ``✗`` item (V2-02). A result printed under
    it on the same screen (after its preview's question) passes it on as ``render_text``'s
    ``look``, or ``output.lead``'s: an ok word then takes the look hue."""
    failing = _failing(report)
    return any(check.state in ("warn", "fail") for check in report.checks if _shown(check, verbose, failing=failing))


def _item_lines(check: Check, *, label_width: int, verbose: bool, color: bool, here: Optional[Where],
                width: int, remedy: bool = True, times: int = 1) -> list[str]:
    """R3 and R4: the mark, the label padded (in cells, ``output.padded``), the first line wrapped
    at the text column (and the further lines with --verbose), the code last (``output.coded``: it
    wraps alone rather than drag the last word down, V2-06), then the remedy (``remedy`` False: the
    next item has the same one, printed once under it). ``times``: the same item, repeated, folded
    into one with its count (V2-06)."""
    mark, tint = _CHECK_MARKS[check.state]
    column = 4 + label_width + 2
    detail = check.detail.splitlines() or [""]
    first = detail[0] + (f" ({count(times, 'time')})" if times > 1 else "")
    alone = cells(check.label) > label_width
    lines: list[str] = [f"  {mark} {check.label}"] if alone else []
    if first:
        lead = None if alone else f"  {mark} {padded(check.label, label_width)}  "
        lines += prose_lines(first, indent=column, hang=column, width=width, lead=lead)
        lines = coded(lines, check.code, column=column, width=width, color=color)
    else:                               # no text: the code in its place
        code = paint(f"[{check.code}]", "dim", enabled=color) if check.code else ""
        lines += ([" " * column + code] if code else []) if alone else \
            [f"  {mark} {padded(check.label, label_width)}  {code}".rstrip()]
    for further in detail[1:]:
        # A child's crash file (``trace: <path>``, STYLE rule 32) shows without --verbose too, as
        # format_error shows it (``trace_lines``): the note under it says to attach it.
        if further.startswith(TRACE_LEAD):
            lines += trace_lines(further[len(TRACE_LEAD):], width=width, color=color, indent=column)
        elif verbose:
            lines += prose_lines(further, indent=column, hang=column, width=width)
    if check.hint:
        # When it passes by waiting (STYLE rule 33): under the text, before the remedy; screen only.
        lines += prose_lines(f"→ {check.hint}", indent=column, hang=column + 2, width=width)
    if color:
        lines[0] = f"  {paint(mark, tint, enabled=True)}{lines[0][3:]}"
    if remedy:
        # Each remedy a → block of its own (the alternatives, S13). Within one, a step on the other
        # machine, then one here: the later group under "then:" with its machine's tag (NS5, the
        # 2026-12-07 output review: ``then: [host]:``), never a bare "→" or "then:". The same after
        # a command that asks (``output.steps``): it is the last line of its block. A later group
        # says what its step does when its command has a note (``output.step_note``).
        for note, commands in check.remedies:
            groups = steps(commands)
            lines += command_lines(note, groups[0][1] if groups else (), here=here, label="→",
                                   label_indent=column, width=width, color=color)
            for (_, done), (_, group) in zip(groups, groups[1:]):
                lines += command_lines(step_note(done[-1], group[0]), group, here=None, label="then:",
                                       label_indent=column, width=width, color=color)
    return lines


def _folded(items: Sequence[Check]) -> list[tuple[Check, int]]:
    """The items in their order, each run of the same item (its mark, label, text, code and
    remedies) folded into one with its count (V2-06): a repeated item reads once."""
    folded: list[tuple[Check, int]] = []
    for item in items:
        if folded and folded[-1][0] == item:
            folded[-1] = (item, folded[-1][1] + 1)
        else:
            folded.append((item, 1))
    return folded


def _lifted(report: Report, items: Sequence[Check]) -> Optional[Check]:
    """The item whose step the screen gives as its ``next:`` (V2-10 b): the only ``✗`` shown, a
    "not yet" (``LIFTED``) with a remedy, on a screen with no ``next:`` of its own (none in the
    report, none in a section: the admin shell's block of a "not yet" is one). None otherwise."""
    fails = [check for check in items if check.state == "fail"]
    if len(fails) != 1 or fails[0].code not in LIFTED or not fails[0].remedies or fails[0].alternatives:
        return None
    if report.next or report.next_note or report.then or report.then_note:
        return None
    if any(line.lstrip().startswith(("next:", "then:")) for _, section in report.sections for line in section):
        return None
    return fails[0]


def _hidden(report: Report, items: Sequence[Check], *, facts: bool) -> bool:
    """Whether the default screen left something out that --verbose shows (R9)."""
    if len(items) < len(report.checks) or (facts and report.facts):
        return True
    return any(len(check.detail.splitlines()) > 1 for check in items)


def _more_parts(report: Report) -> tuple[str, str]:
    """The More line's command part (``More: dfr init --verbose``) and its parenthesis, or ''."""
    command = shown(report.more_command.text if report.more_command else
                    f"dfr {_TYPED.get(report.command, report.command)} --verbose")
    passed = sum(1 for check in report.checks if check.state == "ok")
    notes = _waiting(report)
    # The passed items in the command's words: verify's "1 table matched" (S23), else "checks".
    passes = [count(passed, *report.passed_words) if report.passed_words else f"{count(passed, 'check')} passed"]
    counts = ", ".join([*([count(notes, "note")] if notes else []), *(passes if passed else [])])
    said = "; ".join(part for part in (counts, report.more_note or "") if part)
    return f"More: {command}", f"({said})" if said else ""


def more_line(report: Report) -> str:
    """R9: ``More: dfr <command> --verbose (<n> checks passed)``: first the notes a failure screen
    left out (``1 note, 9 checks passed``, NS12), ``more_note`` last (``…; target checks not
    run``, F7)."""
    head, said = _more_parts(report)
    return f"{head} {said}" if said else head


def more_lines(report: Report, *, width: Optional[int] = WIDTH) -> list[str]:
    """The More line as printed: past ``width`` (S27) its parenthesis goes on the next line at
    indent 2 and the command stays whole on its own line (the 2026-12-07 output review, finding
    F7: ``More: dfr check --verbose (1 note, 12 checks passed; target checks not run)`` is 74
    columns, a longer one folds). A line without a parenthesis stays as it is: a command is never
    cut."""
    line = more_line(report)
    head, said = _more_parts(report)
    if width is None or cells(line) <= width or not said:
        return [line]
    return [head, *prose_lines(said, indent=2, hang=2, width=width)]


def render_text(report: Report, *, verbose: bool = False, color: bool = False, here: Optional[Where] = "host",
                width: int = WIDTH, title: bool = True, facts: bool = True, more: bool = True,
                show_next: bool = True, preview: bool = False, look: bool = False) -> str:
    """The screen of R1–R10: the title (with --verbose, or for a configuration other than the
    service's), the verdict, the items, the sections, the facts (with --verbose), ``next:`` and
    ``then:``, and the More line when the screen left something out. Every line is wrapped at
    ``width`` (S27), the title too (a long file name goes on a line of its own).

    Every block of commands is one to copy (``output.copy_block``: copy markers around 2 or more
    lines, bold with ``color``), a section's too (``output.section_lines``: the document keeps a
    section's lines plain and unmarked); one blank line goes before the first ``next:``
    (``output.apart``).

    The only ``✗`` item, when it is a "not yet" (``LIFTED``: no clone, the AWS preparation, the
    state store), gives its step as the screen's ``next:`` (V2-10 b), unless the screen has one.

    A screen with nothing to run (``closing``) ends with its closing sentence where ``next:`` would
    be, without the label (V2-10 a); the document keeps ``next_note``.

    With ``color``, only the verdict's outcome phrase is painted (``output.lead``; V2-01, V2-02):
    an ok word takes the look hue when an item shown is ``!`` or ``✗``, or when ``look`` says one
    was shown above the report on the same screen (a step's ``!`` line, its preview's items:
    ``looks``), and ``preview`` (the screen before a question) makes it a plan, bold with no hue:
    nothing is green before the answer (V2-13). Guide citations and the More line are dim (V2-09,
    V2-11)."""
    lines: list[str] = []
    if title and (verbose or report.config and report.config != HOST_CONFIG):
        lines += title_lines(report.command, report.config, color=color, width=width)
    failing = _failing(report)
    items = [check for check in report.checks if _shown(check, verbose, failing=failing)]
    looked = look or any(check.state in ("warn", "fail") for check in items)
    verdict = prose_lines(report.verdict_line, indent=0, hang=0, width=width, clauses=True)
    lines += [lead(verdict[0], color=color, look=looked, preview=preview), *verdict[1:]]
    head = len(lines)
    lifted = _lifted(report, items) if show_next else None
    label_width = min(MAX_LABEL, max((cells(check.label) for check in items), default=0))
    # Consecutive items with one remedy (Kinesis and CDC stream denied, both fixed by the
    # preparation) print it once, under the last of them, as Checklist.render does (the
    # 2026-12-07 output review, NS6); the same item twice is one, with its count (V2-06).
    shown = _folded(items)
    for (check, times), following in zip(shown, [*(item for item, _ in shown[1:]), None]):
        shared = following is not None and _remedy(check) is not None and _remedy(following) == _remedy(check)
        lines += _item_lines(check, label_width=label_width, verbose=verbose, color=color, here=here, width=width,
                             remedy=not shared and check is not lifted, times=times)
    for heading, section in report.sections:
        # A section of its own after one blank line (V2-04): a plan, "would change:". A section
        # without a heading right under the verdict is the verdict's own list (config set's rows).
        if section and (heading or len(lines) > head):
            lines.append("")
        lines += [heading] if heading else []
        lines += section_lines(section, color=color)
    if verbose and facts and report.facts:
        fact_width = max(cells(fact.label) for fact in report.facts)
        lines.append("")
        for fact in report.facts:
            lines += prose_lines(fact.value, indent=0, hang=fact_width + 4, width=width,
                                 lead=f"  {padded(fact.label, fact_width)}  ")
    if lifted is not None:
        # The lone "not yet" item's step, as the screen's next: (V2-10 b; mockup 10 of the visual
        # style v2), the admin shell's commands tagged and the host's after them under then:.
        lines += command_lines(lifted.action, lifted.commands, here=here, label="next:", label_indent=0,
                               width=width, then_label="then:", color=color)
    elif show_next and report.closing:
        # Nothing to run: the closing sentence, one blank line under the screen as next: would be
        # (R-D), its citation dim (V2-10 a, V2-09).
        lines += ["", *prose_lines(report.closing, indent=0, hang=0, width=width)]
    elif show_next:
        # R8: a command of next: for the other machine goes in a then: block of its own.
        lines += command_lines(report.next_note, report.next, here=here, label="next:", label_indent=0, width=width,
                               then_label="then:", color=color)
        lines += command_lines(report.then_note, report.then, here=here, label="then:", label_indent=0, width=width,
                               color=color)
        lines += command_lines(report.alternative_note, report.alternative, here=here, label="next:", label_indent=0,
                               width=width, then_label="then:", color=color)
    if more and not verbose and report.verbose_option and _hidden(report, items, facts=facts):
        # More: is a section of its own (V2-04): a blank line under a next: or a closing sentence
        # too, not only under a command line (apart's); a compact screen has neither, and a closing
        # copy marker is a separator already.
        if (lifted is not None or show_next and (report.closing or report.next_note or report.next)) \
                and lines and lines[-1].strip() and not is_copy_marker(lines[-1]):
            lines.append("")
        lines += [quiet(line, color=color) for line in more_lines(report, width=width)]
    return "\n".join(cited(line, color=color) for line in apart(lines))


def _command_json(command: Command) -> dict[str, Any]:
    """A command in a document; ``confirmed`` only when it carries its confirmation (S4), so that
    a document read back (a child's, ``from_json``) keeps the mark. Its text as a screen prints
    it (``runnable.shown``: a rehearsal's context, D12 of batch D)."""
    return {"text": shown(command.text), "where": command.where, **({"confirmed": True} if command.confirmed else {})}


def _commands(document: Optional[Sequence[Mapping[str, Any]]]) -> tuple[Command, ...]:
    return tuple(Command(c["text"], c.get("where", "host"), bool(c.get("confirmed", False))) for c in document or ())


# Where each remedy's commands are in an item's one list of the document (S13): "(the first 3
# commands)", "(the next command)", "(the last 2 commands)", "(no command)".
_PLACE = re.compile(r" ?\((?:the (?:first|next|last) (?:command|(?P<many>\d+) commands)|(?P<none>no) command)\)"
                    r"(?:; |$)")


def _placed(remedies: Sequence[tuple[Optional[str], tuple[Command, ...]]]) -> str:
    """The item's remedies as the document's one note (the 2026-12-09 review of the visual style
    v2, SAFE-1): each note with the place of its commands in the one list. A document read back
    (dfr start's preview of its check child) gives each its own block again (``_unplaced``): one
    list of all of them, between one pair of copy markers, ran both ways at once (add the column
    and copy the table, then leave it out). The screens never show these places (S13)."""
    parts = []
    for number, (note, commands) in enumerate(remedies):
        where = "first" if number == 0 else "last" if number == len(remedies) - 1 else "next"
        n = len(commands)
        place = "no command" if not n else f"the {where} command" if n == 1 else f"the {where} {n} commands"
        parts.append(f"{note} ({place})" if note else f"({place})")
    return "; ".join(parts)


def _unplaced(note: Optional[str], commands: tuple[Command, ...]
              ) -> Optional[list[tuple[Optional[str], tuple[Command, ...]]]]:
    """The remedies ``_placed`` wrote into ``note``, each with its commands; None for any other
    note (one remedy, or places that do not add up to ``commands``)."""
    parts: list[tuple[Optional[str], tuple[Command, ...]]] = []
    at = used = 0
    for found in _PLACE.finditer(note or ""):
        n = 0 if found.group("none") else int(found.group("many") or 1)
        parts.append((note[at:found.start()] or None, commands[used:used + n]))   # type: ignore[index]
        at, used = found.end(), used + n
    if len(parts) < 2 or at != len(note or "") or used != len(commands):
        return None
    return parts


def _item_json(check: Check) -> dict[str, Any]:
    detail = check.detail.splitlines() or [""]
    # The alternatives (S13) in the same fields: the notes joined with "; ", each with the place of
    # its commands ("(the first 3 commands)"), the commands in order.
    remedies = check.remedies
    note = _placed(remedies) if check.alternatives and len(remedies) > 1 else \
        "; ".join(n for n, _ in remedies if n) if check.alternatives else check.action
    item: dict[str, Any] = {"mark": check.state, "label": check.label, "text": detail[0], "details": detail[1:],
                            "note": note, "commands": [_command_json(c) for _, commands in check.remedies
                                                       for c in commands],
                            "code": check.code}
    if check.verbose:
        item["verbose"] = True
    if check.kind:
        item["kind"] = check.kind
    return item


def _build() -> Optional[str]:
    try:
        from .. import version
    except ImportError:                 # w1-version's module, until the wave-1a merge
        return None
    return version.build_id()


def json_header(*, command: str, config: Optional[str], exit_code: int) -> dict[str, Any]:
    """The fields every JSON document starts with."""
    return {"schema_version": SCHEMA_VERSION, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "replicator_version": __version__, "replicator_build": _build(), "command": command, "config": config,
            "exit_code": int(exit_code)}


def render_json(report: Report) -> dict[str, Any]:
    """Everything the report holds (D34), with the header; each command adds its ``data`` keys."""
    header = json_header(command=report.command, config=report.config, exit_code=report.exit_code)
    exit_code = header.pop("exit_code")
    following = {"note": report.next_note, "commands": [_command_json(c) for c in (*report.next, *report.alternative)]}
    if report.alternative:
        # Both ways in the one next, the other one last (as rollback's refusal names its "Or,").
        following["note"] = "; ".join(note for note in (report.next_note, report.alternative_note) if note) or None
    document: dict[str, Any] = {**header, "ok": report.ok, "exit_code": exit_code, "verdict": report.verdict_line,
                                "items": [_item_json(check) for check in report.checks],
                                "facts": [{"label": fact.label, "value": fact.value} for fact in report.facts],
                                "next": following}
    if report.then or report.then_note:
        document["then"] = {"note": report.then_note, "commands": [_command_json(c) for c in report.then]}
    if report.sections:
        document["sections"] = [{"title": heading, "lines": list(lines)} for heading, lines in report.sections]
    if report.subject:
        document["subject"] = report.subject
    document["data"] = report.data
    return document


def error_json(err: ReplicatorError, *, command: str, config: Optional[str]) -> dict[str, Any]:
    """An error as a document: the header, ``"ok": false`` and the error (masked as printed).
    ``detail``, AWS's whole answer, only when the error has one: an optional key, the only one
    the 2026-12-07 output review added to the schema (E1, STYLE rule 6). A bug's crash file is
    in it too, first (``trace: <path>``, joined with ``; `` to AWS's answer; STYLE rule 32): no
    new key. ``code``, the error's stable word, only when a runbook table explains it
    (``RUNBOOK_CODES``): an optional key too (other25 of the 2026-12-09 CLI benchmark, STYLE rule
    42), absent otherwise, never null."""
    header = json_header(command=command, config=config, exit_code=int(err.exit_code))
    exit_code = header.pop("exit_code")
    detail = getattr(err, "detail", None)
    trace = getattr(err, "trace", None)
    if trace:
        detail = f"{TRACE_LEAD}{trace}" + (f"; {detail}" if detail else "")
    # The step after next: (ReplicatorError.then_commands) and the other way (alternative) in the
    # same fields, in that order: the notes joined with "; ", as a report's next names its
    # alternative. A then_note without then_commands is host_state's (its ``then``, the screen's
    # step after a block, which the document's note already is): not joined again.
    then_note = err.then_note if err.then_commands else None
    note = "; ".join(n for n in (err.action, then_note, err.alternative_note) if n) or None
    code = next((word for word in (err.code, err.runbook_code) if word in RUNBOOK_CODES), None)
    return {**header, "ok": False, "exit_code": exit_code,
            "error": {"what": redact(err.what), "why": redact(err.why) if err.why else None,
                      "note": redact(note) if note else None,
                      "commands": [_command_json(Command(redact(c.text), c.where, c.confirmed))
                                   for c in (*err.commands, *err.then_commands, *err.alternative)],
                      "kind": err.kind, **({"detail": redact(detail)} if detail else {}),
                      **({"code": code} if code is not None else {})}}


def _subject(command: str) -> str:
    """The verdict's word for a command: ``run --check`` -> ``run``."""
    return command.split(" --", 1)[0]


def _item_check(item: Mapping[str, Any]) -> Check:
    """An item of a document: its remedies apart again when its note places their commands
    (``_placed``), so that each is a block of its own on the screen that reads it back (S13)."""
    commands = _commands(item.get("commands"))
    note = item.get("note")
    remedies = _unplaced(note, commands)
    if remedies is not None:
        (note, commands), alternatives = remedies[0], tuple(remedies[1:])
    else:
        alternatives = ()
    return Check(item["mark"], item["label"], "\n".join([item.get("text", ""), *item.get("details", [])]), note,
                 commands, item.get("code"), bool(item.get("verbose", False)), item.get("kind"),
                 alternatives=alternatives)


def from_json(document: Mapping[str, Any]) -> Report:
    """A report from its document (``render_json``), or from an error document (``error_json``):
    one failed item (label ``configuration`` for kind config, ``target`` for unavailable, else
    ``error``) with the error's note and commands, and the verdict ``<subject> cannot tell:
    <what>`` for unavailable (X3), else ``<subject> would not start: <what>``. The kind stays the
    item's ``kind`` and is no ``[code]``: the runbook's tables have no row for it (E14). An
    ``error.code`` of the runbook's is kept as ``Report.error_code`` (other25), never as the
    item's code."""
    command, config = document.get("command") or "", document.get("config") or ""
    subject = document.get("subject")
    if "error" in document:
        error = document["error"]
        kind = error.get("kind") if error.get("kind") in KINDS else "runtime"
        why = (error.get("why") or "").splitlines()
        detail = "\n".join(why) if why else error.get("what", "")
        if error.get("detail"):         # AWS's whole answer: a further line, shown with --verbose
            said = " ".join(str(error["detail"]).split())
            if said.startswith(TRACE_LEAD):
                # A child's crash file (error_json puts it first): a line of its own, which the
                # screen shows without --verbose too (_item_lines), AWS's answer after it.
                trace, _, rest = said.partition("; ")
                detail += "\n" + trace + (f"\n{rest}" if rest else "")
            else:
                detail += "\n" + said
        check = Check("fail", _ERROR_LABELS.get(kind, "error"), detail, error.get("note"),
                      _commands(error.get("commands")), None, kind=kind)
        word = subject or _subject(command)
        what = error.get("what", "")
        verdict = cannot_tell(word, what) if kind == "unavailable" else f"{word} would not start: {what}"
        code = error.get("code") if error.get("code") in RUNBOOK_CODES else None
        return Report(command=command, config=config, checks=[check], subject=subject, verdict=verdict,
                      exit_code=int(document.get("exit_code", 1)), error_code=code)
    checks = [_item_check(item) for item in document.get("items", [])]
    following = document.get("next") or {}
    then = document.get("then") or {}
    return Report(command=command, config=config, checks=checks,
                  facts=[Fact(fact["label"], fact["value"]) for fact in document.get("facts", [])],
                  next_note=following.get("note"), next=_commands(following.get("commands")),
                  then_note=then.get("note"), then=_commands(then.get("commands")), verdict=document.get("verdict"),
                  subject=subject, exit_code=int(document.get("exit_code", 0)), data=dict(document.get("data") or {}),
                  sections=[(s.get("title", ""), list(s.get("lines", []))) for s in document.get("sections", [])])


# The word to type, after the question's first word (``Type yes to …``, ``Type teardown to …``).
_TYPED_WORD = re.compile(r"(?P<head>Type )(?P<word>\S+)(?= )")


# A question's way out after its last comma (``or press Enter to stop``, ``or no to stop``, ``or
# press Enter to keep it``): one word to the wrap, so that it never leaves ``to stop:`` alone on a
# line of its own (UX-12 of batch A's review).
_WAY_OUT = re.compile(r"(?<=, )or (?:press Enter|no) [^,:()]{1,30}$")


def question_lines(question: str, *, width: int = WIDTH, color: bool = False) -> str:
    """R11: a question at column 0, wrapped like prose at ``width``, ending in ``: ``; the word to
    type is in it. Nothing follows it on the screen until the answer. With ``color`` the word to
    type is bold, and nothing else of the question (V2-13: the cursor waits on a plain sentence).
    A date stays with its time, a target's ``(Region, account N)`` whole (``output.glued``), and
    the way out (``_WAY_OUT``: ``or press Enter to stop``) whole on its line."""
    kept = _WAY_OUT.sub(lambda found: found.group(0).replace(" ", GLUE), glued(question))
    lines = [unglued(line) for line in wrap(f"{kept}:", width)]
    found = _TYPED_WORD.match(lines[0]) if color and lines else None
    if found is not None:
        lines[0] = found.group("head") + paint(found.group("word"), "bold", enabled=True) + lines[0][found.end():]
    return "\n".join(lines) + " "


__all__ = ["CANNOT_TELL", "LIFTED", "NOTES_WAIT", "RUNBOOK_CODES", "SCHEMA_VERSION", "Fact", "Report", "cannot_tell", "command_lines",
           "error_json", "from_json", "json_header", "looks", "more_line", "more_lines", "question_lines",
           "render_json", "render_text", "told_why", "verdict_text"]
