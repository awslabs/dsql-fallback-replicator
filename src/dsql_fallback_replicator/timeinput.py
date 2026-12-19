# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One grammar for every time a person types (STYLE rule 38; the 2026-12-09 CLI benchmark, other10
and other11): ``baseline.cutover_at``'s (``config.model.time_reason``), for ``admin checkpoint
reset --to`` and ``admin checkpoint replay --since``.

- It takes dfr's own form, as its screens show a time (``2026-12-03 04:59 UTC``, the seconds
  optional, ``utc`` in any case), and ISO 8601 with ``Z`` or an offset (``2026-12-03T04:59:00Z``,
  ``…+09:00``, ``…+0900``). The moment is UTC once read.
- A time with no timezone is refused, never read as UTC (D2): guessing the zone of a checkpoint
  move is a silent replay or skip of hours. The refusal carries the same time in UTC
  (``suggestion``), from which the caller builds the same command without ``--yes`` (``in_utc``,
  ``SAME_IN_UTC``): a line with ``--yes`` would move checkpoints without the preview.
- A number, a date alone, a time with no date, a day or an hour that does not exist and a word
  are refused with ``CUTOVER_HINT``. Relative and today-only forms (``30m ago``, ``04:59 UTC``) are
  refused here (D3): a write needs the moment fixed at its preview and handed back in its
  ``--yes`` line, which is later work. A read filter may take them (``dfr logs --since``, which
  journalctl reads).
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Optional

from .config.model import CUTOVER_EXAMPLE, CUTOVER_HINT, NO_TIMEZONE, NOT_REAL, cutover_time, time_reason
# The ISO form of the example, where a script takes ISO (check_time, RESTORE_TIME): the model's.
from .config.model import ISO_EXAMPLE as ISO_EXAMPLE
from .errors import ConfigError
from .runnable import quote

# The one example of a time, everywhere a person reads one (dfr's form), and the same moment in the
# ISO form the admin shell's scripts take (RESTORE_TIME, CUTOVER_AT: what the AWS CLI takes).
EXAMPLE = CUTOVER_EXAMPLE
# next:'s note over the same command with the time in UTC (other11: it said "add Z or +09:00"). It
# says what it takes the time for: dfr only added UTC to it, and a time of another zone pasted so
# would move checkpoints by that zone's offset (the review of batch D, D-UX-7). No example offset
# (rule 38: no +09:00 in a refusal). One line under its tag (the 2026-12-18 skeleton).
SAME_IN_UTC = "if it is UTC as on dfr's screens (else give its offset)"
# A time without its zone, read to give the same time in dfr's form (the date, then the clock).
_CLOCK = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2})?)", re.IGNORECASE)
_SHOWN = 40          # the most of a value a refusal repeats, as cutover_refusal's


class TimeRefused(ConfigError):
    """A time ``moment`` does not take: ``what`` names the option and the value as typed (``--to
    "2026-12-03 04:59" has no timezone``). ``suggestion``: with no timezone, the same time in UTC
    (``2026-12-03 04:59 UTC``), else None. Exit 2."""

    def __init__(self, option: str, text: str, reason: str, suggestion: Optional[str] = None) -> None:
        shown = " ".join(text.split())[:_SHOWN]
        what = f"{option} {quote(shown)} {reason}" if shown else f"{option} is empty, not a time"
        action = (f"give the time in UTC, as dfr's screens do: {quote(suggestion)}" if suggestion is not None
                  else CUTOVER_HINT)
        super().__init__(what, action=action)
        self.option, self.text, self.suggestion = option, text, suggestion


def in_utc(text: str) -> str:
    """A time typed with no timezone as the same time in UTC, in dfr's form (``2026-12-03T04:59``:
    ``2026-12-03 04:59 UTC``); with a fraction of a second, which dfr's form has not, in ISO's
    (``2026-12-03T04:59:00.5Z``)."""
    text = text.strip()
    found = _CLOCK.fullmatch(text)
    return f"{found[1]} {found[2]} UTC" if found else f"{text.upper()}Z"


def moment(text: str, option: str) -> datetime:
    """The moment ``text`` names, in UTC, or ``TimeRefused`` (the module docstring). ``option``:
    the option it was given with, for the refusal (``--to``)."""
    stripped = text.strip()
    if not stripped:
        raise TimeRefused(option, text, "")
    reason = time_reason(stripped)
    if reason == NO_TIMEZONE:
        suggestion = in_utc(stripped)
        # 2026-02-30 04:59 has no timezone, and would not be a time with one either: said so.
        if time_reason(suggestion) is None:
            raise TimeRefused(option, text, reason, suggestion)
        reason = NOT_REAL
    if reason is not None:
        raise TimeRefused(option, text, reason)
    read = cutover_time(stripped)            # dfr's form read; ISO handed back as it is
    if not isinstance(read, datetime):
        try:
            read = datetime.fromisoformat(stripped.upper())
        except ValueError:                   # a form the grammar takes and Python does not (9 digits of a second)
            raise TimeRefused(option, text, "is not a time dfr reads") from None
    return read.astimezone(timezone.utc)


# --------------------------------------------------------------------------- read filters (other30)

# The forms a read filter takes besides ``moment``'s, as journalctl reads them under TZ=UTC (the
# wrapper's; dfr logs --since): ``-1h`` and ``30m ago`` (s, m, h, d, w), now, today, yesterday, and
# a date and a clock with no zone, or a date alone, both UTC.
_RELATIVE = re.compile(r"(?:-(?P<back>\d+)(?P<unit>[smhdw])|(?P<ago>\d+)\s*(?P<ago_unit>[smhdw])\s+ago)",
                       re.IGNORECASE)
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_UTC_CLOCK = re.compile(r"\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}(?::\d{2})?)?")
_TODAY_CLOCK = re.compile(r"\d{2}:\d{2}(?::\d{2})?")      # a clock alone: today's, as journalctl reads it
# next:'s label over the typed command with --since today (G09 of the 2026-12-18 redesign): one line of
# the forms a person types most; -S's help lists them all (30m ago, yesterday too).
FILTER_HINT = f"give a time such as today, -1h or {EXAMPLE}"


def filter_moment(text: str, option: str, now: datetime) -> datetime:
    """The moment a read filter's ``text`` names (``dfr logs --activity --since``): ``moment``'s
    forms, or a form of ``_RELATIVE`` and the words, resolved once against ``now``, or a date and
    a clock read as UTC (a clock alone: today's), as the journal reads them (STYLE rule 38: relative forms are for read
    filters only). ``TimeRefused`` (exit 2) otherwise."""
    stripped = " ".join(text.split())
    found = _RELATIVE.fullmatch(stripped)
    if found:
        amount = int(found["back"] or found["ago"])
        unit = (found["unit"] or found["ago_unit"]).lower()
        return now.astimezone(timezone.utc) - timedelta(seconds=amount * _UNITS[unit])
    word = stripped.lower()
    midnight = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    if word in ("now", "today", "yesterday"):
        return {"now": now.astimezone(timezone.utc), "today": midnight,
                "yesterday": midnight - timedelta(days=1)}[word]
    if _UTC_CLOCK.fullmatch(stripped) or _TODAY_CLOCK.fullmatch(stripped):
        dated = stripped if _UTC_CLOCK.fullmatch(stripped) else f"{midnight:%Y-%m-%d} {stripped}"
        try:
            return datetime.fromisoformat(dated).replace(tzinfo=timezone.utc)
        except ValueError:
            raise TimeRefused(option, text, NOT_REAL) from None
    try:
        return moment(stripped, option)
    except TimeRefused as refused:
        if refused.suggestion is not None:
            raise
        shown = " ".join(text.split())[:_SHOWN]
        raise ConfigError(f"{option} {quote(shown)} is not a time" if shown else f"{option} is empty, not a time",
                          action=FILTER_HINT) from None

