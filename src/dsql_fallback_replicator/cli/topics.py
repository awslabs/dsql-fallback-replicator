# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr help TOPIC``: a section of the guides and the runbook installed on the host.

Other35 and rank13-M of the 2026-12-09 CLI benchmark (batch D, D9; STYLE rule 40). The screens cite
sections by their titles (``(getting started, Create the clone)``, ``(runbook, CDC stream
FAILED)``), the runbook's procedures by their letters (``runbook (m)``) and the checks by their
``[code]``; install.sh puts the guides next to the runbook (``DOCS``). ``surface.rewrite`` makes
``dfr help WORDS`` the hidden ``--topic WORDS`` when the first word names no command (``dfr help
status`` stays status's ``--help``), and ``main._Topic`` shows it here. It reads the installed
files only: no configuration, no AWS, no network, and it writes nothing.

What a topic names, tried in this order:

1. A title, as the screens cite it, without regard to case: a heading without its ``Step N. ``,
   ``Part X. `` or ``(x) `` lead and its trailing tags (``[admin shell]``, ``(runbook (m))``,
   ``(`code`)``). The citation as printed works too (``runbook, CDC stream FAILED``, its
   parentheses, a part after a comma: ``runbook, Infrastructure, step 3``); the document it
   names is read first. A Korean title (``클론 만들기``, the Korean guide's heading before its
   English title in brackets) is the Korean guide's section (``korean``).
2. A runbook letter: ``m``, ``(m)``, ``runbook (m)``.
3. A code of the runbook's tables (``codes``: the first column of "Status reasons", "Why
   replication does not start" and the configuration files' codes): the runbook's paragraph for
   it when it has one (``paragraphs``: the paragraph that opens with the code,
   ``**`verify_mismatch`** (DEGRADED): …``, which says what to do), else its rows. A screen whose
   blocker no command clears gives ``dfr help <code>`` (the 2026-12-18 redesign: ``dfr help
   verify_mismatch``).
4. A key of the mapping that has no heading of its own (``include_schemas``, ``exclude_tables``,
   ``exclude_columns``, bare or with ``mapping.``): the runbook's section that sets it
   (``ALIASES``, re-test P-24); or a runbook title as it was before the run words of 2026-12-24
   (``Why run does not start``, ``(d) Run is not running (process_down)``), as a bookmark or an
   older screen cites it: the section under its new title (``RENAMED``).
5. The beginning of exactly one title, else of one renamed title (``RENAMED``).

A title or a letter shows its section, from below its heading down to the next heading of its
level or a higher one: through ``less`` in a terminal (``PAGER_ENV``: no shell escape, no editor,
no log file, no history; ``-FRXMK``: one screen prints and returns), else printed. Its first line
names the document and the heading, the second the file. A code's paragraph is shown so too, under
its section's title and the file; a code's rows (a code with no paragraph) are printed in either
case, under the table's heading and its header row. No ``More:`` line: a title two documents
have shows the one the topic names first (the 2026-12-18 conventions have no More: line).

The text is the documents' own, shown as a 76-column screen (``plain``; the 2026-12-19 retest,
which overrides STYLE rule 40 here): prose, list items, quotes and table rows are wrapped at 76
columns, without Markdown's ``**``, backticks, link targets and ``#`` marks. A command or other
code is never broken: a code block's lines are kept whole and as written (only its fences go),
and an inline code span stays on one line.

None found: ``error: no section is named "…"`` with the closest titles in ``why:`` (at most 3,
difflib) and the first as the ``next:`` command, or a command's help when the word is close to a
command (``dfr help stauts``); exit 2. The directory missing: the install's command, exit 2.
"""

from __future__ import annotations

import difflib
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, TextIO

from ..errors import ConfigError
from ..runnable import BINARY, Command, dfr, quote
from .output import GLUE, WIDTH, unglued, wrap

# The guides and the runbook on the host (install.sh): main.DOCS, dfr --help's last line.
DOCS = f"{os.path.dirname(os.path.dirname(BINARY))}/docs"
GUIDE = "getting-started.md"
KOREAN_GUIDE = "getting-started.ko.md"
RUNBOOK = "runbook.md"
# In the order a title found in two documents is shown: the guide's first, as the screens cite it.
FILES = (GUIDE, RUNBOOK, KOREAN_GUIDE)
LABELS = {GUIDE: "getting started", RUNBOOK: "runbook", KOREAN_GUIDE: "getting started"}
# The pager of dfr logs (deploy/dfr): it cannot run a command, open or save a file, or keep a history.
PAGER = ("less", "-FRXMK")
PAGER_ENV = {"LESSSECURE": "1", "LESSHISTFILE": "-"}
# The runbook's tables whose first column is a code (their header's first cell).
CODE_HEADERS = frozenset({"Code", "Reason code"})
# The mapping's keys a screen names (`add them to mapping.exclude_tables`), which have no heading of
# their own: the section that says how to set them (re-test P-24).
ALIASES = {key: "Adding and excluding tables" for key in ("include_schemas", "exclude_tables", "exclude_columns")}
# The runbook's titles the run words of 2026-12-24 renamed (the replicator's state is replication),
# as ``_normal`` gives them: their old title still finds the section, from a bookmark, a note or an
# older dfr's screen.
RENAMED = {"why run does not start": "Why replication does not start",
           "run is not running (process_down)": "Replication is not running (process_down)"}
CLOSEST = 3
CUTOFF = 0.6                            # difflib's own default: a title this close is named in why:
INSTALL = Command("sudo sh ~/dfr/deploy/install.sh")

_HEADING = re.compile(r"(#{1,6}) (.+)")
# ``Step 3b. `` (``3b단계. ``): a step only some configurations take (batch F's access); its heading
# names them, ``(only with `target.existing`)`` (``(`target.existing`일 때만)``), which is no part of its title.
_LEAD = re.compile(r"^(?:Step \d+[a-z]?\. |Part [A-Z]\. |\((?P<letter>[a-z])\) |\d+[a-z]?단계\. |파트 [A-Z]\. )")
_TAG = re.compile(r"\s*(?:\[(?:host|admin shell)\]|\(recommended\)|\(runbook \([a-z]\)\)"
                  r"|\((?:only with )?`[^`]+`(?:일 때만)?\))\s*$")
# A Korean heading that keeps the English title the tool cites, in brackets after it (NS18).
_ENGLISH = re.compile(r"^(?P<ko>.*\S)\s+\((?P<en>[A-Za-z][\x20-\x27\x2a-\x7e]*)\)$")
_LETTER = re.compile(r"^(?:runbook,? )?\(?([a-z])\)?$")
_CITED = re.compile(r"^(?P<doc>getting started|runbook), (?P<title>.+)$")
_CODE = re.compile(r"^[a-z][a-z0-9_]*$")
_CELL_CODE = re.compile(r"`([a-z][a-z0-9_]*)`")
# A paragraph of the runbook that a code opens: ``**`verify_mismatch`** (DEGRADED): …``,
# ``` `canary_lag` (DEGRADED): …```, ``` `headroom_low` (DEGRADED) and `headroom_critical` (BROKEN): …```
# (each code before the paragraph's first ``: `` followed by its parenthesis).
_PARAGRAPH_CODE = re.compile(r"(?:\*\*)?`([a-z][a-z0-9_]*)`(?:\*\*)? \(")
# What ends a code's text: a run-in heading (``**How a match is recorded.**``), a table, a rule.
_RUN_IN = re.compile(r"^\*\*[^*]+[.:]\*\*")
# Markdown as the terminal shows it (``plain``): a code block's fence, a table's rule row, a list
# item's mark, a quote's callout (``> [!WARNING]``), an inline code span, a link, bold.
_FENCE = re.compile(r"^\s*```")
_TABLE_RULE = re.compile(r"^\|?(?:\s*:?-+:?\s*\|)+\s*:?-*:?\s*$")
_ITEM = re.compile(r"^(\s*)([-*+]|\d+[.)]) +")
_CALLOUT = re.compile(r"^\[!([A-Za-z]+)\]$")
_SPAN = re.compile(r"(`+)(.+?)\1")
_LINK = re.compile(r"\[([^\]]+)\]\([^)]*\)")
_STRONG = re.compile(r"\*\*(.+?)\*\*")
_KEPT = "\ue000"                        # a code span's place while links and bold are taken off


@dataclass(frozen=True)
class Section:
    """A heading of a document and the lines it holds (``start`` is the heading's line, ``end``
    the next heading's of its level or higher; the lines are ``lines[start:end]``)."""

    file: str
    level: int
    heading: str                        # as written: "Step 5. Create the clone [admin shell]"
    title: str                          # as the screens cite it: "Create the clone"
    letter: Optional[str]               # the runbook's "(m)"
    start: int
    end: int
    english: Optional[str] = None       # a Korean heading's English title in brackets


@dataclass(frozen=True)
class Document:
    file: str
    path: Path
    lines: list[str]
    sections: list[Section]


def title_of(heading: str, *, korean: bool = False) -> tuple[str, Optional[str], Optional[str]]:
    """A heading as the screens cite it, its runbook letter, and a Korean heading's English title:
    ``("Create the clone", None, None)`` for ``Step 5. Create the clone [admin shell]``,
    ``("Taking the fallback down", "m", None)`` for ``(m) Taking the fallback down``, ``("클론
    만들기", None, "Create the clone")`` for ``5단계. 클론 만들기 (Create the clone) [admin shell]``."""
    lead = _LEAD.match(heading)
    title = heading[lead.end():] if lead else heading
    while _TAG.search(title):
        title = _TAG.sub("", title)
    english = None
    if korean:
        found = _ENGLISH.match(title)
        if found:
            title, english = found.group("ko"), found.group("en")
    return title.strip(), (lead.group("letter") if lead else None), english


def sections(lines: Sequence[str], file: str) -> list[Section]:
    """The headings of a document, outside its code blocks, each with the lines it holds."""
    found: list[tuple[int, int, str]] = []
    block = False
    for number, line in enumerate(lines):
        if line.strip().startswith("```"):
            block = not block
            continue
        heading = None if block else _HEADING.fullmatch(line.rstrip())
        if heading:
            found.append((number, len(heading.group(1)), heading.group(2).strip()))
    result: list[Section] = []
    for i, (start, level, heading) in enumerate(found):
        end = next((other for other, deeper, _ in found[i + 1:] if deeper <= level), len(lines))
        title, letter, english = title_of(heading, korean=file == KOREAN_GUIDE)
        result.append(Section(file, level, heading, title, letter, start, end, english))
    return result


def korean(document: Document) -> dict[str, str]:
    """The Korean guide's titles that keep the English one: {Korean title: English title}."""
    return {section.title: section.english for section in document.sections if section.english}


def tables(document: Document) -> list[tuple[Section, list[str]]]:
    """The tables whose first column is a code (``CODE_HEADERS``): each with its section, and its
    lines (the header row, the separator, the rows)."""
    found: list[tuple[Section, list[str]]] = []
    lines = document.lines
    i = 0
    while i < len(lines):
        if not lines[i].startswith("|"):
            i += 1
            continue
        start = i
        while i < len(lines) and lines[i].startswith("|"):
            i += 1
        rows = lines[start:i]
        first = rows[0].strip().strip("|").split("|")[0].strip()
        if first in CODE_HEADERS and len(rows) > 2:
            owner = [section for section in document.sections if section.start < start]
            if owner:
                found.append((owner[-1], rows))
    return found


def _row_codes(row: str) -> list[str]:
    first = row.strip().strip("|").split("|")[0]
    return _CELL_CODE.findall(first)


def paragraphs(document: Document) -> dict[str, tuple[Section, int, int]]:
    """The runbook's paragraphs that a code opens (``_PARAGRAPH_CODE``), by code: each with its
    section and its lines (``start``, ``end``): from the paragraph down to the next paragraph a code
    opens, a run-in heading, a table, a rule or a heading (``**To clear it**`` and its list belong to
    the code above them). The first paragraph of a code a document has twice."""
    found: dict[str, tuple[Section, int, int]] = {}
    lines = document.lines
    # Each section from its heading to the next heading of any level: the one a paragraph is in.
    for section, after in zip(document.sections, [*document.sections[1:], None]):
        stop = after.start if after is not None else len(lines)
        number = section.start + 1
        while number < stop:
            if lines[number - 1].strip() or not _PARAGRAPH_CODE.match(lines[number]):
                number += 1
                continue
            text = " ".join(row.strip() for row in lines[number:number + 4])
            named = _PARAGRAPH_CODE.findall(text.split(": ", 1)[0])
            end = number + 1
            while end < stop:
                row = lines[end]
                if row.startswith("|") or row.strip() == "---":
                    break
                if not lines[end - 1].strip() and (_PARAGRAPH_CODE.match(row) or _RUN_IN.match(row)):
                    break
                end += 1
            while end > number and not lines[end - 1].strip():
                end -= 1
            for code in named:
                found.setdefault(code, (section, number, end))
            number = end
    return found


def codes(document: Document) -> frozenset[str]:
    """Every code in the first column of the runbook's code tables (``tables``)."""
    return frozenset(code for _, rows in tables(document) for row in rows[2:] for code in _row_codes(row))


def read(directory: Optional[str] = None) -> dict[str, Document]:
    """The installed documents (``FILES``) that are there; ConfigError when the directory is not."""
    where = Path(directory or DOCS)
    if not where.is_dir():
        raise ConfigError(f"the guides are not installed here ({where} is missing)",
                          action="install the replicator again from the clone of its repository",
                          commands=(INSTALL,))
    found: dict[str, Document] = {}
    for file in FILES:
        path = where / file
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        found[file] = Document(file, path, lines, sections(lines, file))
    if not found:
        raise ConfigError(f"the guides are not installed here ({where} holds neither the guide nor the runbook)",
                          action="install the replicator again from the clone of its repository",
                          commands=(INSTALL,))
    return found


@dataclass(frozen=True)
class Found:
    """What a topic named: sections (the first shown, the others named), or a code's tables."""

    sections: tuple[tuple[Document, Section], ...] = ()
    code: Optional[str] = None
    rows: tuple[tuple[Document, Section, tuple[str, ...]], ...] = ()
    # A code's paragraph (``paragraphs``): its document, section and lines.
    paragraph: Optional[tuple[Document, Section, tuple[str, ...]]] = None


def _normal(text: str) -> str:
    return " ".join(text.split()).casefold()


def _enclosed(text: str) -> bool:
    """Whether the parenthesis that opens ``text`` closes at its end, not before."""
    depth = 0
    for number, char in enumerate(text):
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth == 0:
            return number == len(text) - 1
    return False


def _query(topic: str) -> tuple[Optional[str], str]:
    """The document a citation names, if any, and the title: ``(runbook, CDC stream FAILED)``. The
    title as the headings' are matched (``title_of``): without a heading's lead (``Step 5. ``,
    ``Part F. ``, ``(m) ``, ``5단계. ``) or its tags (``[admin shell]``), so that a citation copied
    with them finds its section (the review of batch D, D-UX-3); a letter's lead names the runbook,
    whose procedures have them. Only parentheses around the whole topic are a citation's: a heading
    as written, ``(d) Replication is not running (process_down)``, keeps both of its own."""
    text = " ".join(topic.split())
    if text.startswith("(") and text.endswith(")") and _enclosed(text):
        text = text[1:-1].strip()
    cited = _CITED.match(text)
    doc, title = (cited.group("doc"), cited.group("title")) if cited else (None, text)
    bare, letter, _ = title_of(title)
    return (doc or ("runbook" if letter else None)), bare or title


def _ordered(documents: dict[str, Document], doc: Optional[str]) -> list[Document]:
    chosen = [documents[file] for file in FILES if file in documents]
    if doc is not None:
        chosen.sort(key=lambda document: LABELS[document.file] != doc)
    return chosen


def _titled(documents: list[Document], title: str) -> list[tuple[Document, Section]]:
    want = _normal(title)
    found = []
    for document in documents:
        for section in document.sections:
            names = {_normal(section.title)}
            if section.english:
                names.add(_normal(f"{section.title} ({section.english})"))
            if want in names:
                found.append((document, section))
    return _distinct(found)


def _distinct(found: list[tuple[Document, Section]]) -> list[tuple[Document, Section]]:
    """One section of each document: the first of a title a document has twice."""
    seen: set[str] = set()
    kept = []
    for document, section in found:
        if document.file not in seen:
            seen.add(document.file)
            kept.append((document, section))
    return kept


def resolve(topic: str, documents: dict[str, Document]) -> Optional[Found]:
    """What ``topic`` names (the module docstring's order), or None."""
    doc, title = _query(topic)
    ordered = _ordered(documents, doc)
    for candidate in dict.fromkeys([title, title.split(", ", 1)[0]]):
        found = _titled(ordered, candidate)
        if found:
            return Found(sections=tuple(found))
    letter = _LETTER.match(" ".join(topic.split()).strip())
    if letter and RUNBOOK in documents:
        found = [(documents[RUNBOOK], s) for s in documents[RUNBOOK].sections if s.letter == letter.group(1)]
        if found:
            return Found(sections=(found[0],))
    if _CODE.fullmatch(title) and RUNBOOK in documents:
        runbook = documents[RUNBOOK]
        said = paragraphs(runbook).get(title)
        if said is not None:
            section, start, end = said
            return Found(code=title, paragraph=(runbook, section, tuple(runbook.lines[start:end])))
        rows = tuple((runbook, section, (table[0], *(row for row in table[2:] if title in _row_codes(row))))
                     for section, table in tables(runbook) if any(title in _row_codes(row) for row in table[2:]))
        if rows:
            return Found(code=title, rows=rows)
    alias = ALIASES.get(_normal(title).removeprefix("mapping.")) or RENAMED.get(_normal(title))
    if alias and RUNBOOK in documents:
        found = _titled([documents[RUNBOOK]], alias)
        if found:
            return Found(sections=tuple(found))
    want = _normal(title)
    begun = [(document, section) for document in ordered for section in document.sections
             if _normal(section.title).startswith(want) and len(want) >= 3]
    names = {_normal(section.title) for _, section in begun}
    if len(names) == 1:
        return Found(sections=tuple(_distinct(begun)))
    # The beginning of a renamed title, as the runbook's own links cited it (``(d) run is not
    # running``), once no title of today begins so.
    renamed = {new for old, new in RENAMED.items() if old.startswith(want) and len(want) >= 3}
    if not names and len(renamed) == 1 and RUNBOOK in documents:
        found = _titled([documents[RUNBOOK]], renamed.pop())
        if found:
            return Found(sections=tuple(found))
    return None


def _cite(document: Document, section: Section) -> str:
    return f"{section.title} ({LABELS[document.file]})"


def _topic_command(document: Document, section: Section, *, named: bool = False) -> Command:
    """``dfr help TITLE``, with its document when another has the same title (``named``)."""
    title = f"{LABELS[document.file]}, {section.title}" if named else section.title
    return dfr("help", title)


def refusal(topic: str, documents: dict[str, Document]) -> ConfigError:
    """Nothing found: the closest titles in why:, the first under next:; or a command's help when
    the topic is one word close to a command (``dfr help stauts``)."""
    from . import surface

    _, title = _query(topic)
    what = f"no section is named {quote(' '.join(topic.split()))}"
    # The Korean guide's titles only for a topic typed in Korean: the screens cite the English ones.
    hangul = not title.isascii()
    every = [(document, section) for document in _ordered(documents, None) for section in document.sections
             if hangul or document.file != KOREAN_GUIDE]
    by_name: dict[str, tuple[Document, Section]] = {}
    for document, section in every:
        by_name.setdefault(_normal(section.title), (document, section))
    close = difflib.get_close_matches(_normal(title), list(by_name), n=CLOSEST, cutoff=CUTOFF)
    match = surface.closest(title, surface.OFFERS) if " " not in title.strip() else None
    if match is not None and not any(offer.intent for offer in match.offers):
        offer = match.offers[0]
        sections = ("\nthe closest sections are " + ", ".join(_cite(*by_name[name]) for name in close)) if close else ""
        if len(match.offers) > 1:
            # An action of several admin groups (reset, replay): each named, as the typo handler
            # does (main._offer_lines), and the admin commands' help (the review of batch D, D-UX-9).
            from .main import _fragment
            from .output import count

            lines = [f"{match.word} is an action of {count(len(match.offers), 'admin group')}:",
                     *(f"{' '.join(each.words)}: {_fragment(each.help)}" for each in match.offers)]
            return ConfigError(what, why="\n".join(lines) + sections, action="see the admin commands' help",
                               commands=(dfr("admin", "--help"),))
        why = f"{offer.label} is a command: its help says how to run it" + sections
        return ConfigError(what, why=why, action="see the command's help", commands=(dfr("help", *offer.words),))
    if not close:
        return ConfigError(what, why="dfr help takes a title of the guides or the runbook, a runbook letter or a "
                           "code of its tables", action="see the runbook's contents",
                           commands=(dfr("help", "Contents"),))
    named = [by_name[name] for name in close]
    return ConfigError(what, why="the closest are " + ", ".join(_cite(*found) for found in named),
                       action="did you mean", commands=(_topic_command(*named[0]),))


def inline(text: str) -> str:
    """One line's text without Markdown's link targets (``[runbook, Holds](runbook.md#holds)`` is
    ``runbook, Holds``) and bold's ``**``. A code span keeps its backticks, so that a command or a
    screen's words stand out from the prose and a period after one is not read as part of it (the
    retest of 2026-12-20, 19); its spaces are made ``GLUE``, so that a wrap keeps it on one line
    (``unglued`` gives them back)."""
    spans: list[str] = []

    def keep(found: re.Match[str]) -> str:
        span = found.group(2).strip().replace(" ", GLUE)
        spans.append(span if "`" in span else f"`{span}`")         # a literal backtick: alone
        return f"{_KEPT}{len(spans) - 1}{_KEPT}"

    text = _STRONG.sub(r"\1", _LINK.sub(r"\1", _SPAN.sub(keep, text)))
    return re.sub(f"{_KEPT}(\\d+){_KEPT}", lambda found: spans[int(found.group(1))], text)


def _row_cells(row: str) -> list[str]:
    """A table row's cells, split at the ``|`` outside code spans."""
    cells_, cell, span = [], "", False
    for char in row.strip().strip("|"):
        if char == "`":
            span = not span
        if char == "|" and not span:
            cells_.append(cell.strip())
            cell = ""
        else:
            cell += char
    return [*cells_, cell.strip()]


def _bare(cell: str) -> str:
    """A table cell that is one code span alone (a code's own cell, ``verify_mismatch``) without
    its backticks: the row's first word names it already."""
    return cell[1:-1] if len(cell) > 2 and cell[0] == cell[-1] == "`" and "`" not in cell[1:-1] else cell


def plain(lines: Sequence[str], *, width: int = WIDTH) -> list[str]:
    """Markdown ``lines`` as a screen of ``width`` columns (the module docstring): a paragraph, a
    list item (its further lines under its text), a quote (at 2 more, a callout's ``[!WARNING]``
    its ``Warning:``), a heading (its text) and a table row (its cells joined by `` · ``, further
    lines 2 in) are wrapped (``output.wrap``), at the indentation they have; a rule and a table's
    rule row go. A code block's lines are kept as written, without its fences. One blank line
    between blocks, none first or last."""
    out: list[str] = []
    words: list[str] = []
    lead = hang = ""
    quoted = fence = False

    def flush() -> None:
        # The block's lines joined first: a code span may go on over a line break.
        if words:
            out.extend(unglued(line) for line in wrap(inline(" ".join(words)), width, initial_indent=lead,
                                                       subsequent_indent=hang))
            words.clear()

    def start(first: str, then: str, text: str) -> None:
        nonlocal lead, hang
        flush()
        lead, hang = first, then
        words.append(text)

    for raw in lines:
        line = raw.rstrip()
        if fence:
            if _FENCE.match(line):
                fence = False
            else:
                out.append(line)
            continue
        if _FENCE.match(line):
            flush()
            fence = True
            continue
        text = line.strip()
        indent = line[:len(line) - len(line.lstrip())]
        quote = text.startswith(">")
        if quote:
            text, indent = text[1:].strip(), indent + "  "
        if not text:
            flush()
            if out and out[-1]:
                out.append("")
            continue
        if quote != quoted:
            flush()
            quoted = quote
        heading = _HEADING.fullmatch(text)
        item = _ITEM.match(text)
        callout = _CALLOUT.match(text) if quote else None
        if callout:
            start(indent, indent, callout.group(1).capitalize() + ":")
        elif heading:
            start(indent, indent + "  ", heading.group(2))
            flush()
        elif text.startswith("|"):
            flush()
            if not _TABLE_RULE.match(text):
                start(indent, indent + "  ", " · ".join(_bare(cell) for cell in _row_cells(text) if cell))
                flush()
        elif text in ("---", "***", "___"):
            flush()
        elif item:
            first = indent + item.group(0).lstrip()
            start(first, " " * len(first), text[item.end():])
        elif words:
            words.append(text)
        else:
            start(indent, indent, text)
    flush()
    while out and not out[-1]:
        out.pop()
    while out and not out[0]:
        out.pop(0)
    return out


def _head(document: Document, title: str) -> list[str]:
    """What a topic shows, first: the document and the title (wrapped at 76 columns, a Korean
    heading that keeps its English title can be longer), then the file on a line of its own (the
    review of batch D, D-UX-8)."""
    from .output import prose_lines

    return [*prose_lines(inline(f"{LABELS[document.file]}, {title}"), indent=0, hang=2, width=WIDTH),
            f"({document.path})"]


def section_text(document: Document, section: Section) -> str:
    """The document and the heading, the file (``_head``), one blank line, then the section below
    its heading as a 76-column screen (``plain``)."""
    body = plain(document.lines[section.start + 1:section.end])
    return "\n".join([*_head(document, section.heading), *([""] + body if body else [])]) + "\n"


def paragraph_text(found: Found) -> str:
    """A code's paragraph (``paragraphs``): the document and its section's title, the file (as
    ``section_text``), one blank line, then the paragraph as a 76-column screen (``plain``)."""
    assert found.paragraph is not None
    document, section, lines = found.paragraph
    return "\n".join([*_head(document, section.title), "", *plain(lines)]) + "\n"


def code_text(found: Found) -> str:
    """Each table's heading and its file (as ``section_text``), one blank line, then its header
    row and the code's rows, each a wrapped line of its cells (``plain``)."""
    parts = []
    for document, section, rows in found.rows:
        parts.append("\n".join([*_head(document, section.title), "", *plain(rows)]))
    return "\n\n".join(parts) + "\n"


def _terminal(stream: TextIO) -> bool:
    try:
        return stream.isatty()
    except (AttributeError, ValueError):
        return False


def pager_environ() -> dict[str, str]:
    """The pager's environment: this one without less's own variables (``LESSOPEN`` would run an
    input filter, ``LESS`` add options), then ``PAGER_ENV``."""
    return {**{key: value for key, value in os.environ.items() if not key.startswith("LESS")}, **PAGER_ENV}


def page(text: str, out: TextIO) -> None:
    """``text`` through ``PAGER`` (``pager_environ``) when ``out`` is a terminal and less is here,
    else written to ``out``."""
    pager = shutil.which(PAGER[0]) if _terminal(out) else None
    if pager is None:
        out.write(text)
        out.flush()
        return
    out.flush()
    try:
        subprocess.run([pager, *PAGER[1:]], input=text, text=True, env=pager_environ(), check=False)
    except OSError:
        out.write(text)


def show(topic: str, *, out: Optional[TextIO] = None, directory: Optional[str] = None) -> None:
    """Show what ``topic`` names (``resolve``), or raise its refusal (ConfigError, exit 2)."""
    out = out or sys.stdout
    documents = read(directory)
    found = resolve(topic, documents)
    if found is None:
        raise refusal(topic, documents)
    if found.paragraph is not None:
        page(paragraph_text(found), out)
        return
    if found.code is not None:
        out.write(code_text(found))
        return
    document, section = found.sections[0]
    page(section_text(document, section), out)


__all__ = ["CODE_HEADERS", "DOCS", "FILES", "GUIDE", "KOREAN_GUIDE", "PAGER", "PAGER_ENV", "RENAMED", "RUNBOOK",
           "Document", "Found", "Section", "code_text", "codes", "inline", "korean", "page", "pager_environ",
           "paragraph_text", "paragraphs", "plain", "read", "refusal", "resolve", "section_text", "sections", "show",
           "tables", "title_of"]
