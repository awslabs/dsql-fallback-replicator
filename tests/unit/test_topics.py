# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr help TOPIC`` (cli.topics): other35 and rank13-M of the 2026-12-09 CLI benchmark. The
screens cite a section by its title, the runbook's procedures by their letters and the checks by
their codes; the help shows that section of the guides and the runbook installed on the host,
from local files only, and a topic that names nothing says what is close."""

from __future__ import annotations

import dataclasses
import io
import os
import re
import socket
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator.cli import surface, topics
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.supervisor.health import ACTIONS

DOCS = Path(__file__).resolve().parents[2] / "docs"
INSTALLED = Path(topics.DOCS)           # where a host has them, read before the fixture changes it


@pytest.fixture
def docs(monkeypatch: pytest.MonkeyPatch) -> dict[str, topics.Document]:
    """This checkout's guides and runbook as the installed ones; no network."""
    def no_network(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("dfr help TOPIC made a network call")

    monkeypatch.setattr(topics, "DOCS", str(DOCS))
    monkeypatch.setattr(socket, "socket", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    return topics.read()


def _shown(found: topics.Found | None) -> list[tuple[str, str]]:
    assert found is not None
    return [(document.file, section.heading) for document, section in found.sections]


@pytest.mark.parametrize("topic", ["Create the clone", "create THE  clone", "(getting started, Create the clone)",
                                   "getting started, Create the clone"])
def test_a_title_as_the_screens_cite_it(docs: dict[str, topics.Document], topic: str) -> None:
    assert _shown(topics.resolve(topic, docs)) == [(topics.GUIDE, "Step 5. Create the clone [admin shell]")]


@pytest.mark.parametrize("topic", ["m", "(m)", "runbook (m)"])
def test_a_runbook_letter(docs: dict[str, topics.Document], topic: str) -> None:
    assert _shown(topics.resolve(topic, docs)) == [(topics.RUNBOOK, "(m) Taking the fallback down")]


def test_a_citation_names_its_document_and_a_part_after_a_comma(docs: dict[str, topics.Document]) -> None:
    assert _shown(topics.resolve("(runbook, CDC stream FAILED)", docs)) == [(topics.RUNBOOK, "(f) CDC stream FAILED")]
    assert _shown(topics.resolve("runbook, Infrastructure, step 3", docs)) == [(topics.RUNBOOK, "(a) Infrastructure")]
    # A title of both: the one the citation names first, which dfr help shows (no More: line for
    # the other: the 2026-12-18 conventions have none).
    assert [file for file, _ in _shown(topics.resolve("runbook, Taking the fallback down", docs))] == [
        topics.RUNBOOK, topics.GUIDE]
    out = io.StringIO()
    topics.show("runbook, Taking the fallback down", out=out)
    assert out.getvalue().startswith("runbook, (m) Taking the fallback down\n") and "More:" not in out.getvalue()


def test_a_korean_title_is_the_korean_guides(docs: dict[str, topics.Document]) -> None:
    assert _shown(topics.resolve("클론 만들기", docs)) == [
        (topics.KOREAN_GUIDE, "5단계. 클론 만들기 (Create the clone) [admin shell]")]
    # Every Korean title that keeps its English one names a section of the English guide.
    english = {section.title for section in docs[topics.GUIDE].sections}
    pairs = topics.korean(docs[topics.KOREAN_GUIDE])
    assert pairs and set(pairs.values()) <= english


def test_the_beginning_of_one_title(docs: dict[str, topics.Document]) -> None:
    assert _shown(topics.resolve("Create the cl", docs)) == [(topics.GUIDE, "Step 5. Create the clone [admin shell]")]
    assert topics.resolve("Cr", docs) is None or len({s.title for _, s in topics.resolve("Cr", docs).sections}) == 1


@pytest.mark.parametrize("topic", ["include_schemas", "exclude_tables", "exclude_columns", "mapping.include_schemas",
                                   "mapping.exclude_tables", "mapping.exclude_columns", "Mapping.Exclude_Tables"])
def test_a_mapping_key_names_the_section_that_sets_it(docs: dict[str, topics.Document], topic: str) -> None:
    """Re-test P-24: the keys runbook (c) explains have no heading of their own; dfr help takes them."""
    assert _shown(topics.resolve(topic, docs)) == [(topics.RUNBOOK, "(c) Adding and excluding tables")]


def test_the_aliases_name_runbook_titles_and_change_no_other_topic(docs: dict[str, topics.Document]) -> None:
    assert set(topics.ALIASES.values()) <= {section.title for section in docs[topics.RUNBOOK].sections}
    assert _shown(topics.resolve("m", docs)) == [(topics.RUNBOOK, "(m) Taking the fallback down")]
    found = topics.resolve("no_clone", docs)
    assert found is not None and found.code == "no_clone"
    assert topics.resolve("exclude_everything", docs) is None


@pytest.mark.parametrize(("topic", "heading"), [
    ("Why run does not start", "Why replication does not start"),
    ("why RUN does  not start", "Why replication does not start"),
    ("runbook, Why run does not start", "Why replication does not start"),
    ("(runbook, Why run does not start)", "Why replication does not start"),
    ("why run", "Why replication does not start"),
    ("(d) Run is not running (process_down)", "(d) Replication is not running (process_down)"),
    ("Run is not running (process_down)", "(d) Replication is not running (process_down)"),
    ("(d) run is not running", "(d) Replication is not running (process_down)"),
])
def test_a_title_the_run_words_renamed_finds_its_section(docs: dict[str, topics.Document], topic: str,
                                                          heading: str, capsys: pytest.CaptureFixture[str]) -> None:
    """The run words of 2026-12-24 renamed two runbook headings (the replicator's state is
    replication): the old title, as a bookmark, a note or an older screen cites it, or its
    beginning as the runbook's own links gave it, still shows the section under its new title."""
    assert _shown(topics.resolve(topic, docs)) == [(topics.RUNBOOK, heading)]
    with pytest.raises(SystemExit) as stop:
        main(["help", *topic.split()])
    document, section = topics.resolve(heading, docs).sections[0]  # type: ignore[union-attr]
    assert stop.value.code == 0 and capsys.readouterr().out == topics.section_text(document, section)


def test_the_renamed_titles_are_no_title_of_today(docs: dict[str, topics.Document]) -> None:
    """``RENAMED`` names today's runbook titles, and no document keeps an old one: a new heading
    with an old title would be shown in place of the renamed one, and an old title written again
    would hide the alias."""
    titles = {topics._normal(section.title) for document in docs.values() for section in document.sections}
    assert set(topics.RENAMED.values()) <= {section.title for section in docs[topics.RUNBOOK].sections}
    assert not titles & set(topics.RENAMED) and all(topics._normal(old) == old for old in topics.RENAMED)
    # Only the old titles and their beginnings: a title of today and a code still resolve as before.
    assert _shown(topics.resolve("Why replication does not start", docs)) == [
        (topics.RUNBOOK, "Why replication does not start")]
    # A heading as written, as the runbook's contents cite it: its lead's parenthesis and its last
    # one are two, not a citation's around the whole topic.
    assert _shown(topics.resolve("(d) Replication is not running (process_down)", docs)) == [
        (topics.RUNBOOK, "(d) Replication is not running (process_down)")]
    assert topics.resolve("process_down", docs).code == "process_down"  # type: ignore[union-attr]
    assert topics.resolve("run is not walking", docs) is None


def test_a_code_prints_its_rows_with_the_tables_header(docs: dict[str, topics.Document],
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    """The file on a line of its own (D-UX-8), then the header row and the code's row, each a line
    of its cells wrapped at 76 columns (the 2026-12-19 retest, 35: the row was one 225-column line,
    with a More: line under it, which the conventions do not have)."""
    from dsql_fallback_replicator.cli.output import cells

    found = topics.resolve("resync_incomplete", docs)
    assert found is not None and found.code == "resync_incomplete" and found.paragraph is None
    lines = topics.code_text(found).splitlines()
    assert lines[:4] == ["runbook, Reloading tables (admin resync)", f"({DOCS / topics.RUNBOOK})", "",
                         "Code · Meaning"]
    assert lines[4].startswith("resync_incomplete · the end screen's item for a table with held rows ")
    assert all(line.startswith("  ") for line in lines[5:]) and len(lines) > 5
    assert all(cells(line) <= 76 for line in lines[2:]) and "More:" not in "\n".join(lines)
    # The code's own cell bare; a span in the meaning keeps its backticks (2026-12-20, 19).
    assert not any("**" in line or "|" in line or line.count("`") % 2 for line in lines)
    found = topics.resolve("no_clone", docs)
    assert found is not None and found.code == "no_clone"
    lines = topics.code_text(found).splitlines()
    assert lines[:4] == ["runbook, Why replication does not start", f"({DOCS / topics.RUNBOOK})", "",
                         "Code · Mark · Meaning · What to do"]
    assert lines[4].startswith("no_clone · ")


def test_a_code_with_a_paragraph_prints_the_paragraph(docs: dict[str, topics.Document],
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """Canonical 4 of the 2026-12-18 redesign: a screen's ``dfr help verify_mismatch`` gives what
    to do, the runbook's paragraph the code opens (``**`verify_mismatch`** (DEGRADED): …``), not
    the table rows that point to it; a code with no paragraph (no_clone) still shows its rows."""
    from dsql_fallback_replicator.cli.output import unglued

    found = topics.resolve("verify_mismatch", docs)
    assert found is not None and found.code == "verify_mismatch" and found.paragraph is not None
    # The runbook's own lines, from the paragraph the code opens: whatever the runbook says in it
    # (its wording is the runbook's to change), under the title of the section it is in.
    document, section, paragraph = found.paragraph
    within, start, end = topics.paragraphs(docs[topics.RUNBOOK])["verify_mismatch"]
    assert document.file == topics.RUNBOOK and within == section and paragraph == tuple(document.lines[start:end])
    lines = topics.paragraph_text(found).splitlines()
    assert lines[:3] == [f"runbook, {section.title}", f"({DOCS / topics.RUNBOOK})", ""]
    # Opened by the code: ``**`verify_mismatch`** (DEGRADED): …``.
    assert re.match(r"(?:\*\*)?`verify_mismatch`(?:\*\*)? \(DEGRADED\)", paragraph[0]), paragraph[0]
    # The paragraph only: it ends before the next code's paragraph, a table or a heading.
    assert not any(line.startswith(("#", "|", "**`verify_")) for line in paragraph[1:]) and paragraph[-1].strip()
    # As a 76-column screen (the 2026-12-19 retest, 44, 54, 55): wrapped, without **, every word
    # of the paragraph kept, a command on one line and in its backticks (2026-12-20, 19).
    assert lines[3:] == topics.plain(paragraph) and lines[3].startswith("`verify_mismatch` (DEGRADED): ")
    assert all(len(line) <= 76 and "**" not in line and line.count("`") % 2 == 0 for line in lines), lines
    assert " ".join(" ".join(lines[3:]).split()) == " ".join(unglued(topics.inline(" ".join(paragraph))).split())
    assert any("dfr logs --activity --grep verify -n 1 --output" in line for line in lines)
    # The section the code table's row links to.
    [row] = [row for _, rows in topics.tables(docs[topics.RUNBOOK]) for row in rows[2:]
             if row.split(" | ")[0].strip("| ") == "`verify_mismatch`"]
    anchor = re.sub(r"[^\w\- ]", "", section.title.lower()).replace(" ", "-")      # GitHub's anchor
    assert f"(#{anchor})" in row, (row, section.title)
    assert topics.resolve("no_clone", docs).paragraph is None  # type: ignore[union-attr]
    with pytest.raises(SystemExit) as stop:
        main(["help", "verify_mismatch"])
    assert stop.value.code == 0 and capsys.readouterr().out == topics.paragraph_text(found)


def test_the_codes_are_the_first_column_of_the_runbooks_code_tables(docs: dict[str, topics.Document]) -> None:
    codes = topics.codes(docs[topics.RUNBOOK])
    assert {"no_clone", "kinesis_unreachable", "kinesis_missing", "aws_missing"} <= codes
    assert {section.title for section, _ in topics.tables(docs[topics.RUNBOOK])} >= {
        "Status reasons", "Why replication does not start"}


def test_every_status_reason_has_a_row_in_status_reasons(docs: dict[str, topics.Document]) -> None:
    """Re-test D-05: the runbook says each code status shows is in Status reasons (health is
    imported with the module: the fixture's socket stub breaks a later ssl import)."""
    [table] = [table for section, table in topics.tables(docs[topics.RUNBOOK]) if section.title == "Status reasons"]
    listed = {code for row in table[2:] for code in re.findall(r"`([a-z][a-z0-9_]*)`", row.split(" | ")[0])}
    assert sorted(set(ACTIONS) - listed) == []


def test_a_section_runs_from_its_heading_to_the_next_of_its_level(docs: dict[str, topics.Document]) -> None:
    found = topics.resolve("Create the clone", docs)
    assert found is not None
    document, section = found.sections[0]
    text = topics.section_text(document, section)
    lines = text.splitlines()
    # The file on a line of its own: the first line fits 76 columns with the host's path (D-UX-8);
    # line 1 names the heading, so the section's lines start below it.
    assert lines[:3] == ["getting started, Step 5. Create the clone [admin shell]", f"({DOCS / topics.GUIDE})", ""]
    assert lines[3:] == topics.plain(document.lines[section.start + 1:section.end]) and text.endswith("\n")
    assert not any(line.startswith("#") for line in lines) and "Step 6." not in text
    # A code block's lines stay whole and as written, without its fences.
    assert "cd ~/dfr-setup && ./dfr-run clone" in lines and not any(line.startswith("```") for line in lines)


@pytest.mark.parametrize(("topic", "why", "command"), [
    ("Creat the clone", "the closest are Create the clone (getting started)", 'dfr help "Create the clone"'),
    ("stauts", "status is a command: its help says how to run it", "dfr help status"),
    ("zzzz", "dfr help takes a title of the guides or the runbook, a runbook letter or a code of its tables",
     "dfr help Contents"),
])
def test_a_topic_that_names_nothing_says_what_is_close(docs: dict[str, topics.Document], topic: str, why: str,
                                                        command: str) -> None:
    assert topics.resolve(topic, docs) is None
    err = topics.refusal(topic, docs)
    assert err.what.startswith("no section is named ")
    assert err.why.splitlines()[0] == why and [c.text for c in err.commands] == [command]
    assert err.exit_code == 2


def test_a_close_korean_title_is_offered_for_a_korean_topic_only(docs: dict[str, topics.Document]) -> None:
    assert "클론 만들기" in topics.refusal("클론 만들가", docs).why
    assert "(getting started)" in topics.refusal("Creat the clone", docs).why
    assert "클론" not in topics.refusal("Creat the clone", docs).why


def test_main_shows_a_topic_and_exits_0(docs: dict[str, topics.Document],
                                        capsys: pytest.CaptureFixture[str]) -> None:
    """Parsed like --help: no configuration, nothing written, no activity line."""
    for argv in (["help", "Create the clone"], ["prod.yaml", "help", "Create", "the", "clone"]):
        with pytest.raises(SystemExit) as stop:
            main(argv)
        out = capsys.readouterr().out
        assert stop.value.code == 0 and out.startswith("getting started, Step 5. Create the clone"), argv


def test_main_refuses_a_topic_that_names_nothing_with_exit_2(docs: dict[str, topics.Document],
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stop:
        main(["help", "stauts"])
    seen = capsys.readouterr()
    assert stop.value.code == 2 and seen.out == ""
    assert seen.err.startswith("error: no section is named stauts\n") and "dfr help status" in seen.err


def test_the_guides_missing_say_how_to_install_them(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                    capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(topics, "DOCS", str(tmp_path / "docs"))
    with pytest.raises(ConfigError) as refused:
        topics.read()
    assert refused.value.what == f"the guides are not installed here ({tmp_path / 'docs'} is missing)"
    assert [c.text for c in refused.value.commands] == ["sudo sh ~/dfr/deploy/install.sh"]
    with pytest.raises(SystemExit) as stop:
        main(["help", "m"])
    assert stop.value.code == 2 and "the guides are not installed here" in capsys.readouterr().err
    (tmp_path / "docs").mkdir()
    with pytest.raises(ConfigError, match="holds neither the guide nor the runbook"):
        topics.read()


class _Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_a_section_pages_through_less_that_runs_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """In a terminal: less -FRXMK (one screen prints and returns), with LESSSECURE=1 (no shell
    escape, no editor, no file opened or saved), no history, and no LESSOPEN or LESS of the
    caller's (an input filter would run a command, an option undo -F)."""
    seen = tmp_path / "seen"
    less = tmp_path / "bin" / "less"
    less.parent.mkdir()
    less.write_text(f'#!/bin/sh\n{{ echo "args $*"; env | sort; echo ---; cat; }} > "{seen}"\n')
    less.chmod(0o755)
    monkeypatch.setenv("PATH", f"{less.parent}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("LESSOPEN", "|cat %s")
    monkeypatch.setenv("LESS", "-+F")
    monkeypatch.setenv("LESSSECURE", "0")
    out = _Terminal()
    topics.page("one\ntwo\n", out)
    assert out.getvalue() == ""
    head, body = seen.read_text().split("---\n", 1)
    assert body == "one\ntwo\n"
    lines = head.splitlines()
    assert lines[0] == "args -FRXMK"
    assert "LESSSECURE=1" in lines and "LESSHISTFILE=-" in lines
    assert not any(line.startswith(("LESSOPEN=", "LESS=")) for line in lines)


def test_a_section_is_printed_when_it_is_not_a_terminal_or_less_is_not_here(monkeypatch: pytest.MonkeyPatch,
                                                                            tmp_path: Path) -> None:
    out = io.StringIO()
    topics.page("one\n", out)
    assert out.getvalue() == "one\n"
    monkeypatch.setenv("PATH", str(tmp_path))
    out = _Terminal()
    topics.page("one\n", out)
    assert out.getvalue() == "one\n"


def test_a_topic_holds_the_terminal_unless_piped() -> None:
    """The asking guard: a section in less reads the terminal, so dfr help TOPIC ends its copy
    block; help status stays status's --help, which reads nothing."""
    assert surface.holds_terminal(["help", "Create the clone"])
    assert not surface.holds_terminal(["help", "Create the clone"], piped=True)
    assert not surface.holds_terminal(["help", "status"]) and not surface.holds_terminal(["help"])


def test_the_titles_drop_their_lead_and_tags() -> None:
    assert topics.title_of("Step 5. Create the clone [admin shell]") == ("Create the clone", None, None)
    assert topics.title_of("(m) Taking the fallback down") == ("Taking the fallback down", "m", None)
    assert topics.title_of("Part F. Taking the fallback down (runbook (m))") == ("Taking the fallback down", None,
                                                                                None)
    assert topics.title_of("5단계. 클론 만들기 (Create the clone) [admin shell]", korean=True) == (
        "클론 만들기", None, "Create the clone")
    # A step only some configurations take names them after its title.
    assert topics.title_of("Step 3b. Grant access to an existing database (only with `target.existing`)"
                           " [admin shell]") == ("Grant access to an existing database", None, None)
    assert topics.title_of("3b단계. 기존 데이터베이스에 접근 권한 주기 (Grant access to an existing database)"
                           " (`target.existing`일 때만) [admin shell]", korean=True) == (
        "기존 데이터베이스에 접근 권한 주기", None, "Grant access to an existing database")
    # A heading in a code block is no section.
    assert [s.title for s in topics.sections(["# A", "```", "# not one", "```", "## B"], topics.RUNBOOK)] == ["A", "B"]


@pytest.mark.parametrize("topic", ["getting started, Step 5. Create the clone", "Step 5. Create the clone",
                                   "(getting started, Step 5. Create the clone)",
                                   "Step 5. Create the clone [admin shell]"])
def test_a_citation_with_its_step_number_finds_its_section(docs: dict[str, topics.Document], topic: str) -> None:
    """The review of batch D, D-UX-3: a citation copied with its step number (a heading, an earlier
    version's screen) finds its section; since re-test batch 3 (Q-24) no screen prints one."""
    assert _shown(topics.resolve(topic, docs)) == [(topics.GUIDE, "Step 5. Create the clone [admin shell]")]


def test_every_heading_cited_as_written_finds_its_section(docs: dict[str, topics.Document]) -> None:
    """Each heading of the guide and the runbook, cited as written with its lead, finds a section
    of its title."""
    for file in (topics.GUIDE, topics.RUNBOOK):
        for section in docs[file].sections:
            found = topics.resolve(f"({topics.LABELS[file]}, {section.heading})", docs)
            assert found is not None and found.sections[0][1].title == section.title, section.heading
    assert _shown(topics.resolve("getting started, Part F. Taking the fallback down", docs))[0][0] == topics.GUIDE
    assert _shown(topics.resolve("(m) Taking the fallback down", docs))[0] == (topics.RUNBOOK,
                                                                              "(m) Taking the fallback down")


def test_the_first_lines_fit_76_columns_with_the_host_s_path(docs: dict[str, topics.Document]) -> None:
    """STYLE rule 40: dfr's own lines of dfr help keep to 76 columns (the review of batch D, D-UX-8):
    the heading's line and the file's, at the host's /opt/dsql-fallback-replicator/docs."""
    from dataclasses import replace

    from dsql_fallback_replicator.cli.output import cells

    host = Path("/opt/dsql-fallback-replicator/docs")
    for document in docs.values():
        moved = replace(document, path=host / document.file)
        for section in document.sections:
            lines = topics.section_text(moved, section).splitlines()
            head = lines[:lines.index(f"({moved.path})") + 1]
            assert len(head) <= 3 and all(cells(line) <= 76 for line in head), head


@pytest.mark.parametrize(("word", "groups"), [("reset", ["admin checkpoint reset", "admin state reset"]),
                                              ("replay", ["admin checkpoint replay", "admin dlq replay"])])
def test_an_action_of_two_admin_groups_names_each(docs: dict[str, topics.Document], word: str,
                                                  groups: list[str]) -> None:
    """The review of batch D, D-UX-9: dfr help reset offered admin checkpoint reset only; it names
    each, as dfr reset does, and gives the admin commands' help."""
    err = topics.refusal(word, docs)
    lines = err.why.splitlines()
    assert lines[0] == f"{word} is an action of 2 admin groups:"
    assert [line.split(":", 1)[0] for line in lines[1:3]] == groups
    assert [c.text for c in err.commands] == ["dfr admin --help"]


def _code_lines(document: topics.Document) -> set[str]:
    found, inside = set(), False
    for line in document.lines:
        if line.strip().startswith("```"):
            inside = not inside
        elif inside:
            found.add(line.rstrip())
    return found


def test_every_topic_is_a_76_column_screen_without_markdown(docs: dict[str, topics.Document]) -> None:
    """The 2026-12-19 retest, 44, 54, 55 and 35: what dfr help shows fits the 76 columns of the
    screens around it. Prose, list items, quotes and table rows are wrapped; a line is longer only
    when it keeps a code block's line as written or an inline code span whole (a command is never
    broken). No ``**`` or link targets of Markdown, no More: line, no ``#`` heading marks; a
    callout says its kind (``Warning:``). A code span keeps its backticks, whole on its line (the
    retest of 2026-12-20, 19)."""
    from dsql_fallback_replicator.cli.output import cells

    # The path each topic shows is the installed one: this checkout's can be any length.
    docs = {file: dataclasses.replace(document, path=INSTALLED / file) for file, document in docs.items()}
    texts: list[tuple[topics.Document, str]] = []
    for document in docs.values():
        texts += [(document, topics.section_text(document, section)) for section in document.sections]
    runbook = docs[topics.RUNBOOK]
    for code in sorted(topics.codes(runbook) | set(topics.paragraphs(runbook))):
        found = topics.resolve(code, docs)
        assert found is not None and found.code == code, code
        texts.append((runbook, topics.paragraph_text(found) if found.paragraph else topics.code_text(found)))
    spans = {document.file: {span.strip() for span in re.findall(r"(?<!`)`([^`]+)`(?!`)", "\n".join(document.lines))}
             for document in docs.values()}
    for document, text in texts:
        kept = _code_lines(document)
        for line in text.splitlines():
            if line in kept:
                continue
            assert "**" not in line and "](" not in line and not line.startswith(("#", "More:", "|")), line
            assert line.replace(" ` ", " ").count("`") % 2 == 0, line   # spans whole; the literal one alone
            if cells(line) > 76:
                # A span over a line break in the document is one line here: its spaces joined.
                whole = [span for span in spans[document.file] if span in line or " ".join(span.split()) in line]
                assert whole and cells(line) - max(cells(span) for span in whole) <= 12, line
    guide = topics.section_text(docs[topics.GUIDE], topics.resolve("Create the clone", docs).sections[0][1])
    assert "\n  Warning: `cutover_at` must be before " in guide
