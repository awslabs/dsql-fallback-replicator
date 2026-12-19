# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr help TOPIC`` (cli.topics): other35 and rank13-M of the 2026-12-09 CLI benchmark. The
screens cite a section by its title, the runbook's procedures by their letters and the checks by
their codes; the help shows that section of the guides and the runbook installed on the host,
from local files only, and a topic that names nothing says what is close."""

from __future__ import annotations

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
    # A title of both: the one the citation names first, the other under More:.
    assert [file for file, _ in _shown(topics.resolve("runbook, Taking the fallback down", docs))] == [
        topics.RUNBOOK, topics.GUIDE]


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


def test_a_code_prints_its_rows_with_the_tables_header(docs: dict[str, topics.Document],
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    found = topics.resolve("no_clone", docs)
    assert found is not None and found.code == "no_clone"
    text = topics.code_text(found)
    lines = text.splitlines()
    # The file on a line of its own (STYLE rule 40; D-UX-8); the rows as the runbook has them.
    assert lines[:2] == ["runbook, Why run does not start", f"({DOCS / topics.RUNBOOK})"]
    assert lines[2].startswith("| Code |") and all("`no_clone`" in line for line in lines[3:-1])
    assert lines[-1] == 'More: dfr help "Why run does not start"'


def test_a_code_with_a_paragraph_prints_the_paragraph(docs: dict[str, topics.Document],
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """Canonical 4 of the 2026-12-18 redesign: a screen's ``dfr help verify_mismatch`` gives what
    to do, the runbook's paragraph the code opens (``**`verify_mismatch`** (DEGRADED): …``), not
    the table rows that point to it; a code with no paragraph (no_clone) still shows its rows."""
    found = topics.resolve("verify_mismatch", docs)
    assert found is not None and found.code == "verify_mismatch" and found.paragraph is not None
    # The runbook's own lines, from the paragraph the code opens: whatever the runbook says in it
    # (its wording is the runbook's to change), under the title of the section it is in.
    document, section, paragraph = found.paragraph
    within, start, end = topics.paragraphs(docs[topics.RUNBOOK])["verify_mismatch"]
    assert document.file == topics.RUNBOOK and within == section and paragraph == tuple(document.lines[start:end])
    lines = topics.paragraph_text(found).splitlines()
    assert lines[:3] == [f"runbook, {section.title}", f"({DOCS / topics.RUNBOOK})", ""] and lines[3:] == list(paragraph)
    # Opened by the code: ``**`verify_mismatch`** (DEGRADED): …``.
    assert re.match(r"(?:\*\*)?`verify_mismatch`(?:\*\*)? \(DEGRADED\)", lines[3]), lines[3]
    # The paragraph only: it ends before the next code's paragraph, a table or a heading.
    assert not any(line.startswith(("#", "|", "**`verify_")) for line in lines[4:]) and lines[-1].strip()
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
        "Status reasons", "Why run does not start"}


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
    # The file on a line of its own: the first line fits 76 columns with the host's path (D-UX-8).
    assert lines[:2] == ["getting started, Step 5. Create the clone [admin shell]", f"({DOCS / topics.GUIDE})"]
    assert lines[2] == "### Step 5. Create the clone [admin shell]"
    inner = topics.sections(lines[2:], topics.GUIDE)        # outside its code blocks
    assert inner[0].level == 3 and all(other.level > 3 for other in inner[1:]) and text.endswith("\n")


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
