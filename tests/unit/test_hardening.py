# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Low-severity findings of the security review before publication: placeholders and % in names
and expressions, the size of reassembled images, configuration names written into printed SQL
and scripts, masking, and control characters in terminal output."""

from __future__ import annotations

import copy
import io
import json
import logging
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from dsql_fallback_replicator.apply.encoding import expression_placeholder
from dsql_fallback_replicator.cli import setup_cmd
from dsql_fallback_replicator.cli.output import printable
from dsql_fallback_replicator.config.model import MappingConfig, ReplicatorConfig
from dsql_fallback_replicator.logs import JsonFormatter, event
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import ColumnMapping, Conversion
from dsql_fallback_replicator.record.envelope import MAX_FRAGMENTS, EnvelopeError, parse_record
from dsql_fallback_replicator.sentinel import Sentinel
from dsql_fallback_replicator.supervisor import canary
from dsql_fallback_replicator.target.catalog import ColumnInfo

from .catalog_builders import col, snapshot, table
from .cdc_records import chunked
from .conftest import _MINIMAL

# --------------------------------------------------------------------------- % (driver placeholders)


def _expr(sql: str) -> ColumnMapping:
    info = ColumnInfo(name="d", ordinal=1, type="varchar", full_type="varchar(20)", nullable=True)
    return ColumnMapping(info, "d", "date", Conversion("raw", False), sql_expr=sql)


def test_a_literal_percent_is_doubled_only_where_the_driver_reads_it_back() -> None:
    expression = _expr("DATE_FORMAT({value}, '%Y-%m')")
    assert expression_placeholder(expression, "%s", double_percent=False) == "DATE_FORMAT(%s, '%Y-%m')"
    assert expression_placeholder(expression, "%s::date", double_percent=True) == "DATE_FORMAT(%s::date, '%%Y-%%m')"


def _derive(engine: str, source: Any, target: Any, **config: Any) -> Any:
    return derive_mappings(snapshot("dsql", "aurora-dsql", source), snapshot("target", engine, target),
                           MappingConfig(**config), engine).tables


def test_names_with_percent_are_not_replicated() -> None:
    src = table("app.odd", [col("id", "int8", nullable=False), col("a%s", "text")], ("id",))
    found = _derive("aurora-postgresql", src, src)["app.odd"]
    assert not found.replicable and any("contains %" in r for r in found.reasons)


def test_a_mysql_expression_with_percent_s_is_refused() -> None:
    src = table("app.t", [col("id", "int8", nullable=False), col("d", "date")], ("id",))
    tgt = table("app.t", [col("id", "bigint", nullable=False), col("d", "varchar", full_type="varchar(20)")], ("id",))
    refused = _derive("aurora-mysql", src, tgt, column_expressions={"app.t": {"d": "DATE_FORMAT({value}, '%s')"}})
    assert any("contains %s" in r for r in refused["app.t"].reasons)
    fine = _derive("aurora-mysql", src, tgt, column_expressions={"app.t": {"d": "DATE_FORMAT({value}, '%Y')"}})
    assert not any("contains %s" in r for r in fine["app.t"].reasons)


# --------------------------------------------------------------------------- reassembly size


def test_a_chunked_record_claiming_too_many_fragments_is_rejected() -> None:
    parse_record(chunked("app.orders", 1, "c1", MAX_FRAGMENTS, 0))
    with pytest.raises(EnvelopeError, match="above"):
        parse_record(chunked("app.orders", 1, "c1", MAX_FRAGMENTS + 1, 0))


# --------------------------------------------------------------------------- names in printed SQL and scripts


def _cfg(**sections: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return ReplicatorConfig.model_validate(data)


@pytest.mark.parametrize("section, field, value", [
    ("source", "cluster_id", "abc; rm -rf /"), ("source", "database_role", "Dfr"),
    ("source", "canary_schema", 'dfr"; DROP SCHEMA x; --'), ("target", "host", "db.example.com; curl x"),
])
def test_names_written_into_sql_and_scripts_must_be_plain(section: str, field: str, value: str) -> None:
    with pytest.raises(ValidationError):
        _cfg(**{section: {field: value}})


def test_printed_sql_quotes_other_names_from_the_configuration() -> None:
    cfg = _cfg(target={"database": "App-DB", "credentials": {"username": "run'user", "password_env": "PW"},
                       "admin_credentials": {"username": "dfr_admin", "password_env": "PW_ADMIN"}})
    sql = setup_cmd.render(cfg, "sql", "t.yaml")
    assert 'GRANT CREATE ON DATABASE "App-DB" TO dfr_admin;' in sql
    assert '"run\'user"' in sql
    mysql = _cfg(target={"engine": "aurora-mysql", "credentials": {"username": "o'k", "password_env": "PW"}})
    assert "CREATE USER 'o''k'@'%'" in setup_cmd.render(mysql, "sql", "t.yaml")


def test_the_canary_table_name_is_quoted() -> None:
    assert canary.table_name('a"b') == '"a""b"."_dfr_canary"'


# --------------------------------------------------------------------------- masking and terminal output


def test_a_secret_quoted_inside_a_log_field_is_masked() -> None:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    log = logging.getLogger("dsql_fallback_replicator.test_hardening")
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    try:
        event(log, logging.WARNING, 'driver said {"password": "hunter2"}', error='login {"password": "hunter2"}')
    finally:
        log.removeHandler(handler)
    line = stream.getvalue()
    assert "hunter2" not in line and json.loads(line)["error"] == 'login {"password": "***"}'


def test_the_sentinel_keeps_no_secret(tmp_path: Path) -> None:
    sentinel = Sentinel(tmp_path, "i-1", limit=1)
    assert sentinel.record_fatal("connect failed: postgresql://dfr_run:hunter2@db/app")
    assert "hunter2" not in "".join(p.read_text() for p in tmp_path.iterdir())


def test_control_characters_in_data_are_shown_as_escapes() -> None:
    assert printable("key \x1b[2J\x07 and\ttab\nnext") == "key \\x1b[2J\\x07 and\\ttab\nnext"


# --------------------------------------------------------------------------- column expressions and the file


@pytest.mark.parametrize("expression", [
    "SEC_TO_TIME({value} / 1000000)",
    "CONCAT('a;b -- c', {value})",
    "COALESCE({value}, 'it''s')",
    'CAST({value} AS "my type")',
    "({value})::jsonb #>> '{a,b}'",
])
def test_one_expression_around_the_value_is_accepted(expression: str) -> None:
    assert MappingConfig(column_expressions={"app.t": {"c": expression}}).column_expressions["app.t"]["c"] == expression


@pytest.mark.parametrize(("expression", "problem"), [
    ("{value} -- the rest", "a comment"),
    ("{value} /* x */", "a comment"),
    ("{value}; DROP TABLE t", "';'"),
    ("CONCAT('{value}')", "{value} inside quotes"),
    ("CONCAT('x, {value})", "{value} inside quotes"),
    ("CONCAT({value}, 'x)", "an unclosed '"),
    ("LOWER({value}", "an unclosed '('"),
    ("{value})", "a ')' without its '('"),
    ("REPLACE({value}, '\\\\', '')", "a backslash"),
    ("$$ ' $$ || {value}", "a dollar quote"),
    ("{value}\n", "a line break"),
])
def test_an_expression_that_reaches_beyond_itself_is_refused(expression: str, problem: str) -> None:
    with pytest.raises(ValidationError, match="one SQL expression around") as info:
        MappingConfig(column_expressions={"app.t": {"c": expression}})
    assert problem in str(info.value)


def test_a_mysql_comment_hash_in_an_expression_is_refused_outside_quotes() -> None:
    src = table("app.t", [col("id", "int8", nullable=False), col("d", "text")], ("id",))
    tgt = table("app.t", [col("id", "bigint", nullable=False), col("d", "varchar", full_type="varchar(20)")], ("id",))
    refused = _derive("aurora-mysql", src, tgt, column_expressions={"app.t": {"d": "CONCAT({value}) # x"}})
    assert any("starts a comment" in r for r in refused["app.t"].reasons)
    fine = _derive("aurora-mysql", src, tgt, column_expressions={"app.t": {"d": "CONCAT('#', {value})"}})
    assert not any("starts a comment" in r for r in fine["app.t"].reasons)


@pytest.mark.parametrize(("mode", "said"), [(0o664, "its group"), (0o646, "every user")])
def test_a_configuration_file_others_can_change_is_refused(tmp_path: Path, mode: int, said: str) -> None:
    from dsql_fallback_replicator.config.loader import load_config
    from dsql_fallback_replicator.errors import ConfigError

    path = tmp_path / "config.yaml"
    path.write_text(json.dumps(_MINIMAL))
    path.chmod(0o640)
    load_config(path)
    path.chmod(mode)
    with pytest.raises(ConfigError, match=f"can be changed by {said}"):
        load_config(path)


# --------------------------------------------------------------------------- the clone script's host step


def _clone_script() -> str:
    from .setup_harness import INSTANCE, clone_config

    return setup_cmd.render_clone(clone_config(), "/etc/dsql-fallback-replicator/config.yaml", role="dfr-host",
                                  instance_id=INSTANCE, host_groups=["sg-0aaa1111bbbb2222c"])


def test_an_answer_with_quotes_never_reaches_the_host(tmp_path: Path) -> None:
    """The host step goes to Session Manager as JSON the script builds, and runs there as root: an
    endpoint with a " or a \\ (none is expected) is no host name, so the script stops before it
    writes dfr-reach.json and dfr-host-config.json (security review F3; test_clone_teardown_guards)."""
    from .setup_harness import run_script

    odd = 'odd"name\\x.example.com'
    ran = run_script(_clone_script(), tmp_path, [f"*Endpoint*) printf '%s\\n' '{odd}';;"])
    assert ran.code == 1 and "is not a host name" in " ".join(ran.err.split()), ran.err
    assert not (tmp_path / "dfr-host-config.json").exists() and not (tmp_path / "dfr-reach.json").exists()


def test_a_value_on_the_run_line_stays_one_word(tmp_path: Path) -> None:
    """A value given on the run line (SOURCE_CLUSTER=... ./dfr-run clone) is a placeholder the
    guards refuse before anything is asked, or one word in every call, never shell code."""
    from .setup_harness import run_script

    ran = run_script(_clone_script(), tmp_path / "placeholder", env={"FALLBACK_CLUSTER": "<clone>"})
    assert ran.code == 1 and ran.calls == [] and "next: [admin shell] fill in FALLBACK_CLUSTER, then run it again:" in ran.err
    assert "    cd ~/dfr-setup && FALLBACK_CLUSTER='<clone>' ./dfr-run clone\n" in ran.err
    ran = run_script(_clone_script(), tmp_path / "code", env={"SOURCE_CLUSTER": "app; touch pwned"})
    assert not (tmp_path / "code" / "pwned").exists()
    assert any("--source-db-cluster-identifier app; touch pwned --db-cluster-identifier" in c for c in ran.calls)
