# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr configure``: the configuration from a few questions (D109), installed by itself (S16).

The guide had operators type a printf block with six ``<...>`` values, half of which the host
already knows. Here the Region and the account come from the instance metadata service, the
clone's endpoint is derived from the original cluster's (a clone shares its ``cluster-<id>``),
the CDC stream id is left out (init finds it by the Kinesis stream) and the default setup is
the DSQL ``admin`` role and the target's admin user secret, so nothing is to create on either
database. The questions go to stderr; each accepted answer goes into the activity record too
(``(Enter)`` for a default taken), never a password.

Where it writes (§6.1, ``ConfigTarget``): through the wrapper, as root, the service's file
(root:dfr 0640); the program with FILE (a workstation, a rehearsal), FILE as the caller. With no
configuration installed (§6.2) it writes the file right after the last answer (the env file's
password too, asked twice), without ever writing over one (``config_write.install_main``), and
prints ``done: the configuration is written, for …`` and the admin shell's block: writing it
changes nothing in AWS and ``dfr configure`` or ``dfr config set`` undo it, so nothing is asked
(the 2026-12-18 redesign, decision 2). The values it wrote are in the activity record. With one
installed (§6.3) the questions take their defaults from it, the keys dfr setup clone's drop-in sets
are kept, and the answers that differ become edits of ``<stem>.d/90-local.yaml``, written after
the last answer: the operator's ``config.yaml`` is never rewritten. The end's ``next:`` is bare
dfr's for the state the write leaves. On a host whose fallback is taken down (or between the
teardown's two parts) it refuses before the first question, with bare dfr's next step (R-01).

``configure --rehearsal NAME`` (batch D, other3: D13): a rehearsal's file,
/etc/dsql-fallback-replicator/NAME.yaml, from the service's ``config.yaml`` (its own values, never
``config.d``'s): another target (``<clone_of>-NAME``), no SNS topic, its own CloudWatch namespace,
no ``baseline.cutover_at`` (the rehearsal clone's script pins one). It never writes over a file
or an earlier ``NAME.d``, refuses while the service or a background resync runs, shows the file's
values and asks ``yes`` (without a terminal, the preview only: exit 2). ``dfr --config NAME``
then runs with it (deploy/dfr).

Standard output a regular file (``dfr configure > config.yaml``, the older form): the file is
printed there as before, nothing is installed, and the end (on stderr) says it is written, not
installed yet, with the one block that checks and installs it. A pipe: refused (exit 2), so that
nothing is asked behind ``| tee``. ``configure --example`` prints every setting with its
explanation.
"""

from __future__ import annotations

import copy
import dataclasses
import getpass as _getpass
import os
import pwd
import re
import shutil
import stat
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, TextIO, Union

import yaml

from .. import __version__, activity, envfile, systemd
from ..config import paths
from ..config import write as config_write
from ..config.layers import (
    CLONE_DROP_IN,
    LOCAL_DROP_IN,
    ConfigInvalid,
    Layer,
    LoadedConfig,
    drop_in_dir,
    drop_in_layers,
    load_layers,
    write_commands,
)
from ..config.model import SECRET_NAME, SECRET_PREFIX, BaselineConfig, ReplicatorConfig, rds_endpoint
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import (
    BINARY,
    HOST_CONFIG,
    Command,
    admin_shell_setup,
    context_file,
    context_name,
    dfr,
    install_config_command,
    plain_path,
    quote,
)
from . import surface
from .output import (
    NO_TERMINAL,
    blocker_row,
    cells,
    copy_block,
    glued,
    look_row,
    next_block,
    prose_lines,
    skeleton,
    state_line,
    unglued,
    wrap,
)
from .prompt import DRY_RUN, GO, Gate, confirm_question, drop_pending_input, going, read_answer, through
from .prompt import Ask as Question
from .report import Report, print_report

# Every printed line, the questions too (S27).
WIDTH = 76
# A line of the activity record, which dfr logs --activity --output prints after "    | ".
RECORD_WIDTH = WIDTH - 6
# The wrapper sets it: dfr configure writes the service's file, as root.
WRAPPER_ENV = "DFR_WRAPPER"
# The rehearsal's question (dfr configure --rehearsal NAME), in the one question form (conventions
# §4). The first install and the edits ask nothing since the 2026-12-18 redesign (decision 2:
# writing the file changes nothing in AWS, and dfr configure or dfr config set undo it).
INSTALL_WORD = "yes"
# The rehearsal's end (line 1), longest form first.
REHEARSAL_WRITTEN = "the rehearsal's configuration is written"
# The interview's first line names its mode (R-01: a new configuration and a change of the installed
# one could pass for each other).
INTRO_NEW = "a new configuration: Enter takes the answer in [brackets]"
INTRO_EDIT = "changing the configuration: Enter keeps the value in [brackets]"
# The first install's next step: the admin shell's block, in the one wording every screen that gives
# it uses (canonical 2, CRIT-10: host_state.AWS_BLOCK_NOTE's words since the 2026-12-18 redesign).
SETUP_LABEL = "create the AWS resources"
NEXT_SETUP = f"next: [admin shell] {SETUP_LABEL}:"
# Line 1 after the first install names the kind of target it was written for: what the removed
# preview's rows let a person catch (a wrong answer 2).
WRITTEN = "the configuration is written"
FOR_CLONE = f"{WRITTEN}, for a clone made on the cut over day"
# The R-01 refusals before the first question (canonical 1): bare dfr's state, configure's lead.
# Between the two parts line 1 is bare dfr's own after "refused:" (its "not yet:" taken off).
TAKEN_DOWN = "this host's fallback is taken down"
HALFWAY = "a teardown stopped halfway on this host"
AWS_PART_LABEL = "delete the AWS resources"
FINISH_HOST_PART = "finish the teardown on this host"
# The live line while bare dfr's reads choose the edit's next: (erased after them).
READING = "reading where the host stands"

_REGION = re.compile(r"^[a-z]{2}(-[a-z]+)+-\d+$")
_ACCOUNT = re.compile(r"^\d{12}$")
_CLUSTER_ID = re.compile(r"^[a-z0-9]{20,40}$")
_STREAM = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
_IDENTIFIER = re.compile(r"^[a-zA-Z](?!.*--)[a-zA-Z0-9-]{0,62}(?<!-)$")
_ENDPOINT = re.compile(r"^(?P<name>[a-zA-Z][a-zA-Z0-9-]*)\.cluster-(?P<id>[a-z0-9]+)\.(?P<region>[a-z0-9-]+)"
                       r"\.rds\.amazonaws\.com$")
# A database that exists now (batch F, NC-10): a cluster's writer endpoint or an RDS instance's, in
# the commercial, GovCloud and China partitions.
_EXISTING_ENDPOINT = re.compile(r"^(?P<name>[a-zA-Z][a-zA-Z0-9-]*)\.(?P<cluster>cluster-)?(?P<id>[a-z0-9]+)\."
                                r"(?P<region>[a-z0-9-]+)\.rds\.amazonaws\.com(\.cn)?$")
# The configuration's own (F4): an answer it would refuse is asked again here, not at the end.
_SECRET_START = re.compile(SECRET_PREFIX)
_SECRET = re.compile(SECRET_PREFIX + SECRET_NAME)
# Secrets Manager ends every secret's ARN with "-" and six random characters.
_SECRET_FULL = re.compile(SECRET_PREFIX + SECRET_NAME + "-[A-Za-z0-9]{6}")
_KINESIS = re.compile(r"^arn:aws[a-z-]*:kinesis:(?P<region>[a-z0-9-]+):(?P<account>\d{12}):stream/(?P<stream>.+)$")
_SNS = re.compile(r"^arn:aws[a-z-]*:sns:[a-z0-9-]+:\d{12}:[A-Za-z0-9_-]{1,256}(\.fifo)?$")
ENV_FILE = "/etc/dsql-fallback-replicator/env"
_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
# The answer that takes a value away (the SNS topic): Enter keeps what is there.
NONE = "none"
# One line each (the 2026-12-18 redesign): what the alerts say is the runbook's and getting
# started's, and the prepare preview names the stream it creates.
SNS_QUESTION = "SNS topic ARN for alerts (empty: no alerts)"
# With a topic installed, Enter keeps it: the word none takes it away.
SNS_QUESTION_KEEP = "SNS topic ARN for alerts (none: no alerts)"
KINESIS_QUESTION = "Kinesis stream for the CDC records"
CLONE_QUESTION = "Name for the clone"
SCHEMAS_QUESTION = "DSQL schemas to replicate, comma-separated"
# Without an installed list Enter takes every schema; with one Enter keeps it (no parenthesis then).
SCHEMAS_ALL = " (empty: all)"
# What the record says for a question answered with Enter (its default taken).
ENTER_TAKEN = "(Enter)"
# The mark of a shortened default (``[…:secret:<name>]``); an answer that starts with it is a copy.
ELIDED = "…"
# The keys the questions set: with a configuration installed, only these are compared.
CREDENTIAL_KEYS = ("target.credentials.secret_arn", "target.credentials.username", "target.credentials.password_env",
                   "target.credentials.iam_auth")
# The target's place, which each branch of the choice owns (NC-14): only the keys of the branch that
# ran are compared with the installed values.
BASELINE_KEYS = ("baseline.mode", "baseline.start", "baseline.cutover_at")
PLACE_KEYS = ("target.host", "target.clone_of", "target.existing", "target.platform", *BASELINE_KEYS)
ASKED_KEYS = ("target.engine", "source.kinesis_stream_arn", "source.cluster_id", "target.host", "target.clone_of",
              "target.existing", "target.platform", *BASELINE_KEYS,
              "target.database", *CREDENTIAL_KEYS, "mapping.include_schemas", "observability.sns_topic_arn")
# The choice (NC-08): its question, and the line that takes its place with --target-host.
CHOICE_QUESTION = ("Where does the replicator write?\n"
                   "  1) a clone of the original Aurora cluster, made on the cut over day\n"
                   "  2) a database that exists now, used as it is (no clone)\n"
                   "Type 1 or 2")
TARGET_HOST_LINE = "· the target: {id}, a database that exists now (--target-host; no clone)"
ENGINE_QUESTION = "Target engine (aurora-mysql or aurora-postgresql)"
ENGINE_HINTED = ("Target engine (aurora-mysql: Aurora or RDS for MySQL; aurora-postgresql: Aurora or RDS for "
                 "PostgreSQL)")
EXISTING_ENDPOINT_QUESTION = ("Writer endpoint of that database (a cluster's writer endpoint or an RDS instance's "
                              "endpoint)")
BASELINE_QUESTION = ("Does {id} hold what DSQL held at the cut over?\n"
                     "  1) no: the first load copies every table from DSQL (snapshot)\n"
                     "  2) yes, unchanged since the cut over (the original itself, for example): replication starts "
                     "at that time (declared)\n"
                     "Type 1 or 2")
CUTOVER_QUESTION = "Time of the cut over, when the last write reached {id} (UTC, such as 2026-11-20T09:00:00Z)"
CLONE_CONFIGURED = ("a clone is configured (config.d/50-clone.yaml): take that fallback down first (getting started, "
                    "Taking the fallback down)")


class Said(str):
    """A question's refusal that is a sentence of its own: shown as it is, not after ``expected``."""


def _region_refusal(target: str, stream: str) -> Said:
    return Said(f"the target is in {target} and the Kinesis stream in {stream}: dfr's resources and the target are "
                "in one Region")


def endpoint_refusal(host: str) -> Optional[str]:
    """Why ``host`` is not the writer endpoint of a database that exists now (NC-10), or None:
    a reader endpoint, a custom endpoint and an RDS Proxy endpoint are told apart first."""
    lower = host.lower()
    if ".cluster-ro-" in lower:
        return "a reader endpoint: the replicator writes; give the writer endpoint (<name>.cluster-<id>…)"
    if ".cluster-custom-" in lower:
        return "a custom endpoint: give the cluster's writer endpoint"
    if ".proxy-" in lower:
        return "an RDS Proxy endpoint: give the database's own endpoint"
    if _EXISTING_ENDPOINT.match(host) is None:
        return ("<name>.cluster-<id>.<region>.rds.amazonaws.com, or an RDS instance's "
                "<name>.<id>.<region>.rds.amazonaws.com")
    return None


def _endpoint_check(host: str) -> Optional[str]:
    """The endpoint question's check: a refusal of a kind of endpoint as a sentence, the form as
    what is expected."""
    refusal = endpoint_refusal(host)
    if refusal is None or refusal.startswith("<"):
        return refusal
    return Said(f"{host} is {refusal}")


def target_host_refusal(host: str) -> Optional[ConfigError]:
    """``--target-host HOST`` that is no writer endpoint (exit 2, before the first question)."""
    refusal = endpoint_refusal(host)
    if refusal is None:
        return None
    said = f"give {refusal}" if refusal.startswith("<") else refusal
    return ConfigError(f"--target-host {host}: {said}", why="dfr configure asked nothing and wrote nothing",
                       exit_code=ExitCode.CONFIG_ERROR)

Ask = Callable[[str, Optional[str], Callable[[str], Optional[str]]], str]


class Installed:
    """The installed configuration, as the questions use it: a key's value as an answer, and
    whether the clone's drop-in sets it (then it is shown, not asked)."""

    def __init__(self, loaded: LoadedConfig) -> None:
        self.loaded = loaded

    def value(self, dotted: str) -> Any:
        return self.loaded.value_of(paths.split(dotted))

    def text(self, dotted: str) -> Optional[str]:
        value = self.value(dotted)
        if value is None:
            return None
        if isinstance(value, list):
            return ",".join(str(item) for item in value)
        return config_write.value_text(value)

    def kept_by(self, dotted: str) -> Optional[str]:
        """Who wrote the clone's drop-in when it sets ``dotted`` (``dfr setup clone``), or None.
        A key of 90-local.yaml is asked like the others: the dfr config set command an answer
        becomes writes that file again."""
        origin = self.loaded.origin(dotted)
        if origin.drop_in != CLONE_DROP_IN:
            return None
        layer = self.loaded.layer(origin.drop_in)            # type: ignore[arg-type]
        return (layer.written_by if layer is not None else None) or f"config.d/{origin.drop_in}"


def interview(ask: Ask, place: Optional[tuple[str, str]], *, installed: Optional[Installed] = None,
              say: Optional[Callable[[str], None]] = None, target_host: Optional[str] = None,
              now: Optional[datetime] = None) -> dict[str, Any]:
    """The configuration as a dictionary, from the answers. ``ask(prompt, default, check)``
    returns an answer ``check`` accepts (``check`` returns why not, or None). ``installed``: the
    defaults come from it, and the keys the clone's drop-in sets are told through ``say`` and kept.
    ``target_host`` (``--target-host``, batch F): a database that exists now, given before the
    questions, which then ask neither the choice nor the endpoint. ``now``: the clock a declared
    cut over time is checked against."""
    tell = say or (lambda text: None)
    endpoint = _EXISTING_ENDPOINT.match(target_host) if target_host is not None else None

    def one_of(*choices: str) -> Callable[[str], Optional[str]]:
        return lambda answer: None if answer in choices else f"one of {', '.join(choices)}"

    def matching(pattern: re.Pattern[str], what: str) -> Callable[[str], Optional[str]]:
        return lambda answer: None if pattern.match(answer) else what

    def kept(title: str, *keys: str) -> bool:
        """With a configuration installed: the keys the clone's drop-in sets are kept, and said so in
        one line (``Fallback target: the clone app-fallback (kept, not asked)``); who set them and
        the whole value go to the record."""
        if installed is None:
            return False
        by = [(key, installed.kept_by(key)) for key in keys]
        if not any(writer for _, writer in by):
            return False
        for key, writer in by:
            text = installed.text(key)
            if writer and text is not None:
                tell(kept_line(title, key, text))
                # The value alone on its line (a host or an ARN is one word): the record's lines
                # fit 76 cells under the log's prefix.
                activity.keep(f"  {key} (set by {writer})\n    {text}")
        return True

    def default(key: str, fallback: Optional[str]) -> Optional[str]:
        found = installed.text(key) if installed is not None else None
        return found if found is not None else fallback

    if kept("Target engine", "target.engine"):
        engine = installed.value("target.engine")                           # type: ignore[union-attr]
    else:
        engine = ask(ENGINE_HINTED if endpoint is not None else ENGINE_QUESTION, default("target.engine", None),
                     one_of("aurora-mysql", "aurora-postgresql"))
    kinesis_kept = kept("Kinesis stream", "source.kinesis_stream_arn")
    parts = _KINESIS.match(default("source.kinesis_stream_arn", "") or "")
    if not kinesis_kept and endpoint is not None:
        # --target-host: the Region is the endpoint's (NC-09), and another is refused.
        there = endpoint["region"]
        region_form = matching(_REGION, "a Region such as ap-northeast-2")
        region = ask("AWS Region", there, lambda answer: region_form(answer) or (
            None if answer == there else _region_refusal(there, answer)))
        account = ask("AWS account id", parts["account"] if parts else place[1] if place else None,
                      matching(_ACCOUNT, "12 digits"))
    elif not kinesis_kept:
        region = ask("AWS Region", parts["region"] if parts else place[0] if place else None,
                     matching(_REGION, "a Region such as ap-northeast-2"))
        account = ask("AWS account id", parts["account"] if parts else place[1] if place else None,
                      matching(_ACCOUNT, "12 digits"))
    if kept("Aurora DSQL cluster", "source.cluster_id"):
        cluster = installed.value("source.cluster_id")                      # type: ignore[union-attr]
    else:
        cluster = ask("Aurora DSQL cluster id", default("source.cluster_id", None),
                      matching(_CLUSTER_ID, "the cluster id, such as exampleclusterid0123456789"))
    if kinesis_kept:
        kinesis = installed.value("source.kinesis_stream_arn")              # type: ignore[union-attr]
        found_stream = _KINESIS.match(kinesis or "")
        stream_region = found_stream["region"] if found_stream else None
    else:
        stream_region = region
        stream = ask(KINESIS_QUESTION, parts["stream"] if parts else "dfr-cdc",
                     matching(_STREAM, "a stream name: letters, digits, _ . -"))
        kinesis = f"arn:aws:kinesis:{region}:{account}:stream/{stream}"
    target: dict[str, Any] = {"engine": engine}
    baseline: Optional[dict[str, Any]] = None
    if kept("Fallback target", "target.host", "target.clone_of"):
        target["host"] = installed.value("target.host")                     # type: ignore[union-attr]
        if installed.value("target.clone_of") is not None:                  # type: ignore[union-attr]
            target["clone_of"] = installed.value("target.clone_of")         # type: ignore[union-attr]
    else:
        answers = _target_place(ask, installed, matching, stream_region=stream_region, target_host=target_host,
                                tell=tell, now=now)
        baseline = answers.pop("baseline", None)
        target.update(answers)
    if engine == "aurora-postgresql":
        if kept("PostgreSQL database", "target.database"):
            target["database"] = installed.value("target.database")         # type: ignore[union-attr]
        else:
            target["database"] = ask("PostgreSQL database that holds the tables", default("target.database",
                                                                                          "postgres"),
                                     matching(_SCHEMA, "a database name"))
    if kept("Target password", *CREDENTIAL_KEYS):
        target["credentials"] = {key.rsplit(".", 1)[1]: installed.value(key)       # type: ignore[union-attr]
                                 for key in CREDENTIAL_KEYS                            # iam_auth's False is none
                                 if installed.value(key) not in (None, False)}  # type: ignore[union-attr]
    else:
        target["credentials"] = _credentials(ask, engine, installed, matching, existing=target.get("existing"))
    if kept("DSQL schemas", "mapping.include_schemas"):
        schemas = default("mapping.include_schemas", "") or ""
    else:
        listed = default("mapping.include_schemas", "")
        schemas = ask(SCHEMAS_QUESTION + ("" if listed else SCHEMAS_ALL), listed,
                      lambda answer: None if all(_SCHEMA.match(s.strip()) for s in answer.split(",") if s.strip())
                      else "schema names separated by commas")
    if kept("SNS topic", "observability.sns_topic_arn"):
        topic: Optional[str] = installed.value("observability.sns_topic_arn")  # type: ignore[union-attr]
    else:
        now = default("observability.sns_topic_arn", "")
        answer = ask(SNS_QUESTION_KEEP if now else SNS_QUESTION, now, _sns_topic)
        topic = None if answer in ("", NONE) else answer
    data: dict[str, Any] = {
        "source": {
            "cluster_id": cluster,
            "kinesis_stream_arn": kinesis,
            # The admin role needs no DSQL role or grant first; init creates the canary schema.
            "database_role": "admin",
        },
        "target": target,
    }
    if baseline is not None:
        data["baseline"] = baseline
    included = [s.strip() for s in schemas.split(",") if s.strip()]
    if included:
        data["mapping"] = {"include_schemas": included}
    if engine == "aurora-mysql":
        # DSQL keeps microseconds; MySQL DATETIME columns without fractional digits refuse them.
        data["policy"] = {"fractional_seconds": "round"}
    if topic:
        data["observability"] = {"sns_topic_arn": topic}
    ReplicatorConfig.model_validate(data)       # what the answers make is a valid configuration
    return data


Matching = Callable[[re.Pattern[str], str], Callable[[str], Optional[str]]]


def _rds_host_without_clone(installed: Optional[Installed]) -> bool:
    """An RDS endpoint installed as target.host with neither key: a database that exists now, likely."""
    if installed is None or installed.value("target.clone_of") is not None:
        return False
    return rds_endpoint(installed.text("target.host") or "")


def _existing_installed(installed: Optional[Installed]) -> bool:
    return installed is not None and installed.value("target.existing") is not None


def _target_place(ask: Ask, installed: Optional[Installed], matching: Matching, *, stream_region: Optional[str],
                  target_host: Optional[str], tell: Callable[[str], None], now: Optional[datetime]) -> dict[str, Any]:
    """Where the replicator writes (NC-08): the choice, then the clone's two questions (answer 1,
    byte for byte as before) or a database that exists now (answer 2). ``--target-host`` answers
    the choice and the endpoint: a line says so instead."""
    if target_host is not None:
        found = _EXISTING_ENDPOINT.match(target_host)
        assert found is not None
        # Wrapped at 76 with a hang of 2: an identifier may have 63 characters (F-UX-13).
        for line in wrap(TARGET_HOST_LINE.format(id=found["name"]), WIDTH, subsequent_indent="  ", orphans=False):
            tell(line)
        if stream_region is not None and found["region"] != stream_region:
            raise ConfigError(_region_refusal(found["region"], stream_region),
                              why="dfr configure wrote nothing", exit_code=ExitCode.CONFIG_ERROR)
        return _existing_answers(ask, installed, matching, stream_region=stream_region, now=now, host=target_host)
    default = "2" if _existing_installed(installed) or _rds_host_without_clone(installed) else "1"
    choice = ask(CHOICE_QUESTION, default, lambda answer: None if answer in ("1", "2") else "1 or 2")
    if choice == "1":
        return _target_answers(ask, installed, matching)
    return _existing_answers(ask, installed, matching, stream_region=stream_region, now=now)


def _existing_answers(ask: Ask, installed: Optional[Installed], matching: Matching, *,
                      stream_region: Optional[str], now: Optional[datetime], host: Optional[str] = None
                      ) -> dict[str, Any]:
    """A database that exists now (NC-09 to NC-12, NC-14): its writer endpoint, in the Region of
    dfr's resources; ``target.existing`` its identifier; ``platform: rds`` for an instance's
    endpoint (a cluster's keeps the installed platform); and the baseline question's keys."""
    if host is None:
        mine = _existing_installed(installed) or _rds_host_without_clone(installed)
        before = installed.text("target.host") if installed is not None and mine else None

        def check(answer: str) -> Optional[str]:
            problem = _endpoint_check(answer)
            if problem is not None:
                return problem
            found = _EXISTING_ENDPOINT.match(answer)
            assert found is not None
            if not _IDENTIFIER.match(found["name"]):
                return "an endpoint whose first part is the database's identifier (letters, digits, -)"
            if stream_region is not None and found["region"] != stream_region:
                return _region_refusal(found["region"], stream_region)
            return None

        host = ask(EXISTING_ENDPOINT_QUESTION, before, check)
    found = _EXISTING_ENDPOINT.match(host)
    assert found is not None
    answers: dict[str, Any] = {"host": host, "existing": found["name"]}
    if not found["cluster"]:
        answers["platform"] = "rds"
    answers["baseline"] = _baseline_answers(ask, installed if _existing_installed(installed) else None,
                                            found["name"], now=now)
    return answers


def _baseline_answers(ask: Ask, installed: Optional[Installed], existing_id: str, *,
                      now: Optional[datetime] = None) -> dict[str, Any]:
    """Whether the database held what DSQL held at the cut over (NC-52): no, the first load copies
    every table (snapshot, the default: always correct); yes, replication starts at the cut over
    time, which only the person knows (declared). ``installed``: an existing-mode configuration's,
    whose answer is the default."""
    from ..config.model import cutover_hint, cutover_refusal
    from ..source.retention import AHEAD, cutover_doubt

    default = "2" if installed is not None and installed.value("baseline.mode") == "declared" else "1"
    answer = ask(BASELINE_QUESTION.format(id=existing_id), default,
                 lambda answer: None if answer in ("1", "2") else "1 or 2")
    if answer == "1":
        return {"mode": "snapshot"}
    clock = now or datetime.now(timezone.utc)

    def check(text: str) -> Optional[str]:
        refusal = cutover_refusal(text)
        if refusal is not None:
            return Said(f"{refusal}: {cutover_hint(refusal)}")
        try:
            moment = BaselineConfig.model_validate({"mode": "declared", "start": "at-timestamp",
                                                    "cutover_at": text}).cutover_at
        except ValueError as exc:
            return Said(str(exc).split("\n")[-1].strip() or "not a time")
        doubt = cutover_doubt(moment, stream_created_at=None, now=clock, declared=False)
        if doubt is not None and doubt.code == AHEAD:
            return f"a time that is not in the future (now is {clock:%Y-%m-%d %H:%M} UTC)"
        return None

    before = installed.text("baseline.cutover_at") if installed is not None else None
    text = ask(CUTOVER_QUESTION.format(id=existing_id), before, check)
    moment = BaselineConfig.model_validate({"mode": "declared", "start": "at-timestamp", "cutover_at": text}).cutover_at
    assert moment is not None
    return {"mode": "declared", "start": "at-timestamp", "cutover_at": f"{moment:%Y-%m-%dT%H:%M:%SZ}"}


def _target_answers(ask: Ask, installed: Optional[Installed],
                    matching: Callable[[re.Pattern[str], str], Callable[[str], Optional[str]]]) -> dict[str, Any]:
    """The original cluster's endpoint and the clone's name: the target's host and clone_of."""
    original_default = clone_default = None
    if installed is not None:
        host = _ENDPOINT.match(installed.text("target.host") or "")
        clone_of = installed.text("target.clone_of")
        if host and clone_of:
            original_default = f"{clone_of}.cluster-{host['id']}.{host['region']}.rds.amazonaws.com"
            clone_default = host["name"]
    original = ask("Writer endpoint of the original Aurora cluster",
                   original_default, matching(_ENDPOINT, "<cluster>.cluster-<id>.<region>.rds.amazonaws.com"))
    found = _ENDPOINT.match(original)
    assert found is not None
    identifier = matching(_IDENTIFIER, "a cluster identifier: letters, digits, -")
    clone = ask(CLONE_QUESTION, clone_default or f"{found['name']}-fallback",
                lambda answer: (f"a name other than the original's ({found['name']}): the replicator writes only to "
                                "the clone") if answer.lower() == found["name"].lower() else identifier(answer))
    return {"host": f"{clone}.cluster-{found['id']}.{found['region']}.rds.amazonaws.com", "clone_of": found["name"]}


def _credentials(ask: Ask, engine: str, installed: Optional[Installed],
                 matching: Callable[[re.Pattern[str], str], Callable[[str], Optional[str]]], *,
                 existing: Optional[str] = None) -> dict[str, Any]:
    """Where run reads the target's password: the admin user's secret, or the env file. With
    ``existing`` (a database that exists now, NC-13, NC-53): the account the replicator uses on
    it, a dedicated one by preference, and on PostgreSQL IAM database authentication too."""
    now = installed.text if installed is not None else (lambda key: None)
    if existing is not None:
        return _existing_credentials(ask, engine, installed, matching, existing)
    how = ask("Where should the replicator read the target's password?\n"
              "  1) the admin user's Secrets Manager secret: its ARN comes next\n"
              f"  2) the env file {ENV_FILE}\n"
              "Type 1 or 2", "2" if now("target.credentials.password_env") else "1", _password_source)
    if how == "1":
        # The original cluster's secret: the clone inherits its admin user. The clone's script gives the
        # clone a secret of its own only when this one is RDS-managed (rds!…: RDS rotates only the
        # original's password), and says which it keeps (re-test Q-17).
        secret = ask("ARN of the original cluster's admin user secret", now("target.credentials.secret_arn"),
                     _secret_arn)
        return {"secret_arn": secret}
    user = ask("Admin user name", now("target.credentials.username")
               or ("postgres" if engine == "aurora-postgresql" else "admin"), matching(_SCHEMA, "a user name"))
    variable = ask(f"Name of the variable in {ENV_FILE} that holds the password (a name, not a path)",
                   now("target.credentials.password_env") or "DFR_TARGET_PASSWORD", _env_variable)
    return {"username": user, "password_env": variable}


def _existing_credentials(ask: Ask, engine: str, installed: Optional[Installed], matching: Matching,
                          existing: str) -> dict[str, Any]:
    """The account on a database that exists now. Its secret is the default only when the installed
    configuration is in existing mode already: a clone configuration's is the original's master
    user's (NC-13)."""
    mine = _existing_installed(installed)
    now = installed.text if installed is not None and mine else (lambda key: None)
    iam = engine == "aurora-postgresql"
    lines = ["Where should the replicator read the target's password?",
             "  1) a Secrets Manager secret: its ARN is the next question",
             f"  2) the env file {ENV_FILE}: the user name and the variable's name come next"]
    if iam:
        lines.append("  3) IAM database authentication: the user name comes next")
    lines.append("Type 1, 2 or 3" if iam else "Type 1 or 2")
    if iam and mine and installed is not None and installed.value("target.credentials.iam_auth"):
        default = "3"
    elif installed is not None and installed.text("target.credentials.password_env"):
        default = "2"
    else:
        default = "1"
    how = ask("\n".join(lines), default, lambda answer: _password_source(answer, iam=iam))
    if how == "1":
        # What the access script accepts (F-UX-08): it refuses the master user's secret unless
        # MASTER_SECRET=yes.
        # No guide citation (the 2026-12-18 redesign: none on a default screen).
        secret = ask(f"ARN of the secret of a dedicated account for the replicator on {existing} (dfr setup sql "
                     f"prints its statements for {existing}'s owner); the access script refuses the master "
                     "user's secret unless MASTER_SECRET=yes",
                     now("target.credentials.secret_arn"), _secret_arn)
        return {"secret_arn": secret}
    user = ask(f"User name of the account the replicator uses on {existing}", now("target.credentials.username"),
               matching(_SCHEMA, "a user name"))
    if how == "3":
        return {"iam_auth": True, "username": user}
    variable = ask(f"Name of the variable in {ENV_FILE} that holds the password (a name, not a path)",
                   (installed.text("target.credentials.password_env") if installed is not None else None)
                   or "DFR_TARGET_PASSWORD", _env_variable)
    return {"username": user, "password_env": variable}


def _password_source(answer: str, *, iam: bool = False) -> Optional[str]:
    choices = ("1", "2", "3") if iam else ("1", "2")
    said = "1, 2 or 3" if iam else "1 or 2"
    if answer in choices:
        return None
    if answer.startswith("arn:"):
        return f"{said} here: the ARN comes next (after 1)"
    if "/" in answer:
        return f"{said} here: with 2 the variable's name is asked next, not a path"
    return said


# What the secret's question expects, named by the mistake (the 2026-12-18 redesign: R-01 had an
# endpoint typed there, and the 72-column form alone on its line told nobody which).
SECRET_EXPECTED = "a secret's ARN, arn:aws:secretsmanager:…"


def _secret_arn(answer: str) -> Optional[str]:
    if _SECRET_FULL.fullmatch(answer):
        return None
    if answer.startswith(ELIDED):
        # A copy of the shortened default in brackets: Enter keeps the whole one.
        return "the whole ARN: Enter keeps the one in [brackets]"
    if _SECRET.fullmatch(answer):
        return ("the whole ARN, which ends in - and six characters (a pasted ARN broken over two lines "
                "loses its end)")
    if _SECRET_START.match(answer):
        return ("a secret name of letters, digits and / _ + = . @ ! - only (no spaces, and no … from a shortened "
                "display)")
    if _EXISTING_ENDPOINT.match(answer) or answer.lower().rstrip(".").endswith(".rds.amazonaws.com"):
        return f"{SECRET_EXPECTED}, not an endpoint"
    return SECRET_EXPECTED


def _env_variable(answer: str) -> Optional[str]:
    if _ENV_NAME.match(answer):
        return None
    if "/" in answer:
        return f"the variable's name, such as DFR_TARGET_PASSWORD (the file is always {ENV_FILE})"
    return "a name of capitals, digits and _"


def _sns_topic(answer: str) -> Optional[str]:
    if answer in ("", NONE) or _SNS.match(answer):
        return None
    return "an SNS topic's ARN, arn:aws:sns:<region>:<account>:<topic name>, or none"


def render(data: dict[str, Any], *, now: Optional[datetime] = None, user: Optional[str] = None) -> str:
    """The file: its header (who wrote it, when), then the answers."""
    moment = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d %H:%M UTC")
    by = f" as {user}" if user and user != "root" else ""
    header = [
        f"# dsql-fallback-replicator {__version__} configuration, written by dfr configure on {moment}{by}.",
        "# Every other setting has its default: dfr configure --example prints them all, explained.",
        "# source.cdc_stream_id is left out: init finds the CDC stream that delivers to kinesis_stream_arn.",
        "# The DSQL admin role and the target's admin user: nothing to create on either database",
        "# (runbook, Database accounts, for dedicated least-privilege accounts).",
    ]
    existing = (data.get("target") or {}).get("existing")
    if existing:
        # A database others use (batch F, NC-13): a dedicated account, which dfr setup sql prints.
        header[-2:] = [f"# The DSQL admin role and an account on {existing}: on a database others use,",
                       "# prefer a dedicated account, whose grants dfr setup sql prints",
                       "# (runbook, Database accounts)."]
    return "\n".join(header) + "\n" + yaml.safe_dump(data, sort_keys=False, default_flow_style=False)


def shortened(value: str, room: int) -> str:
    """``value`` within ``room`` cells for a screen: as it is when it fits; an ARN from its resource
    part (``…:secret:<name>``, ``…:stream/<name>``, ``…:<topic>``); anything else, or a resource
    part still too long, cut at its end with ``…``. Only the display: the whole value stays the
    answer Enter takes."""
    from .live_line import fitted

    if cells(value) <= room:
        return value
    parts = value.split(":", 5)
    if value.startswith("arn:") and len(parts) == 6 and parts[5]:
        value = f"{ELIDED}:{parts[5]}"
        if cells(value) <= room:
            return value
    return fitted(value, room)


def _bracketed(default: str) -> str:
    """The default as its brackets show it: whole when ``[<default>]:`` fits the question's last
    line (75 cells), else ``shortened`` to fit it (the 2026-12-18 redesign: a 95-column secret ARN
    was printed twice, once with each refusal)."""
    return shortened(default, WIDTH - 1 - cells("[]:"))


def kept_line(title: str, key: str, text: str) -> str:
    """A value the clone's drop-in sets, told instead of asked: ``Fallback target: the clone
    app-fallback (kept, not asked)``; the target's host as ``the clone <its first label>``, any
    other value shortened to the line."""
    tail = " (kept, not asked)"
    if key == "target.host":
        text = f"the clone {text.split('.', 1)[0]}"
    return f"{title}: {shortened(text, WIDTH - cells(f'{title}: ') - cells(tail))}{tail}"


def _question(prompt: str, default: Optional[str]) -> str:
    """A question at column 0, wrapped at 76 (S27), the default in brackets, ending in ``: ``: the
    last paragraph, which carries the colon, wraps at 75, so that the space is the 76th column at
    most (re-test Q-18: ``[ecommerce]: `` ran to 78). A default too long for that line is shown
    shortened (``_bracketed``); Enter still takes the whole one."""
    text = prompt + (f" [{_bracketed(default)}]" if default is not None and default != "" else "") + ":"
    paragraphs = text.splitlines()
    lines = []
    for number, paragraph in enumerate(paragraphs):
        width = WIDTH - 1 if number == len(paragraphs) - 1 else WIDTH
        lines += prose_lines(paragraph, indent=0, hang=0, width=width) if not paragraph.startswith(" ") else \
            prose_lines(paragraph.strip(), indent=2, hang=5, width=width)
    return "\n".join(lines) + " "


def _record_answer(question: str, word: str) -> str:
    """The accepted answer as the record keeps it after ``question``: on the question's last line
    while the two fit ``RECORD_WIDTH`` (the record's lines, under the log's prefix), else alone on
    the next line at indent 2."""
    last = question.rsplit("\n", 1)[-1]
    return word if cells(last) + cells(word) <= RECORD_WIDTH else f"\n  {word}"


def terminal_ask(stdin: TextIO, stderr: TextIO, again: Optional[Command] = None) -> Ask:
    """The questions on ``stderr``, each asked again until its check passes. The activity record
    keeps each accepted answer after its question as typed (``(Enter)`` for the default taken), the
    terminal having echoed it itself: config.yaml holds the values anyway (canonical 3). A refused
    answer is not kept, only its ``expected …`` line; a password is never asked here (getpass).
    The input's end (Ctrl-D) is an error on a line of its own, its next: ``again`` (dfr configure)."""
    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        while True:
            question = _question(prompt, default)
            stderr.write(question)
            stderr.flush()
            line = read_answer(stdin)       # a session closed while it waited too (EIO)
            if not line:
                activity.typed(stderr, None)
                # The terminal echoes no newline at Ctrl-D: line 1 under the question, not after it.
                # At a terminal gone this line end raises the Hangup (``live_line.TerminalStream``).
                stderr.write("\n")
                raise ConfigError("the input ended before the last answer; nothing was written",
                                  action="run it again", commands=(again or dfr("configure"),))
            typed = line.strip()
            answer = typed or (default or "")
            problem = check(answer)
            if problem is None:
                activity.typed(stderr, _record_answer(question, typed or ENTER_TAKEN))
                return answer
            activity.typed(stderr, None)
            said = problem if isinstance(problem, Said) else f"expected {problem}"
            stderr.write("\n".join(prose_lines(said, indent=2, hang=4, width=WIDTH)) + "\n")
            # After a refused answer only: what was pasted after it (the rest of a value broken over
            # two lines) would join the next answer. The interview keeps answers pasted ahead.
            drop_pending_input(stdin)
    return ask


# --------------------------------------------------------------------------- where it writes (§6.1)

@dataclass(frozen=True)
class ConfigTarget:
    """The configuration dfr configure writes (S16): ``path`` (the service's through the wrapper,
    else the program's FILE), and whether the wrapper runs it (as root, for the service's file).
    "Installed" is judged from ``path``."""

    path: Path
    wrapper: bool = False

    @classmethod
    def of(cls, config: Optional[str], environ: Optional[Mapping[str, str]] = None) -> "ConfigTarget":
        """The file the command names (the wrapper's, FILE, DFR_CONFIG), else the service's."""
        environ = os.environ if environ is None else environ
        return cls(Path(config or HOST_CONFIG).expanduser().absolute(), environ.get(WRAPPER_ENV) == "1")

    @property
    def installed(self) -> bool:
        return os.path.lexists(self.path)

    @property
    def service(self) -> bool:
        return str(self.path) == HOST_CONFIG

    @property
    def config(self) -> Optional[str]:
        """The file as the admin shell's commands name it: None for the service's."""
        return None if self.service else str(self.path)

    def configure(self) -> Command:
        """The command that runs dfr configure for this file again: ``dfr configure`` for the
        service's, the program with the file for another one (never the service's by mistake)."""
        return write_commands(self.path)[0]

    def view(self) -> Command:
        """``dfr config`` for this file: the program with the file for one other than the service's."""
        return dfr("config") if self.service else Command(f"{BINARY} {quote(str(self.path))} config")


def _is_root() -> bool:
    return os.geteuid() == 0


def _owner() -> Optional[tuple[int, int]]:
    """root:dfr as root (the wrapper's case), else the caller's (no chown)."""
    return envfile.service_owner() if _is_root() else None


def _owner_words(owner: Optional[tuple[int, int]]) -> str:
    if owner is None:
        return f"owner {_user()}, mode 0640"
    return "owner root, group dfr, mode 0640"


def _user() -> str:
    try:
        return pwd.getpwuid(os.geteuid()).pw_name
    except KeyError:
        return str(os.geteuid())


def _kind(stream: TextIO) -> str:
    """``terminal``, ``file`` (a regular file: ``> config.yaml``) or ``other`` (a pipe, a socket)."""
    try:
        if stream.isatty():
            return "terminal"
    except (AttributeError, ValueError):
        pass
    try:
        if stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            return "file"
    except (OSError, ValueError, AttributeError):
        pass
    return "other"


def _has_mysql_client(environ: Mapping[str, str]) -> bool:
    path = environ.get("PATH")
    return any(shutil.which(command, path=path) for command in ("mariadb", "mysql"))


# --------------------------------------------------------------------------- the older form: > FILE

def _home(environ: Mapping[str, str]) -> Path:
    """The operator's home: SUDO_USER names who typed it."""
    user = environ.get("SUDO_USER")
    if user and user != "root":
        try:
            return Path(pwd.getpwnam(user).pw_dir)
        except KeyError:
            pass
    return Path.home()


def written_to(out: TextIO, environ: Optional[Mapping[str, str]] = None) -> str:
    """The absolute path of the file stdout writes to (``/proc/self/fd/1``), or ``~/config.yaml``
    of the operator when that cannot be told (a terminal, a pipe, a system without /proc) (OP11)."""
    environ = os.environ if environ is None else environ
    try:
        fd = out.fileno()
        if stat.S_ISREG(os.fstat(fd).st_mode):
            found = os.readlink(f"/proc/self/fd/{fd}")
            if found.startswith("/") and not found.endswith(" (deleted)"):
                return found
    except (OSError, ValueError, AttributeError):
        pass
    return str(_home(environ) / "config.yaml")


# The older form's line 1 (the file went to stdout): the commands of its next: name the file.
OLDER_WRITTEN = f"{WRITTEN}, not installed yet"


def next_steps(*, source: str = "/home/ssm-user/config.yaml", config: str = HOST_CONFIG, color: bool = False) -> str:
    """The older form's end (the file went to stdout, on stderr): ``done: the configuration is
    written, not installed yet``, then one ``next:``, the block that checks it and installs it on
    this host. Once it is installed, bare dfr gives the AWS step, and dfr check and dfr start name a
    password still to set (as G03-configure-end-no-mysql-client: no optional tool is asked for
    here). ``color``: the decision for the stream it goes to (stderr)."""
    return skeleton(state_line("done", OLDER_WRITTEN, color=color), (),
                    next_block("check it, then install it",
                               (dfr("config", "--file", source), install_config_command(source, config)),
                               color=color)) + "\n"


def _indented(lines: Sequence[str]) -> list[str]:
    """The admin shell's block at the commands' indent of 4 while that keeps it within 76 columns,
    else at column 0 (it is pasted as it is, H15). The screens give it to ``output.copy_block``,
    which puts its copy markers at column 0 too for a block at column 0."""
    indent = " " * 4 if max((len(line) for line in lines), default=0) <= WIDTH - 4 else ""
    return [indent + line for line in lines]


def _wrapped(text: str, lead: str, width: int = WIDTH) -> list[str]:
    """``text`` after ``lead``, wrapped at ``width`` cells (``output.wrap``, V2-16: a Hangul path or
    name is 2 cells a character); a guide citation stays whole (``glued``)."""
    return [unglued(line) for line in wrap(glued(text), width, initial_indent=lead,
                                           subsequent_indent=" " * cells(lead), orphans=False)]


def _older_form(out: TextIO, *, stdin: TextIO, err: TextIO, place: Optional[tuple[str, str]],
                environ: Mapping[str, str], color: bool = False) -> int:
    """``dfr configure > config.yaml``: the file printed into it, its end on stderr (``next_steps``),
    nothing installed. ``color``: stderr's own decision (stdout is the file: the gate's is always
    off)."""
    err.write(INTRO_NEW + "\n")
    source = written_to(out, environ)
    data = interview(terminal_ask(stdin, err, Command(f"dfr configure > {quote(source)}")), place)
    # The questions end (re-test Q-21): what follows is a section of its own.
    err.write("\n")
    out.write(render(data, user=environ.get("SUDO_USER")))
    out.flush()
    err.write(next_steps(source=source, color=color))
    return ExitCode.OK


# --------------------------------------------------------------------------- the password (the env file)

@dataclass(frozen=True)
class Password:
    """The env file's password an answer asks for: ``value`` None when none was typed (Enter)."""

    name: str
    env: Path
    value: Optional[str]
    writable: bool
    replaces: bool

    def lines(self, width: int, *, total: int = WIDTH) -> list[str]:
        """``  NAME  in FILE, replaced``, the name in the record's key column, wrapped at ``total``:
        what happens to it on a line of its own after the file's comma when the two do not fit,
        never a parenthesis cut in two (the 2026-12-07 output review, finding CONF-2)."""
        if not self.writable:
            how = "not written: this user cannot write the file"
        elif self.value is None:
            how = "kept (Enter)" if self.replaces else "not set yet (Enter)"
        else:
            how = "replaced" if self.replaces else "a new variable"
        lead = f"  {self.name:<{width}}  "
        text = f"in {self.env}, {how}"
        if len(lead) + len(text) <= total:
            return [lead + text]
        if len(lead) + len(f"in {self.env},") <= total:
            return prose_lines(f"in {self.env},\n{how}", indent=0, hang=len(lead), width=total, lead=lead)
        # The file's path past the column: the name alone, then the rest at indent 4, as a long value.
        return [lead.rstrip(), *prose_lines(text, indent=4, hang=4, width=total)]

    @property
    def writes(self) -> bool:
        return self.writable and self.value is not None


def _password(data: Mapping[str, Any], environ: Mapping[str, str], *, getpass: Callable[..., str], err: TextIO,
              asked_before: bool) -> Optional[Password]:
    """When the answers read the target's password from the env file: ask it twice (§6.2 step 1),
    unless the file cannot be written here. ``asked_before``: a configuration is installed (Enter
    keeps the one there)."""
    from .password_cmd import ask_password, can_write, has_value

    name = data.get("target", {}).get("credentials", {}).get("password_env")
    if not name:
        return None
    env = Path(envfile.env_file_path(environ))
    writable = can_write(env)
    replaces = has_value(env, name)
    if not writable:
        return Password(name, env, None, False, replaces)
    empty = "keep the one there" if replaces else ("set it later" if not asked_before else "none now")
    value = ask_password(name, getpass=getpass, err=err, empty=empty)
    return Password(name, env, value, True, replaces)


def _write_password(password: Password) -> Optional[str]:
    """The env file's line, written: ``password written: NAME in FILE (root:dfr 0640)``, as dfr
    config set-password says it, for the activity record (the screen's line 1 says the write); None
    when nothing was written."""
    from .password_cmd import owner_text

    if not password.writes:
        return None
    assert password.value is not None
    path = envfile.set_value(password.env, password.name, password.value)
    activity.note(f"set {password.name} in {path}")
    return "\n".join(prose_lines(f"password written: {password.name} in {path} ({owner_text(path)})", indent=0,
                                 hang=2, width=RECORD_WIDTH))


def _setup_lines(instance_id: Optional[str], region: str, config: Optional[str], *, color: bool) -> list[str]:
    """``next: [admin shell] create the AWS resources:`` and the admin shell's block to copy
    (canonical 2), at indent 4 while that keeps it within 76 columns, else at column 0 (H15)."""
    lines = next_block(SETUP_LABEL, where="admin shell", color=color)
    return lines + copy_block(_indented(admin_shell_setup(instance_id, region, "prepare", config)), color=color)


# --------------------------------------------------------------------------- the first install (§6.2)

def _preview_lines(data: Mapping[str, Any], password: Optional[Password], *, total: int = RECORD_WIDTH) -> list[str]:
    """The record's lines for the values written: one per value set (``key  value``; a long value
    alone on the next line at indent 4, whole), the SNS topic when there is none, then the env
    file's password; within ``total`` cells (the record's, under the log's prefix)."""
    values: list[tuple[str, str]] = []

    def leaves(node: Any, prefix: str) -> None:
        if isinstance(node, dict) and node:
            for key, value in node.items():
                leaves(value, f"{prefix}.{key}" if prefix else str(key))
        else:
            values.append((prefix, _text(node)))

    # baseline: a database that exists now declares its time (F-UX-02); clone mode writes none.
    for section in ("target", "source", "baseline", "mapping", "policy", "observability"):
        if section in data:
            leaves(data[section], section)
    if "observability" not in data or not data["observability"].get("sns_topic_arn"):
        values.append(("observability.sns_topic_arn", "(none: nobody is told)"))
    width = max([len(key) for key, _ in values] + ([len(password.name)] if password else []))
    lines = []
    for key, text in values:
        line = f"  {key:<{width}}  {text}"
        lines += [line] if len(line) <= total else [f"  {key}", f"    {text}"]
    if password is not None:
        lines += password.lines(width, total=total)
    return lines


def _text(value: Any) -> str:
    if isinstance(value, list):
        return "[" + ", ".join(_text(item) for item in value) + "]"
    return config_write.value_text(value)


# A drop-in's keys named in full up to this many; more are counted (``a, b, c and 4 more``).
_KEYS_NAMED = 4


def _keys_text(keys: Sequence[str]) -> str:
    """``target.host and baseline.cutover_at``; ``nothing`` for none."""
    if not keys:
        return "nothing"
    named = list(keys) if len(keys) <= _KEYS_NAMED else [*keys[:_KEYS_NAMED - 1], f"{len(keys) - _KEYS_NAMED + 1} more"]
    return named[0] if len(named) == 1 else f"{', '.join(named[:-1])} and {named[-1]}"


def _drop_in_row(layer: Layer) -> str:
    """``50-clone.yaml (written by dfr setup clone on 2026-11-20 05:02 UTC) sets target.host and
    baseline.cutover_at``; an operator's file says when it last changed (its mtime: it has no
    header). One wording for the refusal's why and the record's (config show's ``written by``)."""
    return f"{layer.path.name} ({_drop_in_who(layer)}) sets {_keys_text(layer.keys())}"


def _drop_in_who(layer: Layer) -> str:
    """Who wrote the drop-in and when (``written by dfr setup clone on 2026-11-20 05:02 UTC``), or
    ``not written by dfr; changed on <its mtime>``."""
    from .config_cmd import _when, _written

    who = _written(layer)
    if not who:
        try:
            changed = _when(datetime.fromtimestamp(layer.path.stat().st_mtime, timezone.utc).isoformat())
        except OSError:
            changed = None
        who = "not written by dfr" + (f"; changed {changed}" if changed else "")
    return who


def _left_over(layers: Sequence[Layer]) -> list[Layer]:
    """The drop-ins an earlier configuration left that would apply over a new one: those the tool
    wrote (``dfr setup clone``'s endpoint and cut over time, ``dfr config set``'s changes) that set
    a value. The operator's own stay (the preview lists them), and so does a tool's drop-in that
    sets nothing."""
    return [layer for layer in layers if layer.tool_written and layer.keys()]


def _leftover_refusal(target: ConfigTarget, left: Sequence[Layer], *, recorded: bool = True) -> ConfigError:
    """A first install over a ``<stem>.d`` with drop-ins the tool wrote (rank 8 of the 2026-12-09
    CLI benchmark): they would apply over the new file without a word, the earlier clone's
    ``target.host`` and ``baseline.cutover_at`` over the answers. Refused before the questions,
    so that no answer is lost: line 1 says what is there, one ``✗`` row per file (the file and who
    wrote it), and the commands move those files aside (the ``D=`` form, ``sudo`` for the
    service's), then configure again, which asks and so is the last line.

    Only the tool's files move (UX-3 of batch A's review): the operator's own stay and apply (the
    done screen names them). The file this host runs on may have been moved or deleted by mistake,
    and putting it back keeps its values (A-S6): when no teardown is recorded for this file
    (``recorded`` False), the likely case, a ``!`` row says so; after a real teardown the screen
    keeps one action. When each file was written and what it sets, and the other way, are the full
    rendering's (the activity record)."""
    directory = drop_in_dir(target.path)
    name = directory.name
    sudo = "sudo " if target.service else ""
    files = " ".join(quote(str(layer.path)) for layer in left)
    commands = (Command(f"D={quote(str(directory.parent))}/set-aside-$(date -u +%Y%m%d-%H%M)"),
                Command(f'{sudo}mkdir "$D"'),
                Command(f'{sudo}mv {files} "$D"/'),
                target.configure())
    rows = [f"✗ {layer.path.name}, written by {layer.written_by or 'dfr'}" for layer in left]
    if not recorded:
        # One line at indent 2, as every row (a rehearsal's longer name takes the shorter form).
        rows.append(_fitting([f"! no teardown recorded: if {target.path.name} was moved by mistake, put it back",
                              f"! no teardown recorded: if {target.path.name} was moved, put it back",
                              "! no teardown recorded: if the file was moved, put it back"], indent=2))
    # Line 1 never wraps: the earlier file named while it fits after "refused: ".
    what = _fitting([f"{name} still has values dfr wrote for an earlier {target.path.name}",
                     f"{name} still has values dfr wrote before"], indent=cells("refused: "))
    refusal = ConfigError(what,
                          why="\n".join(_drop_in_row(layer) for layer in left),
                          action=f"move {'it' if len(left) == 1 else 'them'} aside, then configure again",
                          commands=commands, kind="refused",
                          alternative_note=f"or, if {target.path} was moved or deleted by mistake, put it back: "
                                           f"{name} goes with it")
    refusal.rows = rows             # type: ignore[attr-defined]  # output.format_error's rows
    return refusal


def _fitting(forms: Sequence[str], *, indent: int = 0) -> str:
    """The first of ``forms`` (longest first) whose line fits 76 cells after ``indent``; else the
    last."""
    return next((form for form in forms if indent + cells(form) <= WIDTH), forms[-1])


def _teardown_recorded(state: Optional[Path], path: Path) -> bool:
    """A teardown's record or its kept facts stand for ``path`` in ``state``: the drop-ins left over
    are a taken-down fallback's. One that cannot be read counts as none (the refusal then shows
    the way back, which only moves a file)."""
    if state is None:
        return False
    from ..host_state import current_teardown, kept_facts_stand

    try:
        return current_teardown(state, config_path=path) is not None or kept_facts_stand(state, config_path=path)
    except (ReplicatorError, OSError):
        return False


def _over_rows(layers: Sequence[Layer], *, color: bool = False) -> list[str]:
    """The operator's drop-ins that set a value and so apply over the new file: one ``!`` row each
    on the done screen (``20-tuning.yaml still applies over it (sets policy.batch_size)``), on one
    line (the keys counted when named they would not fit; every key is in the record)."""
    def row(layer: Layer) -> str:
        keys = layer.keys()
        head = f"{layer.path.name} still applies over it"
        return _fitting([f"{head} (sets {_keys_text(keys)})",
                         *([f"{head} (sets {keys[0]} and {len(keys) - 1} more)"] if len(keys) > 1 else []),
                         f"{head} (sets {len(keys)} {'value' if len(keys) == 1 else 'values'})", head], indent=4)

    return [look_row(row(layer), color=color) for layer in layers if layer.keys()]


def _stays_lines(path: Path, layers: Sequence[Layer]) -> list[str]:
    """The record's section for the drop-ins that stay over the new file (the operator's own),
    with who wrote each and when: none without one."""
    if not layers:
        return []
    return [f"{drop_in_dir(path).name} stays and applies over it:",
            *(line for layer in layers
              for line in [*prose_lines(f"{layer.path.name} ({_drop_in_who(layer)})", indent=2, hang=4,
                                        width=RECORD_WIDTH, lead="  · "),
                           *prose_lines(f"sets {_keys_text(layer.keys())}", indent=4, hang=4, width=RECORD_WIDTH)])]


def _first_lock(state: Optional[Path], path: Path, existing: Optional[str]) -> Optional[ReplicatorError]:
    """A new configuration while init's record of a database that exists now stands for this file
    (NC-50): it may name that database again, and no other."""
    from ..host_state import LOCK_NOTE, read_existing_init

    init = read_existing_init(state, path) if state is not None else None
    if init is None:
        return None
    database = init.get("database") if isinstance(init.get("database"), str) else None
    if database is not None and existing is not None and database.lower() == existing.lower():
        return None
    named = database or "the target"
    return ReplicatorError(f"init ran on {named} (target.existing): changing the target now would leave what dfr "
                           f"added on {named}", action=LOCK_NOTE, commands=(dfr("teardown"),),
                           exit_code=ExitCode.CONFIG_ERROR, kind="refused")


def _first_install(target: ConfigTarget, out: TextIO, *, stdin: TextIO, err: TextIO,
                   place: Optional[tuple[str, str]], instance_id: Optional[str], environ: Mapping[str, str],
                   gate: Gate, getpass: Callable[..., str], has_mysql: Callable[[Mapping[str, str]], bool],
                   target_host: Optional[str] = None, state: Optional[Path] = None) -> int:
    path = target.path
    if target.config is not None:
        # The last lines are the admin shell's block, which names this file as it is: a name a shell
        # reads is refused before anything is asked or written (plain_path, finding F1).
        plain_path(target.config)
    if not os.access(path.parent, os.W_OK | os.X_OK):
        why = "the directory is not there" if not path.parent.is_dir() else "permission denied"
        if target.service:
            raise ConfigError(f"cannot write {path}: {why}", why="nothing was asked or written",
                              action="the dfr wrapper writes it as root", commands=(dfr("configure"),))
        raise ConfigError(f"cannot write {path}: {why}", why="nothing was asked or written",
                          action="write it elsewhere and install it (runbook, Rehearsal before the cut over)")
    # A <stem>.d an earlier configuration left: refused before the questions when the tool's drop-ins
    # there set values (they would apply over the answers); the operator's own are named at the end.
    drop_ins = drop_in_layers(path)
    left = _left_over(drop_ins)
    if left:
        raise _leftover_refusal(target, left, recorded=_teardown_recorded(state, path))
    env = dict(environ)
    envfile.load(env)
    if target_host is not None:
        found = _EXISTING_ENDPOINT.match(target_host)
        locked = _first_lock(state, path, found["name"] if found else None)
        if locked is not None:
            raise locked
    err.write(INTRO_NEW + "\n")
    data = interview(terminal_ask(stdin, err, target.configure()), place, say=lambda text: err.write(text + "\n"),
                     target_host=target_host)
    locked = _first_lock(state, path, data["target"].get("existing"))
    if locked is not None:
        err.write("\n")  # after the last answer, as below (re-test Q-21)
        raise locked
    password = _password(data, environ, getpass=getpass, err=err, asked_before=False)
    # The questions end (re-test Q-21): what follows is a section of its own.
    err.write("\n")
    text = render(data, user=environ.get("SUDO_USER"))
    color = gate.color
    try:
        # The installed drop-ins over the answers, as run would read them, before anything is written.
        load_layers(path, environ=env, main_text=text, main_label=path)
    except ConfigInvalid as exc:
        raise _invalid_first(target, exc) from None
    # Nothing is asked (decision 2 of the 2026-12-18 redesign): the file changes nothing in AWS, and
    # dfr configure or dfr config set change it again. A Ctrl-C from here may have written it.
    going()
    owner = _owner()
    try:
        loaded = config_write.install_main(path, text, mode=0o640, owner=owner, environ=env)
    except OSError as exc:
        raise ReplicatorError(f"cannot write {path}", why=envfile.os_why(exc),
                              action="write it elsewhere and install it (runbook, Rehearsal before the cut over)",
                              exit_code=ExitCode.RUNTIME_ERROR) from None
    activity.configure(loaded.config.observability.activity_log, loaded.config.observability.activity_log_verbose)
    activity.note(f"wrote {path}")
    written = _write_password(password) if password is not None else None
    # What the removed preview showed, for the record only (dfr config shows the values at any
    # time): the file, its owner and mode, every value, the drop-ins that stay over it, the password.
    # The record's lines fit 76 cells under the log's "    | " (6 cells).
    activity.keep("\n".join([*prose_lines(f"wrote {path} (a new file; {_owner_words(owner)}):", indent=0, hang=0,
                                          width=RECORD_WIDTH),
                             *_preview_lines(data, password), *_stays_lines(path, drop_ins),
                             *([written] if written else []), "", ""]))
    out.write(first_install_screen(data, instance_id=instance_id, config=target.config, drop_ins=drop_ins,
                                   color=color) + "\n")
    return ExitCode.OK


def _invalid_first(target: ConfigTarget, exc: ConfigInvalid) -> ConfigError:
    """The first install's answers with the installed drop-ins over them do not validate: nothing
    is written (exit 2). One ``✗`` row per problem (the model's line, with the file that sets it);
    the next step is that file's edit when a drop-in sets the value (its one command, an editor:
    paste-safe as the block's only line), else configure again with other answers."""
    from .config_cmd import problem_rows

    path = target.path
    why = exc.problems_text(leave_out=path, base=path.parent)
    files = [origin.file for problem in exc.problems for origin in problem.origins
             if origin.kind == "file" and origin.file is not None and origin.file != path]
    if files:
        file = files[0]
        editor = f"sudoedit {quote(str(file))}" if target.service else f"${{EDITOR:-vi}} {quote(str(file))}"
        invalid = ConfigError(f"{file.parent.name}/{file.name} makes the configuration invalid",
                              why=f"{why}\nnothing was written", action="change it, then configure again",
                              commands=(Command(editor),))
    else:
        invalid = ConfigError("the answers would make the configuration invalid; nothing was written", why=why,
                              action="run it again with other answers", commands=(target.configure(),))
    invalid.rows = problem_rows(why)              # type: ignore[attr-defined]  # output.format_error's rows
    return invalid


def first_install_screen(data: Mapping[str, Any], *, instance_id: Optional[str], config: Optional[str],
                         drop_ins: Sequence[Layer] = (), color: bool = False) -> str:
    """The first install's end (G03-configure-end): ``done: the configuration is written, for a
    clone made on the cut over day`` (or ``for <id> as it is (no clone)``), a ``!`` row for each of
    the operator's drop-ins that applies over the new file, then the admin shell's block under
    ``next: [admin shell] create the AWS resources:``. Line 1 is recorded."""
    existing = (data.get("target") or {}).get("existing")
    reason: Union[str, list[str]] = FOR_CLONE if not existing else [
        f"{WRITTEN}, for {existing} as it is (no clone)", f"{WRITTEN}, for a database as it is (no clone)"]
    region = data["source"]["kinesis_stream_arn"].split(":")[3]
    return skeleton(state_line("done", reason, color=color), _over_rows(drop_ins, color=color),
                    _setup_lines(instance_id, region, config, color=color))


# --------------------------------------------------------------------------- with a configuration installed (§6.3)

# The baseline's defaults: what the clone branch gives back when it replaces a database that exists
# now (the clone's script writes start and cutover_at into 50-clone.yaml on the cut over day).
_BASELINE_DEFAULTS = {"baseline.mode": "declared", "baseline.start": "trim-horizon", "baseline.cutover_at": None}


def _owned(installed: Installed, data: dict[str, Any]) -> tuple[str, ...]:
    """The target's place keys the branch that ran answered (NC-14): a database that exists now
    owns its endpoint, its identifier, clone_of (null), the platform of an instance's endpoint and
    the baseline; the clone branch its host and clone_of, and, over a configuration in existing
    mode, target.existing (null) and the baseline (the defaults)."""
    target = data.get("target") or {}
    if target.get("existing") is not None:
        return ("target.host", "target.existing", "target.clone_of", *BASELINE_KEYS,
                *(("target.platform",) if "platform" in target else ()))
    if installed.value("target.existing") is not None:
        return ("target.host", "target.clone_of", "target.existing", *BASELINE_KEYS)
    return ("target.host", "target.clone_of")


def _differences(installed: Installed, data: dict[str, Any]) -> tuple[list[str], list[tuple[str, str]]]:
    """The answers that differ from the installed values: ``KEY=VALUE`` for dfr config set, and
    (``+``|``-``, ``KEY=ITEM``) for a list's items. Of the target's place, only the keys the branch
    that ran owns (``_owned``)."""
    owned = _owned(installed, data)
    existing = "target.existing" in owned and (data.get("target") or {}).get("existing") is not None
    answered: dict[str, Any] = {}
    for key in ASKED_KEYS:
        if key in PLACE_KEYS and key not in owned:
            continue
        found: Any = data
        for segment in key.split("."):
            found = found.get(segment) if isinstance(found, dict) else None
        if key in BASELINE_KEYS and found is None:
            found = _BASELINE_DEFAULTS[key]
        if key == "target.credentials.iam_auth" and found is None:
            found = False
        answered[key] = found
    engine = answered["target.engine"]
    sets: list[str] = []
    items: list[tuple[str, str]] = []
    for key, value in answered.items():
        if key == "target.database" and engine != "aurora-postgresql":
            continue
        if key == "target.clone_of" and value is None and not existing:
            continue
        if installed.kept_by(key):
            continue
        now = installed.value(key)
        if key == "mapping.include_schemas":
            wanted, had = list(value or []), list(now or [])
            items += [("+", f"{key}={item}") for item in wanted if item not in had]
            items += [("-", f"{key}={item}") for item in had if item not in wanted]
            continue
        if key == "target.database" and value is None:
            continue
        if config_write.value_text(value) != config_write.value_text(now):
            sets.append(f"{key}={config_write.value_text(value)}")
    return sets, items


def change_assignments(installed: Installed, data: dict[str, Any]) -> list[str]:
    """The answers that differ, as ``dfr config set`` takes them: ``KEY=VALUE``, and ``KEY+=ITEM``
    or ``KEY-=ITEM`` for a list's items."""
    sets, items = _differences(installed, data)
    changes = list(sets)
    for op in ("+", "-"):
        changes += [f"{key}{op}={item}" for kind, word in items if kind == op
                    for key, _, item in [word.partition("=")]]
    return changes


def change_commands(installed: Installed, data: dict[str, Any]) -> tuple[Command, ...]:
    """The answers that differ as one ``dfr config set`` command (it shows the change, then asks)."""
    changes = change_assignments(installed, data)
    return (dfr("config", "set", *changes),) if changes else ()


def _installed_flow(target: ConfigTarget, out: TextIO, *, stdin: TextIO, err: TextIO,
                    place: Optional[tuple[str, str]], environ: Mapping[str, str], gate: Gate,
                    getpass: Callable[..., str], target_host: Optional[str] = None,
                    state: Optional[Path] = None) -> int:
    from ..host_state import target_lock
    from .config_cmd import _may_write, change_lines, problem_rows, refuse_locked

    path = target.path
    color = gate.color
    env = dict(environ)
    try:
        envfile.load(env)
        loaded = load_layers(path, environ=env)
    except ConfigInvalid as exc:
        # Line 1 the state, never the command's name or a path (conventions §1); the problems and
        # why they must load first are the why, the record's (finding CONF-3).
        raise ConfigError("the configuration does not load",
                          why=f"{exc.why}\n{INSTALLED_WHY}" if exc.why else INSTALLED_WHY,
                          action=INSTALLED_FIRST, commands=(target.view(),)) from None
    except ConfigError as exc:
        raise ConfigError(exc.what, why=exc.why, action=exc.action or INSTALLED_FIRST,
                          commands=exc.commands if exc.action else (target.view(),)) from None
    if not _may_write(path):
        raise ReplicatorError(f"dfr configure changes files under {path.parent}: run it through dfr",
                              why="the configuration's files belong to root", action="the dfr wrapper runs it as root",
                              commands=(dfr("configure"),) if target.service else (),
                              exit_code=ExitCode.CONFIG_ERROR, kind="refused")
    activity.configure(loaded.config.observability.activity_log, loaded.config.observability.activity_log_verbose)
    if target.service and state is not None:
        # R-01: a taken-down fallback's values (or a teardown between its parts) are never asked
        # again as the installed ones: refused before the first question, with bare dfr's next step.
        refused = teardown_screen(path, state, color=color)
        if refused is not None:
            activity.show(out, refused[0] + "\n", full=refused[1] + "\n")
            return ExitCode.CONFIG_ERROR
    if target_host is not None:
        # --target-host (NC-09): refused before the first question while a clone is configured or
        # what dfr added on a database that exists now is recorded (the target lock, NC-50).
        clone = loaded.layer(CLONE_DROP_IN)
        if clone is not None and "host" in (clone.data.get("target") or {}):
            raise ConfigError(CLONE_CONFIGURED, why="dfr configure asked nothing and wrote nothing",
                              commands=(dfr("teardown"),), exit_code=ExitCode.CONFIG_ERROR)
        if target_host.lower() != loaded.config.target.host.lower():
            locked = target_lock(loaded.config, loaded, path, state)
            if locked is not None:
                raise locked
    err.write(INTRO_EDIT + "\n")
    # Where the changed answers go, for the record (the screen says the change at the end).
    activity.keep(f"the changed answers go into {drop_in_dir(path).name}/{LOCAL_DROP_IN}")
    current = Installed(loaded)
    data = interview(terminal_ask(stdin, err, target.configure()), place, installed=current,
                     say=lambda text: err.write(text + "\n"), target_host=target_host)
    password = _password(data, environ, getpass=getpass, err=err, asked_before=True)
    # The questions end (re-test Q-21): what follows is a section of its own.
    err.write("\n")
    assignments = change_assignments(current, data)
    try:
        edits = config_write.parse_assignments(assignments) if assignments else []
        shown = config_write.preview(loaded, drop_in=LOCAL_DROP_IN, edits=edits) if edits else None
    except ConfigInvalid as exc:
        # The model's line for each problem, not a line of the drop-in, which was not written
        # (CFG-SET-1, as dfr config set says it).
        invalid = ConfigError("the answers would make the configuration invalid; nothing was written",
                              why=exc.problems_text(leave_out=drop_in_dir(path) / LOCAL_DROP_IN, base=loaded.base),
                              action="run it again with other answers", commands=(target.configure(),))
        invalid.rows = problem_rows(invalid.why)          # each problem a ✗ row on the screen
        raise invalid from None
    except ConfigError as exc:
        raise ConfigError(f"the answers cannot be written: {exc.what}; nothing was written", why=exc.why,
                          action="run it again with other answers", commands=(target.configure(),)) from None
    if shown is not None:
        # The answers point the target elsewhere while it is locked (NC-50): nothing is written.
        refuse_locked(shown.changes, loaded, str(path), state)
    writes = shown is not None and shown.writes
    if not writes and (password is None or not password.writes):
        first = state_line("nothing to do", "every answer is the installed value", color=color)
        out.write(skeleton(first, (), _host_next(target, (), loaded, err=err, color=color)) + "\n")
        return ExitCode.OK
    # Nothing is asked (decision 2 of the 2026-12-18 redesign; dfr config set and configure change
    # it back). A Ctrl-C from here may have written.
    going()
    written = _write_password(password) if password is not None else None
    changes: tuple[config_write.Change, ...] = ()
    if writes:
        result = config_write.write(loaded, drop_in=LOCAL_DROP_IN, edits=edits, written_by="dfr configure",
                                    user=environ.get("SUDO_USER"))
        changes = result.changes
        if result.written:
            file = f"{drop_in_dir(path).name}/{LOCAL_DROP_IN}"
            activity.note(f"changed {file}: {', '.join(dict.fromkeys(c.dotted for c in result.changes))}")
            # What changed, before and after, and its undo: the record's (the line above the state
            # line is the typed answer itself).
            activity.keep("\n".join(_record_lines(change_lines(result, environ=env,
                                                               undo_label="to undo the configuration change:",
                                                               written=[written] if written else []))))
        elif result.notes:
            activity.keep("\n".join(result.notes))
        loaded = result.loaded
    elif written:
        activity.keep(written)
    first = state_line("done", _changed_reason(changes, password_set=written is not None), color=color)
    out.write(skeleton(first, (), _host_next(target, changes, loaded, err=err, color=color)) + "\n")
    return ExitCode.OK


def _record_lines(lines: Sequence[str]) -> list[str]:
    """``change_lines``' rows, notes and undo for the record: up to its ``next:``, which the screen
    gives from bare dfr's decider instead."""
    kept: list[str] = []
    for line in (row for item in lines for row in item.split("\n")):
        if line.startswith(("next:", "then:")):
            break
        kept.append(line)
    while kept and not kept[-1].strip():
        kept.pop()
    return kept


def _changed_reason(changes: Sequence[config_write.Change], *, password_set: bool) -> list[str]:
    """Line 1's reason after an edit, longest first: one key, ``<key> is now <value>`` (else
    ``changed <key>``); two, ``changed <k1> and <k2>``; more, ``changed <n> values``; only the
    password, ``the password is set in the env file``."""
    from .config_cmd import value_text

    keys = list(dict.fromkeys(change.dotted for change in changes))
    if not keys:
        return ["the password is set in the env file"] if password_set else ["nothing was changed"]
    if len(keys) == 1:
        after = [change.after for change in changes if change.dotted == keys[0]][-1]
        return [f"{keys[0]} is now {value_text(after)}", f"changed {keys[0]}"]
    if len(keys) == 2:
        return [f"changed {keys[0]} and {keys[1]}", "changed 2 values"]
    return [f"changed {len(keys)} values"]


def host_answer(path: Path, *, service: bool, teardown: bool = False) -> tuple[Optional[Any], Mapping[str, str]]:
    """Bare dfr's answer for this host as it stands (``next_cmd``'s decider; ``teardown``: its
    teardown rows only, R-01) and what it read, for the record. Tests give their own."""
    from . import next_cmd

    ctx = next_cmd._Context(config_path=str(path), service=service, now=datetime.now(timezone.utc),
                            probes=next_cmd.default_probes())
    answer = next_cmd.teardown_answer(ctx) if teardown else next_cmd.decide(ctx)
    return answer, dict(ctx.reads)


def _read_rows(reads: Mapping[str, str]) -> list[str]:
    """What bare dfr's decider read, one row each (``  <label>: <value>``), wrapped at the record's
    width with a hang of 4 (a path or an ARN alone on its line when it does not fit)."""
    return [line for label, value in reads.items()
            for line in prose_lines(f"{label}: {value}", indent=2, hang=4, width=RECORD_WIDTH)]


def _reads_lines(heading: str, reads: Mapping[str, str]) -> list[str]:
    """What bare dfr's decider read, under ``heading``, for the record."""
    return [heading, *_read_rows(reads)] if reads else []


# Bare dfr's states whose own next step runs that script (or one before it) with the values just
# written: the script has not run since, so "again" would disagree with bare dfr (retest P3: the
# preparation again after a teardown, where bare dfr gives the first preparation's block).
_NOT_RUN_SINCE = {"prepare": ("aws_missing",), "access": ("aws_missing", "no_access")}


def _host_next(target: ConfigTarget, changes: Sequence[config_write.Change], loaded: LoadedConfig, *,
               err: TextIO, color: bool = False) -> list[str]:
    """The edit's one ``next:``: bare dfr's next step for the state the write leaves (its decider,
    read under a live line that is erased after it), so that the two screens never disagree; but
    running the preparation again (a key the host's policy was written from) or granting the
    access again (existing mode) first, which bare dfr cannot see, unless bare dfr's own step runs
    that script anyway (``_NOT_RUN_SINCE``). A file other than the service's: bare dfr for it."""
    from ..host_state import alone
    from . import next_cmd
    from .config_cmd import access_block, preparation_block
    from .live_line import LiveLine

    main = str(loaded.inputs.path if loaded.inputs is not None else loaded.path)
    preparation = preparation_block(changes, main, loaded.config)
    access = access_block(changes, main, loaded.config)
    form, again = None, []
    if preparation is not None and preparation[1]:
        form, again = "prepare", next_block("run the preparation again", preparation[1][:1], color=color)
    elif access is not None and access[1]:
        form, again = "access", next_block("grant the access again", access[1][:1], color=color)
    fallback = next_block("see what is left to do", alone(None if target.service else str(target.path)),
                          color=color)
    if not target.service:
        return again or fallback
    try:
        with LiveLine(err, READING):
            answer, reads = host_answer(target.path, service=True)
    except Exception:  # noqa: BLE001 - the write is done; bare dfr says what is next (Ctrl-C goes through)
        return again or fallback
    activity.keep("\n".join(_reads_lines("next chosen from:", reads)))
    if form is not None and (answer is None or answer.state not in _NOT_RUN_SINCE[form]):
        return again
    if answer is None or answer.closed:
        return []
    if not answer.block and not answer.commands:
        return fallback
    # Bare dfr's own renderer: its label (let_it_finish's short one) over its commands or its block.
    return next_cmd.next_of(answer, color=color)


# A citation at a text's end (no default screen cites, the 2026-12-18 redesign).
_CITED = re.compile(r" \((?:getting started|runbook), [^()]*\)$")


def teardown_screen(path: Path, state: Path, *, color: bool = False) -> Optional[tuple[str, str]]:
    """R-01 (the 2026-12-18 live test): the service's configuration on a host whose fallback is
    taken down, or between the teardown's two parts, or with a host part stopped halfway. The
    refusal before the first question, as (the screen, the record's rendering), or None. Bare dfr's
    teardown rows decide it (its Kinesis read, 5 s at most), read only when a teardown record that
    the configuration was not written after, or the kept facts, stand."""
    from .. import host_state

    try:
        facts = host_state.kept_facts_stand(state, config_path=path)
        record = None if facts else host_state.current_teardown(state, config_path=path)
    except (ReplicatorError, OSError):
        return None
    if not facts and (record is None or host_state.configured_again(path, record.host_done_at) is not None):
        return None
    answer, found = host_answer(path, service=True, teardown=True)
    if answer is None:
        return None
    reads = dict(found)
    reason: Union[str, list[str]]
    look: Optional[str] = None
    blocks: tuple[str, ...] = ()
    block: Sequence[str] = ()
    where: Optional[str] = None
    commands: tuple[Command, ...] = ()
    if answer.state == "taken_down":
        # Bare dfr's next: (canonical 1): the move-away block, or, with the DSQL canary left, the
        # person's step (its ! row, no block), its label and its commands as bare dfr gives them.
        reason = TAKEN_DOWN
        label = (answer.label or answer.note or host_state.NEW_FALLBACK_NOTE).removesuffix(":")
        commands = tuple(answer.commands) or host_state.move_away_commands(path)
        # A leftover that needs a person, without a citation (none on a default screen).
        look = _CITED.sub("", answer.look) if answer.look else None
        reads.setdefault("configuration", f"{path.name} not written since the teardown")
    elif answer.state == "teardown_aws_next":
        # Bare dfr's state with configure's lead (its line 1 and its shorter forms), its ✗ rows (a
        # configuration changed since the host part: set back first), its label and one command,
        # or its tools-older block first (S35).
        reason = [text.removeprefix(f"{host_state.NOT_YET}: ") for text in (answer.headline, *answer.short)]
        blocks = tuple(answer.blocks)
        look = _CITED.sub("", answer.look) if answer.look else None
        label = (answer.label or answer.note or AWS_PART_LABEL).removesuffix(":")
        if answer.block:
            block, where = answer.block, "admin shell"
        else:
            commands = tuple(answer.commands)[:1]
    elif answer.state == "teardown_unfinished" and answer.commands:
        reason, label, commands = HALFWAY, FINISH_HOST_PART, tuple(answer.commands)[:1]
    else:
        return None

    def rows(painted: bool) -> list[str]:
        # Bare dfr's order: the ✗ rows, then the ! row.
        return [*(blocker_row(text, color=painted) for text in blocks),
                *([look_row(look, color=painted)] if look else [])]

    screen = skeleton(state_line("refused", reason, color=color), rows(color),
                      next_block(label, commands, where=where, block=block, color=color))
    # The record keeps what decided it too: bare dfr's reads, within the record's width.
    full = skeleton(state_line("refused", reason, record=False), [*rows(False), *_read_rows(reads)],
                    next_block(label, commands, where=where, block=block))
    return screen, full


# The next step when the installed configuration does not load, and why (CONF-3: the record's).
INSTALLED_FIRST = "see every problem and where it is"
INSTALLED_WHY = "configure asks with the installed values, so they must load first"


# --------------------------------------------------------------------------- the command

def run_configure(out: TextIO, *, stdin: TextIO = sys.stdin, err: Optional[TextIO] = None,
                  stderr: Optional[TextIO] = None, place: Optional[tuple[str, str]] = None,
                  instance_id: Optional[str] = None, target: Optional[ConfigTarget] = None,
                  installed: Optional[Path] = None, environ: Optional[Mapping[str, str]] = None,
                  gate: Gate = GO, getpass: Callable[..., str] = _getpass.getpass,
                  has_mysql: Callable[[Mapping[str, str]], bool] = _has_mysql_client,
                  err_color: bool = False, target_host: Optional[str] = None, state: Optional[Path] = None) -> int:
    """``dfr configure`` (S16): the interview, then the file installed (§6.2) or the changed answers
    written into ``<stem>.d/90-local.yaml`` (§6.3), each shown and asked through ``gate``.
    ``target``: the file (``ConfigTarget.of``); without one, ``installed`` (the older callers' service
    file when it exists) or the service's. ``err``: the questions (``stderr``: its older name).
    ``err_color``: the color decision for ``err``, where the older form (``> FILE``) prints its
    steps; a caller without one gets them plain. ``target_host`` (``--target-host``, batch F): a
    database that exists now, refused before the first question when it is no writer endpoint;
    ``state``: the state directory the target lock reads (default the command's)."""
    environ = os.environ if environ is None else environ
    err = err if err is not None else stderr if stderr is not None else sys.stderr
    if target_host is not None:
        refusal = target_host_refusal(target_host)
        if refusal is not None:
            raise refusal
    if state is None:
        from ..sentinel import state_dir

        state = state_dir(dict(environ))
    if target is None:
        target = ConfigTarget(Path(installed) if installed is not None else Path(HOST_CONFIG),
                              environ.get(WRAPPER_ENV) == "1")
    if not stdin.isatty():
        # A refusal before anything was asked (no details: line). Two ways, each a block of its own
        # (configure asks: pasted with the --example line after it in one block, that line was its
        # first answer); the other way is the record's.
        raise ConfigError("the questions need a terminal", kind="refused", action="run it in a terminal",
                          commands=(target.configure(),),
                          alternative_note="or print every setting, explained, into a file to edit",
                          alternative=(Command("cd ~ && dfr configure --example > config.yaml"),))
    kind = _kind(out)
    if kind == "other":
        raise ConfigError("standard output is a pipe, not a terminal", kind="refused",
                          why="its screen goes to standard output", action="run it without the pipe",
                          commands=(target.configure(),))
    if target.wrapper and not _is_root():
        raise ConfigError("dfr configure writes the configuration as root: run it through dfr",
                          action="the dfr wrapper runs it as root", commands=(dfr("configure"),))
    if target.installed:
        if kind == "file":
            raise ConfigError(f"a configuration is installed ({target.path}): dfr configure changes it in a "
                              "terminal, without > FILE", action="run it so",
                              commands=(target.configure(),))
        return _installed_flow(target, out, stdin=stdin, err=err, place=place, environ=environ, gate=gate,
                               getpass=getpass, target_host=target_host, state=state)
    if kind == "file":
        if target_host is not None:
            raise ConfigError("--target-host is for dfr configure in a terminal, without > FILE",
                              action="run it so", commands=(target.configure(),))
        return _older_form(out, stdin=stdin, err=err, place=place, environ=environ, color=err_color)
    return _first_install(target, out, stdin=stdin, err=err, place=place, instance_id=instance_id, environ=environ,
                          gate=gate, getpass=getpass, has_mysql=has_mysql, target_host=target_host, state=state)


# --------------------------------------------------------------------------- a rehearsal's file (batch D, other3)

# The key column of the rehearsal's preview: observability.cloudwatch_namespace's width.
_REHEARSAL_KEYS = 34
# A unit's states in which it runs (or is about to, or is ending).
_RUNNING = ("active", "activating", "reloading", "deactivating")
REHEARSAL_SNS = "(empty: no notices from a rehearsal)"
REHEARSAL_LATER = ("the rest is config.yaml's own (not config.d/'s), the target's credentials too; the rehearsal "
                   "clone's script writes {name}.d/50-clone.yaml (its secret, baseline.cutover_at)")
# A password variable of the rehearsal's own (the review of batch D, D-SAFE-1): the service's name
# read from the same env file would make set-password, under --config NAME, replace production's.
REHEARSAL_PASSWORD = "{variable} (its own: dfr --config {name} config set-password {variable} writes it)"
# The clone's name is new in the account (D-SAFE-3): the clone's script refuses one that is not dfr's.
REHEARSAL_NEW = ("the clone {clone} must be new in this account and Region: the rehearsal clone's script stops "
                 "at one there already that is not tagged as the fallback of {original}")


def rehearsal_command(name: str) -> Command:
    """``dfr configure --rehearsal NAME``: the service's, whatever the context (``runnable.shown``)."""
    return Command(f"dfr configure --rehearsal {name}")


def _rehearsal_refused(what: str, **fields: Any) -> ConfigError:
    return ConfigError(what, exit_code=ExitCode.CONFIG_ERROR, **fields)


def rehearsal_target(host: str, clone_of: str, name: str) -> str:
    """The rehearsal's ``target.host``: the service's with its first name part
    ``<clone_of>-NAME`` (lower case, as RDS names its endpoints); the rest (``cluster-<id>``, the
    Region) is the account's and the Region's. Refused (ConfigError) when that name is no RDS
    identifier (an _ in NAME, two - together, over 63 characters) or is the service's own."""
    label, dot, rest = host.partition(".")
    wanted = f"{clone_of}-{name}".lower()
    if len(wanted) > 63:
        raise _rehearsal_refused(f"the rehearsal clone's name {wanted} would be {len(wanted)} characters: RDS takes "
                                 "63 at most", action="choose a shorter name")
    if not _IDENTIFIER.fullmatch(wanted):
        raise _rehearsal_refused(f"the rehearsal clone's name {wanted} is no RDS name",
                                 why="RDS takes letters, digits and single hyphens, not _ or -- or a - at the end",
                                 action="choose a name of letters, digits and -")
    if not dot or wanted == label.lower():
        raise _rehearsal_refused(f"the rehearsal clone's name {wanted} is the service's target",
                                 why=f"target.host is {host}", action="choose another name")
    return f"{wanted}.{rest}"


def rehearsal_variable(variable: str, name: str) -> str:
    """The rehearsal's password variable: the service's with ``_<NAME>`` after it, in capitals
    (``DFR_TARGET_PASSWORD_REHEARSAL``), so that no command run for the rehearsal writes or reads the
    service's (the review of batch D, D-SAFE-1)."""
    return f"{variable}_{name.upper().replace('-', '_')}"


def rehearsal_data(main: Mapping[str, Any], cfg: ReplicatorConfig, name: str) -> dict[str, Any]:
    """The rehearsal's file (D13): ``main`` (config.yaml's own values) with another target
    (``rehearsal_target``, ``target.clone_of`` the service's), no SNS topic, the CloudWatch
    namespace ``<the service's>/NAME``, no ``baseline.cutover_at`` (nor the ``start:
    at-timestamp`` that needs it: the rehearsal clone's script writes both into NAME.d/50-clone.yaml,
    as the service's does), and a ``password_env`` of its own (``rehearsal_variable``): the service's
    variable is in the same env file, and the remedies of a refused login would have the rehearsal
    write over it. ``cfg`` is the service's configuration as run reads it (its effective host,
    original and namespace)."""
    data = copy.deepcopy(dict(main))
    target = data.setdefault("target", {})
    if not cfg.target.clone_of:
        raise _rehearsal_refused("a rehearsal needs target.clone_of: its clone is made from the original",
                                 why="config.yaml names no original cluster (or instance)",
                                 action="set it, then run this again",
                                 commands=(dfr("config", "set", "target.clone_of=<original>"),))
    target["host"] = rehearsal_target(cfg.target.host, cfg.target.clone_of, name)
    target["clone_of"] = cfg.target.clone_of
    for key in ("credentials", "admin_credentials"):
        credentials = target.get(key)
        if isinstance(credentials, dict) and credentials.get("password_env"):
            credentials["password_env"] = rehearsal_variable(str(credentials["password_env"]), name)
    observability = data.setdefault("observability", {})
    observability.pop("sns_topic_arn", None)
    observability["cloudwatch_namespace"] = f"{cfg.observability.cloudwatch_namespace}/{name}"
    baseline = data.get("baseline")
    if isinstance(baseline, dict):
        baseline.pop("cutover_at", None)
        if baseline.get("start") == "at-timestamp":
            baseline.pop("start")
        if not baseline:
            data.pop("baseline")
    return data


def _rehearsal_text(data: Mapping[str, Any], name: str, service: Path, *, now: Optional[datetime],
                    user: Optional[str]) -> str:
    moment = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d %H:%M UTC")
    by = f" as {user}" if user and user != "root" else ""
    header = [
        f"# dsql-fallback-replicator {__version__}: a rehearsal's configuration, written by dfr configure",
        f"# --rehearsal {name} on {moment}{by}, from the values of",
        f"# {service} (not config.d's): another target, no SNS topic, its own",
        "# CloudWatch namespace, no baseline.cutover_at (the rehearsal clone's script pins it). Its drop-ins",
        f"# go in {name}.d/; dfr --config {name} runs with it (runbook, Rehearsal before the cut over).",
    ]
    return "\n".join(header) + "\n" + yaml.safe_dump(dict(data), sort_keys=False, default_flow_style=False)


def _rehearsal_rows(data: Mapping[str, Any], name: str) -> list[str]:
    rows = [("target.host", data["target"]["host"]), ("target.clone_of", data["target"]["clone_of"]),
            ("observability.sns_topic_arn", REHEARSAL_SNS),
            ("observability.cloudwatch_namespace", data["observability"]["cloudwatch_namespace"])]
    for key in ("credentials", "admin_credentials"):
        variable = (data["target"].get(key) or {}).get("password_env")
        if variable:
            rows.append((f"target.{key}.password_env", REHEARSAL_PASSWORD.format(variable=variable, name=name)))
    lines = []
    for key, text in rows:
        line = f"  {key:<{_REHEARSAL_KEYS}}  {text}"
        lines += [line] if cells(line) <= WIDTH else [f"  {key}", *prose_lines(text, indent=4, hang=6, width=WIDTH)]
    original = data["target"]["clone_of"]
    clone = data["target"]["host"].split(".", 1)[0]
    return [*lines, *prose_lines(REHEARSAL_LATER.format(name=name), indent=2, hang=4, width=WIDTH),
            *prose_lines(REHEARSAL_NEW.format(clone=clone, original=original), indent=2, hang=4, width=WIDTH)]


def _running(read_unit: Callable[[str], Optional[systemd.UnitState]]) -> Optional[ConfigError]:
    """The refusal while the service or a background resync runs (a rehearsal reads the same
    stream, on the same host); None when neither runs, or where systemd does not answer (no
    service there)."""
    service = read_unit(systemd.UNIT)
    if service is not None and service.active in _RUNNING:
        return _rehearsal_refused("the service is running: a rehearsal's file is written before the cut over",
                                  why="a rehearsal reads the service's stream, on this host",
                                  action="see what runs (it changes nothing)", commands=(dfr("status"),))
    resync = read_unit(systemd.RESYNC_UNIT)
    if resync is not None and resync.active in _RUNNING:
        return _rehearsal_refused(f"a resync is running ({systemd.RESYNC_UNIT})",
                                  why="a rehearsal reads the service's stream, on this host",
                                  action="let it end, then run this again; see it with", commands=(dfr("status"),))
    return None


def run_rehearsal(name: str, out: TextIO, *, config: Optional[str] = None, service: Optional[Path] = None,
                  gate: Gate = GO, environ: Optional[Mapping[str, str]] = None,
                  read_unit: Callable[[str], Optional[systemd.UnitState]] = systemd.read_unit,
                  now: Optional[datetime] = None) -> int:
    """``dfr configure --rehearsal NAME`` (D13): NAME.yaml next to the service's file, derived from
    its ``config.yaml`` (``rehearsal_data``), shown and asked ``yes`` through ``gate``, installed
    root:dfr 0640 through the wrapper (``config_write.install_main``: never over a file), with
    ``NAME.d`` (0750) for its drop-ins. ``config``: the file the command runs with, which must be
    the service's (``service``, the host's by default). Refused before anything is read when NAME
    is not one ``dfr --config`` takes, or NAME.yaml or NAME.d is there; before the preview when
    the derived target is refused, or the service or a background resync runs."""
    environ = os.environ if environ is None else environ
    service = Path(service or HOST_CONFIG)
    command = rehearsal_command(name) if context_name(name) else None
    if command is None:
        raise _rehearsal_refused("configure --rehearsal takes a name of letters, digits, _ and -, such as rehearsal",
                                 why=f"it names {context_file('NAME')}, which dfr --config NAME runs with (64 "
                                     "characters at most, not config)")
    if os.path.abspath(config or service) != str(service):
        raise _rehearsal_refused("configure --rehearsal writes a rehearsal's file from the service's configuration",
                                 why=f"this command runs with {os.path.abspath(str(config))}",
                                 action="run it without --config", commands=(command,))
    path = service.with_name(f"{name}.yaml")
    drop_ins = drop_in_dir(path)
    if os.path.lexists(path):
        raise _rehearsal_refused(f"{path.name} is there already: dfr never writes over it",
                                 action="use it as it is (this says what to do next for it), or choose another name",
                                 commands=(Command(f"dfr --config {name}"),))
    if os.path.lexists(drop_ins):
        raise _rehearsal_refused(f"{drop_ins.name}/ is there already: its drop-ins would apply over the new file",
                                 why="an earlier rehearsal's, whose file is gone (dfr never deletes it)",
                                 action="look at it, then move it away if it is an earlier rehearsal's, or choose "
                                        "another name", commands=(Command(f"sudo ls -la {quote(str(drop_ins))}"),))
    if not os.access(service.parent, os.W_OK | os.X_OK):
        raise _rehearsal_refused(f"cannot write {path}: permission denied", why="nothing was written",
                                 action="the dfr wrapper writes it as root", commands=(command,))
    loaded = load_layers(service, environ=environ)
    data = rehearsal_data(loaded.layers[0].data, loaded.config, name)
    refused = _running(read_unit)
    if refused is not None:
        raise refused
    text = _rehearsal_text(data, name, service, now=now, user=environ.get("SUDO_USER"))
    from .config_cmd import candidate_report

    checked = candidate_report(str(path), text, environ=environ)
    if checked.exit_code != 0:
        print_report(checked, out, color=gate.color, width=WIDTH)
        return ExitCode.CONFIG_ERROR
    owner = _owner()
    report = Report(command="configure", config=str(service), checks=[],
                    verdict=f"dfr configure would write {path} (a new file; {_owner_words(owner)}), a "
                            f"rehearsal's configuration from {service.name}:",
                    sections=[("", _rehearsal_rows(data, name))], verbose_option=False, json_option=False)
    question = Question(INSTALL_WORD, confirm_question(INSTALL_WORD, f"write {path.name}"), (), again=(command,))
    if gate.mode == "preview":
        # Without a terminal (DFR_NO_PROMPT=1): the preview under the no-terminal line 1, and the
        # command to run where it asks (configure has no --yes).
        shown = dataclasses.replace(report, state=f"{NO_TERMINAL}\n{report.verdict_line}",
                                    verdict=f"{DRY_RUN}; {report.verdict_line}",
                                    next_note="run it in a terminal", next=(command,))
        print_report(shown, gate.output, color=gate.color, width=WIDTH)
        return surface.find(("configure",)).previewed_exit
    if through(gate, report, question) != "go":
        return ExitCode.OK
    try:
        config_write.install_main(path, text, mode=0o640, owner=owner, environ=environ)
        config_write.make_dir(drop_ins, owner)
    except OSError as exc:
        raise ReplicatorError(f"cannot write {path}", why=envfile.os_why(exc),
                              action="see what is there, then run it again", commands=(command,),
                              exit_code=ExitCode.RUNTIME_ERROR) from None
    activity.note(f"wrote {path}")
    color = gate.color
    variables = [credentials["password_env"] for key in ("credentials", "admin_credentials")
                 if isinstance(credentials := data["target"].get(key), dict) and credentials.get("password_env")]
    activity.keep(f"wrote {path} and {drop_ins.name}/" + (
        f"; its own password variables: {', '.join(variables)}" if variables else ""))
    first = state_line("done", [f"{REHEARSAL_WRITTEN} ({path.name} and {drop_ins.name}/)",
                                f"{REHEARSAL_WRITTEN}: {path.name}", REHEARSAL_WRITTEN], color=color)
    if variables:
        # Its own password variables (D-SAFE-1), each asked twice and never shown: the first one
        # before anything else, since its commands log in with it (a block of two would paste the
        # second command as the first one's password); bare dfr names the next one.
        following = next_block("write the password it logs in with",
                               Command(f"dfr --config {name} config set-password {variables[0]}"), color=color)
    else:
        following = next_block("see what is left to do", Command(f"dfr --config {name}"), color=color)
    out.write(skeleton(first, (), following) + "\n")
    return ExitCode.OK


__all__ = ["ConfigTarget", "Installed", "change_assignments", "change_commands", "interview", "next_steps",
           "rehearsal_data", "rehearsal_target", "rehearsal_variable", "render", "run_configure", "run_rehearsal", "terminal_ask",
           "written_to"]
