# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr teardown``: the host part of taking the fallback down (D38, D13, §3.18).

It runs as root through the wrapper (systemctl needs it), and every step that reads or drops
``_dfr_meta`` runs as the service user dfr (``runuser``), as the replicator would. In order:

1. The facts, read first, while ``_dfr_meta`` is there: the recorded CDC stream, the freeze
   record (a rollback was made), a running resync; the effective ``target.host`` and
   ``target.clone_of``; the host's instance id and role.
2. Without a rollback, and with ``target.clone_of`` (the original the AWS part checks the
   clone's tag against, F2), the clone is only the replicator's copy: in a terminal the clone's
   choice comes first (G11-01: ``Type delete to delete it too (Enter keeps it)``; the word
   ``delete`` deletes it too, in the AWS part, with a final snapshot). Then the host part's
   preview, ``would take the fallback down (cannot be undone):`` with one row a change and what
   stays (G11-02), and the word ``teardown`` (D35). The full plan of both parts (the facts that
   decided it, what the AWS part deletes after) and the saved trigger definitions that go with
   ``_dfr_meta`` are the activity record's. ``--yes`` asks nothing, ``--delete-clone`` answers
   the choice. The record it would write is checked first, as ``read_record`` checks it: a
   configuration the record cannot hold is refused before anything changes.
3. The final status and trust report, saved while replication is on (their exit codes are recorded,
   never a stop), ``systemctl disable --now``, and the confirmed drop of ``admin state drop``
   (``--drop-freeze`` on a frozen target) as dfr, with this state directory: the drop writes its
   marker there (S12). The drop child (this module, ``drop CONFIG``) reports what it did as JSON.
   Each step is a live line while it runs and a ✓ line in the activity record; the screen says
   the end (G11-03: ``done: the host part is taken down``, then the AWS part in the admin shell)
   and a ``!`` row for a DSQL canary someone still has to see to: left to the DSQL admin role
   (its statements in the record) or kept for another replicator. Not checked (DSQL did not
   answer) or not dropped, line 1 says so and next: is the host part again, which drops it
   before the AWS part (the 2026-12-07 output review, findings F1, F2, F9 and X13). Saved
   trigger definitions never restored go with ``_dfr_meta`` without a rollback, whether the
   clone goes or stays, as the preview's drop row says before the word, and only as many as it
   said (re-test P-27, G11-02b); after a rollback they stop it there, with a person's command.
   A stop is the section 6 form: ``stopped at <step>: <cause>``, done / to do, one next:, then
   ``details:`` (STYLE rule 7, F7: the live lines stay).
4. Last, this module's record, ``<state_dir>/teardown.json``: what the AWS part (``dfr setup
    teardown``, in the admin shell) needs once ``_dfr_meta`` is gone; root:dfr 0640, so that the
    service user reads it and cannot write it in place. A second ``dfr teardown`` finds it and
    prints the AWS part's command again: ``./dfr-run teardown``, which gets the script, shows it
    and asks (S24). A DSQL canary its record says was not checked (or whose statement failed) it
    looks at again first, the canary alone, and the record keeps what it finds. Its fields go
    into that script, so reading it checks each one's shape (``from_json``, finding F1), and the
    host part writes only values that pass. The state
    directory is the service user's, who could put another file in the record's place: on the
    host (a group dfr) only a regular file root owns, and no one else can write, is read (F5).

A command printed for a person carries no ``--yes`` (S4): run again, the teardown shows and asks.

A host part that stops after the word (a refused drop) keeps its facts in
``<state_dir>/teardown-facts.json``, root:dfr 0640 and read as the record is, so that the next
``dfr teardown`` still knows whether a rollback was made once ``_dfr_meta`` is gone. The facts
child and the drop child are this module run as dfr (``python -m
dsql_fallback_replicator.cli.teardown_cmd facts CONFIG``, ``… drop CONFIG [--drop-freeze]
[--restore-triggers | --force N]`` or ``… drop CONFIG --canary``). The drop child writes an
activity line of its own, for the operator.

A record next to an enabled or running unit and a state store is an earlier teardown's, of a
fallback set up again on this host since: this teardown replaces it (and ignores its kept facts).

Before the clone (``host_state.no_clone``: ``target.clone_of`` set, no ``<stem>.d/50-clone.yaml``)
there is no target: only the preparation is taken down. No facts child, no final reports and no
drop (there is no ``_dfr_meta`` and no DSQL canary: init cannot run before the clone); replication
is stopped and kept off at boot when its unit is installed, and the record is written with
``delete_clone`` false. Its preview and its done screen say so, with the AWS part's command, which
then deletes what the preparation made (the clone's parameter group ``dfr-<h8>`` included, for
MySQL) and skips what is not there. The 2026-12-07 hands-on test found the teardown a dead end
there: the facts child could not read the original's secret, and its error sent the operator to
``dfr status``, which says to create the clone.

A configuration other than the service's (a rehearsal's, S31): the unit runs only the service's
file (S32), so this host part never reads or drives it, nor the resync's unit: decided from the
path before anything is touched, as ``dfr start`` and ``dfr stop`` refuse such a file. Its
replicator is the operator's to stop (Ctrl-C in its terminal; the drop refuses while it
replicates), and a running resync refuses it. When the service's ``config.yaml`` names the same
Kinesis stream, every AWS name is the same (``setup_names``: they come from its ARN), so the
record keeps them (``kept_shared``): the AWS part deletes only the clone (when asked, tagged) and
its security group, as the runbook's rehearsal step 7 does by hand. The record names its file
(``config``), and only that file's readers take it (``host_state.current_teardown``):
production's ``dfr`` and ``dfr start`` never read a rehearsal's teardown as their own. Every
command a screen prints for it is that file's own (``own_command``: the program itself, as root
for the teardown), never ``dfr teardown``, which would take the service down (the benchmark
review of 2026-12-09, rank 1, A).
"""

from __future__ import annotations

import grp
import io
import json
import os
import pwd
import re
import select
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, crash, envfile, host, systemd
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..host_state import AWS_PART_NOTE
from ..meta import operation
from ..runnable import BINARY, ENV_FILE, STATE_DIR, Command, dfr, plain_path, program_command, quote, run_command
from ..sentinel import state_dir as default_state_dir
from ..systemd import UnitState
from . import prompt, surface
from .live_line import LiveLine, Steps, took
from .output import (TRACE_LEAD, Check, blocker_row, cells, command_lines, count, details_lines, is_copy_marker,
                     labelled, labelled_rows, listed, look_row, next_block, preview_header, prose_lines, skeleton,
                     state_line, stop_rows, trace_lines, when)
from .prompt import Ask, ask_for, choice_question, confirm_question, interactive as is_interactive, preview_then_ask
from .report import Report, render_text
from .setup_names import FALLBACK_TAG

TEARDOWN_RECORD = "teardown.json"           # in the state directory, 0640 root:dfr (the service user reads it)
TEARDOWN_FACTS = "teardown-facts.json"      # an interrupted host part's facts, for the next dfr teardown; 0640 root:dfr
FINAL_REPORTS = (("final-status.json", ("status", "--json")), ("final-trust-report.json", ("rollback", "--json")))
MODULE = "dsql_fallback_replicator.cli.teardown_cmd"
SERVICE_USER = "dfr"
UNIT = systemd.UNIT
CITATION = "(getting started, Taking the fallback down)"     # the record's sentences only (no screen cites)
# The preview's stop row (G11-02): what the host part does to the service's unit.
REPLICATION_OFF = "replication, and keep it off at boot"
# How long each child may take: the trust report runs rollback's checks (its orphan scans), and the
# drop may watch the DSQL canary for evidence.canary_interval_seconds.
SECONDS = {"facts": 120.0, "status": 300.0, "rollback": 1800.0, "drop": 600.0, "systemctl": 120.0}
# The teardown lock's holder child (D9 of batch B): its first answer (the facts child's time: a
# slow target that answers the facts in time answers the holder too), and each phase's "ok".
HOLD_SECONDS = {"start": SECONDS["facts"], "phase": 10.0, "end": 10.0}
# The live lines whose step takes long (conventions §5): never cut at 76 cells, whatever the
# elapsed time (retest P64), with the host part's count too (decision A of 2026-12-20).
READING_LIVE = "reading the state store"
TRUST_REPORT_LIVE = "saving the final trust report"
# The drop on a database dfr did not make, its saved triggers first (NC-45), and a shorter form
# that keeps its words whole beside the count (decision A of 2026-12-20: never cut while a shorter
# wording fits).
RESTORING_LIVE = ("creating the saved triggers again, then dropping _dfr_meta",
                  "creating the triggers again, dropping _dfr_meta")
DROPPING_LIVE = "dropping _dfr_meta and the DSQL canary"
_PASSED_ON = ("DFR_STATE_DIR", "DFR_ENV_FILE")
_RUNNING = ("active", "activating", "reloading", "deactivating")
_WIDTH = 76                  # every printed line (S27)
# The record's full plan (D34's would-do list): the label at 2, its text at 21.
_LABEL, _TEXT = 2, 21
# The preview's rows (G11-02): a verb at 2 (stop, drop, delete, stays: 6 cells at most), its text at 10.
_ROW = 10
# Before the clone (host_state.no_clone): the preview's verdict (after "dry run: nothing changed; "
# it is 76 columns, one line), and what the host part did; said once, no step line for what is not
# done (re-test Q-03).
NO_CLONE_PREVIEW = "no clone was made: teardown undoes the preparation"
NO_CLONE_DONE = "replication is off (no clone was made: nothing else to do here)"
# The same of another configuration's host part (a rehearsal's): it never stops replication (S32).
NO_CLONE_DONE_OTHER = "its record is written (no clone was made: nothing else to do here)"
# Why a clone stays without an original (F2): the AWS part deletes only one tagged as its fallback.
_NO_ORIGINAL = f"target.clone_of is not set, so the AWS part cannot check the clone's {FALLBACK_TAG} tag"
# Another file on the service's Kinesis stream with no clone of its own: what the AWS part deletes.
_NOTHING_OF_ITS_OWN = "nothing of its own (the rest is the service's: kept)"


def _service_path() -> str:
    """The service's configuration, the one file its unit runs (S32), read when used."""
    from . import service_cmd

    return service_cmd.HOST_CONFIG


def shared_text(mysql: bool) -> str:
    """What another file on the service's Kinesis stream shares with it, every name of the
    preparation (``setup_names``: from the stream's ARN), and who uses it: the host part's
    ``kept:`` row and the AWS part's ``kept:`` line say it alike."""
    items = ["the CDC and Kinesis streams", "the CDC role", "the host's policies",
             *(["the parameter group"] if mysql else [])]
    return f"{_listed(items)}: {_service_path()} uses them too"


# The record's fields go into the AWS part's script (finding F1), so a record whose fields do not
# have these shapes is not one this version wrote (``_check``). The DSQL stream id is
# stream_identity's, the clone and the original are RDS identifiers, the Kinesis stream's ARN is
# the configuration's.
# An AWS Region: ap-northeast-2, us-gov-west-1, us-isob-east-1, eusc-de-east-1 (letters, digits and -).
_REGION = re.compile(r"[a-z]{2,4}(-[a-z]+){1,3}-[0-9]{1,2}")
_ROLE = re.compile(r"[\w+=,.@-]{1,64}", re.ASCII)                # an IAM role name (setup_cmd._ROLE_NAME)
_INSTANCE_ID = re.compile(r"i-[0-9a-f]{8,17}")                    # an EC2 instance id
_BY_LENGTH = 64                                                   # who ran it: printable, at most this
_BY = re.compile(r"[\x20-\x7e]{1,%d}" % _BY_LENGTH)                 # printable ASCII only (escaped at the sink)
_CONFIG_PATH = re.compile(r"/[\x20-\x7e]{1,4095}")                 # another configuration's absolute path


@dataclass(frozen=True)
class TeardownRecord:
    host_done_at: datetime
    by: str
    rolled_back: bool                       # a freeze record was there when the host part ran
    delete_clone: bool                      # the operator typed delete (never after a rollback)
    clone: Optional[str]                    # the cluster (or RDS instance) the effective target.host names
    original: Optional[str]                 # target.clone_of
    region: str
    kinesis_stream_arn: str
    cdc_stream_id: Optional[str]            # the recorded one (stream identity), read before the drop
    instance_id: Optional[str]
    role: Optional[str]
    final_reports: Mapping[str, int] = field(default_factory=dict)   # "final-status.json" -> its exit code
    # What became of the DSQL canary (admin_meta.CANARY_STATES); None in a record of an earlier
    # version, or before the clone. A second dfr teardown says it again (finding F1).
    canary: Optional[str] = None
    # The configuration's source.cluster_id at the host part; None in a record of an earlier
    # version. The AWS part refuses a configuration of another DSQL cluster: it would look for the
    # CDC stream there and leave the earlier cluster's (the review of V1-V7, F2).
    dsql_cluster: Optional[str] = None
    # The configuration's absolute path when it is not the service's (a rehearsal's); None for the
    # service's, and in a record of an earlier version. Only that file's readers take the record
    # (host_state.current_teardown).
    config: Optional[str] = None
    # The service's config.yaml names the same Kinesis stream: the streams, the CDC role, the host's
    # policies and the parameter group, all named after it, are the service's too, and the AWS part
    # keeps them (only with ``config``).
    kept_shared: bool = False
    # A database dfr did not make (target.existing, batch F; NC-43): its identifier and port, and the
    # one ingress rule the access script recorded, copied from its trusted record (the AWS part
    # revokes that rule and no other, NC-42). None, and not written, in clone mode.
    existing: Optional[str] = None
    port: Optional[int] = None
    access_rule: Optional[str] = None
    access_group: Optional[str] = None
    access_source: Optional[str] = None
    access_port: Optional[int] = None


# The fields of a database dfr did not make (record_json writes them only when set).
_EXISTING_FIELDS = ("existing", "port", "access_rule", "access_group", "access_source", "access_port")


def _utc_text(moment: datetime) -> str:
    if moment.tzinfo is None:
        raise ValueError("host_done_at has no timezone")
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def record_json(record: TeardownRecord) -> dict[str, Any]:
    """The record as ``teardown.json`` holds it: its fields, the time in ISO 8601 UTC with ``Z``.
    ValueError for a time without a timezone, which would be read as this host's local time.
    ``config`` and ``kept_shared`` only when set (another configuration's): the service's record
    is as it was."""
    document = {"host_done_at": _utc_text(record.host_done_at), "by": record.by,
                "rolled_back": record.rolled_back, "delete_clone": record.delete_clone, "clone": record.clone,
                "original": record.original, "region": record.region, "kinesis_stream_arn": record.kinesis_stream_arn,
                "cdc_stream_id": record.cdc_stream_id, "instance_id": record.instance_id, "role": record.role,
                "final_reports": dict(record.final_reports), "canary": record.canary,
                "dsql_cluster": record.dsql_cluster}
    if record.config is not None:
        document["config"] = record.config
    if record.kept_shared:
        document["kept_shared"] = True
    for key in _EXISTING_FIELDS:
        if getattr(record, key) is not None:
            document[key] = getattr(record, key)
    return document


def _port(document: Mapping[str, Any], key: str) -> Optional[int]:
    value = document.get(key)
    if value is not None and (type(value) is not int or not 1 <= value <= 65535):
        raise ValueError(f"{key} is not a TCP port")
    return value


def _optional(document: Mapping[str, Any], key: str) -> Optional[str]:
    value = document.get(key)
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{key} is not text")
    return value


def from_json(document: Mapping[str, Any]) -> TeardownRecord:
    """``record_json``'s inverse. ValueError (or KeyError) for a document of another shape, or a
    field this version would not write (``_check``)."""
    moment = datetime.fromisoformat(str(document["host_done_at"]).replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError("host_done_at has no timezone")
    reports = document.get("final_reports") or {}
    if not isinstance(reports, Mapping) or not all(type(v) is int for v in reports.values()):
        raise ValueError("final_reports is not a map of exit codes")
    for key in ("rolled_back", "delete_clone"):
        if not isinstance(document[key], bool):
            raise ValueError(f"{key} is not true or false")
    for key in ("by", "region", "kinesis_stream_arn"):
        if not isinstance(document[key], str):
            raise ValueError(f"{key} is not text")
    if not isinstance(document.get("kept_shared", False), bool):
        raise ValueError("kept_shared is not true or false")
    return _check(TeardownRecord(host_done_at=moment, by=document["by"], rolled_back=document["rolled_back"],
                                 delete_clone=document["delete_clone"], clone=_optional(document, "clone"),
                                 original=_optional(document, "original"), region=document["region"],
                                 kinesis_stream_arn=document["kinesis_stream_arn"],
                                 cdc_stream_id=_optional(document, "cdc_stream_id"),
                                 instance_id=_optional(document, "instance_id"), role=_optional(document, "role"),
                                 final_reports={str(k): int(v) for k, v in reports.items()},
                                 canary=_optional(document, "canary"),
                                 dsql_cluster=_optional(document, "dsql_cluster"),
                                 config=_optional(document, "config"),
                                 kept_shared=document.get("kept_shared", False),
                                 existing=_optional(document, "existing"), port=_port(document, "port"),
                                 access_rule=_optional(document, "access_rule"),
                                 access_group=_optional(document, "access_group"),
                                 access_source=_optional(document, "access_source"),
                                 access_port=_port(document, "access_port")))


def _check(record: TeardownRecord) -> TeardownRecord:
    """``record`` when every field the AWS part's script holds has the shape this version writes
    (finding F1), else ValueError: the Region, the Kinesis stream's ARN, the CDC stream id, the
    role, the instance id, the clone, the original and the DSQL cluster; who ran it printable and at most 64
    characters. The optional ones may be None.

    And when its fields agree as the host part writes them: the Region is its Kinesis stream's
    (the configuration's), and the clone is to be deleted only without a rollback and with a
    clone (``_Plan.may_delete_clone``). Another record would have the AWS part delete in another
    Region, or delete the application's database."""
    from ..config.model import _CLUSTER_ID, _GROUP_ID, _KINESIS_ARN, _RULE_ID, RDS_IDENTIFIER
    from ..meta.stream_identity import STREAM_ID
    from .admin_meta import CANARY_STATES

    fields = (("region", record.region, _REGION, "an AWS Region"),
              ("kinesis_stream_arn", record.kinesis_stream_arn, _KINESIS_ARN, "a Kinesis stream's ARN"),
              ("cdc_stream_id", record.cdc_stream_id, STREAM_ID, "a DSQL stream id"),
              ("role", record.role, _ROLE, "an IAM role name"),
              ("instance_id", record.instance_id, _INSTANCE_ID, "an EC2 instance id"),
              ("clone", record.clone, RDS_IDENTIFIER, "an RDS identifier"),
              ("original", record.original, RDS_IDENTIFIER, "an RDS identifier"),
              ("dsql_cluster", record.dsql_cluster, _CLUSTER_ID, "a DSQL cluster identifier"),
              ("existing", record.existing, RDS_IDENTIFIER, "an RDS identifier"),
              ("access_rule", record.access_rule, _RULE_ID, "a security group rule id"),
              ("access_group", record.access_group, _GROUP_ID, "a security group id"),
              ("access_source", record.access_source, _GROUP_ID, "a security group id"))
    for key, value, pattern, what in fields:
        if value is not None and not pattern.fullmatch(value):
            raise ValueError(f"{key} is not {what}: {value[:80]!r}")
    if not _BY.fullmatch(record.by):
        raise ValueError(f"by is not a name of at most {_BY_LENGTH} printable ASCII characters: {record.by[:80]!r}")
    if record.canary is not None and record.canary not in CANARY_STATES:
        raise ValueError(f"canary is not one of {', '.join(CANARY_STATES)}: {record.canary[:80]!r}")
    arn = _KINESIS_ARN.fullmatch(record.kinesis_stream_arn)
    assert arn is not None                  # checked above
    if record.region != arn["region"]:
        raise ValueError(f"region {record.region} is not its Kinesis stream's ({arn['region']})")
    if record.delete_clone and record.rolled_back:
        raise ValueError("delete_clone after a rollback: the clone is the application's database")
    if record.delete_clone and record.clone is None:
        raise ValueError("delete_clone without a clone")
    if record.config is not None and not _CONFIG_PATH.fullmatch(record.config):
        raise ValueError(f"config is not an absolute path of printable ASCII: {record.config[:80]!r}")
    if record.kept_shared and record.config is None:
        # The service's own record keeps nothing of its own for itself.
        raise ValueError("kept_shared without a configuration of its own")
    for key in ("port", "access_port"):
        value = getattr(record, key)
        if value is not None and (type(value) is not int or not 1 <= value <= 65535):
            raise ValueError(f"{key} is not a TCP port")
    access = (record.access_rule, record.access_group, record.access_source, record.access_port)
    if record.existing is not None:
        # A database dfr did not make is never deleted, and is no clone of an original (NC-43).
        for key in ("clone", "original"):
            if getattr(record, key) is not None:
                raise ValueError(f"existing with {key}: the database is not a clone")
        if record.delete_clone:
            raise ValueError("existing with delete_clone: dfr deletes no database it did not make")
        if any(value is not None for value in access) and not all(value is not None for value in access):
            raise ValueError("access_rule, access_group, access_source and access_port go together")
    elif any(value is not None for value in (record.port, *access)):
        raise ValueError("an access rule or port without existing")
    return record


def _known(pattern: re.Pattern[str], value: Optional[str]) -> Optional[str]:
    """``value`` when the record can hold it (``_check``), else None: not known (the AWS part then
    leaves that step to the operator)."""
    return value if value is not None and pattern.fullmatch(value) else None


def _by(name: str) -> str:
    """Who ran the host part, as the record holds it: printable ASCII (anything else a ``?``), at most 64
    characters."""
    return "".join(c if " " <= c <= "~" else "?" for c in name)[:_BY_LENGTH] or "?"


def _service_gid() -> Optional[int]:
    """The group dfr's id, when there is such a group (on the host); None elsewhere."""
    try:
        return grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return None


def _root_file(path: Path) -> Optional[tuple[bytes, float]]:
    """What ``path`` holds and when root wrote it (its mtime: dfr can rename root's file, never
    change it), a file the host part wrote as root (the record, the kept facts); None when there is
    none. The state directory is the service user's: dfr cannot write such a file in
    place, but can put another one, or a symlink, in its place. So the file is opened without
    following a symlink (and without waiting on a FIFO), and read only when it is a regular file;
    where there is a group dfr (on the host: the group ``_record_owner`` gives these files), only
    when root owns it and neither its group nor others can write it (finding F5), whoever reads it
    (dfr through the group's read, or root). ValueError saying what it is instead; OSError when it
    cannot be read."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if path.is_symlink():
            raise ValueError("it is a symlink, which the host part never writes") from exc
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("it is not a regular file")
        if _service_gid() is not None:
            if info.st_uid != 0:
                raise ValueError(f"it is owned by uid {info.st_uid}, not root, who writes it")
            if info.st_mode & 0o022:
                raise ValueError(f"its group or others can write it (mode {stat.S_IMODE(info.st_mode):04o})")
        with open(fd, "rb", closefd=False) as handle:
            return handle.read(), info.st_mtime
    finally:
        os.close(fd)


def read_record(state_dir: Path, *, config_path: Optional[str] = None) -> Optional[TeardownRecord]:
    """The record the host part wrote in ``state_dir``; None when there is none. On the host only
    root's own (``_root_file``): the service user, who runs ``dfr setup teardown``, reads it and
    cannot replace it with its own. ``config_path``: the configuration whose host part a refusal
    names (``own_command``; None: the service's)."""
    path = Path(state_dir) / TEARDOWN_RECORD
    try:
        data = _root_file(path)
    except OSError as exc:
        raise ReplicatorError(f"the teardown record {path} cannot be read", why=str(exc),
                              action="run it as the service user, through the wrapper on the host") from exc
    except ValueError as exc:
        raise _not_root_s(f"the teardown record {path} is not one this version wrote", path, exc,
                          config_path=config_path) from exc
    if data is None:
        return None
    try:
        return from_json(json.loads(data[0].decode("utf-8")))
    except (ValueError, KeyError, TypeError) as exc:
        raise _not_written(path, exc) from exc


def _not_written(path: Path, exc: Exception) -> ReplicatorError:
    return ReplicatorError(f"the teardown record {path} is not one this version wrote", why=str(exc) or None,
                           action="keep the file for the bug report (the host part writes it last, after "
                                  "everything else it does)")


def _not_root_s(what: str, path: Path, exc: Exception, *, config_path: Optional[str] = None) -> ReplicatorError:
    """A file at the record's (or the kept facts') place that root did not write as this version
    does: an earlier version's (dfr:dfr), or one the service user put there."""
    return ReplicatorError(what, why=str(exc) or None,
                           action="an earlier version wrote it as dfr, or the service user put it there: move it "
                                  "away as root, then take the host part down again (without _dfr_meta the record "
                                  "it writes keeps the clone)",
                           commands=(Command(f"sudo mv {path} {path}.refused"), own_command(config_path, "teardown")),
                           exit_code=ExitCode.CONFIG_ERROR)


def service_file(config_path: Optional[str]) -> bool:
    """The service's configuration (None: it), the one file the unit runs (S32), as ``dfr start``
    and ``dfr stop`` take it (``service_cmd.HOST_CONFIG``)."""
    from . import service_cmd

    return config_path is None or os.path.abspath(config_path) == service_cmd.HOST_CONFIG


def own_command(config_path: Optional[str], *words: str, confirmed: bool = False) -> Command:
    """The command for this configuration: ``dfr <words>`` for the service's; for another file (a
    rehearsal's) the program itself with that file, never ``dfr <words>``, which takes the
    service's (``dfr teardown`` there would take the service down). The teardown as root, with the
    state directory and environment file the wrapper gives (``sudo DFR_STATE_DIR=… DFR_ENV_FILE=…
    <the program> <FILE> teardown``); any other command as the service user
    (``runnable.program_command``)."""
    if service_file(config_path):
        command = dfr(*words)
    elif words[:1] == ("teardown",):
        assert config_path is not None
        command = Command(" ".join(["sudo", f"DFR_STATE_DIR={STATE_DIR}", f"DFR_ENV_FILE={ENV_FILE}", BINARY,
                                    quote(os.path.abspath(config_path)), *(quote(word) for word in words)]))
    else:
        assert config_path is not None
        command = program_command(os.path.abspath(config_path), *words)
    return replace(command, confirmed=True) if confirmed else command


# --------------------------------------------------------------------------- the facts (as dfr)


@dataclass(frozen=True)
class HostFacts:
    """What the host part reads from ``_dfr_meta`` before anything changes."""

    meta: bool                              # _dfr_meta exists
    frozen_at: Optional[datetime] = None    # the freeze record: a rollback was made
    cdc_stream_id: Optional[str] = None     # the recorded stream identity
    resync_running: bool = False
    resync_unit: Optional[str] = None       # the running resync's transient unit; None: in a terminal
    resync_tables: tuple[str, ...] = ()
    resync_by: Optional[str] = None
    final_reports: Mapping[str, int] = field(default_factory=dict)   # saved by an earlier, interrupted run
    # A database dfr did not make (target.existing, or the mode record of an init on it: NC-63):
    # its identifier; what makes its _dfr_meta another setup's (NC-66); its saved triggers not
    # restored yet, which the drop creates again as their definers (MySQL).
    existing: Optional[str] = None
    other_setup: Optional[str] = None
    triggers: int = 0
    # Clone mode: the saved trigger definitions never restored, (name, statement), that go with
    # _dfr_meta: the teardown's record keeps them before the drop (canonical 9), so that none is lost.
    definitions: tuple[tuple[str, str], ...] = ()


def facts_json(facts: HostFacts) -> dict[str, Any]:
    document = {"meta": facts.meta, "frozen_at": _utc_text(facts.frozen_at) if facts.frozen_at else None,
                "cdc_stream_id": facts.cdc_stream_id, "resync_running": facts.resync_running,
                "resync_unit": facts.resync_unit, "resync_tables": list(facts.resync_tables),
                "resync_by": facts.resync_by, "final_reports": dict(facts.final_reports)}
    if facts.existing is not None:
        document.update(existing=facts.existing, other_setup=facts.other_setup, triggers=facts.triggers)
    elif facts.triggers:
        document["triggers"] = facts.triggers       # clone mode: what the drop takes with _dfr_meta (P-27)
    if facts.definitions:
        document["definitions"] = [[name, statement] for name, statement in facts.definitions]
    return document


def _definitions(document: Mapping[str, Any]) -> tuple[tuple[str, str], ...]:
    """A facts document's saved trigger definitions, ``[[name, statement], …]``; ValueError for
    another shape."""
    found = document.get("definitions") or []
    if not isinstance(found, list) or not all(isinstance(pair, list) and len(pair) == 2
                                              and all(isinstance(part, str) for part in pair) for pair in found):
        raise ValueError("definitions is not a list of [name, statement]")
    return tuple((name, statement) for name, statement in found)


def facts_from_json(document: Mapping[str, Any]) -> HostFacts:
    """``facts_json``'s inverse. ValueError for another shape, or a CDC stream id that is not a
    DSQL stream id: it would go into the record, then into the AWS part's script (finding F1)."""
    from ..meta.stream_identity import STREAM_ID

    frozen = document.get("frozen_at")
    moment = datetime.fromisoformat(str(frozen).replace("Z", "+00:00")) if frozen else None
    reports = document.get("final_reports") or {}
    if not isinstance(document.get("meta"), bool) or not isinstance(reports, Mapping):
        raise ValueError("not a facts document")
    stream = _optional(document, "cdc_stream_id")
    if stream is not None and not STREAM_ID.fullmatch(stream):
        raise ValueError(f"cdc_stream_id is not a DSQL stream id: {stream[:80]!r}")
    from ..config.model import RDS_IDENTIFIER

    existing = _optional(document, "existing")
    if existing is not None and not RDS_IDENTIFIER.fullmatch(existing):
        raise ValueError(f"existing is not an RDS identifier: {existing[:80]!r}")
    saved = document.get("triggers") or 0
    if type(saved) is not int or saved < 0:
        raise ValueError("triggers is not a count")
    return HostFacts(meta=document["meta"], frozen_at=moment, cdc_stream_id=stream,
                     resync_running=bool(document.get("resync_running")),
                     resync_unit=_optional(document, "resync_unit"),
                     resync_tables=tuple(str(t) for t in document.get("resync_tables") or ()),
                     resync_by=_optional(document, "resync_by"),
                     final_reports={str(k): int(v) for k, v in reports.items()},
                     existing=existing, other_setup=_optional(document, "other_setup"), triggers=saved,
                     definitions=_definitions(document))


def read_facts(cfg: Any, services: Any, *, now: datetime, unit_active: Optional[bool]) -> HostFacts:
    """The facts from the target, over the admin connection the replicator's tools use. A missing
    ``_dfr_meta`` is a fact (``meta=False``); the lease row is required, the stream identity and
    the resync are read when they can be (an older store may lack them)."""
    from ..meta import lease, resync_run, schema, stream_identity

    db = services.open_target(cfg, admin=True)
    try:
        exists = schema.schema_version(db) != 0
        db.rollback()
        if not exists:
            return HostFacts(meta=False)
        state = lease.read_state(db)
        db.rollback()
        identity = None
        try:
            identity = stream_identity.read_identity(db)
        except Exception:  # noqa: BLE001 - the AWS part also finds the streams into the Kinesis stream
            pass
        db.rollback()
        resync = None
        try:
            resync = resync_run.state(db, now=now, unit_active=unit_active)
        except Exception:  # noqa: BLE001 - no resync record in an older store
            pass
        db.rollback()
        more = _existing_facts(cfg, db)
    finally:
        db.close()
    running = resync is not None and resync.running and resync.run is not None
    return HostFacts(meta=True, frozen_at=state.frozen_at,
                     cdc_stream_id=identity.cdc_stream_id if identity else None,
                     resync_running=running,
                     resync_unit=resync.run.unit if running and resync and resync.run else None,
                     resync_tables=tuple(sorted(resync.reloading)) if running and resync else (),
                     resync_by=resync.run.by if running and resync and resync.run else None, **more)


def _existing_facts(cfg: Any, db: Any) -> dict[str, Any]:
    """On a database dfr did not make (NC-63): its identifier, another setup's identity (NC-66);
    and the saved triggers not restored yet (in clone mode too: a teardown that deletes the clone
    says they go, re-test P-27). PostgreSQL saves none: nothing."""
    from ..meta import init_record
    from ..target import triggers
    from .admin_meta import other_setup

    existing = init_record.effective_existing(cfg, db)
    other = other_setup(cfg, db) if existing is not None else None
    found: list[Any] = []
    if db.dialect.is_mysql:
        try:
            found = list(triggers.saved(db, pending_only=True))
        except Exception:  # noqa: BLE001 - not counted: the drop finds them all the same
            found = []
        db.rollback()
    saved = len(found)
    if existing is None:
        # Clone mode: their statements too, which the teardown's record keeps before the drop takes
        # them with _dfr_meta (canonical 9).
        definitions = tuple((str(item.name), str(item.statement)) for item in found
                            if isinstance(getattr(item, "statement", None), str))
        return {"triggers": saved, **({"definitions": definitions} if definitions else {})} if saved else {}
    return {"existing": existing, "other_setup": other, "triggers": saved}


def _facts_main(argv: list[str], *, out: TextIO = sys.stdout) -> int:
    """The facts child: run as dfr by the host part, it prints the facts (or an error) as JSON."""
    if len(argv) != 2 or argv[0] != "facts":
        out.write(json.dumps({"error": {"what": "usage: python -m " + MODULE + " facts CONFIG"}}) + "\n")
        return ExitCode.CONFIG_ERROR
    from ..config import load_config
    from ..services import default_services

    try:
        environ = os.environ
        envfile.load(environ)
        cfg = load_config(argv[1], environ=environ)
        unit = systemd.read_unit(systemd.RESYNC_UNIT)
        active = None if unit is None or unit.load == "not-found" else unit.active in _RUNNING
        facts = read_facts(cfg, default_services(cfg), now=datetime.now(timezone.utc), unit_active=active)
    except ReplicatorError as err:
        out.write(json.dumps({"error": {"what": err.what, "why": err.why, "kind": err.kind}}) + "\n")
        return int(err.exit_code)
    except Exception as exc:  # noqa: BLE001 - the host part says the target did not answer
        out.write(json.dumps({"error": _child_error(exc, child="facts", config_path=argv[1])}) + "\n")
        return ExitCode.RUNTIME_ERROR
    out.write(json.dumps(facts_json(facts)) + "\n")
    return ExitCode.OK


def _child_error(exc: BaseException, *, child: str, config_path: str, err: Optional[TextIO] = None) -> dict[str, Any]:
    """A child's error the host part reads, for what no ``ReplicatorError`` said: its first line,
    masked (it went out unmasked). A bug in dfr (``apply.errors.explain`` finds no lost connection,
    privilege or file in it) also writes its crash file, as dfr (``crash.write``, STYLE rule 32):
    its type before the line, ``detail`` ``trace: <path>`` (as start's children's), the bug's
    note and ``kind`` internal; a crash file it could not write leaves its report on the child's
    standard error, which the host part prints."""
    from ..apply.errors import explain
    from ..redact import redact

    text = str(exc).strip().splitlines()
    first = redact(text[0][:300]) if text else type(exc).__name__
    if explain(exc) is not None:
        return {"what": first}
    written = crash.write(exc, words=f"teardown {child}", config=config_path,
                          command=f"python -m {MODULE} {child} {config_path} (a child of dfr teardown, as dfr)")
    if written.path is None:
        (err or sys.stderr).write(written.text)
    return {"what": f"{type(exc).__name__}: {first}" if text else first, "detail": f"{TRACE_LEAD}{written.line}",
            "note": crash.CHILD_NOTE, "kind": "internal"}


def _child_trace(error: Mapping[str, Any]) -> Optional[str]:
    """A child's crash file (``_child_error``'s ``detail``): its path, or ``not written (…)``."""
    detail = error.get("detail")
    if isinstance(detail, str) and detail.startswith(TRACE_LEAD):
        return detail[len(TRACE_LEAD):].split("; ", 1)[0] or None
    return None


def _drop_main(argv: list[str], *, out: TextIO = sys.stdout) -> int:
    """The drop child: run as dfr by the host part, the confirmed drop (``admin_meta.run_drop``,
    as ``dfr admin state drop --yes`` runs it), with what it did as JSON in place of its screen:
    ``{"dropped": …}`` (``admin_meta.dropped_json``), ``{"refused": {"pending": […]}}`` while saved
    trigger definitions are not restored, or ``{"error": …}``. The host part then says each step
    in its own words; it used to pass the drop's screen through and end on a fixed verdict that
    said the canary was dropped when it was kept, left to the DSQL admin role or not checked
    (the 2026-12-07 output review, findings F1, F2, F9 and X13).

    An error keeps its why and its note (``error.why``, ``error.note``), which the host part
    prints: a drop marker that could not be written said only what, without "do not start
    replication on this target before a first init". It writes its own activity line, as
    ``admin state drop --yes`` (``--drop-freeze``) for the operator the host part names in
    ``DFR_BY``: a refused or failed drop left no line of its own (the review of the K6 patch).

    ``--canary``: the DSQL canary alone (``admin_meta.drop_canary``), never ``_dfr_meta``: a second
    ``dfr teardown`` whose record says the canary was not checked looks at it again.

    ``--restore-triggers`` (a database dfr did not make, NC-45): the saved triggers created again
    as their definers before ``_dfr_meta`` goes; those it cannot are refused with their statements
    file (``{"refused": {"pending": […], "file": …, "reasons": {…}}}``).

    ``--force N`` (clone mode, the clone deleted too, re-test P-27): the N saved trigger definitions
    never restored that the teardown said go are dropped with ``_dfr_meta``; another number pending
    refuses as without it (``admin_meta.run_drop``'s ``counted``), and a frozen target is refused
    without ``--drop-freeze`` all the same. Its flags are parsed as flags (``drop_options``):
    ``--drop-freeze`` goes with ``--restore-triggers`` or ``--force N``, never both of those, and
    ``--canary`` goes alone."""
    from ..config import load_config
    from ..services import default_services
    from . import admin_meta

    options = drop_options(argv)
    if options is None:
        out.write(json.dumps({"error": {"what": "usage: python -m " + MODULE + " drop CONFIG [--drop-freeze] "
                                                "[--restore-triggers | --force N] | drop CONFIG --canary"}}) + "\n")
        return ExitCode.CONFIG_ERROR
    canary_only = options.canary
    said = partial(_drop_said, out, words=["admin", "state", "drop", "--yes",
                                           *(["--drop-freeze"] if options.drop_freeze else []),
                                           *(["--force"] if options.force is not None else [])],
                   begun=time.monotonic(), only=canary_only)
    done: list[Any] = []
    try:
        environ = os.environ
        envfile.load(environ)
        cfg = load_config(options.config, environ=environ)
        activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
        services = default_services(cfg)
        if canary_only:
            done.append(admin_meta.drop_canary(cfg, services, out=io.StringIO()))
            code = ExitCode.OK if done[0].canary_done else ExitCode.RUNTIME_ERROR
        else:
            # --restore-triggers only on a database dfr did not make: the clone's drop is called as
            # it was, with --force only when the clone goes too, and only for the number said.
            more: dict[str, Any] = ({"restore_triggers": True, "config_path": options.config}
                                    if options.restore_triggers else {})
            code = admin_meta.run_drop(cfg, services, yes=True, force=options.force is not None,
                                       counted=options.force, out=io.StringIO(), drop_freeze=options.drop_freeze,
                                       stdin=io.StringIO(""), seen=done.append, **more)
    except admin_meta.PendingTriggers as err:
        refused: dict[str, Any] = {"pending": list(err.names), "frozen": err.frozen}
        if err.file is not None:
            refused.update(file=err.file, reasons=err.reasons, existing=err.existing)
        return said({"refused": refused}, int(err.exit_code), error=err.what)
    except ReplicatorError as err:
        return said({"error": {"what": err.what, "why": err.why, "note": err.action, "kind": err.kind}},
                    int(err.exit_code), error=err.what)
    except Exception as exc:  # noqa: BLE001 - the host part says the drop stopped, and why
        error = _child_error(exc, child="drop", config_path=argv[1])
        trace = _child_trace(error)
        if trace:
            activity.note(f"trace: {trace}")
        return said({"error": error}, ExitCode.RUNTIME_ERROR, error=error["what"])
    if not done:
        what = "the drop ended without saying what it did"
        return said({"error": {"what": what}}, ExitCode.RUNTIME_ERROR, error=what)
    return said({"dropped": admin_meta.dropped_json(done[0])}, int(code), note=f"the DSQL canary: {done[0].canary}")


@dataclass(frozen=True)
class DropOptions:
    config: str
    drop_freeze: bool = False
    restore_triggers: bool = False
    canary: bool = False
    force: Optional[int] = None         # --force N: the unrestored trigger definitions said to go


def drop_options(argv: list[str]) -> Optional[DropOptions]:
    """The drop child's words as flags (NC-45): ``drop CONFIG [--drop-freeze]
    [--restore-triggers | --force N]``, or ``drop CONFIG --canary`` alone; None for any other shape
    (an unknown or repeated flag, ``--canary`` with another, ``--force`` with
    ``--restore-triggers``, or without a count of 1 or more)."""
    import argparse

    if argv[:1] != ["drop"]:
        return None
    parser = argparse.ArgumentParser(prog="drop", add_help=False, allow_abbrev=False, exit_on_error=False)
    parser.add_argument("config")
    for flag in ("--drop-freeze", "--restore-triggers", "--canary"):
        parser.add_argument(flag, action="store_true")
    parser.add_argument("--force", type=int)
    words = argv[1:]
    if len(set(words)) != len(words):
        return None
    try:
        parsed, rest = parser.parse_known_args(words)
    except (argparse.ArgumentError, SystemExit):
        return None
    forced = parsed.force is not None
    if (rest or parsed.config.startswith("-") or (parsed.canary and (parsed.drop_freeze or parsed.restore_triggers
                                                                      or forced))
            or (forced and (parsed.restore_triggers or parsed.force < 1))):
        return None
    return DropOptions(parsed.config, parsed.drop_freeze, parsed.restore_triggers, parsed.canary, parsed.force)


def _drop_said(out: TextIO, document: Mapping[str, Any], code: int, *, words: list[str], begun: float, only: bool,
               error: Optional[str] = None, note: Optional[str] = None) -> int:
    """The drop child's answer to the host part, then its own activity line (``_drop_main``):
    ``admin state drop --yes  → exit 0 · 2.1s · for dfr teardown · the DSQL canary: dropped``."""
    out.write(json.dumps(document) + "\n")
    activity.note("for dfr teardown" + (", the DSQL canary only" if only else ""))
    if note:
        activity.note(note)
    try:
        activity.write(activity.line(words, result=activity.result_text(code, time.monotonic() - begun, error))
                       + "\n")
    except Exception:  # noqa: BLE001 - the log is a record, not part of the drop
        pass
    return int(code)


def _hold_main(argv: list[str], *, out: TextIO = sys.stdout, inp: TextIO = sys.stdin) -> int:
    """The holder child (D9 of batch B): run as dfr by the host part, it holds the teardown lock
    and its row (``meta/operation``) on a connection of its own, as the facts and drop children
    reach the target. One JSON line first: ``{"held": true, "session": N}``; ``{"refused": <the
    command in progress>}`` when a rollback runs, or another teardown holds the lock (it then holds
    nothing); ``{"absent": <why>}`` when there is no current ``_dfr_meta`` to keep its row in, and
    ``{"error": {…, "unreachable": true}}`` when the target does not answer: the host part goes on
    without the lock and says so. Any other ``{"error": …}`` (a bug writes its crash file, as the
    other children's) refuses the teardown (batch B's review, B-R2 and B-C5). Then one phase a line
    on its standard input, written and committed, each answered
    ``ok``: between them it holds no open transaction, so that the drop's ``DROP SCHEMA … CASCADE``
    or ``DROP DATABASE`` never waits on it. At the end of its input (the host part is done, or
    died), or when it cannot answer (the host part is gone), it takes its row away while
    ``_dfr_meta`` is still there, gives the lock back and exits; killed, its connection ends and
    the lock with it, and its row reads as left over. It runs in a session of its own
    (``start_hold``): the terminal's Ctrl-C and hangup, and the signals sudo relays to dfr's
    process group, reach the host part only (the e2e of 2026-12-24).

    ``hold CONFIG [--by NAME] [--pid N] [--command TEXT]``: the operator, the host part's process
    and its command as the activity log writes it (masked again, at most 500 characters), for the
    row (B-C10)."""
    def answer(document: Mapping[str, Any]) -> None:
        out.write(json.dumps(document, default=str) + "\n")
        out.flush()

    words = argv[2:]
    options = dict(zip(words[::2], words[1::2])) if len(words) % 2 == 0 else None
    if len(argv) < 2 or argv[0] != "hold" or options is None or not set(options) <= {"--by", "--pid", "--command"}:
        answer({"error": {"what": "usage: python -m " + MODULE + " hold CONFIG [--by NAME] [--pid N] "
                                  "[--command TEXT]"}})
        return ExitCode.CONFIG_ERROR
    from ..config import load_config
    from ..errors import TargetUnavailable
    from ..redact import redact
    from ..services import default_services

    by = _by(options.get("--by") or activity.who())
    pid = int(options["--pid"]) if (options.get("--pid") or "").isdigit() else None
    command = redact(options.get("--command") or "teardown")[:500]
    try:
        environ = os.environ
        envfile.load(environ)
        cfg = load_config(argv[1], environ=environ)
        db = default_services(cfg).open_target(cfg)
    except TargetUnavailable as err:
        # The target does not answer: the host part goes on without the lock (its facts say so).
        answer({"error": {"what": redact(err.what), "unreachable": True}})
        return ExitCode.RUNTIME_ERROR
    except ReplicatorError as err:
        answer({"error": {"what": redact(err.what), "why": redact(err.why) if err.why else None, "kind": err.kind}})
        return int(err.exit_code)
    except Exception as exc:  # noqa: BLE001 - the host part refuses, naming it (a bug: its crash file)
        answer({"error": _child_error(exc, child="hold", config_path=argv[1])})
        return ExitCode.RUNTIME_ERROR
    try:
        try:
            holder = operation.begin(db, "teardown", command=command, by=by, phase="at its question", pid=pid)
        except Exception as exc:  # noqa: BLE001 - said below: no store to hold it in, out of reach, or why not
            answer(_not_held(db, exc, argv[1]))
            return ExitCode.RUNTIME_ERROR
        if holder is None:
            other = operation.held_by(db, "teardown") or operation.InProgress("teardown", written=False)
            answer({"refused": other.as_json()})
            return ExitCode.RUNTIME_ERROR
        try:
            rollback = operation.held_by(db, "rollback")
            if rollback is not None:
                answer({"refused": rollback.as_json()})
                return ExitCode.RUNTIME_ERROR
            answer({"held": True, "session": holder.session})
            for line in inp:
                phase = line.strip()
                if phase in operation.PHASES:
                    holder.phase(phase)
                answer({"ok": True})
            return ExitCode.OK
        finally:
            holder.end()
    finally:
        try:
            db.close()
        except Exception:  # noqa: BLE001 - the lock goes with the connection
            pass


def _not_held(db: Any, exc: BaseException, config_path: str) -> dict[str, Any]:
    """Why the holder child could not take the lock (``_hold_main``): ``{"absent": why}`` when no
    rollback can run on this store either (no ``_dfr_meta``, or one older than this build:
    ``schema.require_current`` refuses it), ``{"error": {…, "unreachable": true}}`` when the
    connection was lost, else the error the host part refuses on (a privilege the role lacks, a
    bug with its crash file: ``_child_error``)."""
    from ..apply.errors import explain
    from ..errors import TargetUnavailable
    from ..meta import schema
    from ..redact import redact

    explained = explain(exc)
    if isinstance(explained, TargetUnavailable):
        return {"error": {"what": redact(explained.what), "unreachable": True}}
    try:
        db.rollback()
        version = schema.schema_version(db)
        db.rollback()
    except Exception:  # noqa: BLE001 - not known: the error itself is said
        version = None
    if version == 0:
        return {"absent": "_dfr_meta does not exist"}
    if version is not None and version < schema.latest_version():
        return {"absent": f"_dfr_meta is at schema version {version}"}
    return {"error": _child_error(exc, child="hold", config_path=config_path)}


def _main(argv: list[str]) -> int:
    """This module as a child of the host part (as dfr): ``facts CONFIG``, ``drop CONFIG`` or
    ``hold CONFIG``."""
    if argv[:1] == ["drop"]:
        return _drop_main(argv)
    if argv[:1] == ["hold"]:
        return _hold_main(argv)
    return _facts_main(argv)


class _NoHold:
    """No teardown lock: a test's runner, no clone (nothing to hold it on), no store a rollback
    could run on, a preview (it changes nothing), or the target out of reach (``noted``: why, a
    ``!`` step says it). ``refused`` and ``failed``: what refuses the teardown, never here."""

    refused: Optional[operation.InProgress] = None
    failed: Optional[ReplicatorError] = None
    held = False

    def __init__(self, noted: Optional[str] = None) -> None:
        self.noted = noted

    def phase(self, text: str) -> None:
        pass

    def end(self) -> None:
        pass


class _Hold:
    """The holder child as the host part drives it (``_hold_main``): ``phase`` sends one and waits
    for its ``ok`` (``HOLD_SECONDS["phase"]`` at most, then goes on), ``end`` closes its input and
    waits for it to exit (then ends it). ``refused``: the command in progress that refuses the
    teardown; ``failed``: why the lock could not be taken, which refuses it too."""

    noted: Optional[str] = None

    def __init__(self, process: Any, *, refused: Optional[operation.InProgress] = None, held: bool = False,
                 failed: Optional[ReplicatorError] = None) -> None:
        self.process = process
        self.refused = refused
        self.held = held
        self.failed = failed

    def phase(self, text: str) -> None:
        if not self.held or self.process.stdin is None:
            return
        try:
            self.process.stdin.write(text + "\n")
            self.process.stdin.flush()
        except OSError:
            self.held = False
            return
        if _hold_line(self.process, HOLD_SECONDS["phase"]) is None:
            self.held = False               # no answer: go on; the lock, if still held, dies with it

    def end(self) -> None:
        process, self.held = self.process, False
        if process is None:
            return
        self.process = None
        try:
            if process.stdin is not None:
                process.stdin.close()
        except OSError:
            pass
        try:
            process.wait(timeout=HOLD_SECONDS["end"])
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def _hold_line(process: Any, seconds: float) -> Optional[dict[str, Any]]:
    """The holder's next line as JSON, waited for ``seconds`` at most; None without one."""
    stream = process.stdout
    if stream is None:
        return None
    ready, _, _ = select.select([stream], [], [], seconds)
    if not ready:
        return None
    try:
        found = json.loads(stream.readline() or "null")
    except ValueError:
        return None
    return found if isinstance(found, dict) else None


def hold_argv(config_path: str, environ: Mapping[str, str], *, by: str, pid: int,
              command: Optional[str] = None) -> list[str]:
    """The holder child, as dfr (``_hold_main``): no activity line of its own (the host part's is
    the teardown's). ``command``: the teardown as the activity line writes it (masked), for its
    row (``teardown --yes --delete-clone``)."""
    return as_dfr([sys.executable, "-I", "-m", MODULE, "hold", os.path.abspath(config_path), "--by", by,
                   "--pid", str(pid), *(["--command", command] if command else [])], environ)


LOCK_NOT_TAKEN = "teardown refused: the teardown lock could not be taken; nothing changed"
LOCK_NOTE = "once that is fixed, take the host part down again"


def start_hold(config_path: str, environ: Mapping[str, str], by: str) -> Any:
    """The teardown lock, through its holder child (D9): a ``_Hold`` that holds it, or one whose
    ``refused`` names the rollback (or the teardown) in progress, or whose ``failed`` says why the
    lock could not be taken: either refuses the teardown before its question (exit 1, nothing
    changed). It went on without the lock, and without a word, for any failure of the child
    (batch B's review, B-R2 and B-C5). ``_NoHold`` only when no rollback could run anyway (no
    ``_dfr_meta``, or one older than this build), or with ``noted`` when the target did not answer
    (the facts child then says so too). The child's standard error goes to a file, never a pipe a
    long report could fill: masked, it is the report of a crash its file could not hold."""
    command = activity.command_text(activity.words) if activity.words else "teardown"
    try:
        errors = tempfile.TemporaryFile(mode="w+")
    except OSError as exc:
        return _Hold(None, failed=_refusal(LOCK_NOT_TAKEN, why=f"no file for its errors: {exc.strerror or exc}",
                                           note=LOCK_NOTE, commands=(own_command(config_path, "teardown"),)))
    with errors:
        try:
            # In a session of its own: the terminal sends its Ctrl-C and hangup to its foreground
            # process group, and sudo's use_pty every signal it relays to dfr's whole group, which
            # ended the holder before it took its row away (left over, the e2e of 2026-12-24).
            process = subprocess.Popen(hold_argv(config_path, environ, by=by, pid=os.getpid(), command=command),
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, text=True,
                                       start_new_session=True)
        except OSError as exc:
            return _Hold(None, failed=_refusal(LOCK_NOT_TAKEN, why=f"its holder did not start as {SERVICE_USER}: "
                                               f"{exc.strerror or exc}", note=LOCK_NOTE,
                                               commands=(own_command(config_path, "teardown"),)))
        first = _hold_line(process, HOLD_SECONDS["start"])
        if first is not None and first.get("held") is True:
            return _Hold(process, held=True)
        _Hold(process).end()
        errors.seek(0)
        said = errors.read()
    found = operation.entries([first.get("refused")]) if first is not None else []
    if found:
        return _Hold(None, refused=found[0])
    if first is not None and first.get("absent"):
        return _NoHold()
    error = (first or {}).get("error") if isinstance((first or {}).get("error"), dict) else {}
    if error.get("unreachable"):
        return _NoHold(noted=str(error.get("what") or "the target does not answer"))
    return _Hold(None, failed=_lock_failed(config_path, first, error, said))


def _lock_failed(config_path: str, first: Optional[Mapping[str, Any]], error: Mapping[str, Any],
                 said: str) -> ReplicatorError:
    """The refusal of a teardown whose lock could not be taken (``start_hold``): what the child
    said (masked), its crash file for a bug (STYLE rule 32: no rerun), or the last line of its
    standard error when it said nothing."""
    from ..host_state import alone
    from ..redact import redact

    if first is None:
        last = _last_line(redact(said)) if said else ""
        why = (f"its holder said nothing in {HOLD_SECONDS['start']:g}s" if not last
               else f"its holder stopped: {last}")
    else:
        why = str(error.get("what") or "its holder said nothing it reads")
    err = _refusal(LOCK_NOT_TAKEN, why=why + (f"\n{error['why']}" if error.get("why") else ""), note=LOCK_NOTE,
                   commands=(own_command(config_path, "teardown"),))
    trace = _child_trace(error)
    if trace is not None:
        return crash.bug(err, crash.Written.read(trace, redact(said)), write=True, stands=alone(config_path))
    return err


# --------------------------------------------------------------------------- children and files


def _program() -> list[str]:
    """The replicator, as the service user runs it: the venv's own command next to this Python."""
    script = Path(sys.executable).with_name("dsql-fallback-replicator")
    if script.is_file():
        return [str(script)]
    return [sys.executable, "-I", "-m", "dsql_fallback_replicator.cli.main"]


def as_dfr(words: list[str], environ: Mapping[str, str], *, by: Optional[str] = None) -> list[str]:
    """``runuser -u dfr -- env DFR_STATE_DIR=… DFR_ENV_FILE=… DFR_ACTIVITY=off DFR_NO_PROMPT=1
    WORDS``: as the service user, with the wrapper's variables, no activity line of its own and no
    question (the rollback child is the dry run, never the terminal flow). ``by``: the child
    writes its own line, for that operator (``DFR_BY=…`` in place of ``DFR_ACTIVITY=off``)."""
    given = [f"{name}={environ[name]}" for name in _PASSED_ON if environ.get(name)]
    line = f"{activity.BY_ENV}={by}" if by else f"{activity.OFF_ENV}=off"
    return ["runuser", "-u", SERVICE_USER, "--", "env", *given, line, "DFR_NO_PROMPT=1", *words]


def program_argv(config_path: str, words: tuple[str, ...], environ: Mapping[str, str]) -> list[str]:
    return as_dfr([*_program(), os.path.abspath(config_path), *words], environ)


def facts_argv(config_path: str, environ: Mapping[str, str]) -> list[str]:
    return as_dfr([sys.executable, "-I", "-m", MODULE, "facts", os.path.abspath(config_path)], environ)


def drop_argv(config_path: str, environ: Mapping[str, str], *, drop_freeze: bool, canary: bool = False,
              restore_triggers: bool = False, force: int = 0) -> list[str]:
    """The drop child, which writes its own activity line for the operator (``_drop_main``);
    ``canary``: the DSQL canary alone; ``restore_triggers``: a database dfr did not make, whose
    saved triggers it creates again as their definers first (NC-45); ``force``: the clone is
    deleted too, so the unrestored saved trigger definitions the teardown said go, that many and
    no other number, go with _dfr_meta (``--force N``, re-test P-27)."""
    flags = (["--canary"] if canary else
             [*(["--drop-freeze"] if drop_freeze else []), *(["--restore-triggers"] if restore_triggers else []),
              *(["--force", str(force)] if force else [])])
    return as_dfr([sys.executable, "-I", "-m", MODULE, "drop", os.path.abspath(config_path), *flags], environ,
                  by=_by(activity.who(environ)))


def _owner() -> Optional[tuple[int, int]]:
    """dfr:dfr, when there is such a user (on the host); None elsewhere (the caller's owner)."""
    try:
        user = pwd.getpwnam(SERVICE_USER)
        return user.pw_uid, grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return None


def _record_owner() -> tuple[int, int]:
    """root:dfr for the record and the kept facts: the host part writes them as root (through the
    wrapper), and the service user only reads them (``dfr setup teardown`` and ``dfr`` run as dfr;
    ``dfr start`` and ``dfr teardown`` as root), which ``_root_file`` checks. The caller's owner
    when this process is not root (a chown to root would fail) or when there is no group dfr (a
    workstation, the tests)."""
    if os.geteuid() == 0:
        gid = _service_gid()
        if gid is not None:
            return 0, gid
    return os.geteuid(), os.getegid()


def _write(path: Path, data: bytes, *, owner: Optional[tuple[int, int]] = None) -> None:
    """0640, written whole: dfr:dfr unless ``owner`` says otherwise (the caller's owner where
    there is no user dfr)."""
    owner = owner or _owner()
    if owner is None:
        owner = (os.geteuid(), os.getegid())
    envfile.atomic_write(path, data, mode=0o640, owner=owner)


def _last_line(text: Optional[str]) -> str:
    """A child's last line that says something: a copy marker (``output.is_copy_marker``) ends an
    error's block of commands, and a blank line goes before its ``next:``."""
    lines = [line for line in (text or "").strip().splitlines() if line.strip() and not is_copy_marker(line)]
    return lines[-1] if lines else ""


# --------------------------------------------------------------------------- the screens


def _clone_name(cfg: Any) -> Optional[str]:
    """The cluster (or RDS instance) ``target.host`` names: its endpoint's first label, when it is
    an RDS identifier (the record holds no other, ``_check``). None with ``target.existing``: a
    database dfr did not make is no clone (NC-43)."""
    from ..config.model import RDS_IDENTIFIER

    if getattr(cfg.target, "existing", None) is not None:
        return None
    target = cfg.target.host or ""
    if not target.endswith(".rds.amazonaws.com"):
        return None
    if cfg.target.platform != "rds" and ".cluster-" not in target:
        return None
    return _known(RDS_IDENTIFIER, target.split(".", 1)[0])


def _clock(moment: datetime, now: Optional[datetime] = None) -> str:
    """A moment as every screen writes one (STYLE rule 4): ``09:12 UTC`` today, else with its date."""
    return when(moment, now or datetime.now(timezone.utc), ago=False)


def _section_line(label: str, text: str) -> list[str]:
    """One row of the would-do list: the label at 2, the text at 21; a longer label alone."""
    if len(label) > _TEXT - _LABEL - 2:
        return [" " * _LABEL + label, *prose_lines(text, indent=_TEXT, hang=_TEXT, width=_WIDTH)]
    return prose_lines(text, indent=0, hang=_TEXT, width=_WIDTH, lead=" " * _LABEL + f"{label:<{_TEXT - _LABEL}}")


def _listed(parts: list[str]) -> str:
    return ", ".join(parts[:-1]) + " and " + parts[-1] if len(parts) > 1 else "".join(parts)


def existing_stays(existing: str) -> str:
    """What a teardown leaves of a database dfr did not make (NC-67): all of it, and the DSQL
    cluster (re-test Q-02)."""
    return (f"the database {existing} and its data, the DSQL cluster, this host, the accounts made for dfr on "
            f"{existing} (dfr setup sql)")


def existing_refusal(existing: str, config_path: str) -> ReplicatorError:
    """``--delete-clone`` on a database dfr did not make (NC-44): exit 2, nothing changed."""
    return _refusal(f"teardown does not delete {existing}: it is target.existing",
                    why="dfr deletes no database it did not make", note="take the host part down without it",
                    commands=(own_command(config_path, "teardown"),), code=ExitCode.CONFIG_ERROR)


def _secret_user(arn: Optional[str]) -> Optional[str]:
    """``<the user in secret NAME>`` for a secret whose user name is not in the configuration;
    None for none, and for an ``rds!`` secret (the master user's, which is never dropped)."""
    if not arn or ":secret:" not in arn:
        return None
    name = arn.split(":secret:", 1)[1]
    name = name[:-7] if re.search(r"-[A-Za-z0-9]{6}$", name) else name
    return None if name.startswith("rds!") else f"<the user in secret {name}>"


def account_statements(cfg: Any) -> list[str]:
    """The statements that drop the accounts made for dfr on a database it did not make (NC-67),
    for its owner: printed, never run. Each known user name (``credentials`` and
    ``admin_credentials``), or ``<the user in secret NAME>``; never the master user (its name
    on the engine, or an ``rds!`` secret). On PostgreSQL ``dfr setup sql``'s grants are revoked
    first (``REVOKE SET ON PARAMETER session_replication_role`` for the replicator's account), as
    DROP USER refuses a role that still holds privileges; a ``<schema>`` stands where ``dfr setup
    sql`` put one."""
    from .init_checks import MASTER_NAMES
    from .setup_cmd import _my_user, _pg

    master = MASTER_NAMES.get(cfg.target.engine)
    users: list[tuple[str, bool]] = []                  # (name, a placeholder)
    for credentials in (cfg.target.credentials, cfg.target.admin_credentials):
        if credentials is None:
            continue
        if credentials.username:
            name, placeholder = credentials.username, False
        else:
            found = _secret_user(credentials.secret_arn)
            if found is None:
                continue
            name, placeholder = found, True
        if name != master and all(name != known for known, _ in users):
            users.append((name, placeholder))
    if not users:
        return []
    if cfg.target.engine != "aurora-postgresql":
        return [f"DROP USER '{name}'@'%'" if placeholder else f"DROP USER {_my_user(name)}@'%'"
                for name, placeholder in users]
    names = [name if placeholder else _pg(name) for name, placeholder in users]
    every = ", ".join(names)
    statements = [f"REVOKE SET ON PARAMETER session_replication_role FROM {names[0]}"]
    for schema in _owner_schemas(cfg):
        shown = schema if schema.startswith("<") else _pg(schema)
        statements += [f"REVOKE ALL ON ALL TABLES IN SCHEMA {shown} FROM {every}",
                       f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {shown} FROM {every}",
                       f"REVOKE ALL ON SCHEMA {shown} FROM {every}"]
    statements.append(f"REVOKE ALL ON DATABASE {_pg(cfg.target.database)} FROM {every}")
    return statements + [f"DROP USER {name}" for name in names]


def _owner_schemas(cfg: Any) -> list[str]:
    """The replicated schemas, as the configuration names them (F-UX-18): mapping.include_schemas
    and the schemas table_overrides write to, each the target's schema of the same name; else
    ``dfr setup sql``'s ``<schema>``."""
    from .setup_cmd import Names

    included = list(cfg.mapping.include_schemas or ())
    if not included:
        return Names(cfg).target_schemas
    return sorted({*included, *(value.split(".", 1)[0] for value in cfg.mapping.table_overrides.values())})


def account_lines(cfg: Any, existing: str, *, color: bool = False) -> list[str]:
    """``then: [<id>'s owner] the replicator's accounts on <id> stay; once nothing else uses them,
    its owner drops them in an SQL client with these statements (printed, not run):`` and the
    statements at indent 4 (``admin_meta.sql_lines``: SQL
    for the owner's client, no copy markers, R-A's exception); none when no account is known."""
    from .admin_meta import sql_lines

    statements = account_statements(cfg)
    if not statements:
        return []
    # "the replicator's", not "dfr's": a note never names a command word (D1).
    # The statements are its owner's, for an SQL client on the database, never this shell (F-UX-18).
    head = prose_lines(f"then: [{existing}'s owner] the replicator's accounts on {existing} stay; once nothing "
                       f"else uses them, its owner drops them in an SQL client with these statements (printed, "
                       "not run):", indent=0, hang=0, width=_WIDTH)
    head[0] = labelled(head[0], color=color)
    return [*head, *(line for statement in statements for line in sql_lines(statement))]


@dataclass(frozen=True)
class _Plan:
    cfg: Any
    config_path: str
    facts: HostFacts
    clone: Optional[str]
    original: Optional[str]
    instance_id: Optional[str]
    role: Optional[str]
    replaces: Optional[TeardownRecord] = None   # an earlier teardown's record, of a fallback set up since
    cloned: bool = True                         # False before the clone: only the preparation goes
    now: Optional[datetime] = None              # the screens' clock
    service: bool = True                        # the service's file (S32): only then is its unit driven
    kept_shared: bool = False                   # another file on the service's Kinesis stream (record_json)
    # A database dfr did not make (target.existing, or the mode record of an init on it, NC-63): its
    # identifier, and the access script's trusted record (host_state.access_record), whose one
    # ingress rule the record carries for the AWS part (NC-43). None in clone mode.
    existing: Optional[str] = None
    access: Any = None
    installed: bool = True                      # the service's unit is installed: the preview's stop row

    @property
    def rolled_back(self) -> bool:
        return self.facts.frozen_at is not None

    @property
    def mysql(self) -> bool:
        return bool(self.cfg.target.engine == "aurora-mysql")

    @property
    def may_delete_clone(self) -> bool:
        """Only without a rollback (the clone is the replicator's copy), only when the state store
        says so (once ``_dfr_meta`` is gone, whether a rollback was made is not known), and only
        with an original: the AWS part deletes only a clone tagged ``dfr:fallback-of=<original>``
        (F2), so without ``target.clone_of`` it would keep it anyway."""
        return self.clone is not None and self.original is not None and not self.rolled_back and self.facts.meta

    def record(self, *, delete_clone: bool, at: datetime, by: str,
               final_reports: Optional[Mapping[str, int]] = None, canary: Optional[str] = None) -> TeardownRecord:
        """The record this host part writes last, checked as ``read_record`` checks it
        (``_check``): ValueError for one the AWS part could not read. Made once when the plan is,
        so that such a configuration (a Region the record cannot hold) is refused before the
        first change, and again with the final reports once ``_dfr_meta`` is dropped."""
        rule = self.access if self.access is not None and self.access.ingress_rule is not None else None
        more: dict[str, Any] = {} if self.existing is None else {
            "existing": self.existing, "port": int(self.cfg.target.effective_port),
            "access_rule": rule.ingress_rule if rule else None, "access_group": rule.ingress_group if rule else None,
            "access_source": rule.source_group if rule else None, "access_port": rule.port if rule else None}
        return _check(TeardownRecord(host_done_at=at, by=by, rolled_back=self.rolled_back, delete_clone=delete_clone,
                                     clone=self.clone, original=self.original,
                                     region=self.cfg.source.effective_region,
                                     kinesis_stream_arn=self.cfg.source.kinesis_stream_arn,
                                     cdc_stream_id=self.facts.cdc_stream_id, instance_id=self.instance_id,
                                     role=self.role, final_reports=dict(final_reports or {}), canary=canary,
                                     dsql_cluster=self.cfg.source.cluster_id,
                                     config=None if self.service else os.path.abspath(self.config_path),
                                     kept_shared=self.kept_shared, **more))

    def host_now(self, delete_clone: bool = False) -> str:
        """What the host part does now. With a dedicated DSQL role the drop does not drop the
        canary: it prints the statements the DSQL admin role runs, as ``admin state drop``'s own
        preview says (finding F1). Another file's host part never stops replication: the unit is
        the service's (S32). Before the clone the verdict says there is none (re-test Q-03).
        ``delete_clone``: the clone goes too, and with ``_dfr_meta`` the saved trigger definitions
        never restored (re-test P-27); a rollback never comes with a delete (``may_delete_clone``)."""
        if not self.cloned:
            return f"stop {REPLICATION_OFF}" if self.service else "write the teardown record only"
        goes = " (with the freeze record)" if self.rolled_back else ""
        if _forced(self):
            # Whether the clone goes or stays (G11-02, G11-02b): they go with _dfr_meta.
            goes = f" (with {count(_forced(self), 'saved trigger definition')})"
        role = self.cfg.source.database_role
        steps = ["save the final status and trust report", *([f"stop {REPLICATION_OFF}"] if self.service else [])]
        if self.existing is not None and self.mysql and self.facts.triggers:
            # Before _dfr_meta goes, as their own definers (NC-45): they are its owner's.
            steps.append(f"create the {count(self.facts.triggers, 'saved trigger')} again as their definers")
        if role == "admin":
            steps.append(f"drop _dfr_meta{goes} and the DSQL canary")
        else:
            steps += [f"drop _dfr_meta{goes}", "print the DSQL canary's statements for the DSQL admin role"]
        if self.facts.resync_running and self.facts.resync_unit:
            steps.insert(0, "stop the resync")
        return ", ".join(steps)

    def place(self) -> str:
        """Where in AWS the AWS part deletes (qw11 of the 2026-12-09 CLI benchmark): the Kinesis
        stream's Region and account, the preparation's (``admin_meta.aws_place``'s wording)."""
        from .admin_meta import aws_place

        return aws_place(self.cfg.source.effective_region, self.cfg.source.account_id)

    def admin_shell(self, delete_clone: bool) -> str:
        # On the service's Kinesis stream, every name of the preparation is the service's too
        # (setup_names: from its ARN): kept (``kept``), the clone's security group alone goes.
        parts = [] if self.kept_shared else ["the CDC and Kinesis streams", "the CDC role", "the host's policies"]
        if self.existing is not None:
            # Nothing of the database: only the one rule the access script recorded (NC-42, NC-46).
            if self.access is not None and self.access.ingress_rule is not None and not self.kept_shared:
                parts.append(f"the ingress rule dfr added on {self.existing}'s security groups")
            return ", ".join(parts) or _NOTHING_OF_ITS_OWN
        mysql = self.mysql and not self.kept_shared
        if not self.cloned:
            # The preparation made the clone's parameter group (MySQL); the clone's script, the rest.
            return ", ".join(parts + (["the clone's parameter group"] if mysql else [])) or _NOTHING_OF_ITS_OWN
        if self.clone:
            # The clone's script makes a security group only when none fits (G11-01: the row named
            # one that never existed); the AWS part deletes it only when it is there.
            parts.append("the clone's parameter group (and its security group, if the clone script made one)"
                         if mysql else "the clone's security group, if the clone script made one")
        if delete_clone and self.clone and self.original:
            # The AWS part checks the tag the clone script put on it (F2); without it, it keeps it.
            parts.append(f"the clone {self.clone} (a final snapshot is kept) if it is tagged "
                         f"{FALLBACK_TAG}={self.original}")
        return ", ".join(parts) or _NOTHING_OF_ITS_OWN

    def kept(self) -> Optional[str]:
        """What the AWS part keeps because the service uses it too (``kept_shared``), or None."""
        if not self.kept_shared:
            return None
        return shared_text(self.mysql)

    def stays(self, delete_clone: Optional[bool]) -> str:
        if self.existing is not None:
            return existing_stays(self.existing)
        parts = []
        if self.clone and not delete_clone and self.cloned:
            if self.rolled_back:
                assert self.facts.frozen_at is not None
                parts.append(f"the clone {self.clone} (the application's database since the rollback at "
                             f"{_clock(self.facts.frozen_at, self.now)})")
            elif delete_clone is None:
                parts.append(f"the clone {self.clone}, unless you delete it")
            else:
                parts.append(f"the clone {self.clone}")
        if self.original and self.original != self.clone:
            parts.append(f"the original {self.original}")
        # The application's database, which the plan never named (re-test Q-02); one cluster, the
        # configuration's: without its id, as the AWS part's script says it.
        parts.append("the DSQL cluster")
        parts.append("this host")
        return ", ".join(parts)


def _goes_with_clone(plan: _Plan) -> str:
    """The delete's parenthesis in the record's sentences (re-test P-27): the final snapshot, and
    the unrestored trigger definitions that go with _dfr_meta, in the words of the done line. The
    host part drops them before the AWS part takes the snapshot, which so never has them. Never
    that the original has them: no one can check that."""
    n = _forced(plan)
    if not n:
        return "a final snapshot is kept"
    return (f"a final snapshot is kept; {count(n, 'unrestored trigger definition')} {'is' if n == 1 else 'are'} "
            "dropped first, with _dfr_meta")


def _forced(plan: _Plan) -> int:
    """The saved trigger definitions never restored that go with ``_dfr_meta`` (``--force N``):
    in clone mode without a rollback (``may_delete_clone``), whether the clone is deleted or kept,
    as the preview's drop row says before the word (G11-02, G11-02b, canonical 9). After a rollback
    the clone is the application's, where a DBA may still create them: none (the drop stops)."""
    return plan.facts.triggers if plan.may_delete_clone and plan.existing is None else 0


def _verdict(plan: _Plan) -> str:
    """The preview's verdict, as the document of a dry run keeps it (``prompt.previewed``: ``dry
    run: nothing changed; teardown would take the fallback down``) and the record's full plan."""
    if not plan.cloned:
        return NO_CLONE_PREVIEW
    return ("teardown would take the fallback down" if plan.existing is None else
            f"teardown would take the replicator off {plan.existing}")


def _header(plan: _Plan) -> str:
    """The preview's line 1 (G11-02, the sanctioned host-part form): ``would take the fallback down
    (cannot be undone):``; before the clone the preparation's, on a database dfr did not make its
    own subject. Never wrapped: a name too long for it gives way to ``its database``."""
    if not plan.cloned:
        return preview_header("take the preparation down", note="no clone was made")
    if plan.existing is not None:
        named = preview_header(f"take the replicator off {plan.existing}", note="cannot be undone")
        if cells(named) <= _WIDTH:
            return named
        return preview_header("take the replicator off its database", note="cannot be undone")
    return preview_header("take the fallback down", note="cannot be undone")


def _meta_row(plan: _Plan) -> str:
    """The drop row's text: ``_dfr_meta on the clone``, and what goes with it (G11-02)."""
    place = plan.existing if plan.existing is not None else "the clone" if plan.clone else "the target"
    n = _forced(plan)
    goes = (", with the freeze record" if plan.rolled_back else
            f", with {count(n, 'saved trigger definition')}" if n else "")
    return f"_dfr_meta on {place}{goes}"


def _stays_parts(plan: _Plan, delete_clone: bool) -> list[str]:
    """What the host part and the AWS part leave, in the order the stays rows name it (G11-02,
    G11-02b): the kept clone first (after a rollback, the application's; without the triggers
    whose saved definitions go with _dfr_meta), the original, the DSQL cluster (re-test Q-02). Not
    this host (Rule 49 overridden)."""
    if plan.existing is not None:
        return [f"the database {plan.existing} and its data", "the DSQL cluster",
                f"the accounts made for dfr on {plan.existing}"]
    parts = []
    if plan.clone and plan.cloned and not (delete_clone and plan.may_delete_clone):
        n = _forced(plan)
        if plan.rolled_back:
            parts.append(f"the clone {plan.clone} (the application's database)")
        elif n:
            parts.append(f"the clone {plan.clone}, " + ("without that trigger" if n == 1 else
                                                         f"without those {n} triggers"))
        else:
            parts.append(f"the clone {plan.clone}")
    if plan.original and plan.original != plan.clone:
        parts.append(f"the original {plan.original}")
    parts.append("the DSQL cluster")
    return parts


def _packed(label: str, parts: list[str]) -> list[tuple[str, str]]:
    """``parts`` joined by commas into rows of at most 76 cells at the text column (G11-02b: the
    kept clone and the original take two stays rows); a part too long for a row alone stands on
    one of its own (``labelled_rows``: the one-word exemption)."""
    rows: list[tuple[str, str]] = []
    current = ""
    for part in parts:
        joined = f"{current}, {part}" if current else part
        if current and _ROW + cells(joined) > _WIDTH:
            rows.append((label, current))
            current = part
        else:
            current = joined
    if current:
        rows.append((label, current))
    return rows


def _preview_rows(plan: _Plan, delete_clone: bool) -> list[tuple[str, str]]:
    """The host part's rows (G11-02): one verb a change, the exact thing it changes, then what
    stays. The AWS part's own preview names each AWS delete where its word is typed (G11-06): here
    only the clone's delete, the one answer this part takes; the rest of the plan is the record's
    (``_plan_record``)."""
    facts = plan.facts
    rows: list[tuple[str, str]] = []
    if facts.resync_running and facts.resync_unit and plan.service:
        rows.append(("stop", f"the resync of {_listed(list(facts.resync_tables[:3])) or 'its tables'}"))
    if plan.service and plan.installed:
        rows.append(("stop", REPLICATION_OFF))
    if not plan.cloned:
        if not rows:
            rows.append(("write", "the teardown record, for the AWS part"))
    else:
        n = facts.triggers
        if plan.existing is not None and plan.mysql and n:
            # Before _dfr_meta goes, as their own definers (NC-45): they are its owner's.
            rows.append(("create", f"the {count(n, 'saved trigger')} again, as "
                                   f"{'its definer' if n == 1 else 'their definers'}"))
        rows.append(("drop", _meta_row(plan)))
        if plan.cfg.source.database_role == "admin":
            rows.append(("drop", "the DSQL canary"))
        else:
            # The drop prints them for the DSQL admin role, as admin state drop's preview says (F1).
            rows.append(("print", "the DSQL canary's statements, for the DSQL admin role"))
        if delete_clone and plan.may_delete_clone:
            rows.append(("delete", f"the clone {plan.clone}, in the AWS part"))
    # The kept clone a row of its own (G11-02b): what it lacks, or whose it is, reads as its own.
    parts = _stays_parts(plan, delete_clone)
    kept = parts[:1] if parts and parts[0].startswith("the clone ") else []
    return rows + [("stays", part) for part in kept] + _packed("stays", parts[len(kept):])


# The look row of another file's host part (S32): nothing here stops its replicator, and the drop
# refuses while it replicates. 76 columns after "  ! ".
OTHER_RUN = "stop this file's replication first, if it is on (Ctrl-C in its terminal)"
# The look row when the target did not answer the teardown lock's holder (D9 of batch B).
NOT_LOCKED = "a rollback started now is not refused: the teardown lock was not taken"


def _preview(plan: _Plan, *, delete_clone: bool, noted: Optional[str] = None) -> Report:
    """The host part's preview (G11-02, G11-02b): ``would take the fallback down (cannot be
    undone):``, the verb rows, then the ``!`` rows the user must see before the word. Without a
    terminal ``prompt.previewed`` puts ``dry run: nothing changed (no terminal to ask in)`` in the
    header's place, and the rows follow it. The verdict stays the document's."""
    looks = [*([look_row(OTHER_RUN)] if not plan.service and plan.cloned else []),
             *([look_row(NOT_LOCKED)] if noted else [])]
    sections: list[tuple[str, list[str]]] = [("", labelled_rows(_preview_rows(plan, delete_clone), column=_ROW))]
    if looks:
        sections.append(("", looks))
    return Report(command="teardown", config=plan.config_path, checks=[], verdict=_verdict(plan), state=_header(plan),
                  sections=sections, verbose_option=False, json_option=False, exit_code=ExitCode.OK)


def _plan_record(plan: _Plan, *, delete_clone: Optional[bool]) -> str:
    """The full plan of both parts, for the record only (G11-01, G11-02: the screen shows the host
    part's rows): the facts that decided it (no rollback, so the clone is only the replicator's
    copy; why a clone stays; a record replaced; a resync stopped first), what the host part does
    now, what the AWS part deletes after (its Region and account), what it keeps for the service
    and what stays. ``delete_clone`` None while the clone's choice is still to be asked."""
    checks: list[Check] = []
    if not plan.service:
        checks.append(Check("warn", "service", f"not touched: its unit runs only {_service_path()}; {OTHER_RUN}"))
    if plan.clone and not plan.rolled_back and plan.cloned:
        if plan.may_delete_clone:
            checks.append(Check("warn", "clone", f"no rollback was made: the clone {plan.clone} is only the "
                                "replicator's copy"))
        elif plan.original is None:
            checks.append(Check("warn", "clone", f"{plan.clone} stays: {_NO_ORIGINAL}"))
        else:
            checks.append(Check("warn", "clone", f"{plan.clone} stays: _dfr_meta is gone, so whether a rollback "
                                "was made is not known"))
    if plan.replaces is not None:
        checks.append(Check("warn", "record", f"the record of an earlier teardown (host part done "
                            f"{_clock(plan.replaces.host_done_at, plan.now)}) is replaced: the fallback was set "
                            "up again since"))
    if plan.facts.resync_running and plan.facts.resync_unit:
        tables = _listed(list(plan.facts.resync_tables[:3])) or "its tables"
        checks.append(Check("warn", "resync", f"a resync is reloading {tables}: the host part stops it first"))
    kept = plan.kept()
    lines = [*_section_line("on this host now:", plan.host_now(bool(delete_clone))),
             *_section_line("in AWS, after:", f"{plan.admin_shell(bool(delete_clone))} ({plan.place()})"),
             *(_section_line("kept:", kept) if kept else []),
             *_section_line("stays:", plan.stays(delete_clone))]
    report = Report(command="teardown", config=plan.config_path, checks=checks, verdict=_verdict(plan),
                    sections=[("", lines)], verbose_option=False, json_option=False, exit_code=ExitCode.OK)
    return render_text(report, verbose=True, title=False, show_next=False)


def _choice_lines(clone: str) -> list[str]:
    """The line over the clone's choice (walkthrough step 21): what the choice is about."""
    return prose_lines(f"the clone {clone}: keep it, or delete it with the fallback?", indent=0, hang=0,
                       width=_WIDTH)


# The clone's choice, asked before the preview so that the preview shows the result (G11-01):
# Enter keeps it.
CHOICE = choice_question("delete", "delete it too")
# The host part's one confirm word (G11-02).
QUESTION = confirm_question("teardown", "take the host part down")


def _keep_lines(lines: list[str] | str) -> None:
    """Lines for the record only (canonical 3: the screen shows the state; the steps, the long
    sentences and the statements are the log's)."""
    text = lines if isinstance(lines, str) else "\n".join(lines)
    activity.keep(text)


def _keep_text(text: str) -> None:
    """A sentence for the record, wrapped at 76 as the screens were."""
    _keep_lines(prose_lines(text, indent=0, hang=0, width=_WIDTH))


def _keep_definitions(plan: _Plan, delete_clone: bool) -> None:
    """The saved trigger definitions that go with _dfr_meta, names and statements, into the record
    before the drop (canonical 9): the preview's drop row said they go, and the word covers it."""
    n = _forced(plan)
    if not n:
        return
    kept = "" if delete_clone else f" (the kept clone lacks {'it' if n == 1 else 'them'})"
    lines = [f"{'saved trigger definition that goes' if n == 1 else 'saved trigger definitions that go'} with "
             f"_dfr_meta{kept}:"]
    for name, statement in plan.facts.definitions:
        lines += [f"  {name}", *(f"    {line}" for line in statement.splitlines())]
    if not plan.facts.definitions:
        lines.append(f"  {count(n, 'definition')}, their statements not read")
    _keep_lines(lines)


def _show(out: TextIO, screen: str, *, details: bool = False, color: bool = False) -> None:
    """A screen, with the dim ``details:`` line after it on the terminal only when ``details``
    and the record holds the detail (``output.details_lines``): the record keeps the screen without it."""
    tail = details_lines(color=color) if details else []
    if not tail:
        out.write(screen + "\n")
        return
    activity.show(out, screen + "\n" + "\n".join(tail) + "\n", full=screen + "\n")


# What the end says of the DSQL canary when someone still has it to see to (G11-03): a ! row.
_CANARY_ROW = {"left": "the DSQL canary is left to the DSQL admin role",
               "kept": "the DSQL canary is kept for another replicator"}
# The canary the drop could not drop: line 1 says so, and next: is the host part again (G11-04's
# canary variant, the same words on dfr alone).
_CANARY_WHY = {"unchecked": "DSQL did not answer", "failed": "a statement failed"}
_CANARY_NEXT = {"unchecked": "once DSQL answers, drop it before the AWS part",
                "failed": "once the cause is fixed, drop it before the AWS part"}


def _end(out: TextIO, lead_text: str, reason: str, config_path: str, *, canary: Optional[str] = None,
         rows: Sequence[str] = (), details: bool = False, fresh: bool = True, took_s: Optional[float] = None,
         why: Optional[str] = None, color: bool = False) -> None:
    """The host part's end (G11-03): line 1, a ``!`` row for what someone still has to see to,
    and one next:, the AWS part in the admin shell (``AWS_PART_NOTE``, as dfr alone says it). A
    DSQL canary the drop could not drop comes first: line 1 ``not yet: the DSQL canary is not
    dropped (…)`` and next: the host part again, which drops what is left before the AWS part
    deletes this host's policies (F2; through dfr teardown, which keeps it in the record the AWS
    part reads, R2-1). ``fresh``: this run kept the canary's statements (the record of a second
    run has none), so ``details:`` points at them. ``took_s``: the run's seconds from the word."""
    if canary in _CANARY_WHY:
        first = state_line("not yet", f"the DSQL canary is not dropped ({why or _CANARY_WHY[canary]})", color=color)
        steps = next_block(_CANARY_NEXT[canary], own_command(config_path, "teardown"), color=color)
        details = details or canary == "failed" or why is not None
    else:
        first = state_line(lead_text, reason, took=took_s, color=color)
        steps = next_block(AWS_PART_NOTE, run_command("teardown", config_path), color=color)
        if canary in _CANARY_ROW:
            rows = [*rows, look_row(_CANARY_ROW[canary], color=color)]
        details = details or (fresh and canary == "left")
    _show(out, skeleton(first, rows, steps), details=details, color=color)


# What the record says of the DSQL canary, by what the drop did (admin_meta.CANARY_STATES).
_CANARY_SAID = {
    "dropped": "the DSQL canary is dropped",
    "none": "no DSQL canary was left",
    "gone": "the DSQL canary went with the deleted DSQL cluster",
    "left": "the DSQL canary is left to the DSQL admin role",
    "kept": "the DSQL canary is kept for another replicator",
    "unchecked": "the DSQL canary was not checked",
    "failed": "the DSQL canary is not dropped",
}
# A step's mark in the record (✓ done, · nothing to do, ! someone has something left to do).
_CANARY_MARK = {"dropped": "✓", "gone": "✓", "none": "·", "left": "!", "kept": "!", "unchecked": "!",
                "failed": "!"}


def _done_words(meta: bool, canary: Optional[str], *, above: bool, service: bool = True) -> str:
    """The record's sentence of what the host part did: ``replication is off, _dfr_meta and the
    DSQL canary are dropped``, or what the drop did instead (finding F1). ``above``: the steps
    above say more (the first run; a second run has only the record). ``service`` False: another
    file's host part, which never stops replication (S32): no ``replication is off``."""
    if meta and canary == "dropped":
        return "replication is off, _dfr_meta and the DSQL canary are dropped" if service else \
            "_dfr_meta and the DSQL canary are dropped"
    gone = "_dfr_meta is dropped" if meta else "_dfr_meta is gone"
    off = "replication is off and " if service else ""
    if canary is None:
        return f"{off}{gone}"
    more = " (above)" if above and canary in ("left", "kept", "unchecked", "failed") else ""
    return f"{off}{gone}; {_CANARY_SAID[canary]}{more}"


def _owner_rows(cfg: Any, existing: Optional[str], *, color: bool = False) -> list[str]:
    """A database dfr did not make (NC-67): the accounts made for dfr stay, their owner's to drop.
    The statements (``account_lines``) go to the record; the screen's ``!`` row says they are
    there (``details:``). None when no account is known."""
    if existing is None or cfg is None:
        return []
    statements = account_lines(cfg, existing)
    if not statements:
        return []
    _keep_lines(statements)
    return [look_row(f"the replicator's accounts on {existing} stay, for its owner to drop", color=color)]


def _refusal(what: str, *, why: Optional[str] = None, note: Optional[str] = None,
             commands: tuple[Command, ...] = (), code: int = ExitCode.RUNTIME_ERROR) -> ReplicatorError:
    return ReplicatorError(what, why=why, action=note, commands=commands, exit_code=code)  # type: ignore[arg-type]


# --------------------------------------------------------------------------- the host part


def _load(config_path: str, environ: Mapping[str, str]) -> Any:
    """The configuration as the replicator reads it (root reads what dfr may read: the loader
    checks)."""
    from ..config import load_config

    loaded = dict(environ)
    envfile.load(loaded)
    cfg = load_config(config_path, environ=loaded)
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
    return cfg


def _service_stream(config_path: str, environ: Mapping[str, str]) -> Optional[str]:
    """The Kinesis stream the service's configuration names (``config.yaml``, S32), for another
    file's host part; None on a host without one. Refused, before anything is touched, when it is
    there and cannot be read: whether the AWS names are the service's too would not be known."""
    from ..config import load_config
    from ..config.layers import ConfigMissing

    loaded = dict(environ)
    envfile.load(loaded)
    try:
        return str(load_config(_service_path(), environ=loaded).source.kinesis_stream_arn)
    except ConfigMissing:
        return None
    except ReplicatorError as exc:
        raise _refusal(f"teardown refused: cannot tell whether {_service_path()} uses this Kinesis stream too",
                       why=exc.what, note="nothing was changed; once the service's configuration reads, take this "
                       "host part down again (the AWS part keeps what the service uses)",
                       commands=(own_command(config_path, "teardown"),), code=ExitCode.CONFIG_ERROR) from exc


def _gather(config_path: str, *, runner: Callable[..., Any], environ: Mapping[str, str],
            saved: Optional[HostFacts]) -> HostFacts:
    """The facts, read as dfr; merged with those an interrupted run saved: they speak for
    ``_dfr_meta`` once it is gone, and their final reports were taken while replication was on."""
    try:
        done = runner(facts_argv(config_path, environ), capture_output=True, text=True, check=False,
                      timeout=SECONDS["facts"], stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise _refusal(f"teardown could not read the state store: no answer in {SECONDS['facts']:g}s",
                       note="the host part needs the target: once it answers, run it again",
                       commands=(own_command(config_path, "teardown"),), code=ExitCode.SENTINEL) from None
    except OSError as exc:
        raise _refusal(f"teardown could not read the state store as {SERVICE_USER}: {exc.strerror or exc}") from None
    try:
        document = json.loads(done.stdout or "")
    except ValueError:
        document = {"error": {"what": _last_line(done.stderr) or f"the facts child exited {done.returncode}"}}
    if not isinstance(document, dict) or "error" in document or done.returncode != 0:
        error = (document.get("error") if isinstance(document, dict) else None) or {}
        what = f"teardown could not read the state store: {error.get('what') or 'no answer'}"
        if error.get("kind") == "config":
            raise _refusal(what, why=error.get("why"), code=ExitCode.CONFIG_ERROR)
        trace = _child_trace(error)
        if trace is not None:
            # A bug in the facts child, before anything changed: its crash file, and the bug's steps
            # (STYLE rule 32), not "once it answers, run it again".
            from ..host_state import alone
            from ..redact import redact

            # Exit 3, as every facts child's error before (batch B's release notes: unchanged).
            raise crash.bug(_refusal(what, why=error.get("why"), code=ExitCode.SENTINEL),
                            crash.Written.read(trace, redact(done.stderr or "")), write=True, stands=alone(config_path))
        raise _refusal(what, why=error.get("why"), note="the host part needs the target: once it answers, run it "
                       "again", commands=(own_command(config_path, "status"),), code=ExitCode.SENTINEL)
    try:
        facts = facts_from_json(document)
    except (ValueError, KeyError, TypeError) as exc:
        raise _refusal("teardown could not read the state store: its facts are not the ones this version reads",
                       why=str(exc) or None) from exc
    if saved is None:
        return facts
    reports = dict(saved.final_reports) or dict(facts.final_reports)    # saved while replication was on
    if facts.meta:
        return replace(facts, final_reports=reports)        # the store is still there: what it says now
    return replace(facts, meta=saved.meta, frozen_at=saved.frozen_at, cdc_stream_id=saved.cdc_stream_id,
                   final_reports=reports, existing=saved.existing or facts.existing)


def _saved_facts(directory: Path, config_path: str) -> Optional[HostFacts]:
    """The facts an interrupted host part kept; None when there are none, or when they are older than
    the configuration's 50-clone.yaml (an earlier fallback's: the service user can rename root's
    files, so an old one could be put back; root rewrites 50-clone.yaml at every setup clone, in
    a directory dfr cannot write). Root's own only, as the record (``_root_file``): they say
    whether a rollback was made once ``_dfr_meta`` is gone. Facts that name another file
    (``kept_facts_json``: a rehearsal's, for the service's) are not this teardown's; facts that
    name none (the service's, an earlier version's) are read as before (``host_state.kept_facts_stand``)."""
    from ..host_state import clone_drop_in_at

    path = directory / TEARDOWN_FACTS
    try:
        data = _root_file(path)
    except ValueError as exc:
        raise _not_root_s(f"the facts of an earlier dfr teardown ({path}) cannot be read", path, exc,
                          config_path=config_path) from exc
    except OSError as exc:
        raise _refusal(f"the facts of an earlier dfr teardown ({path}) cannot be read", why=str(exc) or None) from exc
    if data is None:
        return None
    written = datetime.fromtimestamp(data[1], timezone.utc)
    setup_at = clone_drop_in_at(config_path)
    if setup_at is not None and setup_at > written:
        return None
    try:
        document = json.loads(data[0].decode("utf-8"))
        named = document.get("config") if isinstance(document, dict) else None
        if named is not None and named != os.path.abspath(config_path):
            return None
        return facts_from_json(document)
    except (ValueError, KeyError, TypeError) as exc:
        raise _refusal(f"the facts of an earlier dfr teardown ({path}) cannot be read", why=str(exc) or None) from exc


def _own_config(config_path: str) -> Optional[str]:
    """What the record and the kept facts name as their configuration: None for the service's (as
    an earlier version wrote them), else the file's absolute path."""
    return None if service_file(config_path) else os.path.abspath(config_path)


def kept_facts_json(facts: HostFacts, config_path: str) -> dict[str, Any]:
    """The kept facts' document (``teardown-facts.json``): ``facts_json``, and ``config`` for
    another configuration's host part, so that the service's teardown, and ``dfr``, never take a
    rehearsal's for their own (``_saved_facts``, ``host_state.kept_facts_stand``)."""
    own = _own_config(config_path)
    return {**facts_json(facts), **({"config": own} if own is not None else {})}


def _run(runner: Callable[..., Any], argv: list[str], seconds: float) -> tuple[int, str, str]:
    try:
        done = runner(argv, capture_output=True, text=True, check=False, timeout=seconds, stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        return 124, "", f"no answer in {seconds:g}s"
    except OSError as exc:
        return 126, "", f"could not run: {exc.strerror or exc}"
    return int(done.returncode), done.stdout or "", done.stderr or ""


def _step(out: TextIO, mark: str, text: str) -> None:
    """A step's line, for the record only (G11-03: the screen shows the end; the steps with their
    times are the log's, what --verbose printed). ``out`` is the screen's stream, unused: the
    record keeps the line where it is said."""
    _keep_lines(prose_lines(text, indent=0, hang=4, width=_WIDTH, lead=f"  {mark} "))


def _why_lines(out: TextIO, why: Optional[str], note: Optional[str], trace: Optional[str] = None) -> None:
    """A drop child's error beyond its first line, under the step it stopped, in the record: its
    why, a bug's crash file (``trace: <path>``, STYLE rule 32), then its note after a ``→``
    (``format_error``'s parts; the review of the K6 patch: only the what was read, and a marker
    that could not be written lost what not to do)."""
    lines: list[str] = []
    for text in (why or "").splitlines():
        lines += prose_lines(text, indent=4, hang=4, width=_WIDTH)
    if trace:
        lines += trace_lines(trace, width=_WIDTH, indent=4)
        if note:
            # The bug's note (crash.CHILD_NOTE) asks for what dfr --version --verbose prints: its
            # command under it (crash.report_command).
            lines += command_lines(note, (crash.report_command(),), here="host", label="→", label_indent=4,
                                   width=_WIDTH)
    elif note:
        lines += prose_lines(f"→ {note}", indent=4, hang=6, width=_WIDTH)
    if lines:
        _keep_lines(lines)


def _recheck_canary(record: TeardownRecord, *, config_path: str, out: TextIO, err: TextIO, runner: Callable[..., Any],
                    environ: Mapping[str, str], directory: Path, ticks: Callable[[], float],
                    color: bool = False) -> tuple[TeardownRecord, bool]:
    """The DSQL canary the host part could not drop (DSQL did not answer, a statement failed),
    looked at again by the drop child, the canary alone (``drop CONFIG --canary``: never
    ``_dfr_meta``); the record keeps what it finds. A second ``dfr teardown`` said "not checked"
    from the record for good, after ``dfr admin state drop`` had dropped it too (the review of
    the K6 patch). The record as it was when the child says nothing it can read, and True: it
    could not be checked again (the end says so, its why in the activity record)."""
    child_environ = {**environ, "DFR_STATE_DIR": str(directory)}
    with LiveLine(err, "checking the DSQL canary again", ticks=ticks, color=color):
        code, text, error = _run(runner, drop_argv(config_path, child_environ, drop_freeze=False, canary=True),
                                 SECONDS["drop"])
    result = _drop_result(code, text, error)
    if result.done is None:
        _step(out, "!", f"the DSQL canary was not checked again: {result.error}")
        _why_lines(out, result.why, result.note, result.trace)
        return record, True
    _canary_step(out, result.done)
    try:
        record = _check(replace(record, canary=result.done.canary))
    except ValueError:
        return record, False
    _write(directory / TEARDOWN_RECORD, json.dumps(record_json(record), indent=2).encode() + b"\n",
           owner=_record_owner())
    return record, False


def _done_before(record: TeardownRecord, *, delete_clone: bool, config_path: str, out: TextIO,
                 cloned: bool = True, now: Optional[datetime] = None,
                 recheck: Optional[Callable[[TeardownRecord], tuple[TeardownRecord, bool]]] = None,
                 color: bool = False, cfg: Any = None) -> int:
    """A second ``dfr teardown``: ``nothing to do: the host part is already taken down``, and the
    AWS part's command again (G11-03's next:). ``cloned`` False: still no clone, so the record is
    of a teardown before it (a newer 50-clone.yaml would have superseded it). What it says of the
    canary is what the drop did, from the record (finding F1); a canary not checked (or whose
    statement failed) is looked at again first (``recheck``, ``_recheck_canary``): dropped now,
    ``done: the host part is taken down``; else line 1 says it is not dropped yet. The record's
    sentence (``host part done at … by …: …``) is the log's."""
    rechecked = recheck is not None and cloned and record.canary in _CANARY_WHY
    failed = False
    if rechecked:
        assert recheck is not None
        record, failed = recheck(record)
    done_at = f"host part done at {_clock(record.host_done_at, now)} by {record.by}"
    service = service_file(config_path)
    rows: list[str] = []
    if not cloned:
        if delete_clone:
            rows.append(look_row("--delete-clone changes nothing now: there is no clone to delete", color=color))
        _keep_text(f"{done_at}: {NO_CLONE_DONE if service else NO_CLONE_DONE_OTHER}")
        _end(out, "nothing to do", "the host part is already taken down", config_path, rows=rows, fresh=False,
             color=color)
        activity.note("host part done before, no clone yet")
        return ExitCode.OK
    if delete_clone and not record.delete_clone:
        rows.append(look_row("--delete-clone changes nothing now: the record keeps the clone", color=color))
    # As the AWS part reads the record (setup_forms.render_teardown): only with an original, if tagged (F2).
    what = (f"; the AWS part deletes the clone {record.clone} with a final snapshot if it is tagged "
            f"{FALLBACK_TAG}={record.original}" if record.delete_clone and record.clone and record.original
            and not record.rolled_back else "")
    _keep_text(f"{done_at}: {_done_words(True, record.canary, above=rechecked, service=service)}{what}")
    owner = _owner_rows(cfg, record.existing, color=color)
    lead_text, reason = (("done", "the host part is taken down") if rechecked and not failed else
                         ("nothing to do", "the host part is already taken down"))
    _end(out, lead_text, reason, config_path, canary=record.canary, rows=[*rows, *owner], details=bool(owner),
         fresh=rechecked, why="it could not be checked again" if failed else None, color=color)
    activity.note("host part done before" + (f", the DSQL canary checked again: {record.canary}" if rechecked else ""))
    return ExitCode.OK


def run_teardown(*, config_path: str, yes: bool, delete_clone: bool, out: TextIO, err: TextIO,
                 stdin: TextIO, runner: Callable[..., Any] = subprocess.run,
                 read_unit: Callable[..., Optional[UnitState]] = systemd.read_unit,
                 euid: Callable[[], int] = os.geteuid, environ: Optional[Mapping[str, str]] = None,
                 clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 instance_id: Callable[[], Optional[str]] = host.ec2_instance_id,
                 role: Callable[[], Optional[str]] = host.instance_role,
                 interactive: Optional[bool] = None, ticks: Callable[[], float] = time.monotonic,
                 color: bool = False, hold: Optional[Callable[[str, Mapping[str, str], str], Any]] = None) -> int:
    """The host part of the teardown (§3.18). 0 when it is done (or was), or when the word was not
    typed; 1 when a step stopped it; 2 when refused, or previewed without a terminal (nothing
    changed; the benchmark review of 2026-12-09, rank 10: it was 0, S5).
    In a terminal each child shows a live line on ``err`` while it runs (``ticks`` its clock):
    the trust report alone may take 30 minutes (STYLE rule 7, finding F7). ``color``: the CLI's
    decision for ``out``: the steps' marks painted, the commands bold (the 2026-12-08 output
    batch).

    A configuration other than the service's (S32) never reads or drives the unit, and a record on
    the service's Kinesis stream keeps what the service shares (the module docstring); decided
    from the path, before anything is touched.

    ``hold``: the teardown lock's holder (D9 of batch B), taken before the facts are read when it
    may change something (``--yes``, or a terminal) on a clone: by default the holder child
    (``start_hold``) when ``runner`` is ``subprocess.run``, none for a test's runner. A rollback in
    progress refuses it before its question (exit 1, nothing changed); its phases follow the
    steps."""
    environ = os.environ if environ is None else environ
    service = service_file(config_path)
    # The AWS part is the admin shell's ./dfr-run teardown-<stem>, and dfr setup teardown holds the
    # whole path (setup_cmd._host_config_path): a name a shell reads is refused now, before any
    # child or systemctl runs, not after the drop, when nothing could print the AWS part (F1, the
    # review of 2026-12-08, SAFE1-TEARDOWN-AFTER-EFFECTS); and before a refusal names this file.
    plain_path(config_path)
    plain_path(os.path.abspath(config_path))
    if euid() != 0:
        if service:
            raise _refusal("dfr teardown runs systemctl as root: run it through dfr",
                           note="on the replicator host the dfr wrapper runs it as root",
                           commands=(dfr("teardown"),), code=ExitCode.CONFIG_ERROR)
        # Not dfr teardown, which takes the service's file: the service would go down; and dfr
        # --config NAME runs it as the service user (batch D, D11: no destructive step made easier).
        # This file's own command, as root (the benchmark review of 2026-12-09, A).
        raise _refusal("teardown runs as root: run it with sudo",
                       note="the dfr wrapper runs it as root for the service's file only, so the program "
                            "itself, as root, with this one",
                       commands=(own_command(config_path, "teardown"),), code=ExitCode.CONFIG_ERROR)
    from ..host_state import current_teardown, no_clone

    # The service's own file first: a load sets what the last one read (config.layers.last_loaded),
    # which no_clone reads for this file below.
    shared_with = None if service else _service_stream(config_path, environ)
    cfg = _load(config_path, environ)
    if delete_clone and cfg.target.existing is not None:
        raise existing_refusal(cfg.target.existing, config_path)
    # The access script's record, trusted only as root's (host_state.access_record), read while the
    # load is this file's: its one ingress rule goes into the record (NC-43).
    access = _access(cfg, config_path)
    kept_shared = shared_with is not None and shared_with == cfg.source.kinesis_stream_arn
    now = clock()
    # Before the clone there is no target: the host part takes only the preparation down (D38).
    cloned = no_clone(cfg, config_path) is None
    directory = default_state_dir(dict(environ))
    # A record older than the configuration's 50-clone.yaml, or than a later setup, is an earlier
    # fallback's (the service user can rename root's record, so an old one could be put back).
    record = current_teardown(directory, config_path=config_path)
    # The unit is the service's (S32): another file's host part never reads it, nor drives it.
    unit = read_unit() if service else None
    recheck = partial(_recheck_canary, config_path=config_path, out=out, err=err, runner=runner, environ=environ,
                      directory=directory, ticks=ticks, color=color)
    # Replication on, or started at boot, again after the host part was done: when the state store
    # is there again too, the record (and any facts kept) are an earlier teardown's, of a fallback
    # set up again since, and this teardown replaces them.
    again = unit is not None and (unit.active in _RUNNING or unit.enabled == "enabled")
    if record is not None and not again:
        from .setup_forms import _of_this_configuration

        # The same refusal as dfr setup teardown's, not a loop.
        _of_this_configuration(cfg, record, config_path=config_path)
        return _done_before(record, delete_clone=delete_clone, config_path=config_path, out=out, cloned=cloned,
                            now=now, recheck=recheck, color=color, cfg=cfg)
    if service and unit is None:
        raise _refusal("systemd does not answer here: dfr teardown takes the service down on the replicator host")
    saved = None if again else _saved_facts(directory, config_path)
    terminal = is_interactive(stdin, out, environ) if interactive is None else interactive
    holding: Any = _NoHold()
    try:
        # One live line from the start, its clock across the lock and the facts: the lock's holder
        # may take seconds to answer (HOLD_SECONDS["start"] at most), and the screen stayed blank
        # (retest P65). No clone: nothing to read, no line.
        with LiveLine(err, READING_LIVE, ticks=ticks, color=color, enabled=None if cloned else False):
            if cloned and (yes or terminal):
                # D4, D5: a teardown that may change something holds its lock from here, before the facts.
                start = hold if hold is not None else start_hold if runner is subprocess.run else None
                holding = start(config_path, environ, _by(activity.who(environ))) if start is not None else _NoHold()
                if holding.held and holding.refused is None and holding.failed is None:
                    # Started once its lock is held, as the rollback's and the resync's (STYLE rule 31): a
                    # refused teardown wrote "started" and then its refusal (batch B's review, B-R7).
                    activity.started()
            facts = _held_facts(holding, cloned=cloned, config_path=config_path, runner=runner, environ=environ,
                                saved=saved, now=now)
        return _after_hold(holding, facts, cfg=cfg, config_path=config_path, yes=yes, delete_clone=delete_clone,
                           out=out, err=err, stdin=stdin, runner=runner, read_unit=read_unit, environ=environ,
                           clock=clock, instance_id=instance_id, role=role, ticks=ticks, color=color, service=service,
                           kept_shared=kept_shared, now=now, cloned=cloned, directory=directory, record=record,
                           recheck=recheck, again=again, terminal=terminal, access=access,
                           installed=unit is not None and unit.load != "not-found")
    finally:
        holding.end()


def _access(cfg: Any, config_path: str) -> Any:
    """The access script's trusted record of ``cfg``'s database, or None (clone mode, no record, or
    one the service user could have written: ``host_state.access_record``)."""
    from ..config.layers import last_loaded
    from ..host_state import access_record

    loaded = last_loaded()
    if cfg.target.existing is None or loaded is None or loaded.config is not cfg:
        return None
    return access_record(loaded, config_path)


def _refused_by(entry: operation.InProgress, *, config_path: str, now: datetime) -> ReplicatorError:
    """``teardown refused: dfr rollback by alice is in progress (since 14:31 UTC, at its
    questions); nothing changed``: the rollback (or another teardown) in progress, in the refusal
    form the rollback's and the resync's use (``operation.refusal``, STYLE rule 31), its way out,
    ``dfr status``, then the host part again once it has finished (``then:``)."""
    why = operation.own_lock_why(entry) if entry.kind == "teardown" else operation.WHY[("teardown", entry.kind)]
    return operation.refusal("teardown", entry, why=why, now=now,
                             then_note="once it has finished, take the host part down",
                             then=(own_command(config_path, "teardown"),))


def _held_facts(holding: Any, *, cloned: bool, config_path: str, runner: Callable[..., Any],
                environ: Mapping[str, str], saved: Optional[HostFacts], now: datetime) -> HostFacts:
    """The facts, once the lock is held (``holding``): the lock's failure or the operation in
    progress that refuses it first. No clone: no target to read the facts from, and no _dfr_meta
    on it."""
    if holding.failed is not None:
        raise holding.failed
    if holding.refused is not None:
        raise _refused_by(holding.refused, config_path=config_path, now=now)
    if holding.noted:
        # The target did not answer the holder: nothing refuses a rollback while this one runs. The
        # preview's ! row says so before the word; --yes, the end's (NOT_LOCKED).
        _keep_text(f"! the teardown lock was not taken ({holding.noted}): a rollback started now is not refused")
    if not cloned:
        return saved or HostFacts(meta=False)
    return _gather(config_path, runner=runner, environ=environ, saved=saved)


def _after_hold(holding: Any, facts: HostFacts, *, cfg: Any, config_path: str, yes: bool, delete_clone: bool,
                out: TextIO, err: TextIO, stdin: TextIO, runner: Callable[..., Any],
                read_unit: Callable[..., Optional[UnitState]], environ: Mapping[str, str],
                clock: Callable[[], datetime], instance_id: Callable[[], Optional[str]],
                role: Callable[[], Optional[str]], ticks: Callable[[], float], color: bool, service: bool,
                kept_shared: bool, now: datetime, cloned: bool, directory: Path, record: Any, recheck: Any,
                again: bool, terminal: bool, access: Any = None, installed: bool = True) -> int:
    """``run_teardown`` from the lock on (``holding``, which it gives back however this ends), with
    the facts read under it."""
    from ..host_state import current_teardown

    # With _dfr_meta gone, the record stands unless a newer 50-clone.yaml says otherwise: a later
    # setup line alone (a refresh of the admin shell's tools) is no new fallback, and the host part
    # must not run again over it (it would rewrite the final reports and the record without them).
    standing = record if record is not None else current_teardown(directory, config_path=config_path,
                                                                  by_activity=False)
    if standing is not None and not facts.meta:
        from .setup_forms import _of_this_configuration

        _of_this_configuration(cfg, standing, config_path=config_path)
        return _done_before(standing, delete_clone=delete_clone, config_path=config_path, out=out, cloned=cloned,
                            now=now, recheck=recheck, color=color, cfg=cfg)
    clone = _clone_name(cfg)
    original = cfg.target.clone_of
    if clone is not None and clone == original:
        clone = None                    # target.host names the original: nothing of it is ever deleted
    # A database dfr did not make: configured so, or init's mode record says so (NC-63).
    existing = cfg.target.existing or facts.existing
    if existing is not None:
        clone = original = None
        if delete_clone:
            raise existing_refusal(existing, config_path)
        if facts.other_setup:
            # Another dfr deployment's _dfr_meta (NC-66): nothing here is this teardown's to drop.
            from .admin_meta import other_setup_error

            raise other_setup_error(facts.other_setup, by="teardown")
    # The host's id and role go into the record as the AWS part's script holds them (_check).
    plan = _Plan(cfg=cfg, config_path=config_path, facts=facts, clone=clone, original=original,
                 instance_id=_known(_INSTANCE_ID, instance_id()), role=_known(_ROLE, role()),
                 replaces=record if again else None, cloned=cloned, now=now, service=service,
                 kept_shared=kept_shared, existing=existing, access=access if existing is not None else None,
                 installed=installed)
    # The record it would write last, read back as the AWS part reads it: refused now, before the first
    # change, rather than after the drop, when nothing could print the AWS part.
    try:
        plan.record(delete_clone=plan.may_delete_clone, at=clock(), by=_by(activity.who(environ)))
    except ValueError as exc:
        raise _refusal("teardown refused: the AWS part could not read the record this configuration gives",
                       why=str(exc), note="nothing was changed; report it with the configuration's source section",
                       code=ExitCode.CONFIG_ERROR) from exc
    if delete_clone and not plan.may_delete_clone:
        if plan.rolled_back:
            assert facts.frozen_at is not None
            why = (f"the clone {plan.clone} is the application's database since the rollback at "
                   f"{_clock(facts.frozen_at, now)}")
        elif not plan.cloned:
            why = "no clone yet: there is no clone to delete"
        elif plan.clone is None:
            why = "target.host names no clone of the original"
        elif plan.original is None:
            why = _NO_ORIGINAL
        else:
            why = "_dfr_meta is gone, so whether a rollback was made is not known"
        raise _refusal("--delete-clone refused: the clone stays", why=why, note="take the host part down without it",
                       commands=(own_command(config_path, "teardown"),), code=ExitCode.CONFIG_ERROR)
    if facts.resync_running and (not facts.resync_unit or not service):
        return _resync_refused(facts, config_path=config_path, out=out, color=color)
    chosen = delete_clone
    if not yes and terminal and plan.may_delete_clone and not delete_clone:
        # The clone's choice before the preview, so that the preview shows its result (G11-01,
        # walkthrough step 21): the full plan, with the clone's fact, goes to the record only. Enter
        # keeps it; a Ctrl-C here still changed nothing (a choice does not count as going on).
        assert plan.clone is not None
        _keep_lines(_plan_record(plan, delete_clone=None))
        prompt.run_again((_again(False, config_path),))
        out.write("\n".join(_choice_lines(plan.clone)) + "\n")
        chosen = ask_for(CHOICE, ["delete"], stdin=stdin, out=out, color=color).word == "delete"
        _keep_text(f"the clone {plan.clone} goes too, in the AWS part, if it is tagged {FALLBACK_TAG}="
                   f"{plan.original} (a final snapshot is kept)" if chosen else f"the clone {plan.clone} stays")
        out.write("\n")                 # one blank line under the answer, then the preview (G11-02)
    else:
        _keep_lines(_plan_record(plan, delete_clone=chosen))
    # The saved trigger definitions that go with _dfr_meta: their statements in the record before
    # the word, whether the clone goes or stays (canonical 9).
    _keep_definitions(plan, chosen)
    preview = _preview(plan, delete_clone=chosen, noted=holding.noted)
    ask = Ask("teardown", QUESTION, (_with_flag(chosen, config_path),), again=(_again(delete_clone, config_path),))
    outcome = preview_then_ask(preview, ask, yes=yes, out=out, stdin=stdin, interactive=terminal, color=color)
    if outcome != "go":
        activity.note("previewed" if outcome == "previewed" else "declined at the prompt")
        return surface.find(("teardown",)).previewed_exit if outcome == "previewed" else ExitCode.OK
    # The word, or --yes: the run's total counts from here (G11-03: `` (<total>)`` from a minute on).
    begun = ticks()
    # --yes showed no preview: its lock row is the end's.
    rows = [look_row(NOT_LOCKED, color=color)] if holding.noted and yes else []
    return _host_part(plan, delete_clone=chosen, out=out, err=err, runner=runner, read_unit=read_unit,
                      environ=environ, clock=clock, directory=directory, ticks=ticks, color=color,
                      holding=holding, begun=begun, rows=rows)


def _resync_refused(facts: HostFacts, *, config_path: str, out: TextIO, color: bool = False) -> int:
    """A resync no unit of this host part stops (in a terminal, or another file's host part, S32):
    refused before anything changed, the resync named in a ✗ row, the host part again once it has
    ended (exit 1, as before)."""
    tables = _listed(list(facts.resync_tables[:3])) or "its tables"
    by = f" by {facts.resync_by}" if facts.resync_by else ""
    where = "in a terminal" if not facts.resync_unit else f"in {facts.resync_unit}"
    how = "stop it there (Ctrl-C) or let it end" if not facts.resync_unit else "let it end"
    first = state_line("refused", "a resync is running", color=color)
    rows = [blocker_row(f"a resync {where}{by} is reloading {tables}: {how}", color=color)]
    steps = next_block("once it has ended, take the host part down", own_command(config_path, "teardown"),
                       color=color)
    out.write(skeleton(first, rows, steps) + "\n")
    activity.note("refused: a resync is running")
    return ExitCode.RUNTIME_ERROR


@dataclass(frozen=True)
class _DropResult:
    """What the drop child said: what it did, or the saved trigger definitions it refused to lose,
    or why it stopped."""

    done: Any = None                        # admin_meta.Dropped
    pending: tuple[str, ...] = ()
    error: Optional[str] = None
    why: Optional[str] = None               # the error's, as the drop said it
    note: Optional[str] = None
    trace: Optional[str] = None             # a bug's crash file (_child_error), shown under the item
    # A database dfr did not make (NC-64): the statements file of the pending triggers, and why each
    # could not be created as its definer.
    file: Optional[str] = None
    reasons: Mapping[str, str] = field(default_factory=dict)


def _drop_result(code: int, text: str, error: str) -> _DropResult:
    from .admin_meta import dropped_from_json

    try:
        document = json.loads(text or "")
    except ValueError:
        document = None
    if not isinstance(document, dict):
        return _DropResult(error=_last_line(error) or f"the drop exited {code}")
    if isinstance(document.get("dropped"), dict):
        try:
            return _DropResult(done=dropped_from_json(document["dropped"]))
        except (ValueError, KeyError, TypeError) as exc:
            return _DropResult(error=f"its outcome is not one this version reads ({exc})")
    refused = document.get("refused")
    if isinstance(refused, dict) and refused.get("pending"):
        reasons = refused.get("reasons") if isinstance(refused.get("reasons"), dict) else {}
        return _DropResult(pending=tuple(str(name) for name in refused["pending"]),
                           file=str(refused["file"]) if isinstance(refused.get("file"), str) else None,
                           reasons={str(k): str(v) for k, v in reasons.items()})
    found = document.get("error") if isinstance(document.get("error"), dict) else {}

    def text_of(key: str) -> Optional[str]:
        value = found.get(key)
        return str(value) if value else None

    return _DropResult(error=str(found.get("what") or f"the drop exited {code}"), why=text_of("why"),
                       note=text_of("note"), trace=_child_trace(found))


def _host_part(plan: _Plan, *, delete_clone: bool, out: TextIO, err: TextIO, runner: Callable[..., Any],
               read_unit: Callable[..., Optional[UnitState]], environ: Mapping[str, str],
               clock: Callable[[], datetime], directory: Path, ticks: Callable[[], float] = time.monotonic,
               color: bool = False, holding: Any = None, begun: Optional[float] = None,
               rows: Sequence[str] = ()) -> int:
    """Step 4 of §3.18, in order; the record last. Each step is a live line while it runs and a ✓
    line in the activity record (G11-03: the screen says the end, the record the steps), and the
    end follows what the drop did (findings F1, F2, F9, F21 and X13). ``holding``: the teardown
    lock's holder, told each phase (``saving the final reports``, ``stopping replication``,
    ``dropping _dfr_meta``). ``begun``: ``ticks()`` at the word (the end's total); ``rows``: ``!``
    rows for the end (the lock not taken under --yes). The steps count on their one live line
    (decision A of 2026-12-20): ``  ◌ stopping replication (2 of 4 done), 1m 5s``, n fixed here
    from what the preview listed (the resync's stop, the final status and the trust report,
    replication's stop, the drop), the reports an earlier run saved counted done, one clock from
    here."""
    holding = holding if holding is not None else _NoHold()
    begun = ticks() if begun is None else begun
    facts = plan.facts
    facts_path = directory / TEARDOWN_FACTS
    # Its first change is the next phase, written before it: "at its question" means nothing was
    # changed (operation.UNCHANGED), and the resync's stop came before the reports' phase.
    stops_resync = bool(facts.resync_running and facts.resync_unit)
    disables = plan.service and plan.installed          # the preview's "stop replication" row
    counted = Steps(stops_resync + 3 * plan.cloned + disables,
                    done=2 if plan.cloned and facts.final_reports else 0, ticks=ticks)
    holding.phase("stopping the resync" if stops_resync else "saving the final reports")
    if plan.replaces is not None:
        # The AWS part must not be rendered from it while this one runs.
        (directory / TEARDOWN_RECORD).unlink(missing_ok=True)
    # root:dfr like the record: the next dfr teardown, as root, trusts its rollback fact (_saved_facts).
    _write(facts_path, json.dumps(kept_facts_json(facts, plan.config_path), indent=2).encode() + b"\n",
           owner=_record_owner())
    rest = _to_do(plan)
    if facts.resync_running and facts.resync_unit:
        with LiveLine(err, "stopping the resync", ticks=ticks, color=color, steps=counted):
            code, _, error = _run(runner, ["systemctl", "stop", systemd.RESYNC_UNIT], SECONDS["systemctl"])
        if code != 0:
            return _stopped(out, f"the resync did not stop: {_last_line(error) or f'systemctl exit {code}'}",
                            "the resync", cause="systemctl could not stop it", done=None,
                            to_do=f"stop the resync and replication, {rest}", delete_clone=delete_clone,
                            config_path=plan.config_path, color=color)
        _step(out, "✓", "the resync stopped")
        counted.finished()
        holding.phase("saving the final reports")
    reports = dict(facts.final_reports)
    if plan.cloned and not reports:
        with LiveLine(err, "saving the final status", ticks=ticks, color=color, steps=counted) as live:
            for name, words in FINAL_REPORTS:
                if words[0] == "rollback":
                    live.say(TRUST_REPORT_LIVE)
                code, text, _ = _run(runner, program_argv(plan.config_path, words, environ), SECONDS[words[0]])
                _write(directory / name, text.encode())
                reports[name] = code
                counted.finished()
        facts = replace(facts, final_reports=reports)
        _write(facts_path, json.dumps(kept_facts_json(facts, plan.config_path), indent=2).encode() + b"\n",
               owner=_record_owner())
        # Their exit codes are in the record and the facts file: on a ✓ line "exit 1" read as a
        # failure, and the dry run behind the trust report often exits 1 (finding F21).
        _step(out, "✓", f"final status and trust report saved in {directory} "
                        f"({', '.join(name for name, _ in FINAL_REPORTS)}){took(live.elapsed)}")
    elif plan.cloned:
        _step(out, "✓", f"final status and trust report saved in {directory} "
                        f"({', '.join(name for name, _ in FINAL_REPORTS)})")
    saved = "the final reports are saved" if plan.cloned else None
    # The unit runs only the service's file (S32): another one's host part leaves it as it is.
    unit = read_unit() if plan.service else None
    if not plan.service:
        _step(out, "·", f"the service's unit is not touched: it runs only {_service_path()}")
    elif unit is not None and unit.load != "not-found":
        holding.phase("stopping replication")
        with LiveLine(err, "stopping replication", ticks=ticks, color=color, steps=counted) as live:
            code, _, error = _run(runner, ["systemctl", "disable", "--now", UNIT], SECONDS["systemctl"])
        after = read_unit()
        if code != 0 or after is None or after.active in _RUNNING:
            # disable --now can fail with the unit stopped (only the disable failed): say neither.
            return _stopped(out, f"replication is not kept off: {_last_line(error) or f'systemctl exit {code}'}",
                            "the disable", cause="systemctl could not keep replication off", done=saved,
                            to_do=f"stop replication, {rest}", delete_clone=delete_clone,
                            config_path=plan.config_path, color=color)
        _step(out, "✓", f"replication stopped, and kept off at boot{took(live.elapsed)}")
        counted.finished(disables)
    else:
        _step(out, "·", f"{UNIT} is not installed: nothing to disable")
        counted.finished(disables)          # not needed after all: done (decision A)
    if not plan.cloned:
        return _no_clone_done(plan, out=out, environ=environ, clock=clock, directory=directory, color=color,
                              took_s=ticks() - begun, rows=rows)
    off = (f"{saved}, replication is off" if plan.service and unit is not None and unit.load != "not-found"
           else saved)
    # This module as dfr, as the facts: the confirmed drop, and what it did as JSON. It writes its
    # marker in this state directory (S12), next to the record below, whether or not the wrapper's
    # environment names it.
    child_environ = {**environ, "DFR_STATE_DIR": str(directory)}
    # The holder commits its last phase and holds no transaction while the drop runs (D9).
    holding.phase("dropping _dfr_meta")
    # On a database dfr did not make, the saved triggers go back as their definers first (NC-45).
    # Clone mode's argv is as it was, with --force N when the facts counted N saved trigger
    # definitions never restored and no rollback was made: those go with _dfr_meta whether the
    # clone goes or stays, as the preview's drop row said before the word (G11-02, G11-02b; re-test
    # P-27). Not counted, or another number pending at the drop, it still stops at them: nothing
    # goes that was not said.
    restoring = plan.existing is not None
    force = _forced(plan)
    say = RESTORING_LIVE if restoring and plan.mysql and plan.facts.triggers else DROPPING_LIVE
    with LiveLine(err, say, ticks=ticks, color=color, steps=counted) as live:
        code, text, error = _run(runner, drop_argv(plan.config_path, child_environ, drop_freeze=plan.rolled_back,
                                                   force=force,
                                                   **({"restore_triggers": True} if restoring else {})),
                                 SECONDS["drop"])
    result = _drop_result(code, text, error)
    if result.pending and result.file is not None and plan.existing is not None:
        return _owners_triggers(plan, result, out=out, done=off, color=color)
    if result.pending:
        # After a rollback (the clone the application's), or the drop found another number than the
        # facts counted (none included): still a stop.
        return _kept_triggers(plan, result.pending, out=out, delete_clone=delete_clone, done=off, color=color)
    if result.done is None:
        if error and result.error != _last_line(error):
            # A traceback, or a bug's report its crash file could not hold: for the bug report, masked.
            from ..redact import redact

            shown = redact(error)
            err.write(shown if shown.endswith("\n") else shown + "\n")
        return _stopped(out, f"the drop stopped: {result.error}", "the drop",
                        cause=result.error or "the drop did not finish", done=off,
                        to_do="drop _dfr_meta and the DSQL canary", delete_clone=delete_clone,
                        why=result.why, note=result.note, trace=result.trace, config_path=plan.config_path,
                        color=color)
    done = result.done
    if plan.existing is not None:
        _restored_steps(out, done, plan.existing)
    if done.meta:
        from .admin_meta import meta_with

        _step(out, "✓", f"_dfr_meta dropped{meta_with(done, pending_word='saved')}{took(live.elapsed)}")
    elif plan.existing is not None:
        _step(out, "·", f"no _dfr_meta on {plan.existing}: nothing to drop")
    else:
        _step(out, "·", "_dfr_meta does not exist: nothing to drop on the target")
    if plan.existing is not None:
        # Init's mark that it ran on the database (the target lock, NC-50) goes with _dfr_meta.
        from ..host_state import remove_existing_init

        remove_existing_init(directory, plan.config_path)
    _canary_step(out, done)
    record = plan.record(delete_clone=delete_clone, at=clock(), by=_by(activity.who(environ)),
                         final_reports=reports, canary=done.canary)
    _write(directory / TEARDOWN_RECORD, json.dumps(record_json(record), indent=2).encode() + b"\n",
           owner=_record_owner())
    try:
        facts_path.unlink()
    except FileNotFoundError:
        pass
    what = (f"; the AWS part deletes the clone {plan.clone} too, if it is tagged {FALLBACK_TAG}={plan.original} "
            "(a final snapshot is kept)" if delete_clone else "")
    words = _done_words(done.meta, done.canary, above=True, service=plan.service)
    _keep_text(f"host part done: {words}; the final reports are in {directory}{what}")
    owner = _owner_rows(plan.cfg, plan.existing, color=color)
    _end(out, "done", "the host part is taken down", plan.config_path, canary=done.canary, rows=[*owner, *rows],
         details=bool(owner), took_s=ticks() - begun, color=color)
    activity.note("host part done" + (", the clone to delete" if delete_clone else "")
                  + ("" if done.canary_done else ", the DSQL canary not checked"))
    return ExitCode.OK


def _to_do(plan: _Plan) -> str:
    """What a stop before the drop leaves of the host part, for its ``to do`` row."""
    return "drop _dfr_meta and the DSQL canary" if plan.cloned else "write the record"


def _kept_triggers(plan: _Plan, names: tuple[str, ...], *, out: TextIO, delete_clone: bool,
                   done: Optional[str] = None, color: bool = False) -> int:
    """The drop refused: saved trigger definitions were never restored, and the preview did not
    say they go (after a rollback the clone is the application's, where a DBA may still create
    them; or the drop found another number than the facts counted). The section 6 form (G11-02b):
    ``stopped at the drop: …``, done / to do, one next:, details: (their names are the record's).
    After a rollback, or with the clone kept on a store whose rollback is not known, the next: is
    ``admin state drop --force``, which asks first (S4; never ``--yes``); else the host part again,
    which counts them and says they go. No word says they exist only in ``_dfr_meta``: no one can
    check that (re-test P-27)."""
    n = len(names)
    many = n != 1
    _step(out, "✗", f"_dfr_meta not dropped: {count(n, 'saved trigger definition')} "
                    f"{'were' if many else 'was'} never restored ({listed(list(names), 5)})")
    _keep_text(f"host part stopped at the drop: {done or 'nothing else changed'}; no teardown record was "
               "written")
    them = "them" if many else "it"
    counted = _forced(plan)
    if plan.rolled_back or not plan.may_delete_clone:
        cause = [f"{count(n, 'saved trigger definition')} {'were' if many else 'was'} never restored",
                 f"{count(n, 'saved trigger')} never restored"]
        label = (f"if no one needs {them} on the clone, drop {them} for good" if plan.rolled_back else
                 f"if no one needs {them}, drop {them} for good")
        words = ("admin", "state", "drop", *(("--drop-freeze",) if plan.rolled_back else ()), "--force")
        step = own_command(plan.config_path, *words)
        _keep_lines(command_lines("take the host part down again", (_again(delete_clone, plan.config_path),),
                                  here="host", label="then:", label_indent=0, width=_WIDTH))
    else:
        cause = [f"{count(n, 'saved trigger definition')} {'were' if many else 'was'} not counted before"
                 if not counted else f"{count(n, 'saved trigger definition')}, not {counted} as counted",
                 f"{count(n, 'saved trigger')} not counted before"]
        label = "to drop them with _dfr_meta, take the host part down again" if many else \
            "to drop it with _dfr_meta, take the host part down again"
        step = _again(delete_clone, plan.config_path)
    first = state_line("stopped at the drop", cause, color=color)
    lines = skeleton(first, stop_rows(done, "drop _dfr_meta and the DSQL canary"), next_block(label, step, color=color))
    _show(out, lines, details=True, color=color)
    activity.note("stopped at the drop: unrestored trigger definitions")
    return ExitCode.RUNTIME_ERROR


def _restored_steps(out: TextIO, done: Any, existing: str) -> None:
    """The saved triggers created again as their definers, and those on their table already, not
    as dfr saved them, taken as the owner's (NC-45): the record's steps."""
    if done.restored:
        one = len(done.restored) == 1
        _step(out, "✓", f"{count(len(done.restored), 'saved trigger')} created again as "
                        f"{'its definer' if one else 'their definers'} ({listed(list(done.restored), 5)})")
    for trigger, table in done.taken:
        _step(out, "·", f"{trigger} is on {table} already, not as dfr saved it: taken as {existing}'s owner's")


def _owners_triggers(plan: _Plan, result: _DropResult, *, out: TextIO, done: Optional[str] = None,
                     color: bool = False) -> int:
    """The drop on a database dfr did not make kept _dfr_meta (NC-64): saved triggers it could not
    create as their definers, whose statements it wrote to a file for the database's owner. No
    ``--force``: the host part goes on once the owner has created them (a second run counts them
    as restored). The section 6 form: the file once, in a ``!`` row (F-UX-19: one number); each
    trigger's reason in the record."""
    assert plan.existing is not None and result.file is not None
    names = result.pending
    one = len(names) == 1
    _step(out, "✗", f"_dfr_meta not dropped: {count(len(names), 'saved trigger')} could not be created as "
                    f"{'its definer' if one else 'their definers'} ({listed(list(names), 5)}); "
                    f"{'its statement is' if one else 'their statements are'} in {result.file}")
    for name in names:
        reason = result.reasons.get(name)
        if reason:
            _keep_lines(prose_lines(f"{name}: {reason}", indent=2, hang=4, width=_WIDTH))
    _keep_text(f"host part stopped at the drop: {done or 'nothing else changed'}; no teardown record was "
               "written")
    definers = "its definer" if one else "their definers"
    first = state_line("stopped at the drop", [f"{count(len(names), 'saved trigger')} could not be created as "
                                               f"{definers}",
                                               f"{count(len(names), 'saved trigger')} not created again"],
                       color=color)
    rows = [*stop_rows(done, "drop _dfr_meta and the DSQL canary"),
            look_row(f"{'its statement is' if one else 'their statements are'} in {result.file}", color=color)]
    label = (f"once {plan.existing}'s owner has created {'it' if one else 'them'}, run it again")
    if cells(f"next: [host] {label}:") > _WIDTH:
        label = f"once its owner has created {'it' if one else 'them'}, run it again"
    _show(out, skeleton(first, rows, next_block(label, own_command(plan.config_path, "teardown"), color=color)),
          details=True, color=color)
    activity.note("stopped at the drop: saved triggers for the owner")
    return ExitCode.RUNTIME_ERROR


def _no_clone_done(plan: _Plan, *, out: TextIO, environ: Mapping[str, str], clock: Callable[[], datetime],
                   directory: Path, color: bool = False, took_s: Optional[float] = None,
                   rows: Sequence[str] = ()) -> int:
    """The host part before the clone, after replication is kept off: no _dfr_meta to drop, the
    record (the clone kept, no final reports) and the AWS part's command, which takes the
    preparation down (G11-03's no-clone form: ``done: the host part is taken down (no clone was
    made)``)."""
    record = plan.record(delete_clone=False, at=clock(), by=_by(activity.who(environ)))
    _write(directory / TEARDOWN_RECORD, json.dumps(record_json(record), indent=2).encode() + b"\n",
           owner=_record_owner())
    (directory / TEARDOWN_FACTS).unlink(missing_ok=True)
    _keep_text(f"host part done: {NO_CLONE_DONE if plan.service else NO_CLONE_DONE_OTHER}")
    _end(out, "done", "the host part is taken down (no clone was made)", plan.config_path, rows=rows, took_s=took_s,
         color=color)
    activity.note("host part done, no clone yet")
    return ExitCode.OK


def _again(delete_clone: bool, config_path: Optional[str] = None) -> Command:
    """The host part again, with the clone's answer the operator gave: for a person, so it shows
    and asks again (S4); this file's own (``own_command``; None: the service's)."""
    return own_command(config_path, "teardown", *(("--delete-clone",) if delete_clone else ()))


def _with_flag(delete_clone: bool, config_path: Optional[str] = None) -> Command:
    """The host part with its confirmation, for the non-terminal preview (marked confirmed, S4)."""
    return own_command(config_path, "teardown", "--yes", *(("--delete-clone",) if delete_clone else ()),
                       confirmed=True)


def _canary_step(out: TextIO, done: Any) -> None:
    """What became of the DSQL canary, as a step in the record; the statements left to the DSQL
    admin role under its ``→`` (``admin_meta.statement_lines``: SQL for the DSQL admin role's
    client, no copy markers, R-A's exception): the screen's ``!`` row points at them (G11-03)."""
    from .admin_meta import canary_text, statement_lines

    _step(out, _CANARY_MARK[done.canary], canary_text(done))
    lines = statement_lines(done, indent=4)
    if lines:
        _keep_lines(lines)


def _stopped(out: TextIO, what: str, at: str, *, cause: str, done: Optional[str], to_do: str, delete_clone: bool,
             config_path: str, why: Optional[str] = None, note: Optional[str] = None, trace: Optional[str] = None,
             color: bool = False) -> int:
    """A step stopped the host part (G11-03, the section 6 form): ``stopped at <step>: <cause>``,
    what is done so far and what is left (``done`` / ``to do``), one next: (the host part again,
    which skips the final reports once saved: the facts it read are kept for it), then
    ``details:``. The ✗ step with the child's why and note (a drop marker that could not be
    written says what not to do; the review of the K6 patch) is the record's. ``trace``: a bug's
    crash file, a row of its own (STYLE rule 32): never "take it down again", which ran into it;
    see where it stands first, then attach the trace (the bug's then:)."""
    _step(out, "✗", what)
    _why_lines(out, why, note, trace)
    _keep_text(f"host part stopped at {at}: {done or 'nothing changed'}; no teardown record was written")
    first = state_line(f"stopped at {at}", [cause, "it did not finish"], color=color)
    rows = stop_rows(done, to_do)
    if note and not trace:
        # What not to do now (a drop marker that could not be written): the screen's, a ! row.
        rows.append(look_row(note, color=color))
    if trace:
        from ..host_state import alone

        rows += trace_lines(trace, width=_WIDTH, color=color)
        steps = next_block(crash.NOT_AGAIN, alone(config_path), color=color)
        steps += command_lines(crash.ATTACH, (crash.report_command(),), here=None, label="then:", label_indent=0,
                               width=_WIDTH, color=color)
    else:
        steps = next_block("once that is fixed, take the host part down again", _again(delete_clone, config_path),
                           color=color)
    _show(out, skeleton(first, rows, steps), details=True, color=color)
    activity.note(f"stopped at {at}")
    return ExitCode.RUNTIME_ERROR


__all__ = ["FINAL_REPORTS", "HostFacts", "TEARDOWN_FACTS", "TEARDOWN_RECORD", "TeardownRecord", "from_json",
           "kept_facts_json", "own_command", "read_facts", "read_record", "record_json", "run_teardown",
           "service_file", "shared_text"]


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
