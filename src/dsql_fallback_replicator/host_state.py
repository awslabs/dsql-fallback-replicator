# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The host's own records of what happened to this fallback (design S12).

Two records in the state directory outlive ``_dfr_meta``:

- ``state-dropped.json``, the drop marker: ``dfr admin state drop`` (and so the teardown's host
  part) writes it after a drop: when, who, whether a freeze record went with it, and the target
  (host, port, database). A frozen drop is read like the return-to-DSQL marker (D6).
- ``teardown.json``, the teardown record (``cli/teardown_cmd.py`` writes it).

A second fallback on the same host gets the same clone and stream names, so an earlier
fallback's record must not decide for the new one (an old teardown record would print
``./dfr-run teardown``, which deletes the stream just created). A record is **superseded**:

- the drop marker, once ``<stem>.d/50-clone.yaml`` is newer than the drop (a new clone). An
  INIT_KEY newer than the drop (the explicit path) supersedes it too: that is in ``_dfr_meta``,
  so the callers that read it compare it with ``DropMarker.dropped_at``;
- the teardown record, once ``50-clone.yaml`` is newer than the host part, or the activity log
  has a ``setup``, ``setup clone`` or ``setup stream`` line (exit 0) after it. A ``setup
  teardown`` line is the teardown's own AWS part and supersedes nothing.

``dfr``, ``dfr start`` and ``startup_plan`` read the records through ``read_drop_marker`` and
``current_teardown``, which return None for a superseded record (and for another target's).

Re-preparing after a teardown (V5 of the 2026-12-08 changes): a teardown record that stands, once
its AWS part is done (the Kinesis stream gone) and ``config.yaml`` was written after its host part
(``configured_again``), no longer ends ``dfr`` alone (nor status, init and check before the clone)
at "taken down": they give the preparation as on a host never prepared, the bootstrap block
included, the ``setup`` lines from before the teardown being the earlier fallback's. The record
stands as it was: the AWS part (``dfr setup teardown``) still reads it, and a teardown stopped
halfway or an AWS part not done comes first.

Before the clone (S15): ``target.clone_of`` set and no ``<stem>.d/50-clone.yaml``. ``no_clone``
is the one test, and ``NoClone`` the one error, of every command that needs the target (D38's
teardown included, which then takes only the preparation down). The 2026-12-07 hands-on test ran
``dfr status``, ``dfr init`` and ``dfr start`` after the preparation: each tried the target and
said the instance profile could not read the secret, when the only thing missing was the clone.

"Not yet" (STYLE rule 1; the 2026-12-07 output review, findings NS1, X2, NS7, E13, F6, S9 and
CRIT-03). A planned state that is not an error reads as not yet: the words carry it, while the
``✗`` mark (``start.judge`` refuses only on fail marks), the codes and the exit codes stay. The API
the other commands use:

- ``NotYet``: the error of such a state, a ``ReplicatorError``. ``what``, ``why``, ``action`` and
  ``commands`` are the error form's and the JSON error document's (a document has no block, so
  ``action`` is the step after it in words). The screens use its parts: ``code`` (the item's
  ``[code]``), ``reason`` (the verdicts' words), ``state`` (status's words after ``UNAVAILABLE``,
  exit 3), ``item`` (the ``prepared`` item's first line), ``yet`` (False when the state is no plan,
  a teardown's record: the verdicts then drop "yet"), and the next step: ``block`` (the admin
  shell's lines) under ``block_note``, then ``then_note`` with ``then``. ``next_lines(width=)``
  renders that step at column 0 as ``dfr`` alone prints it (``output.next_lines``);
  ``cannot_run(subject)`` and ``would_not(subject, verb)`` make the verdicts (``init cannot run
  yet: no clone yet``, ``replication would not start yet: ...``). The why's first line is the default
  screen's; its further lines (the files, the schema numbers) are for ``--verbose``, and the error
  form prints them all.
- ``NoClone`` (code ``no_clone``, or ``aws_missing`` / ``cdc_not_active`` from ``before_clone``)
  and ``NotStarted`` (code ``state_store``) are its two kinds.
- ``no_clone(cfg, path, what=)``: ``NoClone`` or None, with no read: the one file test (S15).
- ``before_clone(cfg, path, *, aws, state_dir, what=)``: ``no_clone`` and then the AWS step of
  ``dfr`` alone (NS1; ``cli/next_cmd.preparation_step``), for status, init, check, ``run --check``
  and ``run --dry-run``: before the AWS preparation the next step is the preparation (code
  ``aws_missing`` or ``cdc_not_active``, the bootstrap block when none was printed), never the
  clone; with the AWS side there, the clone's script (after the tools-only block when the admin
  shell's tools are old, as ``dfr`` says it); a read that does not answer within
  ``AWS_READ_SECONDS``, or a teardown's record, gives ``dfr`` as the next step (a record whose AWS
  part is done, on a host configured again since: the preparation, V5). The target is never
  opened; Ctrl-C during the read is the command's (``KeyboardInterrupt`` goes through).
- ``not_started(err, *, verbose=, state_dir=)``: for ``schema.StateStoreVersionError`` after the
  clone (CRIT-03): ``_dfr_meta`` missing is ``NOT_STARTED`` (``NOT_STARTED_TARGET`` without
  ``target.clone_of``) with ``START_ACTION`` and ``dfr start``, an older schema version
  ``OLDER_VERSION`` with ``OLDER_ACTION`` and ``dfr start``; a rehearsal's step is its own init
  (``REHEARSAL_ACTION``, ``REHEARSAL_OLDER_ACTION``). A drop marker or a teardown's record that
  stands in ``state_dir`` (default: the host's) makes it ``RECORDED_STATE`` with ``dfr`` (it says
  what follows a drop or a teardown). The schema numbers only with ``verbose`` (pass ``--json``
  too: a document keeps them). None for another error (a newer ``_dfr_meta`` stays the error it
  is).
- ``NoAccess`` (code ``no_access``; batch F, NC-31): ``target.existing`` set, and opening the
  target failed in a way the access script fixes (the host's secret read refused, an IAM login
  refused, a database that does not answer, or dfr alone's read that timed out) while the access
  record is absent or says the host did not reach it. ``access_step(cfg, error, ...)`` is its
  test, after the error (no read, the activity log never); ``before_access`` adds the AWS step
  of ``dfr`` alone, as ``before_clone`` does: before the AWS preparation, the preparation.
- ``TakenDown`` (code ``taken_down``): the target did not open, or has no ``_dfr_meta``, on a host
  with a teardown recorded. ``taken_down(cfg, error, ...)`` asks dfr's own teardown answer
  (``next_cmd.teardown_answer``), before ``not_started``, ``before_access`` and the failure's own
  remedy, which would make a new clone; None on a host configured again since.
- ``never_started``: init passed and replication never ran (status alone can tell).
- ``alone(config_path)``: ``dfr`` alone, or the program with a rehearsal's file.
- ``preparation_missing``, ``with_tools`` and ``see_next_step`` build ``before_clone``'s errors
  from dfr's answer (``next_cmd`` calls them; another command uses ``before_clone``).
- The words (line 1 of the 2026-12-18 redesign: ``not yet: <what is missing>``; next:'s labels
  without citations or reassurance): ``NOT_YET``; before the clone ``NO_CLONE``, ``NO_TARGET``,
  ``NO_CLONE_STATE``, ``NO_CLONE_ITEM``, ``NO_CLONE_WHY``, ``NO_CLONE_ACTION``; before the AWS
  preparation ``AWS_NOT_DONE``, ``AWS_NOT_COMPLETE`` (after one ran, with its fact as a ✗ row:
  ``NotYet.rows``), ``AWS_NOT_DONE_WHY``, ``CDC_NOT_ACTIVE_WHY``, ``AWS_BLOCK_NOTE``,
  ``AWS_RUN_NOTE``, ``AWS_AGAIN_NOTE``, ``NEXT_STEP_NOTE``; the admin shell's old tools
  ``TOOLS_FACT``; a teardown's record ``TEARDOWN_STATE``,
  ``TEARDOWN_REASON``, ``TEARDOWN_WHY``, ``TEARDOWN_NOTE``; after the clone ``NOT_STARTED``,
  ``NOT_STARTED_TARGET``, ``NOT_STARTED_REASON``, ``START_ACTION``, ``OLDER_VERSION``,
  ``OLDER_ACTION``, ``REHEARSAL_ACTION``, ``REHEARSAL_OLDER_ACTION``, ``RECORDED_STATE``,
  ``RECORDED_NOTE``; before the access ``NO_ACCESS``, ``NO_ACCESS_STATE``, ``NO_ACCESS_ITEM``,
  ``NO_ACCESS_WHY``, ``NO_ACCESS_ACTION``, ``NO_ACCESS_ALONE``; a taken-down host's new fallback
  ``NEW_FALLBACK_NOTE`` with ``move_away_commands`` (canonical 1). ``cannot_run_yet`` and
  ``would_not_yet`` make the verdicts of a reason.
- ``start_deadline`` and ``start_label``: the first start's Kinesis deadline and next:'s label
  (``start replication before 2026-12-25 02:47 UTC``), one helper for dfr, check, status, verify
  and the clone's end (G06, G07, G08).
"""

from __future__ import annotations

import dataclasses
import errno
import grp
import json
import os
import pwd
import stat
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional, Union

from . import activity
from .config.layers import ACCESS_DROP_IN, CLONE_DROP_IN, drop_in_dir, last_loaded
from .errors import ReplicatorError, TargetUnavailable
from .exit_codes import ExitCode
from .runnable import (BINARY, ENV_FILE, HOST_CONFIG, STATE_DIR, Command, dfr, in_context, program_command, quote,
                       run_command, run_commands)

if TYPE_CHECKING:
    from .cli.teardown_cmd import TeardownRecord
    from .config.layers import LoadedConfig
    from .config.model import AccessRecord, ReplicatorConfig

DROP_MARKER = "state-dropped.json"          # in the state directory, 0640 dfr:dfr
SERVICE_USER = "dfr"
# The setup forms whose line means a fallback is being set up again (S12): the preparation, the
# clone, the CDC stream. Not teardown (the AWS part of a teardown), sql, ddl or cloudformation.
SETUP_AGAIN_FORMS = frozenset({"prepare", "clone", "stream"})


@dataclass(frozen=True)
class DropMarker:
    dropped_at: datetime                    # aware, UTC
    by: str                                 # who ran the drop (activity.who())
    frozen: bool                            # a freeze record went with it (--drop-freeze)
    host: str                               # the target the drop was made on
    port: int
    database: str

    def of_target(self, *, host: str, port: int, database: str) -> bool:
        """The marker is this target's: the same host (any case), port and database."""
        return (self.host.casefold() == host.casefold() and int(self.port) == int(port)
                and self.database == database)


def _utc_text(moment: datetime) -> str:
    if moment.tzinfo is None:
        raise ValueError("dropped_at has no timezone")
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def marker_json(marker: DropMarker) -> dict[str, Any]:
    """The marker as ``state-dropped.json`` holds it. ValueError for a time without a timezone."""
    return {"dropped_at": _utc_text(marker.dropped_at), "by": marker.by, "frozen": marker.frozen,
            "host": marker.host, "port": int(marker.port), "database": marker.database}


def marker_from_json(document: Mapping[str, Any]) -> DropMarker:
    """``marker_json``'s inverse. ValueError (or KeyError) for a document of another shape."""
    moment = datetime.fromisoformat(str(document["dropped_at"]).replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError("dropped_at has no timezone")
    if not isinstance(document["frozen"], bool):
        raise ValueError("frozen is not true or false")
    for key in ("by", "host", "database"):
        if not isinstance(document[key], str):
            raise ValueError(f"{key} is not text")
    port = document["port"]
    if type(port) is not int:
        raise ValueError("port is not a number")
    return DropMarker(dropped_at=moment.astimezone(timezone.utc), by=document["by"], frozen=document["frozen"],
                      host=document["host"], port=port, database=document["database"])


def _owner() -> Optional[tuple[int, int]]:
    """dfr:dfr when root and the user exists; None otherwise (the caller's owner)."""
    if os.geteuid() != 0:
        return None
    try:
        return pwd.getpwnam(SERVICE_USER).pw_uid, grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return None


def write_drop_marker(state_dir: Path, marker: DropMarker) -> Path:
    """Write ``<state_dir>/state-dropped.json`` whole (atomic, 0640, dfr:dfr when root) and return
    its path. Refused (``PermissionError``) while a read-only command runs: the audit hook."""
    from .envfile import atomic_write

    path = Path(state_dir) / DROP_MARKER
    data = json.dumps(marker_json(marker), indent=2).encode("utf-8") + b"\n"
    owner = _owner()
    atomic_write(path, data, mode=0o640, owner=owner if owner is not None else (os.geteuid(), os.getegid()))
    return path


def _read_marker(state_dir: Path) -> Optional[DropMarker]:
    path = Path(state_dir) / DROP_MARKER
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ReplicatorError(f"the drop marker {path} cannot be read", why=str(exc),
                              action="run it as the service user, through the wrapper on the host") from exc
    try:
        return marker_from_json(json.loads(text))
    except (ValueError, KeyError, TypeError) as exc:
        raise ReplicatorError(f"the drop marker {path} is not one this version wrote", why=str(exc) or None,
                              action="keep the file for the bug report: the state drop wrote it after it "
                                     "dropped the state") from exc


def drop_in_at(config_path: Union[Path, str], name: str) -> Optional[datetime]:
    """When the drop-in ``<stem>.d/<name>`` was last written; None when there is none."""
    try:
        moment = (drop_in_dir(config_path) / name).stat().st_mtime
    except OSError:
        return None
    return datetime.fromtimestamp(moment, timezone.utc)


def clone_drop_in_at(config_path: Union[Path, str]) -> Optional[datetime]:
    """When ``<stem>.d/50-clone.yaml`` was last written (dfr setup clone's script); None when there
    is none."""
    return drop_in_at(config_path, CLONE_DROP_IN)


# --------------------------------------------------------------------------- a database that exists now
#
# Batch F (target.existing): what dfr added on a database it did not make is recorded on the host,
# so that the target cannot be pointed elsewhere while it is there (the target lock, NC-50):
#
# - the access script's record, config.d/50-access.yaml (dfr config set --by setup-access), which a
#   reader trusts only as root's (``access_record``);
# - existing-init-<stem>.json in the state directory, which the first init in existing mode writes
#   and the teardown's host part removes once _dfr_meta is dropped. It is the service user's: it
#   only ever refuses, so a forged one can only refuse. One a configuration (the stem of its file,
#   and its path inside, as the pending triggers' statements file is keyed): the state directory is
#   the service's and its rehearsals' (runbook, Rehearsal before the cut over), and one
#   configuration's init locks only that configuration's target (F-3).

EXISTING_INIT = "existing-init-{stem}.json"        # in the state directory, 0640 dfr:dfr
# root's uid: the access record's file must be root's (a test stands in its own).
ROOT_UID = 0
LOCK_NOTE = "take the fallback down first (getting started, Taking the fallback down), then change it"
# The keys the target lock holds (config set, configure, --target-host); target.port and the
# credentials stay settable.
LOCKED_KEYS = ("target.existing", "target.host", "target.clone_of")


def _root_file(path: Path) -> bool:
    """A regular file (no symlink), root's, that neither its group nor others can write: one the
    service user cannot have written or replaced (``configured_again``'s tests, and root's uid)."""
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return (stat.S_ISREG(info.st_mode) and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
            and info.st_uid == ROOT_UID)


def access_record(loaded: "LoadedConfig", config_path: Union[Path, str]) -> Optional["AccessRecord"]:
    """The access script's record (``target.access``), only when it can be trusted (NC-49): every
    value of it from ``config.d/50-access.yaml`` (no 90-local.yaml value, DFR__ variable or --set),
    that file root's and not group- or world-writable, and the record's database the configured
    ``target.existing``. None otherwise: as if there were no record."""
    cfg = loaded.config
    record = cfg.target.access
    if record is None or cfg.target.existing is None or record.database != cfg.target.existing:
        return None
    path = drop_in_dir(config_path) / ACCESS_DROP_IN
    for name in type(record).model_fields:
        origin = loaded.origin_of(("target", "access", name))
        if origin.kind == "default":
            if getattr(record, name) is not None:
                return None
            continue
        if origin.kind != "file" or origin.file is None or origin.file.name != ACCESS_DROP_IN \
                or os.path.abspath(origin.file) != os.path.abspath(path):
            return None
    return record if _root_file(path) else None


def config_file(config_path: Union[Path, str, None] = None) -> Optional[str]:
    """The absolute path of the configuration's file: ``config_path``, or the one this process
    loaded last; None when neither is known."""
    if config_path is None:
        loaded = last_loaded()
        if loaded is None:
            return None
        config_path = loaded.inputs.path if loaded.inputs is not None else loaded.path
    return os.path.abspath(str(config_path))


def config_stem(config_path: Union[Path, str, None] = None) -> str:
    """The stem that keys a configuration's files in the shared state directory (``config`` for
    the service's file, and when the configuration is not known)."""
    found = config_file(config_path)
    return Path(found).stem if found else "config"


def existing_init_path(state_dir: Union[Path, str], config_path: Union[Path, str, None] = None) -> Path:
    return Path(state_dir) / EXISTING_INIT.format(stem=config_stem(config_path))


def write_existing_init(state_dir: Union[Path, str], *, database: str, host: str, port: int, at: datetime,
                        config_path: Union[Path, str, None] = None) -> Path:
    """``existing-init-<stem>.json``, written by the first init in existing mode (atomic, 0640,
    dfr:dfr when root): init ran on ``database`` with this configuration, so its target is locked
    until the teardown's host part. ``FileExistsError`` when the file is another configuration's
    (the same stem in another directory): it is not overwritten."""
    from .envfile import atomic_write

    path = existing_init_path(state_dir, config_path)
    mine = config_file(config_path)
    there = _read_init(path)
    if there is not None and not _init_is(there, mine):
        raise FileExistsError(errno.EEXIST, f"{path.name} is {there.get('config')}'s", str(path))
    document = {"database": database, "host": host, "port": port, "at": _utc_text(at), "config": mine}
    owner = _owner()
    atomic_write(path, json.dumps(document, indent=2).encode("utf-8") + b"\n", mode=0o640,
                 owner=owner if owner is not None else (os.geteuid(), os.getegid()))
    return path


def _read_init(path: Path) -> Optional[dict[str, Any]]:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError:
        return {}
    try:
        document = json.loads(text)
    except ValueError:
        return {}
    return document if isinstance(document, dict) else {}


def _init_is(document: Mapping[str, Any], config: Optional[str]) -> bool:
    """Whether the file is this configuration's: it names ``config``, or names none (a file this
    version cannot read still locks)."""
    named = document.get("config")
    return not isinstance(named, str) or config is None or os.path.abspath(named) == config


def read_existing_init(state_dir: Union[Path, str],
                       config_path: Union[Path, str, None] = None) -> Optional[dict[str, Any]]:
    """This configuration's ``existing-init-<stem>.json``: its fields, ``{}`` for a file that is
    there but not one this version reads (it still locks), None when there is none or it is
    another configuration's (the same stem in another directory)."""
    document = _read_init(existing_init_path(state_dir, config_path))
    if document is None or not _init_is(document, config_file(config_path)):
        return None
    return document


def remove_existing_init(state_dir: Union[Path, str], config_path: Union[Path, str, None] = None) -> bool:
    """The teardown's host part, once _dfr_meta is dropped: this configuration's file only (never
    another configuration's); whether one was there."""
    path = existing_init_path(state_dir, config_path)
    document = _read_init(path)
    if document is None or not _init_is(document, config_file(config_path)):
        return False
    try:
        path.unlink()
    except FileNotFoundError:
        return False
    return True


def target_lock(cfg: "ReplicatorConfig", loaded: Optional["LoadedConfig"], config_path: Union[Path, str],
                state_dir: Union[Path, str, None]) -> Optional[ReplicatorError]:
    """Why the target cannot be pointed elsewhere now (NC-50), or None: a trusted access record
    newer than a standing teardown's host part, or the first init's ``existing-init.json``. The
    error names the database, and the teardown as the way on; a teardown record that cannot be read
    lifts nothing."""
    database = cfg.target.existing
    record = access_record(loaded, config_path) if loaded is not None else None
    if record is not None:
        written = drop_in_at(config_path, ACCESS_DROP_IN)
        standing: Optional[datetime] = None
        if state_dir is not None:
            try:
                found = current_teardown(Path(state_dir), config_path=config_path, by_activity=False)
            except ReplicatorError:
                found = None
            standing = found.host_done_at if found is not None else None
        if standing is None or written is None or written > standing:
            return _locked(f"the access to {record.database} is recorded ({drop_in_dir(config_path).name}/"
                           f"{ACCESS_DROP_IN}): changing the target now would leave what dfr added on "
                           f"{record.database}")
    if state_dir is not None:
        init = read_existing_init(state_dir, config_path)
        if init is not None:
            named = init.get("database") if isinstance(init.get("database"), str) else None
            database = named or database or "the target"
            return _locked(f"init ran on {database} (target.existing): changing the target now would leave what "
                           f"dfr added on {database}")
    return None


def _locked(what: str) -> ReplicatorError:
    return ReplicatorError(what, action=LOCK_NOTE, commands=(dfr("teardown"),), exit_code=ExitCode.CONFIG_ERROR,
                           kind="refused")


# --------------------------------------------------------------------------- not yet (STYLE rule 1)

NOT_YET = "not yet"
# The AWS part's next: label between a teardown's two parts: bare dfr's (next_cmd, G11-04) and the
# host part's end (teardown_cmd, G11-03) read this one constant, so the two screens say it alike.
AWS_PART_NOTE = "delete the AWS resources"
# The verdicts' reason (``replication would not start yet: no clone yet``); a command may give its error
# words of its own (``no clone yet: nothing to drop``).
NO_CLONE = "no clone yet"
# Line 1 of every screen before the clone (the 2026-12-18 redesign, G02/G05: one wording per
# state), and status's words after UNAVAILABLE (exit 3 stays: the verdict words and their codes do).
# The day is said once, here; the condition once, on next: (NO_CLONE_ACTION).
NO_CLONE_STATE = f"{NOT_YET}: no clone until the cut over day"
# The error of a command that needs the target before the clone: the same line 1 (G08-verify-no-clone,
# G12-15-target-before-clone); a rehearsal's is REHEARSAL_NO_CLONE_STATE.
NO_TARGET = NO_CLONE_STATE
# The item's text, under the label ``prepared`` (S15) with ``[no_clone]`` (--verbose, the record).
NO_CLONE_ITEM = ("not made yet: the clone's script makes it on the cut over day; the target's checks "
                 "wait for it")
# The why's first line: what makes the clone (--verbose, the record, the error's why).
NO_CLONE_WHY = "the clone's script makes it and tells this host its endpoint"
# next:'s label everywhere before the clone: the precondition opens it, no citation (conventions
# §3); the command's place gives the [admin shell] tag.
NO_CLONE_ACTION = "once the migration's replication has stopped"
# A rehearsal's (a configuration other than the service's): its clone comes before the cut over,
# once the CDC stream is ACTIVE, while the forward CDC still runs (the review of batch D, D-UX-1).
REHEARSAL_NO_CLONE_STATE = f"{NOT_YET}: no rehearsal clone until the CDC stream is ACTIVE"
REHEARSAL_NO_CLONE_ACTION = "once the CDC stream is ACTIVE"
# Before the access (batch F, target.existing, NC-31): the access script has not granted the
# host's access, or the host did not reach the database when it ended. The verdicts' reason,
# status's and dfr's line 1, the item (its database), the why, and next:'s label (its command is
# the admin shell's: ``[admin shell]`` is the command's tag).
NO_ACCESS = "no access to the target yet"
NO_ACCESS_STATE = f"{NOT_YET}: the host's access to the target is not done"
NO_ACCESS_ITEM = "not done yet: the access script grants the host's access to {database}; the target's checks wait for it"
NO_ACCESS_WHY = "the access script writes the host's target policy and records the access on this host"
NO_ACCESS_ACTION = "grant the host access to the database"
# Kept for the callers of before: dfr's line 1 is NO_ACCESS_STATE alone since the 2026-12-18 redesign.
NO_ACCESS_ALONE = NO_ACCESS_STATE
# Before the AWS preparation (NS1): line 1 when no preparation ran on this host (the bootstrap
# block), and when one did (``AWS_NOT_COMPLETE``: the stream may be there with only the host's read
# denied, or only the CDC stream missing; the fact is a ✗ row, ``NotYet.rows``); the why (the
# record, --verbose), and next:'s labels (G02-aws-missing-bootstrap, -rerun).
AWS_NOT_DONE = "the AWS resources are not created"
AWS_NOT_COMPLETE = "the AWS preparation is not complete"
AWS_NOT_DONE_WHY = "the preparation has not run, or stopped before its end"
# A CDC stream FAILED or deleted (dfr's row 8), also after a preparation that finished.
CDC_NOT_ACTIVE_WHY = "no change reaches Kinesis until a CDC stream delivers to it"
# The bootstrap block's label, configure's too (one wording, CRIT-10, canonical 2): the [admin
# shell] tag says where; the script itself shows what it creates before it asks.
AWS_BLOCK_NOTE = "create the AWS resources"
# The JSON note of the bootstrap case (a document has no block).
AWS_RUN_NOTE = AWS_BLOCK_NOTE
# After a preparation ran: its script again.
AWS_AGAIN_NOTE = "run the preparation again"
# The AWS read's limit (dfr's own, S31), and the next step when it did not answer in time.
AWS_READ_SECONDS = 5.0
NEXT_STEP_NOTE = "see what to do next"
# The admin shell's tools are older than this host's (S35): the ✗ row above the one block that
# writes them and then runs the step (G02-no-clone-old-tools).
TOOLS_FACT = "the tools in ~/dfr-setup are older than this host's"
# Before the clone, a teardown's record stands (dfr's rows 4-6): no plan, so no "yet" and no cut over day.
TEARDOWN_REASON = "a teardown is recorded on this host"
TEARDOWN_STATE = f"no clone: {TEARDOWN_REASON}"
TEARDOWN_WHY = "its record is in the state directory; dfr reads it"
TEARDOWN_NOTE = "see what is left of the teardown"
# After both parts of a teardown: the item of a check's report (``TakenDown``).
TAKEN_DOWN_ITEM = "both parts of the teardown are done"
# After the clone, before dfr start (CRIT-03, G07): _dfr_meta missing; one text with the clone or
# without it (a target of your own).
NOT_STARTED_REASON = "replication has not started"
NOT_STARTED = f"{NOT_YET}: {NOT_STARTED_REASON}"
NOT_STARTED_TARGET = NOT_STARTED
# next:'s label of the first start; with the Kinesis deadline ``start_label`` closes it.
START_ACTION = "start replication"
# _dfr_meta at an older schema version: the step migrates it, one way, which start's preview says
# where the decision is made (conventions §7); the screens before say the step.
OLDER_VERSION = f"{NOT_YET}: _dfr_meta is not migrated to this version"
OLDER_ACTION = START_ACTION
REHEARSAL_ACTION = "prepare the target"
REHEARSAL_OLDER_ACTION = REHEARSAL_ACTION
# _dfr_meta missing with a drop marker or a teardown's record that stands: dfr says what follows.
RECORDED_STATE = "no replication state: a state drop or a teardown is recorded"
RECORDED_NOTE = NEXT_STEP_NOTE
# A new fallback on a taken-down host (canonical 1, G01/G02/G03/G11): the label and the move-away
# block (``move_away_commands``) that bare dfr and configure's refusal print word for word.
NEW_FALLBACK_NOTE = "for a new fallback, move its files away and configure again"


def start_deadline(cutover_at: Optional[datetime], created_at: Optional[datetime],
                   retention_hours: Optional[int]) -> Optional[datetime]:
    """When the records the first start reads can begin to expire from Kinesis: the stream's floor
    (its creation, or ``cutover_at`` when later) plus its retention, less the clock margin. None
    when it cannot be told (no creation time or retention). dfr alone, check, status, verify and
    the clone's end say it the same way (``start_label``)."""
    from .source.retention import CLOCK_MARGIN, Retention, stream_floor

    if created_at is None or retention_hours is None:
        return None
    try:
        floor = stream_floor(created_at, cutover_at)
        return Retention(timedelta(hours=retention_hours)).expires_at(floor) - CLOCK_MARGIN
    except (TypeError, ValueError):
        return None


def start_label(deadline: Optional[datetime]) -> str:
    """next:'s label of the first start (conventions §3: a deadline closes it): ``start
    replication before 2026-12-25 02:47 UTC``, or ``start replication``."""
    if deadline is None:
        return START_ACTION
    return f"{START_ACTION} before {deadline.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC"


def move_away_commands(config_path: Union[Path, str], at: Optional[datetime] = None) -> tuple[Command, ...]:
    """The block of a new fallback on a taken-down host (canonical 1), under ``NEW_FALLBACK_NOTE``:
    the configuration's files moved into a directory beside them (never deleted), then dfr
    configure. After ``E=`` (an assignment, which cannot fail, one word however long its path),
    one chain (``&&`` ends each line but the last) that stops at its first failure, so that a
    second paste is safe: its mkdir fails on the directory there, and nothing is moved. The
    directory is named after ``at``, the host part's time (``taken-down-20261218-0321``), so even a
    paste days later never moves the configuration written since; without ``at``, after the
    paste's minute. The drop-in directory is in the mv only when it is there. Each line within 76
    cells with its indent and paste-safe (no here-doc, no backslash continuation)."""
    import shlex

    path = Path(os.path.abspath(str(config_path)))
    folder = drop_in_dir(path)
    moved = [f"$E/{shlex.quote(path.name)}", *([f"$E/{shlex.quote(folder.name)}"] if folder.is_dir() else [])]
    named = (f"D=$E/taken-down-{at.astimezone(timezone.utc):%Y%m%d-%H%M}" if at is not None
             else "D=$E/taken-down-$(date -u +%Y%m%d-%H%M)")
    return (Command(f"E={shlex.quote(str(path.parent))}"),
            Command(f"{named} &&"),
            Command('sudo mkdir "$D" &&'),
            Command(f"sudo mv {' '.join(moved)} \"$D\"/ &&"),
            dfr("configure"))


def move_away_block(config_path: Union[Path, str], at: Optional[datetime] = None) -> list[str]:
    """``move_away_commands``' lines as they are printed (configure's refusal, G03)."""
    return [command.text for command in move_away_commands(config_path, at)]


def cannot_run_yet(subject: str, reason: str) -> str:
    """``init cannot run yet: no clone yet``: the verdict of a command asked to run."""
    return f"{subject} cannot run yet: {reason}"


def would_not_yet(subject: str, reason: str, verb: str = "run") -> str:
    """``init would not run yet: no clone yet``, ``replication would not start yet: ...``: a check's
    verdict."""
    return f"{subject} would not {verb} yet: {reason}"


class NotYet(ReplicatorError):
    """A planned state that is not an error (STYLE rule 1): the error form and the JSON error
    document from what/why/action/commands, the screens from the parts below (the module
    docstring). ``state`` is status's words after ``UNAVAILABLE``; the why's first line is the
    default screen's, its further lines ``--verbose``'s."""

    code = "not_yet"
    # The error form's line 1 is the ``what`` alone; False: ``refused: <what>`` (``TakenDown``).
    planned = True
    reason = NOT_YET
    state = NOT_YET
    item = NOT_YET
    yet = True
    # The ✗ rows under line 1 (conventions §2): what blocks, as a fact (after a preparation, what
    # is missing; the admin shell's tools older than this host's). ``output.format_error`` prints
    # them too (``err.rows``).
    rows: tuple[str, ...] = ()
    block: tuple[str, ...] = ()
    block_note: Optional[str] = None
    then_note: Optional[str] = None
    then: tuple[Command, ...] = ()
    config_path: Optional[Path] = None

    def next_lines(self, *, width: Optional[int] = None, color: bool = False, markers: bool = True) -> list[str]:
        """The screens' next step at column 0, as ``dfr`` alone prints it: the admin shell's
        ``block`` under ``block_note``, else ``action`` with ``commands``; then ``then``.
        ``width``: default the screens' (``output.WIDTH``). Its blocks are blocks to copy (copy
        markers around 2 or more lines, bold with ``color``: ``output.copy_block``); ``markers``
        False: plain lines without them, as a report's section keeps them for ``--json``."""
        from .cli.output import WIDTH, next_lines

        width = WIDTH if width is None else width
        if self.block:
            return next_lines(self.block_note, (), block=self.block, then_note=self.then_note, then=self.then,
                              width=width, color=color, markers=markers)
        return next_lines(self.action, self.commands, then_note=self.then_note, then=self.then, width=width,
                          color=color, markers=markers)

    def cannot_run(self, subject: str) -> str:
        """The verdict of a command asked to run: ``init cannot run yet: no clone yet``."""
        return cannot_run_yet(subject, self.reason) if self.yet else f"{subject} cannot run: {self.reason}"

    def would_not(self, subject: str, verb: str = "run") -> str:
        """A check's verdict: ``init would not run yet: ...``, ``replication would not start yet: ...``."""
        return would_not_yet(subject, self.reason, verb) if self.yet else f"{subject} would not {verb}: {self.reason}"


class NoClone(NotYet):
    """``target.clone_of`` set and no ``<stem>.d/50-clone.yaml`` (S15): the clone is not made yet,
    so there is no target to connect to. A refusal by design (kind ``refused``) with exit 2, an
    invalid configuration's: systemd does not restart run for it (``RestartPreventExitStatus=2``)
    and it is no crash. ``dfr status`` shows it as a screen of its own (exit 3). Before the AWS
    preparation (``before_clone``) its code is ``aws_missing`` or ``cdc_not_active`` and its next
    step the preparation's."""

    default_exit_code = ExitCode.CONFIG_ERROR
    default_kind = "refused"
    counts_as_crash = False
    code = "no_clone"
    reason = NO_CLONE
    state = NO_CLONE_STATE
    item = NO_CLONE_ITEM


class NoAccess(NotYet):
    """``target.existing`` set, and the access script has not granted the host's access to it yet
    (NC-31, ``access_step``). no_clone's exit code and kind: a refusal by design, no crash."""

    default_exit_code = ExitCode.CONFIG_ERROR
    default_kind = "refused"
    counts_as_crash = False
    code = "no_access"
    reason = NO_ACCESS
    state = NO_ACCESS_STATE
    item = NO_ACCESS_ITEM


class NotStarted(NotYet):
    """``_dfr_meta`` missing or at an older schema version once the clone is there (CRIT-03): the
    target is configured and ``dfr start`` prepares it. Its exit code and kind are those of the
    error it explains (``not_started``)."""

    code = "state_store"
    reason = NOT_STARTED_REASON


class TakenDown(NotYet):
    """A teardown is recorded on this host, and opening the target failed or ``_dfr_meta`` is gone
    (``taken_down``): what ``dfr`` alone says of the teardown, never the remedy of the failure (the
    clone's script would make a new clone). No plan (``yet`` False), so the error form reads
    ``refused: the fallback is taken down`` unless the state has a lead of its own (``not yet: the
    AWS part of the teardown is not done``)."""

    default_exit_code = ExitCode.CONFIG_ERROR
    default_kind = "refused"
    counts_as_crash = False
    planned = False
    code = "taken_down"
    yet = False


def _clone_made(cfg: "ReplicatorConfig", config_path: Union[Path, str, None]) -> Optional[tuple[bool, Path]]:
    """Whether the clone's drop-in is there, and the main file: from the files as they loaded when
    this process's last load is ``cfg`` itself (so a long ``status --watch`` keeps to what it
    loaded), else from ``config_path``'s drop-in directory when that is a file. None when it cannot
    be told (a model built in code): the caller goes on as without the test."""
    loaded = last_loaded()
    if loaded is not None and loaded.config is cfg:
        main = loaded.inputs.path if loaded.inputs is not None else loaded.path
        return loaded.layer(CLONE_DROP_IN) is not None, Path(main)
    if config_path is None:
        return None
    try:
        if not Path(config_path).is_file():
            return None
        return (drop_in_dir(config_path) / CLONE_DROP_IN).is_file(), Path(config_path)
    except OSError:
        return None


def no_clone(cfg: "ReplicatorConfig", config_path: Union[Path, str, None] = None, *,
             what: str = NO_TARGET) -> Optional[NoClone]:
    """The error of a command that needs the target before the clone (S15), or None: the clone is
    there, ``target.clone_of`` is not set, or it cannot be told (``_clone_made``). The one test of
    every command (check, init, status, start's children, verify, the admin verbs, the shells,
    teardown, and dfr alone); ``what``: the command's own words, by default line 1 of every
    screen before the clone (``NO_TARGET``; a rehearsal's ``REHEARSAL_NO_CLONE_STATE``). Its why is
    --verbose's and the record's (G08-verify-no-clone).

    Its why holds for a secret, a password variable and IAM alike: the clone's script writes the
    clone's endpoint into the drop-in. Its next is the clone's script of this
    configuration (``./dfr-run clone``, a rehearsal's ``./dfr-run clone-<stem>``)."""
    original = getattr(getattr(cfg, "target", None), "clone_of", None)     # a stand-in without it: not told
    if not original:
        return None
    state = _clone_made(cfg, config_path)
    if state is None or state[0]:
        return None
    main = state[1]
    script = None if os.path.abspath(main) == HOST_CONFIG else str(main)
    if what == NO_TARGET and in_context(main):
        what = REHEARSAL_NO_CLONE_STATE
    missing = NoClone(what, why=f"{NO_CLONE_WHY}\ntarget.clone_of is {original} and "
                                f"{drop_in_dir(main).name}/{CLONE_DROP_IN} is not there",
                      action=REHEARSAL_NO_CLONE_ACTION if in_context(main) else NO_CLONE_ACTION,
                      commands=(run_command("clone", script),))
    if in_context(main):                # a rehearsal's (dfr --config NAME): before the cut over
        missing.state = REHEARSAL_NO_CLONE_STATE
    missing.config_path = main
    return missing


def before_clone(cfg: "ReplicatorConfig", config_path: Union[Path, str, None] = None, *, aws: Any = None,
                 state_dir: Optional[Path] = None, what: str = NO_TARGET,
                 timeout: Optional[float] = None) -> Optional[NoClone]:
    """``no_clone``, then dfr's AWS step (NS1: ``cli/next_cmd.preparation_step``) for status, init,
    check, ``run --check`` and ``run --dry-run``: before the AWS preparation the next step is the
    preparation, never the clone. ``aws``: the command's ``Services.aws``; ``state_dir``: its state directory (the
    teardown's records, which come first). The target is never opened; the read is capped at
    ``timeout`` (default ``AWS_READ_SECONDS``)."""
    missing = no_clone(cfg, config_path, what=what)
    if missing is None:
        return None
    from .cli.next_cmd import preparation_step

    return preparation_step(missing, cfg, aws=aws, state_dir=state_dir,
                            timeout=AWS_READ_SECONDS if timeout is None else timeout)


def refusal(cfg: "ReplicatorConfig", config_path: Union[Path, str, None] = None, *, aws: Any = None,
            what: str = NO_TARGET) -> Optional[NoClone]:
    """The no-clone refusal of a command that prints an error, not a screen (verify, status
    --tables, the target's shell, the admin verbs), or None: ``no_clone`` first, so a host with its
    clone reads nothing more; then ``before_clone``'s AWS read. Before the AWS preparation the
    clone's script is no next step (its tools are not there yet: the review of 2026-12-08, R5-C,
    NS1), and an error form cannot hold the admin shell's block: the next step is ``dfr`` alone,
    which prints it (``see_next_step``). With the AWS side there: the clone's script, as before."""
    missing = no_clone(cfg, config_path, what=what)
    if missing is None:
        return None
    found = before_clone(cfg, config_path, aws=aws, what=what) or missing
    if found.block and found.code != NoClone.code:
        code = found.code
        found = see_next_step(found, alone(found.config_path or config_path))
        found.code = code
    return found


def _access_failure(error: BaseException) -> bool:
    """Whether ``error`` is one the access script fixes (NC-31): the host's own secret read refused
    (``credentials.DENIED_OURS``), an IAM login refused, a database that does not answer (a connect
    timeout or refusal, ``connect.NO_ANSWER``), or dfr alone's target read that timed out."""
    from .cli.next_cmd import _TimedOut
    from .target.connect import NO_ANSWER, TARGET_LOGIN
    from .target.credentials import DENIED_OURS

    if isinstance(error, _TimedOut):
        return True
    if not isinstance(error, ReplicatorError):
        return False
    if error.detail_kind in (DENIED_OURS, NO_ANSWER):
        return True
    return error.code == TARGET_LOGIN and error.what.endswith("(IAM token)")


def access_step(cfg: "ReplicatorConfig", error: BaseException, loaded: Optional["LoadedConfig"] = None,
                config_path: Union[Path, str, None] = None, *, what: str = NO_ACCESS,
                state_dir: Union[Path, str, None] = None) -> Optional[NoAccess]:
    """The "not yet" of a database that exists now whose access is not granted yet (NC-31), or
    None. It holds only when ``cfg.target.existing`` is set, ``error`` is one the access script
    fixes (``_access_failure``), init has not run on the database with this configuration (its
    ``existing-init-<stem>.json`` in ``state_dir``, default the service's: F-4) and the access
    record (``access_record``: ``loaded``, default this process's last load when it is ``cfg``) is
    absent or says the host did not reach the database. A record that says it did, or an init that
    ran, leaves ``error`` standing: the access was there, so an outage, a failover or a changed
    security group keeps its own words and exit, and the script is no remedy. ``what``: the
    command's own words; the why ends with what opening the target said. Nothing is read but the
    files already loaded and that one file (the activity log never)."""
    existing = getattr(getattr(cfg, "target", None), "existing", None)
    if not existing or not _access_failure(error):
        return None
    if loaded is None:
        last = last_loaded()
        loaded = last if last is not None and last.config is cfg else None
    main: Union[Path, str, None] = config_path
    if loaded is not None:
        main = loaded.inputs.path if loaded.inputs is not None else loaded.path
    record = access_record(loaded, main) if loaded is not None and main is not None else None
    if record is not None and record.reached:
        return None
    main = HOST_CONFIG if main is None else main
    if state_dir is None:
        from .sentinel import state_dir as default_state_dir

        state_dir = default_state_dir()
    if read_existing_init(state_dir, main) is not None:
        return None
    script = None if os.path.abspath(main) == HOST_CONFIG else str(main)
    said = error.what if isinstance(error, ReplicatorError) else (str(error) or "it did not answer in time")
    recorded = (f"the access record says the host did not reach {existing}" if record is not None
                else f"no access record of {existing} on this host ({ACCESS_DROP_IN})")
    missing = NoAccess(what, why=f"{NO_ACCESS_WHY}\n{recorded}\nopening it said: {said}",
                       action=NO_ACCESS_ACTION, commands=run_commands("access", script))
    missing.item = NO_ACCESS_ITEM.format(database=existing)
    missing.config_path = Path(main)
    return missing


def before_access(cfg: "ReplicatorConfig", error: BaseException, config_path: Union[Path, str, None] = None, *,
                  aws: Any = None, state_dir: Optional[Path] = None, what: str = NO_ACCESS,
                  timeout: Optional[float] = None) -> Optional[NoAccess]:
    """``access_step``, then dfr's AWS step (``cli/next_cmd.preparation_step``), as ``before_clone``
    does for the clone: before the AWS preparation the next step is the preparation (the bootstrap
    block when none was printed), never the access script. The read is capped at ``timeout``
    (default ``AWS_READ_SECONDS``); the target is not opened again."""
    missing = access_step(cfg, error, config_path=config_path, what=what, state_dir=state_dir)
    if missing is None:
        return None
    from .cli.next_cmd import preparation_step

    found = preparation_step(missing, cfg, aws=aws, state_dir=state_dir,
                             timeout=AWS_READ_SECONDS if timeout is None else timeout)
    assert isinstance(found, NoAccess)
    return found


def preparation_missing(base: NotYet, *, code: str, missing: str, item: str, why: str,
                        note: Optional[str], commands: tuple[Command, ...] = (), block: tuple[str, ...] = (),
                        then_note: Optional[str] = None, then: tuple[Command, ...] = (),
                        state: Optional[str] = None, rows: tuple[str, ...] = (),
                        runs: tuple[Command, ...] = ()) -> NotYet:
    """Before the AWS preparation (NS1), as dfr says it (the 2026-12-18 redesign, G02): line 1
    ``state`` (default ``not yet: the AWS resources are not created``; ``not yet: the AWS
    preparation is not complete`` after a preparation, its fact a ✗ row in ``rows``), then dfr's one
    next step: ``note`` with ``commands``, or the admin shell's ``block`` under ``note`` (the
    bootstrap block, or the block that writes the tools and then runs the step: ``runs``).
    ``code``: dfr's state, ``aws_missing`` or ``cdc_not_active``; ``missing``: the short fact (the
    record, --verbose); ``why``: its own (``AWS_NOT_DONE_WHY``, ``CDC_NOT_ACTIVE_WHY``). A document
    has no block: its note and commands are the step the block runs (``runs``), or
    ``AWS_RUN_NOTE`` for the bootstrap block. ``then_note``/``then``: an older caller's step under
    ``then:``, kept for it only."""
    state = state or f"{NOT_YET}: {AWS_NOT_DONE}"
    if block:
        action, steps = (note, tuple(runs)) if runs else ((then_note, tuple(then)) if then else (AWS_RUN_NOTE, ()))
    else:
        action, steps = note, commands
    err = type(base)(state, why=why, action=action, commands=steps)       # NoClone or NoAccess
    # The verdicts of check, init and run --check say the state in line 1's words (V2-01).
    lead = f"{NOT_YET}: "
    reason = state[len(lead):] if state.startswith(lead) else AWS_NOT_DONE
    err.code, err.reason, err.state, err.item = code, reason, state, item
    err.rows = tuple(rows)
    err.block, err.block_note = tuple(block), (note if block else None)
    err.then_note, err.then = (then_note, tuple(then)) if block and then and not runs else (None, ())
    err.config_path = base.config_path
    return err


def with_tools(base: NotYet, *, note: str, block: tuple[str, ...], rows: tuple[str, ...] = (TOOLS_FACT,)) -> NotYet:
    """``base`` (the clone's or the access's script) as ``dfr`` says it when the admin shell's tools
    are older than this host's (S35; G02-no-clone-old-tools): one block that writes the tools and
    then runs the step (its last ``if``), under the step's own label ``note``, and the ✗ row
    ``TOOLS_FACT``. No ``then:``. The error form and the documents keep the step's script."""
    base.block, base.block_note = tuple(block), note
    base.rows = tuple(rows)
    base.then_note, base.then = None, ()
    return base


def see_next_step(base: NotYet, alone: Command, *, teardown: bool = False) -> NotYet:
    """``base`` with ``dfr`` alone (``alone``) as the next step: the AWS read did not answer in
    time, so dfr reads it and says (NS1). ``teardown``: a teardown's record stands (dfr's rows
    4-6 come first), which is no plan: neutral words, no cut over day and no "yet"
    (``TEARDOWN_STATE``); the files stay ``--verbose``'s."""
    kind = type(base)
    if not teardown:
        err = kind(base.what, why=base.why, action=NEXT_STEP_NOTE, commands=(alone,))
        err.item = base.item
    else:
        files = (base.why or "").splitlines()[1:]
        err = kind(TEARDOWN_STATE, why="\n".join([TEARDOWN_WHY, *files]), action=TEARDOWN_NOTE,
                   commands=(alone,))
        err.state, err.item, err.reason = TEARDOWN_STATE, TEARDOWN_STATE, TEARDOWN_REASON
        err.yet = False
    err.config_path = base.config_path
    return err


def alone(config_path: Union[Path, str, None]) -> Command:
    """``dfr`` alone for the service's configuration (None: it); the program with a rehearsal's
    file, which the wrapper does not take (``runnable.program_command``'s form, no words)."""
    if config_path is None or os.path.abspath(config_path) == HOST_CONFIG:
        return Command("dfr")
    return Command(" ".join(["sudo -u dfr", f"DFR_STATE_DIR={STATE_DIR}", f"DFR_ENV_FILE={ENV_FILE}", BINARY,
                             quote(str(config_path))]))


def _recorded(cfg: Any, main: Union[Path, str], state_dir: Optional[Path]) -> bool:
    """A teardown's record, its kept facts or this target's drop marker stands in ``state_dir``
    (default: the host's, ``sentinel.state_dir``): what follows is dfr's to say, not a first
    start. A record that cannot be read counts as standing (main() calls this while it reports
    an error: it never raises)."""
    target = getattr(cfg, "target", None)
    try:
        if state_dir is None:
            from .sentinel import state_dir as default_state_dir

            state_dir = default_state_dir()
        if kept_facts_stand(state_dir, config_path=main) or current_teardown(state_dir, config_path=main) is not None:
            return True
        return target is not None and read_drop_marker(
            state_dir, host=target.host, port=target.effective_port, database=target.database,
            config_path=main) is not None
    except Exception:  # noqa: BLE001 - ReplicatorError, OSError or a record of another shape: it stands
        return True


def not_started(err: BaseException, *, verbose: bool = False,
                state_dir: Optional[Path] = None) -> Optional[NotStarted]:
    """``schema.StateStoreVersionError`` in the "not yet" form (CRIT-03): ``_dfr_meta`` missing is
    ``NOT_STARTED`` (``NOT_STARTED_TARGET`` without ``target.clone_of``), an older schema version
    ``OLDER_VERSION``; the next step is ``dfr start`` (a rehearsal's: its init). ``_dfr_meta``
    missing while a drop marker or a teardown's record stands in ``state_dir`` (default: the
    host's) is no first start: ``RECORDED_STATE`` with ``dfr``, which says what follows (runbook
    (k), (m)). The schema numbers (the error's own words) are the why with ``verbose`` only: a
    caller with ``--json`` passes it too. None for any other error, a ``_dfr_meta`` newer than
    this replicator included. The texts matched are ``schema.require_current``'s (a test builds
    both through it)."""
    from .meta.schema import StateStoreVersionError

    if not isinstance(err, StateStoreVersionError):
        return None
    older = "this replicator needs" in err.what
    if not (older or err.what == "_dfr_meta does not exist on the target"):
        return None
    loaded = last_loaded()
    main = None
    if loaded is not None:
        main = loaded.inputs.path if loaded.inputs is not None else loaded.path
    rehearsal = main is not None and os.path.abspath(main) != HOST_CONFIG
    reason = NOT_STARTED_REASON
    if older:
        what, action = OLDER_VERSION, OLDER_ACTION
    elif loaded is not None and main is not None and _recorded(loaded.config, main, state_dir):
        what = reason = RECORDED_STATE
        action = RECORDED_NOTE
    else:
        clone = loaded is not None and getattr(loaded.config.target, "clone_of", None)
        what, action = (NOT_STARTED if clone else NOT_STARTED_TARGET), START_ACTION
    if what == RECORDED_STATE:
        commands: tuple[Command, ...] = (alone(main),)
    elif rehearsal:
        action = REHEARSAL_OLDER_ACTION if older else REHEARSAL_ACTION
        commands = (program_command(str(main), "init"),)
    else:
        commands = (dfr("start"),)
    explained = NotStarted(what, why=err.what if verbose else None, action=action, commands=commands,
                           exit_code=err.exit_code, kind=err.kind)
    explained.state = explained.item = what
    explained.reason = reason
    explained.config_path = Path(main) if main is not None else None
    return explained


def never_started(config_path: Union[Path, str, None] = None) -> NotStarted:
    """The same "not yet" once init has passed and replication was never started (status, which
    alone can tell: ``status_cmd._never_started``)."""
    found = NotStarted(NOT_STARTED, action=START_ACTION, commands=(dfr("start"),))
    found.state = found.item = NOT_STARTED
    found.config_path = Path(config_path) if config_path is not None else None
    return found


def _target_lost(error: BaseException) -> bool:
    """Whether ``error`` is one a teardown leaves behind: the target or its secret does not answer,
    or the host may not read the secret or log in any more; or ``_dfr_meta`` is not there."""
    from .meta.schema import StateStoreVersionError
    from .target.connect import TARGET_LOGIN, TARGET_UNREACHABLE
    from .target.credentials import SECRET_CODE, SECRET_UNREACHABLE

    if isinstance(error, StateStoreVersionError):
        return error.what == "_dfr_meta does not exist on the target"
    return isinstance(error, ReplicatorError) and not isinstance(error, NotYet) and (
        isinstance(error, TargetUnavailable)
        or error.code in (TARGET_LOGIN, TARGET_UNREACHABLE, SECRET_CODE, SECRET_UNREACHABLE)
        or error.what.startswith("cannot connect to the target "))


def taken_down(cfg: "ReplicatorConfig", error: Optional[BaseException],
               config_path: Union[Path, str, None] = None, *, aws: Any = None,
               client: Optional[Callable[[], Any]] = None, state_dir: Optional[Path] = None,
               timeout: Optional[float] = None) -> Optional[TakenDown]:
    """What ``dfr`` alone says of the teardown recorded on this host (``next_cmd.teardown_answer``,
    the same record and the same read of its Kinesis stream), for a command that could not open the
    target (``error``: ``_target_lost``) or found no ``_dfr_meta`` (``error`` None: the caller did).
    None, so the command's own error stands: no teardown is recorded, the host was configured again
    after both parts (a new fallback), the record is another configuration's, or it cannot be read.

    Both parts done: ``the fallback is taken down``, with no next step (``dfr`` says how a new
    fallback begins); a part left: ``dfr``'s words and its step. AWS is read only when a record
    stands: with ``aws`` (the command's ``Services.aws``) or the one ``client`` makes then, capped
    at ``timeout`` (default ``AWS_READ_SECONDS``). Never raises an error of its own."""
    if error is not None and not _target_lost(error):
        return None
    loaded = last_loaded()
    if loaded is not None and loaded.config is cfg:
        config_path = loaded.inputs.path if loaded.inputs is not None else loaded.path
    path = os.path.abspath(str(config_path)) if config_path is not None else HOST_CONFIG
    from .cli import next_cmd

    try:
        directory = Path(state_dir) if state_dir is not None else next_cmd._state_dir()
        if not kept_facts_stand(directory, config_path=path) and current_teardown(
                directory, config_path=path, settings=activity.current) is None:
            return None
        if aws is None and client is not None:
            aws = client()
        probes = dataclasses.replace(
            next_cmd._command_probes(aws, AWS_READ_SECONDS if timeout is None else timeout), state_dir=lambda: directory)
        answer = next_cmd.teardown_answer(next_cmd._Context(
            config_path=path, service=path == HOST_CONFIG, now=datetime.now(timezone.utc), probes=probes,
            reads={"configuration": path}, cfg=cfg, settings=activity.current))
    except Exception:  # noqa: BLE001 - it only explains an error: that one stands
        return None
    if answer is None or answer.exit_code != ExitCode.OK:
        return None
    done = answer.state == "taken_down"
    state = answer.headline.removeprefix("done: ") if done else answer.headline
    lead = f"{NOT_YET}: "
    # Both parts done and nothing left over: no step (dfr's is for a new fallback).
    step = not done or answer.look is not None
    found = TakenDown(state, why=f"opening the target said: {error.what}" if isinstance(error, ReplicatorError)
                      else None, action=(answer.note if step else None),
                      commands=((answer.runs or answer.commands) if step else ()))
    found.state, found.reason = state, state.removeprefix(lead)
    found.item = (TAKEN_DOWN_ITEM if done else TEARDOWN_REASON)
    found.rows = (*answer.blocks, *((answer.look,) if done and answer.look else ()))
    if answer.block:
        found.block, found.block_note = answer.block, answer.note
    found.config_path = Path(path)
    return found


def explained(err: ReplicatorError, cfg: "ReplicatorConfig",
              config_path: Union[Path, str, None] = None) -> Optional[NoClone]:
    """For the commands never refused before the clone, rollback (every mode) and run: an
    emergency is not stopped by a file test (S15). Once opening the target has failed (``err``),
    the no-clone error that explains it, with what the open said; None when the clone is there or
    it cannot be told (``err`` stands), or when the configuration's name cannot go into the clone's
    command (F1, ``runnable.plain_path``): the open's own error stands then (SAFE-1)."""
    try:
        missing = no_clone(cfg, config_path)
    except ReplicatorError:
        return None
    if missing is None:
        return None
    missing.why = f"{missing.why}\nopening it said: {err.what}"
    return missing


def _newer(moment: Optional[datetime], than: datetime) -> bool:
    return moment is not None and moment > than


def read_drop_marker(state_dir: Path, *, host: str, port: int, database: str,
                     config_path: Union[Path, str]) -> Optional[DropMarker]:
    """The drop marker of this target that still stands: None when there is none, when it is
    another target's, or when a newer ``50-clone.yaml`` supersedes it. The caller compares an
    INIT_KEY with ``dropped_at`` (an init after the drop ends it too). ``ReplicatorError`` for a
    marker that cannot be read or is of another shape."""
    marker = _read_marker(state_dir)
    if marker is None or not marker.of_target(host=host, port=port, database=database):
        return None
    if _newer(clone_drop_in_at(config_path), marker.dropped_at):
        return None
    return marker


def _service_uid() -> Optional[int]:
    """The service user's uid, where there is one (on the host); None elsewhere (a workstation,
    the tests)."""
    try:
        return pwd.getpwnam(SERVICE_USER).pw_uid
    except KeyError:
        return None


def configured_again(config_path: Union[Path, str], after: datetime) -> Optional[datetime]:
    """When the configuration's main file (``config.yaml``) was written, if after ``after`` (a
    teardown's host part): a person configured this host again (re-preparing after a teardown,
    V5 of the 2026-12-08 changes). None when it was not, or when the time cannot be trusted.

    The tool never rewrites ``config.yaml``: only ``dfr configure`` installing it anew (or a person
    editing it) writes it, and the host part leaves it as it is. The service user cannot have set
    its time: it is trusted only as a regular file (no symlink), that neither its group nor others
    can write, and, where there is a service user, not that user's (the service's is root:dfr 0640
    in root's directory, and a rehearsal's a person's own). The activity log is the service
    user's, and ``config.d`` holds ``dfr config set``'s edits, which a teardown's AWS part may
    follow: neither says the host was configured again."""
    try:
        info = os.lstat(config_path)
    except OSError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        return None
    service = _service_uid()
    if service is not None and info.st_uid == service:
        return None
    written = datetime.fromtimestamp(info.st_mtime, timezone.utc)
    return written if written > after else None


def kept_facts_stand(state_dir: Path, *, config_path: Union[Path, str]) -> bool:
    """Whether an interrupted host part's kept facts (``teardown-facts.json``) are this fallback's:
    there, a file, and not older than the configuration's 50-clone.yaml, which dfr teardown takes
    for an earlier fallback's and ignores (``teardown_cmd._saved_facts``). Facts that name another
    file (``config``: a rehearsal's, in the state directory the service shares) are not this one's,
    nor a rehearsal's facts the service's (the benchmark review of 2026-12-09, rank 1, A); facts
    without it are the service's, or of an earlier version, and stand as before."""
    from .cli.teardown_cmd import TEARDOWN_FACTS

    path = Path(state_dir) / TEARDOWN_FACTS
    try:
        info = path.stat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    if not stat.S_ISREG(info.st_mode):
        return False
    if _of_another_file(path, config_path):
        return False
    return not _newer(clone_drop_in_at(config_path), datetime.fromtimestamp(info.st_mtime, timezone.utc))


def _of_another_file(path: Path, config_path: Union[Path, str]) -> bool:
    """The kept facts at ``path`` name a file (``config``) other than ``config_path``: one that
    cannot be read, or names none, is not said to be another's (dfr teardown reads it as before)."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    named = document.get("config") if isinstance(document, dict) else None
    return isinstance(named, str) and named != os.path.abspath(config_path)


def _access_again(config_path: Union[Path, str], database: str, done: datetime) -> bool:
    """A newer ``50-access.yaml`` that root wrote for ``database`` after the host part at ``done``
    (D6): the access was granted again, so a teardown record of a database dfr did not make is an
    earlier fallback's, for both readers. Only root's file counts (``_root_file``), and only for
    the same database: the service user cannot forge it, and a ``setup access`` line of the
    activity log (the service user's) supersedes nothing."""
    path = drop_in_dir(config_path) / ACCESS_DROP_IN
    if not _newer(drop_in_at(config_path, ACCESS_DROP_IN), done) or not _root_file(path):
        return False
    from .config.layers import parse_layer

    try:
        layer = parse_layer(path, path.read_text(encoding="utf-8"), drop_in=True)
    except (OSError, UnicodeDecodeError, ReplicatorError):
        return False
    target = layer.data.get("target") if isinstance(layer.data, dict) else None
    access = target.get("access") if isinstance(target, dict) else None
    return isinstance(access, dict) and access.get("database") == database


def current_teardown(state_dir: Path, *, config_path: Union[Path, str],
                     settings: Optional[activity.Settings] = None,
                     by_activity: bool = True) -> Optional["TeardownRecord"]:
    """The teardown record (``teardown.json``) that still stands: None when there is none, or when
    a newer ``50-clone.yaml`` or a later ``setup``, ``setup clone`` or ``setup stream`` line of the
    activity log (``settings``: the log's; default the command's) supersedes it. A ``setup
    teardown`` line does not. ``by_activity=False``: the root-written 50-clone.yaml only, for the
    AWS part: a ``setup`` line also comes from refreshing the admin shell's tools after the host
    part (the bootstrap block's ``setup --packed``; the tools-only block's ``setup tools`` reads
    as ``activity.TOOLS_FORM`` and supersedes nothing), and the log is the service user's (it adds
    no trust). ``ReplicatorError`` for a record
    that cannot be read, naming this file's own command (``teardown_cmd.own_command``).

    A record of a database dfr did not make (``existing``) is also superseded, for both readers, by
    a newer root-written ``50-access.yaml`` for that database (``_access_again``, D6).

    A record that names another file (``config``: a rehearsal's host part, in the state directory
    the service shares) is not this one's: None, so the service's dfr teardown and dfr alone never
    take a rehearsal's teardown for the service's (the benchmark review of 2026-12-09, rank 1, A).
    A record without it is the service's, or of an earlier version, and stands as before."""
    from .cli.teardown_cmd import read_record

    record = read_record(Path(state_dir), config_path=str(config_path))
    if record is None:
        return None
    if record.config is not None and record.config != os.path.abspath(config_path):
        return None
    done = record.host_done_at
    if _newer(clone_drop_in_at(config_path), done):
        return None
    if record.existing is not None and _access_again(config_path, record.existing, done):
        return None
    if not by_activity:
        return record
    for line in activity.setup_lines(settings):
        if line.exit_code == 0 and line.form in SETUP_AGAIN_FORMS and line.at > done:
            return None
    return record


__all__ = ["ACCESS_DROP_IN", "EXISTING_INIT", "LOCKED_KEYS", "LOCK_NOTE", "access_record", "drop_in_at",
           "NO_ACCESS", "NO_ACCESS_ACTION", "NO_ACCESS_ALONE", "NO_ACCESS_ITEM", "NO_ACCESS_STATE", "NO_ACCESS_WHY",
           "NoAccess", "TAKEN_DOWN_ITEM", "TakenDown", "access_step", "before_access", "taken_down",
           "config_file", "config_stem", "existing_init_path", "read_existing_init", "remove_existing_init", "target_lock", "write_existing_init",
           "AWS_AGAIN_NOTE", "AWS_BLOCK_NOTE", "AWS_NOT_COMPLETE", "AWS_NOT_DONE", "AWS_NOT_DONE_WHY", "AWS_READ_SECONDS",
           "AWS_PART_NOTE",
           "AWS_RUN_NOTE", "NEW_FALLBACK_NOTE", "TOOLS_FACT", "move_away_block", "move_away_commands", "start_deadline",
           "start_label",
           "CDC_NOT_ACTIVE_WHY", "DROP_MARKER", "DropMarker", "NEXT_STEP_NOTE", "NOT_STARTED", "NOT_STARTED_REASON",
           "NOT_STARTED_TARGET", "NOT_YET", "NO_CLONE", "NO_CLONE_ACTION", "NO_CLONE_ITEM", "NO_CLONE_STATE",
           "REHEARSAL_NO_CLONE_ACTION", "REHEARSAL_NO_CLONE_STATE",
           "NO_CLONE_WHY", "NO_TARGET", "NoClone", "NotStarted", "NotYet", "OLDER_ACTION", "OLDER_VERSION",
           "RECORDED_NOTE", "RECORDED_STATE", "REHEARSAL_ACTION", "REHEARSAL_OLDER_ACTION", "SETUP_AGAIN_FORMS",
           "START_ACTION", "TEARDOWN_NOTE", "TEARDOWN_REASON", "TEARDOWN_STATE", "TEARDOWN_WHY", "alone",
           "before_clone", "cannot_run_yet", "clone_drop_in_at", "configured_again", "current_teardown", "explained",
           "kept_facts_stand", "never_started",
           "marker_from_json", "marker_json", "no_clone", "not_started", "preparation_missing", "read_drop_marker",
           "see_next_step", "with_tools", "would_not_yet", "write_drop_marker"]
