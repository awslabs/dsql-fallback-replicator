# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr setup stream`` and ``dfr setup teardown``: the admin shell's scripts for a new CDC
stream, and for the AWS part of a teardown (§3.6, §3.18).

Both are fetched with ``./dfr-fetch <form>`` and run with ``./dfr-run <form>``, like the clone's.
They print one line per step (D34), every line at most 76 columns (H15), AWS's answers go into
variables or /dev/null (``VERBOSE=yes`` shows each call), and the last line is the verdict.

- ``stream``: step 3 of the preparation alone, for a CDC stream that FAILED (runbook f). The
  FAILED streams into the Kinesis stream are listed (``DELETE_FAILED=yes`` deletes them); a new
  one is created with the deployment's CDC role and waited for until ACTIVE.
- ``teardown``: rendered from the record the host part of ``dfr teardown`` wrote
  (``teardown_cmd.read_record``), and refused while there is none: the host part comes first.
  It lists what it would delete, asks for ``teardown`` in a terminal (``TEARDOWN=yes`` without
  one), and deletes in order, waiting for each and skipping what is not there. It never touches
  the original; the clone goes only when the record says so (no rollback, an original, and
  ``delete`` typed) and it is tagged as the original's fallback, with a final snapshot. The
  shared legacy role goes only with ``DELETE_LEGACY_ROLE=yes``. A record of another
  configuration is refused. A record that keeps what the service shares (``kept_shared``: a
  rehearsal's on the service's Kinesis stream) has it delete only the clone and its security
  group; the Kinesis stream goes without ``--enforce-consumer-deletion``. A Kinesis stream, a
  CDC stream into it or a clone made after the host part (another preparation under the same
  names) stops every delete: the script names them and deletes nothing (exit 1).

The helpers of ``setup_cmd`` are used as they are, its verdict (``end``, the EXIT trap) and its
``need`` too; what these scripts need more is here (``get``, ``remove``).
"""

from __future__ import annotations

import json
import shlex
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Optional, Sequence

from .. import __version__
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import aws, config_set, dfr, rebuild_after_stream_replaced_commands, run_command
from . import setup_names
from .setup_cmd import (_CITE_GLUE, _ROLE_NOT_YET, CDC_STREAM_TRIES, CDC_STREAM_WAIT_SECONDS, FALLBACK_TAG, NOT_FOUND,
                        STREAM_NOT_FOUND, Names, _blk, _cmd, _comment, _helper_lines, _host_config_path, _in_quotes,
                        _fits, _glued, _long_values, _need_lines, _plain_path, _printed_at, _run_name,
                        _steps, _trap, _variable, _wrapped, paste_word)
from .setup_names import LEGACY

if TYPE_CHECKING:
    from ..config import ReplicatorConfig
    from .teardown_cmd import TeardownRecord

# A role created a moment ago is refused by create-stream until IAM has propagated it: as the
# preparation's step 3, the same tries and the same step while it waits (ADM-02).
STREAM_TRIES = CDC_STREAM_TRIES
STREAM_WAIT_SECONDS = CDC_STREAM_WAIT_SECONDS
# The plan's rows: the label at 2, its text at 19.
_ROW_LABEL = 17
# AWS's answers that a database still uses a group: kept (after a rollback the clone that stays uses
# them), with the command for once nothing does; the teardown is done all the same.
IN_USE = ("(DependencyViolation)", "(InvalidDBParameterGroupState")
# AWS's answer that a role still has something attached: left to the operator (the script exits 1).
CONFLICT = ("(DeleteConflict)",)
ROLE_NAME_PLACEHOLDER = "<replicator-instance-role>"


def _fixed(name: str, value: str) -> str:
    """A value of the record, not to be changed on the run line, quoted as dfr-run's view quotes a
    value (``setup_cmd.paste_word``): its line pastes in bash and in zsh as it is."""
    return f"{name}={paste_word(value)}"


def _get_lines(not_found: Sequence[str] = NOT_FOUND) -> list[str]:
    """``get``: an answer into a variable, as ``exists`` asks (``setup_cmd._helper_lines``): 1 only
    when AWS says it is not there (``not_found``, the answers of the services the script asks;
    CloudFormation says so with a ValidationError). Another error (expired credentials,
    AccessDenied) stops the script as ``exists`` does: a ``✗`` step that names what it asked
    about, AWS's answer folded under it once, and the verdict (``end``) says what to do (the
    2026-12-07 output review, ADM-04, F13)."""
    codes = [f'*"({code}"*' for code in not_found]
    arms = ["|".join(codes[i:i + 4]) for i in range(0, len(codes), 4)]
    return [
        "get() {   # VAR AWS-ARGS: VAR is the answer; 1 only when AWS says it is not there",
        "  local name=$1 out err; shift",
        # What AWS said as it is kept: its words, not the lines the aws function folded them to.
        '  if out=$(aws "$@" 2>/dev/null); then printf -v "$name" \'%s\' "$out"; return 0; fi',
        "  err=$(<dfr-aws.err)",
        '  printf -v "$name" \'%s\' ""',
        # One arm, its patterns continued at each |\ (bytes: SSM_LIMIT, the review of 2026-12-08).
        "  case $err in",
        *[f"    {arm}|\\" for arm in arms],
        '    *"(ValidationError)"*"does not exist"*) return 1;;',
        "  esac",
        # WHAT names it when the 4th word is not its name (the GROUP_IDS question, the review of K5).
        '  failed "could not ask AWS about ${WHAT:-${4:-it}} (this step changed nothing):" "$err"',
        "}",
        'given() { [[ -n $1 && $1 != None ]]; }',
    ]


def _first_line(what: str) -> str:
    """The script's first line: ``what`` inside double quotes as it is written, so that its
    ``$DSQL_CLUSTER`` and ``$REGION`` expand; every other value in it went through ``_in_quotes``
    (finding F1). It wraps at column 0, as the preparation's and the clone's: at indent 2 its next
    line read as a step (ADM-22)."""
    return f'say "" "" "$(basename "$0"): {what}"'


# --------------------------------------------------------------------------- dfr setup stream


def render_stream(cfg: "ReplicatorConfig", config_label: str, *, role: Optional[str],
                  instance_id: Optional[str] = None, now: Optional[datetime] = None) -> str:
    """The CDC stream into the deployment's Kinesis stream: FAILED ones listed (deleted with
    ``DELETE_FAILED=yes``), a new one created with the deployment's CDC role (the role of the
    newest stream into the Kinesis stream, else ``SetupNames.cdc_role``, else the legacy one),
    then waited for until ACTIVE. ``role``: the replicator host's instance role, when setup runs
    there; the stream needs no change to the host's policies, so the script only names it.
    ``instance_id``: the host's (IMDS), the sign of the host as for setup and setup clone: with it,
    the re-run line names this configuration's script, which refuses a path that is not plain,
    without it the service's (``setup_cmd._host_config_path``). The label itself is only in the
    header's comment, as setup's and setup clone's (``_comment``). ``now``: the print time.

    What is missing that the preparation makes (the Kinesis stream, the CDC role) stops it with
    the preparation's run line (NS10). Its end says when the host's commands are needed: only
    once replication had started on the old stream (NS4; before the first start nothing else
    is), and first the new id when the configuration names the old one (runbook, CDC stream
    FAILED, step 2)."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    path = _host_config_path(config_label, instance_id is not None)
    on = '--cluster-identifier "$DSQL_CLUSTER" --region "$REGION"'
    target = json.dumps({"kinesis": {"streamArn": n.stream_arn, "roleArn": "@ROLE_ARN@"}})
    target = target.replace("@ROLE_ARN@", "'\"$ROLE_ARN\"'")
    delete = aws("dsql", "delete-stream", "--cluster-identifier", "@DSQL_CLUSTER@", "--stream-identifier", "@S@",
                 region="@REGION@")
    again = run_command("stream", path, env=["DELETE_FAILED=yes"])
    first = f'NEXT="run the preparation first, then this script again" AGAIN={_run_name("prepare", path)}; exit 1'
    named = cfg.source.cdc_stream_id
    rebuild = ("if replication never started, nothing else is needed; if it had"
               " started on the old stream, accept the new one and load every table again (runbook, CDC"
               " stream FAILED):")
    header = [
        "#!/usr/bin/env bash",
        f"# dsql-fallback-replicator {__version__}: a new CDC stream for {_comment(config_label)}",
        f"# Printed by dfr setup stream on {_printed_at(now)}.",
        "# Run it when the CDC stream FAILED (runbook, CDC stream FAILED): it creates a new one into the same",
        "# Kinesis stream. DELETE_FAILED=yes deletes the FAILED ones; CDC_ROLE=<name> takes another role.",
        "# VERBOSE=yes shows each aws call.",
        "# Without its last line (dfr-end) the script was cut short, and runs nothing.",
        *([f"# The replicator host's role, {_comment(role)}, needs no change for it."] if role else []),
    ]
    body = [
        *_variable("REGION", n.region),
        *_variable("DSQL_CLUSTER", n.cluster),
        *_variable("CDC_ROLE", "", "the CDC role; empty: the newest stream's, else the deployment's"),
        # A value too, so that dfr-run shows it set by you, and its confirmed command keeps it (S24).
        *_variable("DELETE_FAILED", "", "yes: the FAILED streams into the Kinesis stream are deleted"),
        _fixed("KINESIS_ARN", n.stream_arn),
        *_helper_lines(ask=False, not_found=STREAM_NOT_FOUND, rds=False),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("CDC stream not ready", "stream", path),
        *_get_lines(STREAM_NOT_FOUND),
        "",
        _first_line(f"a CDC stream of $DSQL_CLUSTER into Kinesis {_in_quotes(n.stream)} ($REGION)"),
        # Its sections apart (R-B): the first line, the steps, next:, the verdict. BLANK=1: a Ctrl-C
        # at the first AWS call gets no second blank line (setup_cmd's end; the review of 2026-12-08,
        # L1).
        "echo; BLANK=1",
        # The rule, not the value given: it may be long (ADM-21). After the line that says what the
        # script is, as the other scripts' checks; the verdict says nothing was created.
        'if [[ -n $DELETE_FAILED && $DELETE_FAILED != yes ]]; then',
        '  say "" "" "DELETE_FAILED takes only yes (or leave it out)" >&2; exit 1',
        "fi",
        f'if ! exists kinesis describe-stream-summary --stream-name {n.stream} --region "$REGION"; then',
        f'  say "" "" "the Kinesis stream {n.stream} is not there: the preparation creates it (getting started,'
        ' Create the AWS resources); this step changed nothing" >&2',
        f"  {first}",
        "fi",
        "#    The streams into the Kinesis stream: the FAILED ones, a live one, the newest one's role.",
        # LIVE_STREAM, not LIVE: the helpers' live takes LIVE (a live line shows) and empties it on
        # a terminal, so a live stream read as none and a second was created (the review of batch E).
        'FAILED=""; LIVE_STREAM=""; NEWEST=""; NEWEST_ROLE=""',
        f"get LISTED dsql list-streams {on} --query 'streams[].[streamIdentifier,status,creationTime]' \\",
        '  --output text || LISTED=""',
        "while read -r S STATUS CREATED; do",
        '  if ! given "$S" || [[ $STATUS == DELETING || $STATUS == DELETED ]]; then continue; fi',
        f'  get INTO dsql get-stream {on} --stream-identifier "$S" \\',
        "    --query '[targetDefinition.kinesis.streamArn,targetDefinition.kinesis.roleArn]' --output text || continue",
        '  read -r ARN ROLE_ARN <<< "$INTO" || true',
        '  if [[ $ARN != "$KINESIS_ARN" ]]; then continue; fi',
        '  if [[ -z $NEWEST || $CREATED > "$NEWEST" ]]; then NEWEST=$CREATED; NEWEST_ROLE=$ROLE_ARN; fi',
        '  if [[ $STATUS == FAILED ]]; then FAILED="$FAILED $S"; elif [[ -z $LIVE_STREAM ]]; then LIVE_STREAM=$S; fi',
        'done <<< "$LISTED"',
        "for S in $FAILED; do",
        '  if [[ ${DELETE_FAILED-} == yes ]]; then',
        '    WHERE="at the FAILED CDC stream $S"',
        f'    aws dsql delete-stream {on} --stream-identifier "$S" >/dev/null',
        f'    aws dsql wait stream-not-exists {on} --stream-identifier "$S"',
        '    step ✓ "the FAILED CDC stream $S deleted"',
        "  else",
        '    step ! "the CDC stream $S FAILED; it stays until you delete it:"',
        f"    {_blk(delete)}",
        "  fi",
        "done",
        'if [[ -n $FAILED && ${DELETE_FAILED-} != yes ]]; then',
        '  say "    " "    " "or run it again with DELETE_FAILED=yes:"',
        f"  {_blk(again)}",
        "fi",
        "#    The role: CDC_ROLE, the newest stream's, the deployment's, or the legacy one.",
        'WHERE="at the CDC role"',
        'if [[ -n $CDC_ROLE ]]; then',
        f'  ROLE_ARN="arn:{n.partition}:iam::{n.account}:role/$CDC_ROLE"',
        'elif given "$NEWEST_ROLE"; then',
        '  ROLE_ARN=$NEWEST_ROLE',
        f"elif exists iam get-role --role-name {names.cdc_role}; then",
        f'  ROLE_ARN="arn:{n.partition}:iam::{n.account}:role/{names.cdc_role}"',
        f"elif exists iam get-role --role-name {LEGACY.cdc_role}; then",
        f'  ROLE_ARN="arn:{n.partition}:iam::{n.account}:role/{LEGACY.cdc_role}"',
        "else",
        f'  say "" "" "the CDC role {names.cdc_role} is not there: the preparation creates it (getting started,'
        ' Create the AWS resources); this step changed nothing" >&2',
        f"  {first}",
        "fi",
        'WHERE="at the CDC stream"',
        'if [[ -n $LIVE_STREAM ]]; then',
        '  STREAM_ID=$LIVE_STREAM; MARK=·; HOW="there already"; USING=""',
        "else",
        '  STREAM_ID=""; MARK=✓; HOW=created; USING=", with the role ${ROLE_ARN##*/}"',
        f"  for TRY in {{1..{STREAM_TRIES}}}; do",
        f"    if OUT=$(aws dsql create-stream {on} \\",
        f"        --target-definition '{target}' \\",
        "        --ordering UNORDERED --format JSON --query streamIdentifier --output text 2>/dev/null); then",
        '      STREAM_ID="$OUT"; break',
        "    fi",
        "    ERR=$(<dfr-aws.err)",
        '    case "$ERR" in',
        # The preparation's step, word for word (ADM-02, X9).
        f'      *"IAM role"*) step · "{_ROLE_NOT_YET.format(role="${ROLE_ARN##*/}")} ($TRY/{STREAM_TRIES})"',
        f"                    sleep {STREAM_WAIT_SECONDS};;",
        '      *) failed "the CDC stream was not created:" "$ERR";;',
        "    esac",
        "  done",
        '  if [[ -z $STREAM_ID ]]; then say "" "" "create-stream kept failing on the role ${ROLE_ARN##*/}" >&2;'
        " exit 1; fi",
        "fi",
        f'wait_until 10 ACTIVE "the CDC stream $STREAM_ID" aws dsql get-stream {on} \\',
        '  --stream-identifier "$STREAM_ID" \\',
        "  --query status --output text",
        # The kind and name, then created or there already (X8), as the preparation's step 3.
        f'step "$MARK" "the CDC stream $STREAM_ID: $HOW, ACTIVE; into {_in_quotes(n.stream)}$USING"',
        "VERDICT=1; echo",
        'W=next',
        *([f'if [[ $STREAM_ID != {shlex.quote(named)} ]]; then',
           f'  say "" "" "next: [host] the configuration names the CDC stream {_in_quotes(named)}: name this one'
           ' first:"',
           f"  {_blk(config_set('source.cdc_stream_id=@STREAM_ID@'))}",
           "  W=then",
           "fi"] if named else []),
        # What the operator can see is the host's error that the stream was replaced (ADM-20).
        'if [[ -n $LIVE_STREAM ]]; then',
        '  say "" "" "$W: [host] only if the replicator says the CDC stream was replaced, accept $LIVE_STREAM and load'
        ' every table again (runbook, CDC stream FAILED):"',
        "else",
        f'  say "" "" "$W: [host] {rebuild}"',
        "fi",
        # Each command asks, so each is a block of its own, the next under then: (_steps).
        *_steps(*rebuild_after_stream_replaced_commands()),
        # One verdict form, the kind as every step writes it (ADM-23).
        "echo $'\\n'\"CDC stream ready: $STREAM_ID\"",
    ]
    return _fits(_wrapped(header, body), "stream", _long_values(cfg, path, role))


# --------------------------------------------------------------------------- dfr setup teardown


def _row(label: str) -> str:
    return f"  {label:<{_ROW_LABEL}}"


def _teardown_helpers() -> list[str]:
    """``need`` (``setup_cmd._need_lines``: left to the operator, listed again at the end), ``row``
    and ``gone`` (the plan), ``remove`` (a delete, then its wait; skipped when not there; a group a
    database still uses is kept, with its command for later; a role with something still attached
    is left to the operator, with the commands that show what; another error stops the script: a
    ``✗`` step with AWS's answer folded under it once, and the verdict says to run it again, it
    skips what is gone: the 2026-12-07 output review, F13, ADM-24).

    ``waited``: a delete's wait, which for a clone takes many minutes. In a terminal it runs in
    the background under a live line, as the setup scripts' waits (``◌ the clone app-fallback:
    deleting, 4m 10s``), and Ctrl-C stops it too (F8, CRIT-02); without one, as it is."""
    codes = [f'*"({code}"*' for code in NOT_FOUND]
    arms = ["|".join(codes[i:i + 4]) for i in range(0, len(codes), 4)]
    busy = "|".join(f'*"{code}"*' for code in IN_USE)
    conflict = "|".join(f'*"{code}"*' for code in CONFLICT)
    pad = " " * (2 + _ROW_LABEL)
    return [
        'DELETED=0; ABSENT=0; KEPT_COUNT=0; PLAN=""; NAMES=""; WAITER=""',
        *_need_lines(),
        "# row LABEL TEXT: a line of the plan; gone NAME: not there.",
        f'row() {{ PLAN="$PLAN$(say "  $(printf \'%-{_ROW_LABEL}s\' "$1")" "{pad}" "$2")"$\'\\n\'; }}',
        'gone() { NAMES="${NAMES:+$NAMES, }$1"; ABSENT=$((ABSENT + 1)); }',
        "waited() {   # WHAT WAIT-ARGS",
        "  local what=$1 start=$SECONDS code=0 err",
        "  shift",
        # AWS goes on deleting it whatever stops the wait (Ctrl-C, expired credentials): the verdict
        # says so, and to run it again once it is gone (the review of K5).
        '  WHERE="at $what, which AWS goes on deleting"; NEXT="once AWS has deleted it, run it again"',
        '  if [[ -z $DFR_TTY ]]; then aws "$@"',
        "  else",
        '    [[ ${VERBOSE-} != yes ]] || printf \'+ aws %s\\n\' "$*" >&3',
        # The AWS CLI itself in the background (not the aws function in a subshell): the one
        # process Ctrl-C's trap kills.
        '    command aws "$@" 2> dfr-aws.err & WAITER=$!',
        '    while kill -0 "$WAITER" 2>/dev/null; do',
        # A second first, as wait_until: the step said before it is through tee by then.
        '      sleep 1; live "$what: deleting, $(dur $((SECONDS - start)))"',
        "    done",
        '    wait "$WAITER" || code=$?',
        '    WAITER=""; live ""',
        '    if [[ $code != 0 ]]; then err=$(<dfr-aws.err); say "" "" "${err//$\'\\n\'/ }" >&2; exit "$code"; fi',
        "  fi",
        '  WHERE="at $what"; NEXT=""',
        "}",
        "remove() {   # WHAT AWS-ARGS [-- WAIT-ARGS]",
        # deleted one word with the name (V2-03), never alone on a line, unless the name alone
        # fills one: an IAM name has up to 64 characters, a Kinesis stream's or a policy's 128.
        f"  local what=$1 err args=() after=() last=${{1##* }} glue='{_CITE_GLUE}'",
        "  ((${#last} <= 64)) || glue=' '",
        "  shift",
        '  while [[ $# -gt 0 && $1 != "--" ]]; do args+=("$1"); shift; done',
        '  if [[ $# -gt 0 ]]; then shift; after=("$@"); fi',
        '  WHERE="at $what"',
        '  if err=$(aws "${args[@]}" 2>&1 >/dev/null); then',
        '    if [[ ${#after[@]} -gt 0 ]]; then waited "$what" "${after[@]}"; fi',
        '    step ✓ "$what${glue}deleted"; DELETED=$((DELETED + 1)); return 0',
        "  fi",
        "  case $err in",
        *[f"    {arm}|\\" for arm in arms[:-1]],
        f'    {arms[-1]}) step · "$what: not there"; ABSENT=$((ABSENT + 1)); return 0;;',
        f'    {busy})',
        '      step · "$what is in use by a database: kept; once nothing uses it:"',
        '      blk "$(cmd aws "${args[@]}")"; KEPT_COUNT=$((KEPT_COUNT + 1)); return 0;;',
        # A role: what is attached, then the delete (ADM-24).
        # dfr puts inline policies only, which role_policies deleted (the review of K5).
        f'    {conflict})',
        '      need "$what is kept, since something dfr did not put there is still attached to it" \\',
        # The listings, then the delete once a person detached what they show (pasted as one
        # block, the delete ran at once and failed: DeleteConflict). The first listing without
        # the AWS CLI's pager (less): longer than the screen, it waited for keys and took the
        # line pasted after it (a command that asks is its block's last).
        '        "see what is still attached, and detach it:" \\',
        '        "$(blk "$(cmd aws iam list-attached-role-policies "${args[@]:2}" --region "$REGION" --no-cli-pager',
        '          cmd aws iam list-role-policies "${args[@]:2}" --region "$REGION")")" \\',
        '        "once nothing is attached, delete the role:" \\',
        '        "$(blk "$(cmd aws "${args[@]}" --region "$REGION")")"',
        "      return 0;;",
        "  esac",
        '  failed "$what was not deleted:" "$err"',
        "}",
        # Ctrl-C stops a wait in the background too (setup_cmd's trap, and the waiter), reaped here
        # so that bash does not report it ("Terminated") between the ^C and the verdict.
        # At the question (BLANK=q, ask_word), its line is ended, not cleared: the question and its
        # ^C stay, and end's blank line follows, on the screen as in the log (the review of
        # 2026-12-08, L2, PASTE-3). No live line is up then, and none comes: DFR_TTY= keeps end's say
        # from clearing the question's line before tee has written that newline. BLANK stays q, which
        # is not 1, so end's own blank line comes.
        """trap '[[ $BLANK == q ]] && DFR_TTY= && echo >&2 || LIVE=1 live ""; [[ -z $WAITER ]] ||"""
        """ { kill "$WAITER"; wait "$WAITER"; } 2>/dev/null || true"""
        """; STOPPED=1 NEXT=${NEXT:-run it again}; exit 130' INT""",
    ]


def _clone_kind(cfg: "ReplicatorConfig") -> str:
    """``instance`` for an RDS instance (a restored one), ``cluster`` for an Aurora or a Multi-AZ
    DB cluster."""
    return "instance" if cfg.target.platform == "rds" and ".cluster-" not in cfg.target.host else "cluster"


def _read_tag(cfg: "ReplicatorConfig") -> tuple[str, str]:
    """``get TIME_AND_TAG`` the clone's creation time and its ``dfr:fallback-of`` tag,
    tab-separated, as two lines (the second to be indented): the describe call that also says
    whether it is there (no other permission). The plan and the check right before the first
    change on the clone read it the same way, then ``IFS=$'\\t' read -r CLONE_CREATED FALLBACK_OF
    <<< "$TIME_AND_TAG"``: the time first, which is never empty, so that an empty tag cannot shift
    it, and the tag the rest of the line, as it is (a tag value may hold a space). The time is the
    cluster's ``ClusterCreateTime``, or the restored instance's ``InstanceCreateTime``, which an
    instance still being created has not (``None``: kept, as a time that cannot be read is; the
    benchmark review of 2026-12-09, rank 1 B)."""
    kind = _clone_kind(cfg)
    plural, created = ("DBInstances", "InstanceCreateTime") if kind == "instance" else ("DBClusters",
                                                                                      "ClusterCreateTime")
    return (f'get TIME_AND_TAG rds describe-db-{kind}s --db-{kind}-identifier "$CLONE" --region "$REGION" \\',
            f"--query \"{plural}[0].[{created},TagList[?Key=='{FALLBACK_TAG}'].Value | [0]]\" --output text")


# The clone's creation time and its tag, as _read_tag's call gives them.
_TAG_AND_TIME = """IFS=$'\\t' read -r CLONE_CREATED FALLBACK_OF <<< "$TIME_AND_TAG\""""


def _later_lines() -> list[str]:
    """``older`` and ``later``: what the AWS part made sure was made before the host part ended
    (``DONE_AT``, its fixed value, and ``DONE_EPOCH``, the same second in epoch seconds), the
    benchmark review of 2026-12-09, rank 1 B. A copy of the script printed before a later
    preparation under the same names (STYLE rule 11), run from shell history or with ``--local``,
    would have deleted that preparation's resources: everything the preparation makes is named
    after the Kinesis stream (``setup_names``).

    - ``older TIME``: 0 only when TIME is before ``DONE_AT``. An ISO time counts only in UTC (it
      ends in ``Z`` or ``+00:00``: the script exports ``TZ=UTC`` before its first AWS call, since
      the AWS CLI v2 prints Kinesis's and DSQL's epoch times in the local zone), compared as its
      14 digits (numbers, so no locale's collation can reorder them); an epoch time
      (``cli_timestamp_format = wire``, an AWS CLI v1) as its seconds, against ``DONE_EPOCH``: 10
      digits (2001 to 2286), then at most one fraction. Any other answer (``None``, empty, another
      offset, text, another number) is not before: what it names is kept.
    - ``later WHAT TIME``: WHAT goes into ``NEWER`` unless ``older``, with its UTC creation time
      when AWS gave an ISO one (``TIME_NOTE``: ``(created 2026-12-09 05:02 UTC)``, one word to the
      wrap), none for epoch seconds, and ``(no creation time it can read)`` for any other answer,
      which also sets ``UNDATED``: the refusal then says what it found, not that another
      preparation made it (batch C's review, C-UX-5). ``DATED`` is 1 when ``older`` could read the
      time. A ``NEWER`` that is not empty stops every delete (``render_teardown``)."""
    digits = "[0-9]" * 4
    return [
        "# older TIME: 0 only when TIME (ISO in UTC, or epoch seconds) is before DONE_AT; TIME_NOTE:",
        "# its time, DATED=1 when it could read one",
        "older() {",
        f"  local digits=${{1:0:19}} whole=${{1%%.*}}; digits=${{digits//[!0-9]/}}"
        f" TIME_NOTE=\" {_glued('(no creation time it can read)')}\" DATED=",
        "  case $1 in",
        # The time one word to the wrap (_glued, 0 bytes): its date never ends a line (V2-03).
        f"    {digits}-*T*Z|{digits}-*T*+00:00) ((${{#digits}} == 14)) || return 1",
        f"      TIME_NOTE=\" {_glued('(created ${1:0:10} ${1:11:5} UTC)')}\" DATED=1;"
        " ((10#$digits < 10#${DONE_AT//[!0-9]/}));;",
        # Epoch seconds never start with 0 (no octal in the comparison): [!0] and the digits-only
        # test say "1 to 9 first" with no range, which no collation reorders.
        "    [!0]*) [[ $1 != *[!0-9.]* && $1 != *.*.* && ${#whole} -eq 10 ]] || return 1",
        "      TIME_NOTE=\"\" DATED=1; ((whole < DONE_EPOCH));;",
        "    *) return 1;;",
        "  esac",
        "}",
        "# later WHAT TIME: WHAT goes into NEWER, made after DONE_AT or at a time that cannot be read (UNDATED)",
        'later() { older "$2" || { NEWER="${NEWER:+$NEWER, }$1$TIME_NOTE"; [[ -n $DATED ]] || UNDATED=1; }; }',
    ]


def _clone_lines(cfg: "ReplicatorConfig") -> list[str]:
    """The clone, deleted only when the record says so: deletion protection off, its instances
    (Aurora), then the cluster or instance with a final snapshot.

    And only when it is tagged as the fallback of the original (security review F2): the clone script tags
    it ``dfr:fallback-of=<original>``. The plan reads the tag (``_read_tag``): a clone without
    it, or with another original's, is kept there already (``CLONE_WHY``), and the run says so
    here. Right before the first change on it the tag and the creation time are read again: a
    record that names no original, a clone made after this host part (another preparation's, or a
    time that cannot be read: ``older``; the benchmark review of 2026-12-09, rank 1 B) or a tag
    changed since the plan is kept the same way, in that order of reasons, and gets no command
    that turns its protection off (``CLONE_WHY``). A kept clone has nothing changed on it, counts
    as kept, and is left to you. One gone since the plan is not there, as ``remove`` says."""
    kind = _clone_kind(cfg)
    read, query = _read_tag(cfg)
    snapshot = '"$CLONE-dfr-final-$(date -u +%Y%m%d)"'
    lines = [
        'if [[ -n $CLONE_WHY ]]; then',
        '  step · "the clone $CLONE is kept: $CLONE_WHY"; KEPT_COUNT=$((KEPT_COUNT + 1))',
        "fi",
        'if [[ $DELETE_CLONE == yes && -n $CLONE_FOUND ]]; then',
        '  WHERE="at the clone $CLONE"',
        f"  if ! {read}",
        f"      {query}; then",
        '    step · "the clone $CLONE: not there"; ABSENT=$((ABSENT + 1)); CLONE_FOUND=""',
        "  else",
        f"    {_TAG_AND_TIME}; WHY=\"\"",
        '    if [[ -z $ORIGINAL ]]; then WHY="the record names no original"',
        '    elif ! older "$CLONE_CREATED"; then WHY="it was made after this host part: another preparation\'s"',
        "      [[ -n $DATED ]] || WHY=\"its creation time cannot be read: maybe another preparation's\"",
        '    elif ! given "$FALLBACK_OF" || [[ $FALLBACK_OF != "$ORIGINAL" ]]; then'
        f' WHY="it is not tagged {FALLBACK_TAG}=$ORIGINAL"; fi',
        '    if [[ -n $WHY ]]; then',
        '      step · "the clone $CLONE is kept: $WHY"; CLONE_WHY=$WHY',
        '      KEPT_COUNT=$((KEPT_COUNT + 1)); DELETE_CLONE=no; OWN="the clone $CLONE${OWN:+, $OWN}"',
        "    fi",
        "  fi",
        "fi",
        'if [[ $DELETE_CLONE == yes && -n $CLONE_FOUND ]]; then',
        f"  SNAPSHOT={snapshot}",
        f'  aws rds modify-db-{kind} --db-{kind}-identifier "$CLONE" --no-deletion-protection --apply-immediately \\',
        '    --region "$REGION" >/dev/null',
        '  step ✓ "deletion protection off on the clone $CLONE"',
    ]
    if kind == "cluster" and cfg.target.platform == "aurora":
        lines += [
            "  get MEMBERS rds describe-db-clusters --db-cluster-identifier \"$CLONE\" --region \"$REGION\" \\",
            "    --query 'DBClusters[0].DBClusterMembers[].DBInstanceIdentifier' --output text || MEMBERS=\"\"",
            "  for I in $MEMBERS; do",
            '    if ! given "$I"; then continue; fi',
            '    remove "the clone\'s instance $I" rds delete-db-instance --db-instance-identifier "$I" \\',
            '      --region "$REGION" -- rds wait db-instance-deleted --db-instance-identifier "$I" --region "$REGION"',
            "  done",
        ]
    snapshot_option = "--final-db-snapshot-identifier"
    lines += [
        f'  remove "the clone $CLONE" rds delete-db-{kind} --db-{kind}-identifier "$CLONE" \\',
        f'    {snapshot_option} "$SNAPSHOT" --region "$REGION" \\',
        f'    -- rds wait db-{kind}-deleted --db-{kind}-identifier "$CLONE" --region "$REGION"',
        '  LEFT="the clone $CLONE is deleted, its final snapshot is $SNAPSHOT; stays (not touched):"',
        "fi",
    ]
    return lines


def _of_this_configuration(cfg: "ReplicatorConfig", record: "TeardownRecord", *,
                           config_path: Optional[str] = None) -> None:
    """Refused (exit 2) unless the record names what the host part of this configuration writes:
    its Kinesis stream, its Region, its original (``target.clone_of``), the clone it derives
    from ``target.host`` (``teardown_cmd._clone_name``, none when it is the original) and its DSQL
    cluster (a record of this version names it). Another record would have the script delete
    another deployment's tagged clone, or its streams in another Region (finding F2), or look for
    the CDC stream on another DSQL cluster and leave the earlier one's (the review of V1-V7, F2:
    a configuration installed again before the AWS part). ``dfr`` alone says the same first.

    A configuration changed since the host part (another Kinesis stream too) is set back as it
    was: ``dfr teardown`` refuses it the same way, so "take the host part down first" alone was a
    loop of refusals. ``config_path``: the file whose host part the refusal names
    (``teardown_cmd.own_command``: never ``dfr teardown`` for a rehearsal's; None: the service's)."""
    from .teardown_cmd import _clone_name, own_command

    clone = _clone_name(cfg)
    if clone is not None and clone == cfg.target.clone_of:
        clone = None                    # target.host names the original: the host part records no clone
    if record.kinesis_stream_arn != cfg.source.kinesis_stream_arn:
        raise ReplicatorError("the teardown record is of another configuration",
                              why=f"it names the Kinesis stream {record.kinesis_stream_arn}; this configuration "
                                  f"the Kinesis stream {cfg.source.kinesis_stream_arn}",
                              action="if you changed the configuration since the host part, set it back as it "
                                     "was and print the AWS part again; else take the host part of this "
                                     "configuration down first, on the host",
                              commands=(own_command(config_path, "teardown"),), exit_code=ExitCode.CONFIG_ERROR)
    for what, given, own in (("Region", record.region, cfg.source.effective_region),
                             ("original", record.original, cfg.target.clone_of),
                             ("clone", record.clone, clone),
                             ("DSQL cluster", record.dsql_cluster or cfg.source.cluster_id, cfg.source.cluster_id),
                             # A database dfr did not make (NC-43): the record's must be the configured one.
                             ("database", record.existing, cfg.target.existing)):
        if given != own:
            # The same Kinesis stream: the configuration changed since the host part (such as
            # target.clone_of set after its preview said the clone stays without it), or the record
            # is not this deployment's. No command to match it: that could match a forged one.
            raise ReplicatorError("the teardown record does not match the configuration",
                                  why=f"the record names {_named(what, given)}; the configuration now "
                                      f"{_named(what, own)}",
                                  action="if you changed the configuration since the host part, set it back as "
                                         "it was and print the AWS part again; else the record is not this "
                                         "deployment's: move it away as root, then take the host part down again",
                                  commands=(own_command(config_path, "teardown"),),
                                  exit_code=ExitCode.CONFIG_ERROR)


def _canary_left(record: "TeardownRecord") -> bool:
    """The host part did not drop the DSQL canary: its record says DSQL did not answer, or a
    statement failed (F2)."""
    return record.canary in ("unchecked", "failed")


def _canary_first(record: "TeardownRecord") -> list[str]:
    """A canary the host part did not drop: the host checks it again while it still has its
    policies (R2-1), so only while they are there. A run after they were deleted (one that stopped
    short, or policies removed by hand) sent the operator to a host part that can no longer reach
    DSQL, whose record stays as it is, and this script reads the record (the review of 2026-12-08,
    R2-1-SECOND-AWS-RUN). With the host's role not recorded, its policies are there as far as this
    script knows (it cannot read them, and leaves them to a run with REPLICATOR_ROLE set)."""
    why = "DSQL did not answer" if record.canary == "unchecked" else "a statement failed"
    return ['if [[ -n $HOST_POLICIES || $REPLICATOR_ROLE == "<"* ]]; then',
            f'  say "" "" "first, [host]: the host part did not drop the DSQL canary ({why}); check it'
            ' again before this deletes the host\'s policies (it drops only what is left), then run this'
            ' again:"', f"  {_cmd(dfr('teardown'))}; echo; BLANK=1", "fi"]


def _canary_need(cfg: "ReplicatorConfig") -> list[str]:
    """``canary_left``: the canary may be left, for the DSQL admin role, once the host's policies
    are gone, deleted by this run or not there before it (R2-1-SECOND-AWS-RUN). Its first
    statement says whether another replicator on the DSQL cluster still writes it (up to 5 share
    one, with the same source.canary_schema): the host part's drop keeps such a one
    (``admin_meta._watch_canary``), and so must the DSQL admin role, or that replicator's canary
    writer fails, and its lag and RPO evidence with it (the review of 2026-12-08,
    R2-1-SHARED-CANARY-DROP). Read twice, as far apart as that watch. Each statement within 76
    columns, its name on a line of its own past them (``admin_meta.sql_lines``: a canary_schema of
    63 characters made a line of 91, V6c of 2026-12-08)."""
    from .admin_meta import WATCH_MARGIN_SECONDS, sql_lines
    from .output import format_duration

    schema = cfg.source.canary_schema
    table = f"{schema}._dfr_canary"
    window = format_duration(cfg.evidence.canary_interval_seconds + WATCH_MARGIN_SECONDS)
    lines = [line for statement in (f"SELECT written_at FROM {table}", f"DROP TABLE {table}", f"DROP SCHEMA {schema}")
             for line in sql_lines(statement)]
    # The lines in one double-quoted word, a newline ($'\n') between each.
    statements = "\"$'\\n'\"".join(lines)
    return [f'canary_left() {{ need "the DSQL canary {table} may be left: the host part did not drop it, and'
            f' the host\'s policies are gone" "as admin in DSQL, run the first statement twice, {window} apart:'
            ' if written_at changed, another replicator on this cluster writes it, so keep it; else run the'
            f' others, each on its own (the last only if nothing else is in {schema}):" "{statements}"; }}']


def _named(what: str, value: Optional[str]) -> str:
    return f"the {what} {value}" if value else f"no {what}"


def _own_plan(cfg: "ReplicatorConfig", record: "TeardownRecord", *, on: str) -> list[str]:
    """The plan's reads of what the preparation made, all named after the Kinesis stream: the CDC
    streams into it, the Kinesis stream, the setup stack, the CDC role (and an earlier version's
    shared one), the host's policies. Not for a record that keeps what the service shares
    (``kept_shared``): those are the service's.

    The CDC streams into the Kinesis stream and the Kinesis stream itself are read with their
    creation times, from the same list and describe calls (no other permission): one made after
    this host part goes into ``NEWER`` (``later``), which stops every delete (the benchmark review
    of 2026-12-09, rank 1 B). The preparation makes the Kinesis stream first, so a later one that
    made anything new made a new Kinesis stream; the role, the stack and the policies carry no
    date the script reads, and need none."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    return [
        'STREAMS=""; KEPT=""',
        f"if get LISTED dsql list-streams {on} \\",
        "    --query 'streams[].[streamIdentifier,status,creationTime]' --output text; then",
        "  while read -r S STATUS CREATED; do",
        '    if ! given "$S" || [[ $STATUS == DELETED ]]; then continue; fi',
        f'    get INTO dsql get-stream {on} --stream-identifier "$S" \\',
        "      --query targetDefinition.kinesis.streamArn --output text || continue",
        "    # The recorded one by its id only when DSQL names no Kinesis stream for it.",
        '    if [[ $INTO == "$KINESIS_ARN" ]] || { ! given "$INTO" && [[ $S == "$CDC_STREAM" ]]; }; then',
        '      STREAMS="$STREAMS $S"; later "the CDC stream $S" "$CREATED"',
        '    elif [[ $S == "$CDC_STREAM" ]]; then',
        '      KEPT="${KEPT:+$KEPT, }CDC stream $S (another Kinesis stream\'s)"',
        "    fi",
        '  done <<< "$LISTED"',
        "fi",
        'if [[ -n $STREAMS ]]; then row "DSQL CDC stream" "${STREAMS# }"; else gone "the CDC stream"; fi',
        'KINESIS_FOUND=""',
        f'if get KINESIS_CREATED kinesis describe-stream-summary --stream-name {n.stream} --region "$REGION" \\',
        "    --query StreamDescriptionSummary.StreamCreationTimestamp --output text; then",
        f'  KINESIS_FOUND=yes; row "Kinesis stream" "{n.stream}"; later "the Kinesis stream {n.stream}"'
        ' "$KINESIS_CREATED"',
        f'else gone "the Kinesis stream {n.stream}"; fi',
        'STACKS=""',
        f"for STACK in {names.cfn_stack} {LEGACY.cfn_stack}; do",
        '  if get OUT cloudformation describe-stacks --stack-name "$STACK" --region "$REGION" \\',
        "      --query \"Stacks[0].Outputs[?OutputKey=='KinesisStreamArn'].OutputValue | [0]\" --output text; then",
        '    if [[ $OUT == "$KINESIS_ARN" ]]; then STACKS="$STACKS $STACK"; row "CloudFormation" "$STACK and what it'
        ' made";',
        '    else KEPT="${KEPT:+$KEPT, }$STACK (CloudFormation, another stream\'s)"; fi',
        # A short name one word with its kind in not there: (the stack's, the CDC role's, the parameter
        # group's; the review of re-test batch 2, UX-4): never the kind at a line's end and the name
        # alone below it. Not the Kinesis stream's (up to 128) nor the security group's (79).
        f'  elif [[ $STACK == {names.cfn_stack} ]]; then gone "the {_glued("CloudFormation stack ")}$STACK"; fi',
        "done",
        f'ROLE_NEW=""; if exists iam get-role --role-name {names.cdc_role}; then',
        f'  ROLE_NEW=yes; row "CDC role" "{names.cdc_role} and its policy"; else gone'
        f' "the {_glued(f"CDC role {names.cdc_role}")}"; fi',
        'ROLE_OLD=""; OLD_POLICIES=""',
        f"if exists iam get-role --role-name {LEGACY.cdc_role}; then",
        "  ROLE_OLD=yes",
        f"  if exists iam get-role-policy --role-name {LEGACY.cdc_role} --policy-name {names.cdc_policy}; then",
        f"    OLD_POLICIES={names.cdc_policy}",
        "  fi",
        f"  if get RES iam get-role-policy --role-name {LEGACY.cdc_role} --policy-name {LEGACY.cdc_policy} \\",
        "      --query 'PolicyDocument.Statement[0].Resource' --output text && \\",
        '      [[ $RES == "$KINESIS_ARN" ]]; then',
        f'    OLD_POLICIES="${{OLD_POLICIES:+$OLD_POLICIES }}{LEGACY.cdc_policy}"',
        "  fi",
        '  if [[ ${DELETE_LEGACY_ROLE-} == yes ]]; then',
        f'    row "shared role" "{LEGACY.cdc_role} and its policies (DELETE_LEGACY_ROLE=yes)"',
        '  elif [[ -n $OLD_POLICIES ]]; then',
        f'    row "CDC policies" "$OLD_POLICIES of the shared role{_CITE_GLUE}{LEGACY.cdc_role} (the role stays)"',
        "  fi",
        "fi",
        'HOST_POLICIES=""',
        'if [[ $REPLICATOR_ROLE == "<"* ]]; then',
        '  row "host policies" "left to you: the host\'s role was not recorded (REPLICATOR_ROLE=<role> on the run'
        ' line)"',
        "else",
        f"  for P in {names.host_policy} {names.target_policy}; do",
        '    if exists iam get-role-policy --role-name "$REPLICATOR_ROLE" --policy-name "$P"; then',
        '      HOST_POLICIES="${HOST_POLICIES:+$HOST_POLICIES }$P"',
        "    fi",
        "  done",
        "  # The legacy name is shared by every deployment on the role: only when it names this stream.",
        f'  if get DOC iam get-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {LEGACY.host_policy} \\',
        "      --query PolicyDocument --output json; then",
        '    if [[ $DOC == *"\\"$KINESIS_ARN\\""* ]]; then',
        f'      HOST_POLICIES="${{HOST_POLICIES:+$HOST_POLICIES }}{LEGACY.host_policy}"',
        f'    else KEPT="${{KEPT:+$KEPT, }}{LEGACY.host_policy} (the host\'s, another stream\'s)"; fi',
        "  fi",
        '  if [[ -n $HOST_POLICIES ]]; then row "host policies" "of $REPLICATOR_ROLE: $HOST_POLICIES"',
        '  else gone "the host\'s policies"; fi',
        "fi",
    ]


def _clone_plan(cfg: "ReplicatorConfig", group: str, kind: str, *, mysql: bool, group_kind: str) -> list[str]:
    """The plan's reads of the clone (with its tag and its creation time) and its security group,
    and, for MySQL, the parameter groups (``mysql`` False with ``kept_shared``: named after the
    stream, the service's).

    The clone is read whenever the record names one, deleted or kept: whether it is there
    (``STAYING``, what the last line leaves to you; a teardown before the clone has none), and,
    made after this host part, into ``NEWER`` (``later``; the benchmark review of 2026-12-09,
    rank 1 B), a rolled-back record's too: a clone under that name made later is another
    preparation's, and so may the undated resources be. Its tag only when it is to be deleted."""
    tag_read, tag_query = _read_tag(cfg)
    return [
        # The clone with its tag (F2): one without it, or with another original's, stays (CLONE_WHY).
        'CLONE_FOUND=""; CLONE_WHY=""; STAYING=""',
        'if [[ -n $CLONE ]]; then',
        f"  if ! {tag_read}",
        f"      {tag_query}; then",
        '    gone "the clone $CLONE"',
        "  else",
        f'    STAYING=$CLONE; {_TAG_AND_TIME}; later "the clone $CLONE" "$CLONE_CREATED"',
        '    if [[ $DELETE_CLONE != yes ]]; then :',
        '    elif [[ -n $ORIGINAL ]] && given "$FALLBACK_OF" && [[ $FALLBACK_OF == "$ORIGINAL" ]]; then',
        '      CLONE_FOUND=yes; row "clone" "$CLONE, with a final snapshot (deletion protection off first)"',
        "    else",
        '      if [[ -z $ORIGINAL ]]; then CLONE_WHY="the record names no original"',
        f'      else CLONE_WHY="it is not tagged {FALLBACK_TAG}=$ORIGINAL"; fi',
        "      DELETE_CLONE=no",
        "    fi",
        "  fi",
        "fi",
        'GROUP_IDS=""',
        'if [[ -n $CLONE ]]; then',
        f'  WHAT="the security group {group}" get GROUP_IDS ec2 describe-security-groups --region "$REGION" \\',
        f'    --filters "Name=group-name,Values={group}" \\',
        "    --query 'SecurityGroups[].GroupId' --output text || GROUP_IDS=\"\"",
        f'  if given "$GROUP_IDS"; then row "security group" "{group}, once no database uses it"',
        f'  else GROUP_IDS=""; gone "the security group {group}"; fi',
        "fi",
        # The parameter groups: MySQL's only (GROUPS_FOUND is a MySQL target's).
        *(_parameter_group_lines(cfg, group_kind, legacy=True) if mysql else []),
    ]


def _parameter_group_lines(cfg: "ReplicatorConfig", group_kind: str, *, legacy: bool) -> list[str]:
    """The plan's read of the MySQL parameter groups into ``GROUPS_FOUND``: ``dfr-<h8>``, and an
    earlier version's shared one (``legacy``, the clone's). A database dfr did not make reads only
    ``dfr-<h8>``, which an earlier clone-mode preparation of this configuration may have made: its
    own groups are never read (D11)."""
    names = setup_names.names(cfg)
    if not legacy:
        return ['GROUPS_FOUND=""',
                f'if exists rds describe-{group_kind}s --{group_kind}-name {names.parameter_group} --region "$REGION"; then',
                f'  GROUPS_FOUND={names.parameter_group}; row "parameter group" "{names.parameter_group}, once no'
                ' database uses it"',
                f'else gone "the {_glued(f"parameter group {names.parameter_group}")}"; fi']
    return ['GROUPS_FOUND=""',
            f"for G in {names.parameter_group} {LEGACY.parameter_group}; do",
            f'  if [[ $G == {LEGACY.parameter_group} && -n $GROUPS_FOUND ]]; then continue; fi',
            f'  if exists rds describe-{group_kind}s --{group_kind}-name "$G" --region "$REGION"; then',
            '    GROUPS_FOUND="${GROUPS_FOUND:+$GROUPS_FOUND }$G"',
            f'  elif [[ $G == {names.parameter_group} ]]; then gone "the {_glued("parameter group ")}$G"; fi',
            "done",
            'if [[ -n $GROUPS_FOUND ]]; then row "parameter group" "$GROUPS_FOUND, once no database uses it"; fi']


# The recorded rule's facts, as the access script reads them (setup_access._recorded_lines).
_RULE_QUERY = ("SecurityGroupRules[0].[GroupId,ReferencedGroupInfo.GroupId,IsEgress,IpProtocol,FromPort,ToPort,"
               "CidrIpv4,CidrIpv6,PrefixListId,Tags[?Key=='dfr:ingress-of'].Value|[0],"
               "Tags[?Key=='dfr:target'].Value|[0]]")
# A rule id AWS does not know: not there (a revoke already done counts as done).
RULE_NOT_FOUND = "InvalidSecurityGroupRuleId.NotFound)"


def _ingress_lines(record: "TeardownRecord", h8: str) -> list[str]:
    """The plan's read of the one ingress rule dfr added on a database it did not make (NC-42,
    NC-46). The recorded rule, by its id, goes into ``RULE_FOUND`` only when it is bound: on its
    group, from its source, ingress, tcp on its port alone, no CIDR or prefix list, and both
    tags (``dfr:ingress-of=<h8>``, ``dfr:target=<id>``); otherwise it is kept, a need. Any other
    rule tagged ``dfr:ingress-of=<h8>``, and a rule on the recorded group with dfr's description
    and no tags, are kept too, never revoked: each a ``!`` step (``kept_rule``), counted as kept,
    and the verdict's ``then:`` names them for the database's owner (F-UX-23: a rule kept is an
    outcome, not a stop). Only ``RULE_FOUND`` is revoked, by its id, after the question."""
    existing = record.existing
    return [
        'RULE_FOUND=""; SEEN=""; RULES_LEFT=""',
        'kept_rule() { step ! "$2"; KEPT_COUNT=$((KEPT_COUNT + 1)); RULES_LEFT+="${RULES_LEFT:+, }$1"; }',
        "if [[ -n $ACCESS_RULE ]]; then",
        '  SEEN=yes; WHAT="the recorded rule $ACCESS_RULE"',
        '  if ! get RULE_FACTS ec2 describe-security-group-rules --region "$REGION" \\',
        f"      --security-group-rule-ids \"$ACCESS_RULE\" --query \"{_RULE_QUERY}\" --output text"
        ' || [[ $RULE_FACTS == None ]]; then',
        '    gone "the ingress rule $ACCESS_RULE"',
        "  elif [[ $RULE_FACTS == \"$(printf '%s\\t' \"$ACCESS_GROUP\" \"$ACCESS_SOURCE\" False tcp \"$ACCESS_PORT\""
        ' "$ACCESS_PORT" None None None "$TAG")$DATABASE" ]]; then',
        "    RULE_FOUND=yes",
        "  else",
        '    kept_rule "$ACCESS_RULE" "rule $ACCESS_RULE on $ACCESS_GROUP is not the rule the access script'
        ' recorded: kept"',
        "  fi",
        "fi",
        'WHAT="the rules tagged dfr:ingress-of=$TAG"',
        'if get TAGGED ec2 describe-security-group-rules --region "$REGION" \\',
        '    --filters "Name=tag:dfr:ingress-of,Values=$TAG" \\',
        "    --query 'SecurityGroupRules[].[SecurityGroupRuleId,GroupId]' --output text; then",
        "  while read -r R G; do",
        '    if given "$R" && [[ $R != "$ACCESS_RULE" ]]; then',
        '      SEEN=yes; kept_rule "$R" "rule $R on $G is tagged by dfr but is not the rule the access script'
        ' recorded: kept"',
        "    fi",
        '  done <<< "$TAGGED"',
        "fi",
        "if [[ -n $ACCESS_GROUP ]]; then",
        '  WHAT="the rules of $ACCESS_GROUP"',
        '  if get BARE ec2 describe-security-group-rules --region "$REGION" \\',
        '      --filters "Name=group-id,Values=$ACCESS_GROUP" \\',
        f"      --query \"SecurityGroupRules[?Description=='dsql-fallback-replicator {h8}' && !Tags]"
        '.SecurityGroupRuleId" --output text; then',
        "    for R in $BARE; do",
        '      if given "$R"; then kept_rule "$R" "rule $R on $ACCESS_GROUP has dfr\'s description but no tags:'
        ' kept"; fi',
        "    done",
        "  fi",
        "fi",
        f'[[ -n $SEEN ]] || step · "no ingress rule dfr added on {existing}\'s security groups"',
    ]


def _revoke_lines() -> list[str]:
    """After the question: the bound rule (``RULE_FOUND``) revoked by its id, and no other; one
    AWS no longer knows counts as done (``RULE_NOT_FOUND``, a run again); another error stops
    the script as ``remove``'s do."""
    return [
        'REVOKED=""',
        "if [[ -n $RULE_FOUND ]]; then",
        '  WHERE="at the ingress rule $ACCESS_RULE"',
        '  if ERR=$(aws ec2 revoke-security-group-ingress --group-id "$ACCESS_GROUP" \\',
        '      --security-group-rule-ids "$ACCESS_RULE" --region "$REGION" 2>&1 >/dev/null); then',
        # Counted apart from the deletes: a rule revoked is the access taken back (F-UX-23).
        '    step ✓ "the ingress rule $ACCESS_RULE on $ACCESS_GROUP revoked"; REVOKED=", the access revoked"',
        f'  elif [[ $ERR == *"({RULE_NOT_FOUND}"* ]]; then',
        '    step · "the ingress rule $ACCESS_RULE: not there"; ABSENT=$((ABSENT + 1))',
        '  else failed "the ingress rule $ACCESS_RULE was not revoked:" "$ERR"; fi',
        "fi",
    ]


def _own_deletes(cfg: "ReplicatorConfig", *, on: str, left: bool) -> list[str]:
    """The deletes of what ``_own_plan`` read, in order, each waited for: the CDC streams, the
    setup stacks, the Kinesis stream, the CDC role (an earlier version's shared one only with
    ``DELETE_LEGACY_ROLE=yes``), the host's policies; then the canary left (``left``) for the
    DSQL admin role. The Kinesis stream without ``--enforce-consumer-deletion``: dfr registers no
    consumer on it, so one that is there is someone else's, and the delete stops at it, as AWS
    refuses it (the benchmark review of 2026-12-09, rank 1, C)."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    return [
        "for S in $STREAMS; do",
        f'  remove "the CDC stream $S" dsql delete-stream {on} --stream-identifier "$S" \\',
        f'    -- dsql wait stream-not-exists {on} --stream-identifier "$S"',
        "done",
        "for STACK in $STACKS; do",
        '  remove "the CloudFormation stack $STACK" cloudformation delete-stack --stack-name "$STACK" \\',
        '    --region "$REGION" \\',
        '    -- cloudformation wait stack-delete-complete --stack-name "$STACK" --region "$REGION"',
        "done",
        'if [[ -n $KINESIS_FOUND ]]; then',
        f'  remove "the Kinesis stream {n.stream}" kinesis delete-stream --stream-name {n.stream} \\',
        f'    --region "$REGION" -- kinesis wait stream-not-exists --stream-name {n.stream} --region "$REGION"',
        "fi",
        # WHOSE names the role in each policy's step, and in the verdict if one fails (re-test Q-08):
        # first, so deleted is glued to the policy's name, never "<role> deleted" on a line of its own.
        "# role_policies ROLE WHOSE: delete each inline policy of ROLE (it is this deployment's, or"
        " DELETE_LEGACY_ROLE=yes).",
        "role_policies() {",
        '  local policy; WHERE="at the role $1"',
        "  get POLICIES iam list-role-policies --role-name \"$1\" --query 'PolicyNames' --output text || return 0",
        '  for policy in $POLICIES; do',
        '    if given "$policy"; then',
        '      remove "the $2 policy $policy" iam delete-role-policy --role-name "$1" --policy-name "$policy"',
        "    fi",
        "  done",
        "}",
        'if [[ -n $ROLE_NEW ]]; then',
        f"  role_policies {names.cdc_role} \"CDC role's\"",
        f'  remove "the CDC role {names.cdc_role}" iam delete-role --role-name {names.cdc_role}',
        "fi",
        'if [[ -n $ROLE_OLD && ${DELETE_LEGACY_ROLE-} == yes ]]; then',
        f"  role_policies {LEGACY.cdc_role} \"shared role's\"",
        f'  remove "the shared role {LEGACY.cdc_role}" iam delete-role --role-name {LEGACY.cdc_role}',
        'elif [[ -n $ROLE_OLD ]]; then',
        "  for P in $OLD_POLICIES; do",
        f'    remove "the shared role\'s policy $P" iam delete-role-policy --role-name {LEGACY.cdc_role} \\',
        '      --policy-name "$P"',
        "  done",
        "fi",
        'if [[ $REPLICATOR_ROLE == "<"* ]]; then',
        '  need "the host\'s policies are not deleted: the host\'s role was not recorded; set'
        ' REPLICATOR_ROLE=<role> before ./dfr-run, then run it again (it skips what is gone)"',
        "fi",
        "for P in $HOST_POLICIES; do",
        '  remove "the host\'s policy $P" iam delete-role-policy --role-name "$REPLICATOR_ROLE" \\',
        '    --policy-name "$P"',
        "done",
        # Gone now, deleted above or not there before (a run again): unless the role is not recorded.
        *(['if [[ $REPLICATOR_ROLE != "<"* ]]; then canary_left; fi'] if left else []),
    ]


def render_teardown(cfg: "ReplicatorConfig", config_label: str, *, record: Optional["TeardownRecord"],
                    now: Optional[datetime] = None) -> str:
    """The AWS part of the teardown, from the host part's record (D38). Without a record it is
    refused: the host part comes first (exit 2), and ``dfr-fetch`` shows why; so is a record of
    another configuration (``_of_this_configuration``). The script is printed only on the host,
    from its own record, so its re-run lines name this configuration's script
    (``setup_cmd._host_config_path``), as the host part's own command does (``teardown_cmd._then``),
    whether or not IMDS gave the host part an instance id.

    The CDC streams it deletes are the ones into the Kinesis stream, and the recorded one only
    when DSQL names no Kinesis stream for it: one into another Kinesis stream is another
    deployment's on the same DSQL cluster (a rehearsal's and production's), kept and said so.

    A record of a teardown before the clone (D38) names the clone the configuration plans, which is
    not there: the plan says so, and the last line leaves no clone to you. What the preparation
    made goes as after a clone (the parameter group ``dfr-<h8>`` of a MySQL target included); the
    clone's security group is not there either.

    The plan and the last line name what stays the same way, ``stays (not touched):``: "left to
    you: ... the original" read as an order to delete it (ADM-25). The last line names all of it,
    the DSQL cluster (re-test Q-02), the host and ~/dfr-setup too, and the guide's part that says
    what to do with each (F25). A clone kept with its deletion protection on gets the command
    that turns it off, for the day it is deleted (ADM-07: the clone script's screen no longer
    prints it); only one tagged as the original's fallback, and never after a rollback, when the
    clone is the database the application uses (the review of K5). On RDS the clone is the
    restored instance, as the clone script names it. ``now``: the print time.

    A record that keeps what the service shares (``kept_shared``: another file, a rehearsal's, on
    the service's Kinesis stream, whose AWS names are all the service's too) has the script read
    and delete only the clone (when the record says so, tagged) and its security group, as the
    runbook's rehearsal step 7 does by hand: no CDC stream, Kinesis stream, setup stack, CDC role,
    host policy or parameter group is read or deleted, and the plan lists them under ``kept:``
    (the benchmark review of 2026-12-09, rank 1, A). The Kinesis stream goes without
    ``--enforce-consumer-deletion``: dfr registers no consumer, so a stream with one is someone
    else's, and the delete stops there (C).

    It keeps what is newer than its record (B): ``DONE_AT``, the host part's end in UTC (a fixed
    value, in dfr-run's view), against the creation times the plan's reads already give (the
    Kinesis stream, the CDC streams into it, the clone; ``older``, ``later``). A stale copy (shell
    history, ``./dfr-run teardown --local``) run after a later preparation under the same names
    (STYLE rule 11) would delete that deployment: everything the preparation makes is named after
    the Kinesis stream, and the role, the stack, the policies and the groups carry no date it
    reads. So one dated resource made after the host part, or whose time cannot be read, stops
    every delete before the question (``TEARDOWN=yes`` too): the dated ones listed under
    ``! kept:`` with their creation times, the verdict ``teardown not done: another preparation
    uses these names; …``, exit 1, and no run line, since running it again refuses again. The
    clone is checked again right before its first change (``_clone_lines``). A host clock that
    runs ahead of AWS's could miss what was made in that window; one behind keeps more than
    needed."""
    from .teardown_cmd import _service_path, own_command, shared_text

    # Refused before anything is printed (F1), and before a refusal names this file's command.
    _plain_path(config_label)
    if record is None:
        raise ReplicatorError("the host part of the teardown is not done", action="take the host part down first, "
                              "on the host", commands=(own_command(config_label, "teardown"),),
                              exit_code=ExitCode.CONFIG_ERROR)
    _of_this_configuration(cfg, record, config_path=config_label)
    n = Names(cfg)
    # A database dfr did not make (target.existing, NC-46): nothing of it is read or changed but the
    # one ingress rule the access script recorded; no clone variable carries a name.
    existing = record.existing
    path = _host_config_path(config_label, True)  # printed only on the host, from its own record
    group = setup_names.security_group("$CLONE")
    clone = record.clone if record.clone and record.clone != record.original else None
    kind = _clone_kind(cfg)
    shared = record.kept_shared
    # With the service's: its host's policies stay, so the host part can drop the canary any day.
    left = _canary_left(record) and not shared
    mysql = cfg.target.engine == "aurora-mysql"
    rds = cfg.target.platform == "rds"
    group_kind = "db-parameter-group" if rds else "db-cluster-parameter-group"
    on = '--cluster-identifier "$DSQL_CLUSTER" --region "$REGION"'
    done = record.host_done_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    # The first line's record time with who, one word to the wrap (V2-03 of the visual style v2:
    # "by" never ends a line with the name alone below it; 0 bytes), when it fits on a line; else
    # the date with its time only (a name of up to 64 characters).
    by = _in_quotes(record.by)
    when = (_glued(f"{done} by {by}") if len(f"{done} by {record.by}") <= 76 else f"{_glued(done)} by {by}")
    # The DSQL cluster, the application's database, stays too (re-test Q-02); without its id, which
    # the first line and DSQL_CLUSTER= give: no line more on the plan or the verdict.
    stays = ["the DSQL cluster", f"the host {record.instance_id}" if record.instance_id else "the host"]
    plural = "DBInstances" if kind == "instance" else "DBClusters"
    unprotect = aws("rds", f"modify-db-{kind}", f"--db-{kind}-identifier", "@CLONE@", "--no-deletion-protection",
                    "--apply-immediately", region="@REGION@")
    if cfg.observability.sns_topic_arn:
        stays.append("the SNS topic")
    # The plan's "stays (not touched):" names ~/dfr-setup as the last line does (V6a of 2026-12-08).
    stays.append("~/dfr-setup")
    # The host part writes final reports and the canary's state only after a clone (teardown_cmd's
    # _no_clone_done records neither): a record without either is of a teardown before the clone,
    # whose AWS part takes the preparation down (V6b of 2026-12-08).
    cloned = bool(record.final_reports) or record.canary is not None
    legacy_again = run_command("teardown", path, env=["DELETE_LEGACY_ROLE=yes"])
    confirmed = run_command("teardown", path, env=["TEARDOWN=yes"])
    header = [
        "#!/usr/bin/env bash",
        f"# dsql-fallback-replicator {__version__}: the AWS part of the teardown for {config_label}",
        f"# Printed by dfr setup teardown on {_printed_at(now)}, from the host part's record ({done}).",
        *(["# Run it in the admin shell (getting started, Taking the fallback down). It never touches the original."]
          if existing is None else
          ["# Run it in the admin shell (getting started, Taking the fallback down).",
           f"# It never deletes, stops or changes {existing}: it revokes only the",
           "# ingress rule the access script recorded."]),
        *([f"# It deletes only the clone and its security group: {_service_path()} uses the rest.",
           "# It asks first in a terminal; TEARDOWN=yes without one. VERBOSE=yes shows each aws call.",
           "# Safe to run again: it skips what is gone."] if shared else
          ["# It asks first in a terminal; TEARDOWN=yes without one. DELETE_LEGACY_ROLE=yes also deletes the",
           "# shared role dfr-dsql-cdc. VERBOSE=yes shows each aws call. Safe to run again: it skips what is gone."]),
        "# Without its last line (dfr-end) the script was cut short, and runs nothing.",
    ]
    body = [
        *_variable("REGION", record.region),
        *_variable("DSQL_CLUSTER", n.cluster),
        *([] if shared else
          [*_variable("CDC_STREAM", record.cdc_stream_id or "", "empty: the host recorded none; it finds the CDC"
                      " streams into KINESIS_ARN"),
           *_variable("REPLICATOR_ROLE", record.role or ROLE_NAME_PLACEHOLDER, "the replicator host's instance role"),
           _fixed("KINESIS_ARN", record.kinesis_stream_arn)]),
        _fixed("CLONE", clone or ""),
        _fixed("ORIGINAL", record.original or ""),
        ("# yes only without a rollback, with an original, when delete was typed" if existing is None else
         "# no clone: a database dfr did not make is never deleted"),
        _fixed("DELETE_CLONE", "yes" if record.delete_clone and not record.rolled_back and clone and record.original
               else "no"),
        # A value of the record, in dfr-run's view; DONE_EPOCH, the same second, is past it (rank 1 B).
        "# the host part's end, UTC: what was made after it is another preparation's",
        _fixed("DONE_AT", f"{record.host_done_at.astimezone(timezone.utc):%Y-%m-%dT%H:%M:%S}"),
        *([] if existing is None or shared else
          ["# the database, and the one ingress rule the access script recorded (revoked by its id only)",
           _fixed("DATABASE", existing), _fixed("ACCESS_RULE", record.access_rule or ""),
           _fixed("ACCESS_GROUP", record.access_group or ""), _fixed("ACCESS_SOURCE", record.access_source or ""),
           _fixed("ACCESS_PORT", str(record.access_port or "")), _fixed("TAG", setup_names.names(cfg).h8)]),
        *_helper_lines(ask=True, int_trap=False),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("teardown not done", "teardown", path, "it skips what is gone"),
        *(_get_lines() if existing is None else _get_lines((*NOT_FOUND, RULE_NOT_FOUND))),
        *_teardown_helpers(),
        'WHERE="before any delete"',
        *(['if [[ -n $CLONE && $CLONE == "$ORIGINAL" ]]; then',
           '  say "" "" "CLONE is the original: nothing was deleted" >&2; exit 1',
           "fi"] if existing is None else
          # Fixed for a database dfr did not make: one changed by hand stops before any call.
          ['if [[ -n $CLONE$ORIGINAL || $DELETE_CLONE != no ]]; then',
           f'  say "" "" "{existing} is no clone: CLONE, ORIGINAL and DELETE_CLONE stay as printed; nothing was'
           ' deleted" >&2; exit 1',
           # What get names when AWS fails is the script's own, never one the person's shell
           # exported (F-11 of batch F's review: "could not ask AWS about <theirs>").
           "fi", 'WHAT=""']),
        # Before the first AWS call: the AWS CLI v2 prints Kinesis's and DSQL's times in the local
        # zone, and older reads UTC only (rank 1 B).
        f'export TZ=UTC; DONE_EPOCH={int(record.host_done_at.timestamp())}; NEWER=""; UNDATED=""',
        *_later_lines(),
        "",
        _first_line((f"the fallback of $DSQL_CLUSTER into {_in_quotes(clone or existing or 'the target')} ($REGION)"
                     if cloned
                     else "the preparation for $DSQL_CLUSTER in $REGION (no clone was made)")
                    + f"; host part done {when}"),
        # Its sections apart (R-B): the first line, the plan, the question with what its answer does,
        # the verdict. BLANK=1 after each blank line a wait can follow: a Ctrl-C there gets
        # no second one (setup_cmd's end; the review of 2026-12-08, L1).
        "echo; BLANK=1",
        "#    The plan: what is there, read only.",
        *([f'KEPT="{_in_quotes(shared_text(mysql))}"'] if shared else _own_plan(cfg, record, on=on)),
        *(_clone_plan(cfg, group, kind, mysql=mysql and not shared, group_kind=group_kind) if existing is None else
          [*(_parameter_group_lines(cfg, group_kind, legacy=False) if mysql and not shared else []),
           *(['RULE_FOUND=""; step · "the ingress rule stays: the service\'s configuration reads the same stream"']
             if shared else _ingress_lines(record, setup_names.names(cfg).h8))]),
        # Something made after this host part: a later preparation under the same names (rule 11)
        # whose undated resources may be these too. Nothing is deleted, nor asked, TEARDOWN=yes
        # or not; no run line, since running it again refuses again (rank 1 B, D1 and D7).
        # A time it cannot read (UNDATED) is kept the same way, said as found, not as proven (batch
        # C's review, C-UX-5). REASON and USES say which; SAID is the verdict before it is painted.
        'if [[ -n $NEWER ]]; then',
        "  VERDICT=1; REASON=\"made after this host part, so another preparation's\"; USES=uses",
        "  [[ -z $UNDATED ]] || { REASON=\"not known to be older than this host part, so maybe another preparation's\";"
        " USES=\"may use\"; }",
        '  { step ! "kept: $NEWER: $REASON"',
        '    echo; SAID=$(say "" "" "teardown not done: another preparation $USES these names; this script, from the'
        f' host part\'s record {_glued(f"({done})")}, deletes nothing (getting started, Taking the fallback down)")',
        '    echo "${SAID/not done/${ESC:+${ESC}1;31m}not done${ESC:+${ESC}m}}"; } >&2',
        "  exit 1",
        "fi",
        # A clone kept is left to you only when it is there (_clone_plan; a teardown before the clone:
        # none).
        *(['if [[ $DELETE_CLONE == yes ]]; then OWN=""; else OWN="${STAYING:+the clone $STAYING}"; fi',
           'if [[ -n $ORIGINAL ]]; then OWN="${OWN:+$OWN, }the original $ORIGINAL"; fi'] if existing is None else
          [f'OWN="{_in_quotes(f"the database {existing} and its data")}"']),
        f'ALSO="{_in_quotes(", ".join(stays))}"; STAYS="${{OWN:+$OWN, }}$ALSO"',
        *(['if [[ -n $CLONE_WHY ]]; then STAYS="${STAYS/the clone $CLONE/the clone $CLONE ($CLONE_WHY)}"; fi']
          if existing is None else []),
        *(_canary_need(cfg) if left else []),
        "",
        # A database dfr did not make: the rule is no row, and a need found in the plan is said.
        *(['if [[ -z $PLAN ]]; then', "  VERDICT=1",
           '  if [[ -n $CLONE_WHY ]]; then step · "the clone $CLONE is kept: $CLONE_WHY"; fi'] if existing is None
          else ['if [[ -z $PLAN$RULE_FOUND ]]; then', "  VERDICT=1"]),
        # The last line names what stays after it too, and the guide's part that says what to do
        # with each (getting started, Taking the fallback down, step 3).
        # What is not there as a step, the plan's words: the verdict's parenthesis held a list (the
        # review of K5).
        *(['  if [[ -n $NAMES ]]; then step · "not there: $NAMES"; fi', '  step · "kept: $KEPT"'] if shared else
          ['  step · "not there: $NAMES"']),
        # A plan with nothing in it has no host's policies (their row is in it while the role is not
        # recorded): the canary is the DSQL admin role's, the one item (R2-1-SECOND-AWS-RUN).
        *(['  canary_left; echo; echo "teardown stopped short; 1 item needs you:"; printf \'%s\' "$NEEDS"; exit 1']
          if left and existing is None else
          [*(['  canary_left'] if left else []),
           '  if [[ $NEED_COUNT != 0 ]]; then echo; echo "teardown stopped short; $NEED_COUNT left to you:";'
           " printf '%s' \"$NEEDS\"; exit 1; fi"] if existing is not None else
          ['  echo; say "" "" "teardown done: nothing of this deployment is left to delete; stays (not touched): $STAYS'
           ' (getting started, Taking the fallback down)"',
           "  exit 0"]),
        *(['  echo; say "" "" "teardown done: nothing of this deployment is left to delete; stays (not touched): $STAYS'
           ' (getting started, Taking the fallback down)"',
           "  exit 0"] if existing is not None else []),
        "fi",
        *(['echo "would delete:"', "printf '%s' \"$PLAN\""] if existing is None else
          ['if [[ -n $PLAN ]]; then echo "would delete:"; printf \'%s\' "$PLAN"; fi',
           *([] if shared else
             ['if [[ -n $RULE_FOUND ]]; then say "" "  " "would revoke: ingress rule $ACCESS_RULE on $ACCESS_GROUP (tcp'
              ' $ACCESS_PORT from $ACCESS_SOURCE)"; fi'])]),
        'if [[ -n $NAMES ]]; then say "" "  " "not there: $NAMES"; fi',
        'if [[ -n $KEPT ]]; then say "" "  " "kept: $KEPT"; fi',
        # A heading with its list on its line, continued at 2 as not there: and kept: (V2-05).
        'say "" "  " "stays (not touched): $STAYS"; echo; BLANK=1',
        *(_canary_first(record) if left else []),
        'if [[ ${TEARDOWN-} != yes ]]; then',
        # Without a terminal: the plan only, exit 2 as dfr-run's and the host's previews (the
        # benchmark review of 2026-12-09, rank 10: SSM showed 0 as Success; VERDICT=1 keeps end quiet).
        "  if [[ ! -t 0 ]]; then",
        "    VERDICT=1",
        '    say "" "" "nothing was deleted: without a terminal it asks nothing; to delete them:"',
        f"    {_blk(confirmed)}",
        "    exit 2",
        "  fi",
        # The word to type bold on a terminal, the question plain (V2-13): the one destructive
        # question of the admin shell. Painted where it is printed: a filter on dfr-run's screen
        # copy would show a line without its newline only after Enter (V2-18).
        '  if ! ask_word teardown "Type ${ESC:+${ESC}1m}teardown${ESC:+${ESC}m} to delete them"; then',
        '    VERDICT=1; echo "nothing changed: teardown was not typed"; exit 0',
        "  fi",
        "fi",
        "",
        "#    In order, each waited for: what the host read from first.",
        *([] if shared else _own_deletes(cfg, on=on, left=left)),
        'LEFT="stays (not touched):"',
        *([*_clone_lines(cfg),
           "for G in $GROUP_IDS; do",
           '  if given "$G"; then',
           f'    remove "the security group {group} ($G)" ec2 delete-security-group --group-id "$G" \\',
           '      --region "$REGION"',
           "  fi",
           "done"] if existing is None else [] if shared else _revoke_lines()),
        *([f'for G in $GROUPS_FOUND; do remove "the parameter group $G" rds delete-{group_kind} \\',
           f'  --{group_kind}-name "$G" --region "$REGION"; done'] if mysql and not shared else []),
        # A step that is no remove says where it is, as remove does (the verdict's "stopped at").
        *([] if shared else
          [f'WHERE="at the shared role {LEGACY.cdc_role}"',
           'if [[ -n $ROLE_OLD && ${DELETE_LEGACY_ROLE-} != yes ]] && \\',
           f'    exists iam get-role --role-name {LEGACY.cdc_role}; then',
           f'  step · "the shared role {LEGACY.cdc_role} stays: other deployments may use it; to delete it too:"',
           f"  {_blk(legacy_again)}",
           "fi"]),
        # A clone of ours that stays protected: the command for the day it is deleted (ADM-07). Never
        # after a rollback, when it is the database the application uses, nor for one not tagged as
        # the original's fallback: its tag is read with its protection (the review of K5).
        *(['if [[ $DELETE_CLONE != yes && -n $STAYING && -z $CLONE_WHY && -n $ORIGINAL ]]; then',
           '  WHERE="at the clone $CLONE"',
           f'  if get P rds describe-db-{kind}s --db-{kind}-identifier "$CLONE" --region "$REGION" --output text \\',
           f"      --query \"{plural}[0].[DeletionProtection,TagList[?Key=='{FALLBACK_TAG}'].Value | [0]]\" &&",
           "      [[ $P == True$'\\t'\"$ORIGINAL\" ]]; then",
           '    OWN="${OWN/the clone $CLONE/the clone $CLONE (deletion protection on)}"',
           '    step · "the clone $CLONE stays, with its deletion protection on; to delete it one day, turn that'
           ' off first:"',
           f"    {_blk(unprotect)}",
           "  fi",
           "fi"] if not record.rolled_back and existing is None else []),
        "",
        "VERDICT=1; echo",
        'if [[ $NEED_COUNT != 0 ]]; then',
        '  if [[ $NEED_COUNT == 1 ]]; then echo "teardown stopped short; 1 item needs you:"',
        '  else echo "teardown stopped short; $NEED_COUNT items need you:"; fi',
        "  printf '%s' \"$NEEDS\"",
        "  exit 1",
        "fi",
        'if [[ $KEPT_COUNT != 0 ]]; then KEPT_TEXT=", $KEPT_COUNT kept (above)"; else KEPT_TEXT=""; fi',
        *(['say "" "" "teardown done: $DELETED deleted, $ABSENT not there$KEPT_TEXT; $LEFT ${OWN:+$OWN, }$ALSO'
           ' (getting started, Taking the fallback down)"'] if existing is None else
          ['say "" "" "teardown done: $DELETED deleted, $ABSENT not there${REVOKED:-}$KEPT_TEXT; $LEFT'
           ' ${OWN:+$OWN, }$ALSO (getting started, Taking the fallback down)"',
           # The rules kept are the database's owner's to look at, no command (never one dfr did
           # not record): an outcome, exit 0 (F-UX-23).
           *([] if shared else
             ['[[ -z $RULES_LEFT ]] || say "" "" "then: [$DATABASE\'s owner] revoke each rule kept above that'
              ' nothing uses ($RULES_LEFT): dfr revokes only the rule it recorded"'])]),
    ]
    if rds:
        # The clone script's noun for it (ADM-08, ADM-13): RDS restores, it does not clone (the
        # review of K5).
        body = [line.replace("the clone $", "the restored instance $").replace('row "clone"', 'row "instance"')
                for line in body]
    return _fits(_wrapped(header, body), "teardown", _long_values(cfg, path, record.role))
