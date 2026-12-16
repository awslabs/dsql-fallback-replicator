# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``setup``: the preparation commands, filled from the configuration (requirement 2-4-4).

Four forms, all printed and never executed (creating resources is a non-goal, 1.2); the names
of what they create come from the deployment (``setup_names``, D12):

- ``cli`` (``dfr setup``): the admin shell's preparation script. It first writes dfr-fetch and
  dfr-run in ~/dfr-setup, which get and run every later script (D25). Then the Kinesis stream
  (10 MiB records, the retention, encryption), the CDC role (the existing CDC stream's, else the
  deployment's own, with a trust and a policy of this deployment), the CDC stream, the host's
  base policy (15-2) and, for MySQL, the target's parameter group with the original's settings.
- ``clone``: the AWS CLI script of the cut over day. The fallback target (a copy-on-write clone,
  on RDS a point-in-time restore) with deletion protection, the original writer's settings, tags
  of its own and a admin user secret of its own; the host's target policy (that secret, or
  rds-db:connect on the new target); a security group of its own only when the host cannot reach
  it; and the host's configuration through Session Manager, as one ``dfr config set --by
  setup-clone`` (the endpoint, the secret, ``baseline.cutover_at``).
- ``cloudformation``: the preparation's stream, CDC role and base policy as a template.
  The CDC stream stays out of it on purpose (``AWS::DSQL::Stream`` replaces the stream on any
  change): its ``create-stream`` command is in the template's outputs, to run once. The target
  policy stays the clone script's.
- ``sql``: database roles and grants for DSQL (as ``admin``) and for the target (15-4).

Values the configuration does not hold (the replicator's IAM role name, the target schemas)
are placeholders, marked ``<...>``. In the template they are parameters whose
``AllowedPattern`` refuses a placeholder, so no ``<...>`` reaches a resource there.
"""

from __future__ import annotations

import base64
import gzip
import json
import os
import re
import shlex
import string
import textwrap
import zlib
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Optional, Sequence

from .. import __version__, timeinput
from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import (BINARY, FETCH_ALIASES, FETCH_FORMS, PACKED, PLAIN_WORD, SCRIPT_END, Command, asks, dfr,
                        fetch_command, file_command, plain_path, run_command)
from ..runnable import HOST_CONFIG as SERVICE_CONFIG
from ..runnable import _words as split_words
from ..target.dialect import META_SCHEMA
from . import setup_names
from .output import count
from .setup_names import LEGACY, SetupNames
from .surface import TOOLS_VERSION

CDC_ROLE = "dfr-dsql-cdc"
PARAMETER_GROUP = "dfr-fallback-target"         # MySQL: the fallback target's own parameter group
REPLICATOR_ROLE = "<replicator-instance-role>"
SCHEMA = "<schema>"
FALLBACK_TAG = setup_names.FALLBACK_TAG                # on the clone, with the original's name: the teardown checks it
_ARN = re.compile(r"^arn:(?P<partition>[^:]+):kinesis:(?P<region>[^:]+):(?P<account>\d{12}):stream/(?P<name>.+)$")


class Names:
    def __init__(self, cfg: ReplicatorConfig) -> None:
        match = _ARN.match(cfg.source.kinesis_stream_arn)
        assert match is not None            # validated by the configuration model
        self.partition = match["partition"]
        self.region = match["region"]
        self.account = match["account"]
        self.stream = match["name"]
        self.stream_arn = cfg.source.kinesis_stream_arn
        self.cluster = cfg.source.cluster_id
        self.cluster_arn = f"arn:{self.partition}:dsql:{self.region}:{self.account}:cluster/{self.cluster}"
        self.cdc_role_arn = f"arn:{self.partition}:iam::{self.account}:role/{CDC_ROLE}"
        overrides = sorted({v.split(".", 1)[0] for v in cfg.mapping.table_overrides.values()})
        self.target_schemas = overrides or [SCHEMA]


def cdc_trust_policy(n: Names) -> dict[str, Any]:
    return {"Version": "2012-10-17", "Statement": [{
        "Sid": "DSQLAccess", "Effect": "Allow", "Principal": {"Service": "dsql.amazonaws.com"},
        "Action": "sts:AssumeRole",
        "Condition": {"StringEquals": {"aws:SourceAccount": n.account},
                      "ArnLike": {"aws:SourceArn": f"{n.cluster_arn}/stream/*"}}}]}


def cdc_permissions_policy(n: Names) -> dict[str, Any]:
    return {"Version": "2012-10-17", "Statement": [
        {"Sid": "KinesisAccess", "Effect": "Allow", "Action": ["kinesis:PutRecord", "kinesis:PutRecords"],
         "Resource": n.stream_arn},
        {"Sid": "KMSAccess", "Effect": "Allow", "Action": ["kms:GenerateDataKey"],
         "Resource": f"arn:{n.partition}:kms:*:*:key/*",
         "Condition": {"StringEquals": {"kms:ViaService": f"kinesis.{n.region}.amazonaws.com",
                                        "kms:EncryptionContext:aws:kinesis:arn": n.stream_arn,
                                        "aws:ResourceAccount": "${aws:PrincipalAccount}"}}}]}


def replicator_policy(cfg: ReplicatorConfig, n: Names) -> dict[str, Any]:
    """The replicator host's base policy (``dsql-fallback-replicator-<h8>``, D12): the least it needs
    to read the CDC records and to report (requirement 15-2). The target's secrets and, with IAM
    database authentication, rds-db:connect are in the target policy (``target_policy``), which the
    clone script writes once the target exists. Its only CloudWatch action is PutMetricData (D48)."""
    statements: list[dict[str, Any]] = [
        {"Sid": "ReadCdcRecords", "Effect": "Allow",
         "Action": ["kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:ListStreamConsumers",
                    "kinesis:GetShardIterator", "kinesis:GetRecords"], "Resource": n.stream_arn},
        # ListStreams: init finds the CDC stream by its Kinesis stream when the file leaves the id out.
        {"Sid": "CdcStreamStatus", "Effect": "Allow", "Action": ["dsql:GetStream", "dsql:ListStreams"],
         "Resource": [n.cluster_arn, f"{n.cluster_arn}/stream/*"]},
        # The admin role connects with an admin token: DbConnect alone is refused.
        {"Sid": "DsqlConnect", "Effect": "Allow",
         "Action": ["dsql:DbConnectAdmin" if cfg.source.database_role == "admin" else "dsql:DbConnect"],
         "Resource": n.cluster_arn},
        {"Sid": "Metrics", "Effect": "Allow", "Action": ["cloudwatch:PutMetricData"], "Resource": "*",
         "Condition": {"StringEquals": {"cloudwatch:namespace": cfg.observability.cloudwatch_namespace}}},
    ]
    if cfg.observability.sns_topic_arn:
        statements.append({"Sid": "Notifications", "Effect": "Allow", "Action": ["sns:Publish"],
                           "Resource": cfg.observability.sns_topic_arn})
    return {"Version": "2012-10-17", "Statement": statements}


def target_iam_statement(cfg: ReplicatorConfig, n: Names, resource_id: str | dict[str, str]) -> dict[str, Any]:
    """rds-db:connect for the target's IAM-authenticated users on the fallback target whose
    resource id is ``resource_id``: text, or a CloudFormation ``Ref`` (then each ARN is an
    ``Fn::Join``, not an ``Fn::Sub``, which would read a ``${`` in a user name)."""
    users = sorted({c.username or "<user>" for c in (cfg.target.credentials, cfg.target.admin_credentials)
                    if c is not None and c.iam_auth})
    prefix = f"arn:{n.partition}:rds-db:{n.region}:{n.account}:dbuser:"
    resources: list[Any] = [f"{prefix}{resource_id}/{user}" if isinstance(resource_id, str)
                            else {"Fn::Join": ["", [prefix, resource_id, f"/{user}"]]} for user in users]
    return {"Sid": "TargetIamAuth", "Effect": "Allow", "Action": ["rds-db:connect"], "Resource": resources}


def _resource_id(cfg: ReplicatorConfig) -> str:
    """The placeholder for the fallback target's resource id in rds-db:connect: the cluster's for
    Aurora and Multi-AZ DB clusters, the instance's for an RDS instance."""
    return "<DbiResourceId>" if _rds_instance(cfg) else "<DbClusterResourceId>"


def _rds_instance(cfg: ReplicatorConfig) -> bool:
    return cfg.target.platform == "rds" and ".cluster-" not in cfg.target.host


def _fallback_name(cfg: ReplicatorConfig) -> str:
    """The fallback target's identifier, from ``target.host`` (the clone's or restored instance's
    endpoint), or a placeholder."""
    host = cfg.target.host
    if cfg.target.platform == "rds":
        return host.split(".", 1)[0] if host.endswith(".rds.amazonaws.com") else "<fallback-instance>"
    return host.split(".", 1)[0] if ".cluster-" in host else "<fallback-cluster>"


def _describe_resource_id(cfg: ReplicatorConfig, target: str, region: str) -> tuple[str, str]:
    """The command that prints the fallback target's resource id, in two lines."""
    if _rds_instance(cfg):
        return (f'aws rds describe-db-instances --db-instance-identifier "{target}" \\',
                f'  --query "DBInstances[0].DbiResourceId" --output text --region {region}')
    return (f'aws rds describe-db-clusters --db-cluster-identifier "{target}" \\',
            f'  --query "DBClusters[0].DbClusterResourceId" --output text --region {region}')


def _iam_auth(cfg: ReplicatorConfig) -> bool:
    return any(c is not None and c.iam_auth for c in (cfg.target.credentials, cfg.target.admin_credentials))


def _rds_mysql(cfg: ReplicatorConfig) -> bool:
    return cfg.target.platform == "rds" and cfg.target.engine == "aurora-mysql"


def _json(document: dict[str, Any]) -> str:
    return json.dumps(document, indent=2)


# --------------------------------------------------------------------------- shared bash


def _wrapped(header: list[str], body: list[str]) -> str:
    """A script the admin shell gets from the host: the header, then the body as one function
    that the last line calls (runnable.SCRIPT_END). A script cut short defines nothing and runs
    nothing, and the run line refuses a script without that last line. What ``say``, ``step`` and
    ``need`` print keeps each guide citation whole (``_glue_citations``)."""
    return "\n".join([*header, "set -euo pipefail", "main() {", *map(_glue_citations, body), "}", SCRIPT_END]) + "\n"


# Session Manager passes on the first 24,000 characters of a command's output (its agent cuts the
# text by byte index, so each ✓ or ◌ of a plain script counts 3 and each · 2). The admin shell
# asks every script packed (runnable.PACKED, ``packed``): ASCII, so a character is a byte there,
# and a cut does not unpack. ``_fits`` refuses a script whose packed text would pass this.
SSM_LIMIT = 24_000
# The most a plain script may be when it crosses Session Manager to a client that asks it unpacked
# (the tools and the blocks before tools 5): SSM_LIMIT less the margin the budgets always kept
# (P3 of the packed transport's review). A longer one is refused on stderr (commands._emit), never
# sent to be cut.
SSM_SAFE = 23_400


def packed(script: str) -> str:
    """The script as ``--packed`` prints it: gzip -9 (mtime 0, no name) then base64 in lines of 76
    characters, each ending in a newline (MIME base64: GNU's, a Mac's and BusyBox's decoders skip
    the newlines). ASCII, so a character is a byte on the wire. Nothing else: no header, since the
    gzip magic and its CRC-32 identify and verify it. The same text for the same script on one
    platform (zlib writes the OS byte: a Mac's and Linux's differ by that byte, never in length)."""
    return base64.encodebytes(gzip.compress(script.encode(), compresslevel=9, mtime=0)).decode("ascii")


def _fits(script: str, form: str, values: Sequence[tuple[str, Optional[str]]]) -> str:
    """``script``, or, when its packed text (``packed``, what crosses Session Manager) is longer
    than Session Manager passes on (SSM_LIMIT), the error that says so before anything is fetched,
    with the values (what, value; printable ASCII) that take the most room packed: what deflate
    cannot shrink, ranked by a value's own compressed size, not its length (a long repeated path
    packs to almost nothing): the configuration's names to shorten (the review of K5). Not
    SSM_SAFE: that would leave no way to get the script; a cut near 24,000 still does not unpack."""
    length = len(packed(script))
    if length <= SSM_LIMIT:
        return script
    heaviest = sorted(((len(zlib.compress(value.encode(), 9)), len(value), what)
                       for what, value in values if value), reverse=True)[:3]
    raise ReplicatorError(
        f"the {form} script would be {length:,} bytes packed, more than the {SSM_LIMIT:,} that"
        " Session Manager passes on",
        why="its values that take the most room packed: "
            + ", ".join(f"{what} ({count(size, 'character')})" for _, size, what in heaviest),
        action="shorten one of them in the configuration, then print the script again",
        exit_code=ExitCode.CONFIG_ERROR)


def _long_values(cfg: ReplicatorConfig, path: str, role: Optional[str]) -> list[tuple[str, Optional[str]]]:
    """The values a script holds that the configuration or the host chose, each with its name."""
    return [("the configuration's path", path), ("the Kinesis stream's name", Names(cfg).stream),
            ("the host's instance role", role), ("the target's name", _fallback_name(cfg)),
            ("the original's name", cfg.target.clone_of)]


def _printed_at(now: Optional[datetime] = None) -> str:
    """When a script was printed, for its header: ``2026-12-07 01:39 UTC``, a moment a person reads
    (STYLE rule 4; the 2026-12-07 output review, X10), not ISO; the same length as ISO's."""
    return f"{(now or datetime.now(timezone.utc)).astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC"


# AWS's own answer "it is not there", by service (the error code in "An error occurred (CODE)"):
# anything else is not an answer. A code ending in an open parenthesis takes its Fault form too.
NOT_FOUND = ("DBClusterNotFoundFault)", "DBInstanceNotFound", "DBClusterParameterGroupNotFound",
             "DBParameterGroupNotFound", "ResourceNotFoundException)", "NoSuchEntity)", "InvalidGroup.NotFound)")
# Each script's exists() takes the answers of the services it asks, and no other (bytes: SSM_LIMIT).
# Either RDS parameter group's code, DBClusterParameterGroupNotFound or DBParameterGroupNotFound,
# in one pattern: (DB, then anything, then ParameterGroupNotFound.
_RDS_GROUPS = ('DB"*"ParameterGroupNotFound',)
PREPARE_NOT_FOUND = ("ResourceNotFoundException)", "NoSuchEntity)", *_RDS_GROUPS)
CLONE_NOT_FOUND = ("DBClusterNotFoundFault)", "DBInstanceNotFound", *_RDS_GROUPS)
STREAM_NOT_FOUND = ("ResourceNotFoundException)", "NoSuchEntity)")
NOT_FOUND_CODES = ("DBClusterNotFoundFault", "DBInstanceNotFound", "DBInstanceNotFoundFault",
                   "DBClusterParameterGroupNotFound", "DBClusterParameterGroupNotFoundFault",
                   "DBParameterGroupNotFound", "DBParameterGroupNotFoundFault", "ResourceNotFoundException",
                   "NoSuchEntity", "InvalidGroup.NotFound")


# AWS's answers that the admin shell's own credentials are expired, invalid or missing: the verdict
# then says to renew them first (STYLE rule 9; the 2026-12-07 output review, ADM-04, NS8, E18). A
# grep -E pattern over what the last aws call wrote on stderr, short as it is in every script:
# ExpiredToken(Exception), "Token has expired", InvalidClientTokenId, UnrecognizedClientException,
# "Unable to locate credentials".
RENEW = "xpiredToken|has expired|ClientTokenId|nrecognizedClient|locate cred"
# AWS's answer to a call signed by a clock more than 5 minutes off ("Signature expired: ... is now
# earlier than ...", "Signature not yet current: ... is still later than ..."): the verdict and
# dfr-fetch then say to set the shell's clock right, with the time it reads (the benchmark review
# of 2026-12-09, rank 12 (3): exactly this pattern). A grep -E pattern, as RENEW.
CLOCK = "ignature (expired|not yet)"
# A guide citation stays whole in a wrapped line (STYLE: never break inside "(getting started,
# <title>)" or "(runbook, <title>)", F16): its spaces are printed as this mark in the bash, which
# wrap turns back into spaces once the line is made (as output.glued does for the CLI). The code
# keeps the citation as it reads, so test_docs finds it; _wrapped glues it in what say, step and
# need print. A control character (the unit separator), which no value of a script holds
# (_in_quotes and _comment refuse them) and no answer of AWS does: a ^ was one, and an AWS
# error's pattern (^[a-z]+$) lost it (the review of K5).
_CITE_GLUE = "\x1f"
_CITATION = re.compile(r"\((?:getting started|runbook), [^()\"]*\)")
_SAID = re.compile(r"(?:^|[\s;(&|])(?:say|step|need)\s")


def _glue_citations(line: str) -> str:
    """``line`` with each guide citation's spaces made ``_CITE_GLUE`` when it is a ``say``,
    ``step`` or ``need`` line (an ``echo`` prints it as it is)."""
    if not _SAID.search(line):
        return line
    return _CITATION.sub(lambda found: found.group(0).replace(" ", _CITE_GLUE), line)


def _glued(text: str) -> str:
    """``text`` as one word to the scripts' wrap, which prints its ``_CITE_GLUE`` as spaces: a
    parenthesis such as end's "(it continues from there)", or a date with its time and who
    (V2-03 of the visual style v2: never one word alone on a last line). One byte for each
    space, so it costs nothing (SSM_LIMIT)."""
    return text.replace(" ", _CITE_GLUE)


def _helper_lines(*, ask: bool = True, not_found: Sequence[str] = NOT_FOUND, rds: bool = True,
                  int_trap: bool = True) -> list[str]:
    """The bash helpers of every admin script (``ask=False``: without ``ask_word``, for a script
    that asks nothing, such as the clone's, which has the tightest size budget). ``not_found``:
    the answers ``exists`` takes for "not there", of the services the script asks; ``rds=False``:
    a script that waits on no RDS resource, whose states that never come are left out of
    ``wait_until`` (the 76-column rule's and the verdicts' bytes, SSM_LIMIT); ``int_trap=False``:
    without the Ctrl-C trap, for a script that sets its own before anything runs (the teardown's).

    - ``aws``: the AWS CLI, each call shown as it runs with ``VERBOSE=yes`` (on fd 3, the script's
      stderr, so never inside a value that ``$(...)`` reads). Its outputs go to /dev/null or into
      variables: one line per step (D34). What a call writes on stderr is kept in dfr-aws.err
      too, so that the verdict can tell expired credentials (``RENEW``).
    - ``exists``: a failed lookup used to read as "absent" (an expired token, AccessDenied). It
      names what it asked about (its fourth word, the name after ``--…-name`` or
      ``--…-identifier``), with AWS's answer folded under it once (the 2026-12-07 output review,
      ADM-04, F13).
    - ``wait_until``: a wait that ran out went on as if it was done. From two minutes on it prints
      a progress line every two minutes, with the state's tabs as commas (H16); only the first
      says it is safe to stop (ADM-01: none at the start, where the live line and the ✓ line say
      enough, and the advice once). WANTED is a pattern (``available*active``). A wait that runs
      out says nothing failed, and the verdict says to run it again to go on waiting (ADM-05).
    - ``say``, ``step`` and ``cmd``: what a script prints is at most 76 columns a line (H15): prose
      wrapped at spaces, a word longer than a line alone on its own; one line per step; a command at
      indent 4, wrapped with a backslash past 76 columns (R5). A guide citation is one word to the
      wrap (``_CITE_GLUE``), and so is the duration a ✓ line ends in.
    - ``ask_word``: a question only in a terminal, on stderr, because dfr-run pipes stdout to tee (D35).
    - ``live``: with a terminal on fd 4 (dfr-run's own stderr: it pipes the script's 1 and 2 to
      tee) or on stderr (bash run by hand), ``wait_until`` keeps one line there that changes every
      second (the state, the time waited); ``say`` takes it away first, and the next one waits a
      second, so that tee has written the line said. A ``✓`` 10 s or more after the step before it
      (a ``·`` is no step) says how long (``dur``, ``output.format_duration``'s spelling: ``4s``,
      ``2m``, ``14m 20s``, ``1h 5m``). The log gets only the steps: the 2026-12-07 hands-on test
      asked to see a wait go on, not a line every two minutes.
    - ``end``: the EXIT trap's verdict of a run that stopped (STYLE rule 9; ADM-06, ADM-23, X6,
      NS8): what to do, with the exact command to run it again (``./dfr-run <name>``, a
      rehearsal's own name), then one verdict line that names where it stopped (``WHERE``, which
      each step sets) and no more: the next: above it says that a run continues from there, and
      the ✓ legend ("each ✓ step above is done") is gone (V2-12 of the visual style v2). The
      note in parentheses, "(it continues from there)" or the script's own (``_trap``), is one
      word to the wrap (``_CITE_GLUE``): it never leaves "from there):" alone on a line (V2-03).
      ``NEXT`` replaces "fix the error above" (a wait
      that ran out, a stop); expired credentials say to renew them first, and a clock AWS refused
      (``CLOCK``) to set it right, with the time it reads; ``AGAIN`` names another
      script to run first (the preparation, NS10); ``KEEP`` goes on the run line before
      ``./dfr-run`` (the value to give: a placeholder ``guard`` refused, the pinned cutover_at);
      ``OTHER_WAY`` is another way on, printed after the run line (the stale pin's); ``VERDICT``
      keeps it quiet once the script said its own. Each of these, ``STOPPED`` and ``LIVE`` is
      emptied in the helpers' first lines, never read from the person's environment (the review
      of batch E: an exported ``AGAIN`` or ``KEEP`` rewrote the run line). The advice is said
      once: ``exists`` and ``get`` no longer say it. No ``More:`` line (X6, R9): the verdict is
      the last line (X7), and the AWS answer is already printed whole under the ``✗``.
    - Ctrl-C (CRIT-02): the live line (and the ``^C`` on it) goes, then the same verdict, saying
      it stopped (Ctrl-C) and where; dfr-run's tee and sed ignore the signal, so the verdict
      reaches the screen and the log. dfr-aws.err is made after the traps (``_trap``), and ``end``
      reads it with ``grep -s``, so that a stop before it is there says nothing more.
    - Sections (R-B): one blank line apart, never two: the first line, the steps, ``next:`` with
      its run line, the verdict. ``end`` opens both of its parts with a blank, but not the first
      after a Ctrl-C right after a section's blank line (``BLANK=1``, which the script sets with that
      ``echo``; ``say`` and ``step`` clear it). ``ask_word`` ends its question's line, and what
      the answer does follows it directly, on the screen as in the log (re-test Q-04): an
      answer's Enter, which the terminal echoes and the log does not get, is taken back first
      (cursor up a line), and an end of input (Ctrl-D) gets the same newline. A Ctrl-C at the
      question (``BLANK=q``) keeps the question and its ``^C``: the teardown's trap ends that
      line instead of clearing it (the review of 2026-12-08, L2).
    - Colors (R-C): with ``DFR_COLOR`` (dfr-run sets it for a run on a terminal without
      NO_COLOR; the script clears it on a dumb terminal, TERM=dumb, since tools 4's dfr-run set it
      there too), ``step`` colors its mark only, after the wrap (widths are of the plain text):
      ``✓`` green, ``✗`` red, ``!`` yellow, ``·`` dim; ``live`` makes its ``◌`` dim; ``say``
      paints a leading ``next:`` or ``then:`` bold cyan (1;36), after the wrap too, so every
      label a script says has it (V2-10, V2-18 of the visual style v2), and the ``[host]`` tag
      right after it or after a ``→`` bold blue (1;34), as the host's ``labelled`` (the packed
      transport's extra 7; ``first, [host]:`` is no label and stays plain); ``end`` paints the
      verdict's fail words bold red (1;31, extra 3); ``cmd`` makes a command bold after its
      indent and ``mark`` a copy marker dim (extras 6 and 5). Each is
      painted where its line is printed, never by a filter on dfr-run's screen copy. Without it
      (a pipe, NO_COLOR, ``bash dfr-X.sh`` by hand) no escape is printed, and dfr-run takes them
      out of NAME.log."""
    codes = [f'*"({code}"*' for code in not_found]
    arms = ["|".join(codes[i:i + 4]) for i in range(0, len(codes), 4)]
    bad = ["FAILED*|failed*|incompatible-*|restore-error*|inaccessible-encryption-credentials*|storage-full*|\\",
           "insufficient-capacity*|deleting*|deleted*|DELETING*|DELETED*)"] if rds else ["FAILED*|DELETING*|DELETED*)"]
    return [
        "exec 3>&2",
        # BLANK: the last line said is a section's blank line (1; say and step clear it), or (q)
        # the cursor is after a question (ask_word): what a Ctrl-C's verdict starts with (end, R-B).
        # STEP_START: when the step before began (step's duration).
        'DFR_TTY=1; [ -t 4 ] || { [ -t 2 ] && exec 4>&2; } || DFR_TTY=; STEP_START=$SECONDS BLANK=',
        # What end and live read, which the script sets only where it needs one, emptied before
        # anything reads them: one exported in the person's shell (dfr-run passes it on) never
        # changes a verdict or the run line it gives (AGAIN='teardown --yes' made a failed clone's
        # run line skip the teardown's typed word; VERDICT=1 hid the verdict; the review of batch E).
        # '' but for the last: an empty one followed by another is SC1007.
        "NEXT='' KEEP=() AGAIN='' OTHER_WAY='' VERDICT='' STOPPED='' LIVE=",
        # A dumb terminal (TERM=dumb) moves no cursor: no live line (\r\e[K) and no cursor up at
        # ask_word (\e[A), as the host's cursor_ok (STYLE rule 15; the packed transport's extra 1).
        # It gets no color either, whoever passed DFR_COLOR: tools 4's dfr-run never checks TERM
        # (the review of the packed transport, F1). '' since an empty first one is SC1007.
        "[[ ${TERM-} != dumb ]] || DFR_TTY='' DFR_COLOR=",
        # ESC: an escape's start when dfr-run's screen is a terminal (DFR_COLOR, which it sets for
        # each run: empty without one, or with NO_COLOR); dfr-run takes the escapes out of the log
        # (R-C). WHERE: where a run stopped, which each step sets (end's verdict).
        "ESC=${DFR_COLOR:+$'\\e['}; WHERE=\"before anything was created\"",
        # live TEXT: "  ◌ TEXT", cut to 76 columns before the ◌ is made dim. live "" takes it away
        # only while one shows (LIVE): fd 4 is the terminal itself, the script's lines come later
        # through tee and cat, so an erase with no line up could cut into a line still on its way
        # (say calls live "" before every line; the flake of 2026-12-11).
        'live() { [[ -z $DFR_TTY || -z $1$LIVE ]] ||',
        '  { LIVE=$1; printf \'\\r\\e[K%s\' "${1:+  ${ESC:+${ESC}2m}◌${ESC:+${ESC}m} ${1:0:72}}" >&4; }; }',
        # format_duration's two largest units: 4s, 2m, 14m 20s, 1h 5m, 3d 2h.
        'dur() { local parts=() left=$1 unit size; for unit in 86400d 3600h 60m 1s; do size=${unit%?};'
        ' ((left < size)) ||',
        '  { parts+=("$((left / size))${unit: -1}"); left=$((left % size)); }; done;'
        ' echo "${parts[0]:-0s}${parts[1]:+ ${parts[1]}}"; }',
        "aws() {",
        '  [[ ${VERBOSE-} != yes ]] || printf \'+ aws %s\\n\' "$*" >&3',
        # AWS's answer as it is kept, folded to the screen's 76 columns as every line (R5).
        "  command aws \"$@\" 2>dfr-aws.err || { local code=$?; say \"\" \"\" \"$(tr '\\n' ' ' <dfr-aws.err)\" >&2;"
        " return $code; }",
        "}",
        # wrap FIRST PAD MORE WORD...: more, what a line that goes on ends in; filled, a word is on
        # the line. A word goes on the next line when the line, a space, it and more pass 76.
        'wrap() { local line=$1 pad=$2 more=$3 word filled=; shift 3',
        '  for word; do if [[ $filled ]] && ((${#line} + ${#word} + ${#more} > 75)); then',
        f"    printf '%s%s\\n' \"${{line//{_CITE_GLUE}/ }}\" \"$more\"; line=$pad; filled=; fi"
        '; line+="${filled:+ }$word"; filled=1; done',
        f"  printf '%s\\n' \"${{line//{_CITE_GLUE}/ }}\"; }}",
        # Painted once the text is wrapped (V2-18: widths are of the plain text), as the host's
        # labelled: a leading next: or then: bold cyan, and [host] right after it or after a "→ "
        # FIRST bold blue (the packed transport's extra 7), the label (or the →) apart from the text.
        # An item's "then: " FIRST (need's step after a command that asks) is painted as next: is.
        'say() { local words=() text label=; BLANK=; live ""; read -r -a words <<<"$3"; text=$(wrap "$1" "$2" ""'
        ' ${words[@]+"${words[@]}"})',
        '  [[ -z $ESC ]] || { case $text in next:*|then:*) label="${ESC}1;36m${text:0:5}${ESC}m" text=${text:5};;',
        '  *) [[ $1 != *"→ " && $1 != *"then: " ]] || label=${1% } text=${text#"${1% }"}'
        ' label=${label/then:/${ESC}1;36mthen:${ESC}m};; esac',
        '  [[ $text != " [host]"* ]] || text=" ${ESC}1;34m[host]${ESC}m${text:7}"; }; echo "$label$text"; }',
        # The mark is colored once the line is wrapped (R-C): ✓ green, ✗ red, ! yellow, · dim.
        'step() { local took=$((SECONDS - STEP_START)) text=$2 color=2; BLANK=; [[ $1 == · ]] || STEP_START=$SECONDS',
        f'  [[ $1 != ✓ ]] || ((took < 10)) || text+=" ($(dur $took | tr \' \' \'{_CITE_GLUE}\'))"',
        '  text=$(say "  $1 " "    " "$text"); case $1 in ✓)color=32;;✗)color=31;;!)color=33;;esac',
        '  echo "${text/"$1"/${ESC:+$ESC${color}m}$1${ESC:+${ESC}m}}"; }',
        # cmd WORD...: a command as a person copies it, wrapped; each line bold after its indent
        # with DFR_COLOR, as the host's (output.copy_block; the packed transport's extra 6).
        'cmd() { local line; wrap "    " "      " " \\\\" "$@" | while IFS= read -r line; do',
        '  echo "${line%%[! ]*}${ESC:+${ESC}1m}${line#"${line%%[! ]*}"}${ESC:+${ESC}m}"; done; }',
        # mark [N]: a copy marker (R-A, output.copy_marker's text) at indent 2, its dashes to column
        # 76, dim with DFR_COLOR: before a block of N lines, or (no N) after it.
        'mark() { local text="-- to here "; [[ -z ${1-} ]] || text="-- copy from here: $1 lines "',
        "  while ((${#text} < 74)); do text+=-; done; printf '  %s\\n' \"${ESC:+${ESC}2m}$text${ESC:+${ESC}m}\"; }",
        # blk LINES: the commands a person copies under one label (cmd's lines) as one block, between
        # copy markers from 2 lines on (R-A; the packed transport's extra 5), its lines as they are.
        "blk() { local count=${1//[!$'\\n']/}; count=$((${#count} + 1)); ((count < 2)) || mark $count; printf '%s\\n'"
        " \"$1\"; ((count < 2)) || mark; }",
        # A placeholder (<...>) the run line did not fill in: the verdict says which, and its run line
        # has it in front, quoted, to fill in: pasted as it is, it is refused again, no redirection
        # (the review of K5). KEEP is an array: a quote in a plain variable is ShellCheck's SC2089.
        'guard() { local name; for name; do [[ ${!name} != "<"* ]] ||',
        "  { NEXT=\"fill in $name on the run line, then run it again\" KEEP=(\"$name='${!name}'\"); exit 1; }; done; }",
        *([] if not ask else [
            # Then its line ends, the same on the screen and in the log, and what the answer does
            # follows directly (STYLE rules 4 and 16, re-test Q-04): an answer's Enter, which the
            # terminal echoes and the log does not get, is taken back first (cursor up) on the
            # terminal of fd 4; an end of input (Ctrl-D) echoes none. On a dumb terminal (no cursor
            # up) the screen keeps the echo's line: one blank line the log has not.
            "# ask_word WORD QUESTION: true only when WORD was typed in a terminal.",
            "ask_word() {",
            "  local answer",
            "  [ -t 0 ] || return 1",
            "  printf '%s: ' \"$2\" >&2; BLANK=q",
            "  if read -r answer; then [[ -z $DFR_TTY ]] || printf '\\e[A' >&4; else answer=\"\"; fi",
            "  echo >&2; STEP_START=$SECONDS BLANK=",
            '  [ "$answer" = "$1" ]',
            "}"]),
        # exists AWS-ARGS: 1 only when AWS says it is not there; failed WHAT ERROR: a step that
        # failed, AWS's answer folded under it once (ADM-04, F13).
        "exists() {",
        '  local err; err=$(aws "$@" 2>&1 >/dev/null) && return 0',
        '  case $err in',
        # One arm, its patterns continued at each |\ (bytes: SSM_LIMIT, the review of 2026-12-08).
        *[f"    {arm}|\\" for arm in arms[:-1]], f"    {arms[-1]}) return 1;;",
        "  esac",
        # The note one word to the wrap (_CITE_GLUE; V2-03): never "nothing):" alone on a line.
        f'  failed "could not ask AWS about ${{4:-it}} {_glued("(this step changed nothing):")}" "$err"',
        "}",
        'failed() { step ✗ "$1" >&2; say "    " "    " "${2//$\'\\n\'/ }" >&2; exit 1; }',
        # wait_until MINUTES WANTED WHAT COMMAND...: raw, the state as COMMAND prints it (state, with
        # its tabs as commas); before, where the script was (WHERE) before the wait.
        "wait_until() {",
        "  local minutes=$1 wanted=$2 what=$3 raw state tries=0 began=$SECONDS before=$WHERE text; shift 3",
        "  while :; do",
        "    raw=$(\"$@\"); state=${raw//$'\\t'/, }",
        # "was" glued to the state (_CITE_GLUE, 0 bytes; V2-03): the Ctrl-C verdict never ends
        # with the state alone ("CREATING") on its last line.
        f'    WHERE="while $what was{_CITE_GLUE}$state"',
        # wanted is a pattern: unquoted.
        "    # shellcheck disable=SC2254",
        '    case $raw in',
        '      $wanted) live ""; WHERE=$before; return 0;;',
        *[f"      {line}" for line in bad],
        '        say "" "" "$what is $state: it will not become ready" >&2; exit 1;;',
        "    esac",
        "    text=$(dur $((SECONDS - began)))",
        "    ((tries < minutes * 6)) || { say \"\" \"\" \"$what is still $state after $text: nothing failed\" >&2",
        '      NEXT="run it again to go on waiting"; exit 1; }',
        # From two minutes on, every two minutes; the advice on the first only (ADM-01).
        "    if ((tries && tries % 12 == 0)); then",
        '      ((tries > 12)) || text+="; safe to stop (Ctrl-C): running it again continues from here"',
        '      step · "$what: $state, $text"',
        "    fi",
        "    ((++tries))",
        '    if [[ -z $DFR_TTY ]]; then sleep 10; else',
        '      for _ in {1..10}; do sleep 1; live "$what: $state, $(dur $((SECONDS - began)))"; done',
        "    fi",
        "  done",
        "}",
        # end CODE VERDICT NAME [NOTE]: a blank line before next: and before the verdict (R-B),
        # but none of its own after a section's blank line when it is a Ctrl-C's (130: the INT trap
        # takes the ^C away and prints nothing; BLANK=1): one blank line, not two (the review of
        # 2026-12-08, L1). A failure's error is always said last, in a subshell too (aws).
        "end() {",
        '  [[ $1 != 0 && -z $VERDICT ]] || return 0; local said fail',
        f"  ! grep -sqE '{RENEW}' dfr-aws.err || NEXT=\"renew this shell's AWS credentials, then run it again\"",
        # A clock more than 5 minutes off (CLOCK): every signed call is refused, which read as "fix
        # the error above". The time it reads, glued to its UTC (_CITE_GLUE, as a citation is).
        f"  ! grep -sqE '{CLOCK}' dfr-aws.err || NEXT=\"set this shell's clock right"
        f" (it reads $(date -u +%H:%M){_CITE_GLUE}UTC), then run it again\"",
        # The note in parentheses one word to the wrap (_CITE_GLUE; V2-03): never "from there):" alone.
        '  [[ $1$BLANK = 1301 ]] || echo; say "" "" "next: ${NEXT:-fix the error above, then run it again}'
        f' (${{4:-{_glued("it continues from there")}}}):"',
        '  blk "$(cmd cd \\~/dfr-setup "&&" ${KEEP[@]+"${KEEP[@]}"} ./dfr-run "${AGAIN:-$3}")"',
        '  [[ -z $OTHER_WAY ]] || echo "$OTHER_WAY"',
        # The verdict's fail words (not done, not ready) bold red once it is wrapped (V2-02, V2-18;
        # the packed transport's extra 3): the first line holds them, the rest stays plain.
        '  echo; said=$(say "" "" "$2: stopped${STOPPED:+ (Ctrl-C)} $WHERE"); fail="not ${2##* not }"',
        '  echo "${said/"$fail"/${ESC:+${ESC}1;31m}$fail${ESC:+${ESC}m}}"',
        "} >&2",
        # The ^C's line is taken away (a terminal's only): end's blank line takes its place, on the
        # screen as in the log (one, not two; R-B). int_trap=False: the script sets its own before
        # anything runs (the teardown's, which also stops its waiter).
        # LIVE=1: the ^C is there to take away, whether or not a live line was up.
        *(["""trap 'LIVE=1 live ""; STOPPED=1 NEXT="run it again"; exit 130' INT"""] if int_trap else []),
    ]


def _run_name(form: str, path: str) -> str:
    """The NAME of ``./dfr-run NAME`` for this configuration (``run_command``: a rehearsal's
    ``clone-<stem>``)."""
    return run_command(form, path).text.rsplit(" ", 1)[1]


def _trap(verdict: str, form: str, path: str, note: str = "") -> str:
    """The EXIT trap of an admin script (``end``), right after its helpers (before them only its
    values are set, and an exit there would find no ``end``), so that any stop ends with the
    verdict: ``verdict`` (``preparation not done``), the name of this configuration's script,
    and ``note``, how running it again goes on, when it is not "it continues from there" (one
    word to the wrap, as that one: ``_glued``). Then dfr-aws.err, which the ``aws`` function keeps
    AWS's answer in: once both traps are set (the review of K5)."""
    extra = f' "{_glued(note)}"' if note else ""
    return f"trap 'end $? \"{verdict}\" {_run_name(form, path)}{extra}' EXIT; :>dfr-aws.err"


KMS_KEY = "@KMS_KEY_ARN@"
# The Kinesis stream's ARN in the policies the preparation writes, which sed fills in from
# $STREAM_ARN: a 128-character name written once, not four times (SSM_LIMIT; the review of K5).
_STREAM_MARK = "@S@"


def _tight(document: Any) -> str:
    """A policy on one line without the spaces after , and : that json.dumps puts in: what the
    preparation writes, whose worst names leave it few bytes (SSM_LIMIT; the review of K5)."""
    return json.dumps(document, separators=(",", ":"))


def _marked(document: dict[str, Any], n: Names) -> str:
    return _tight(document).replace(json.dumps(n.stream_arn), json.dumps(_STREAM_MARK))


def _policy_heredoc(cfg: ReplicatorConfig, n: Names, *, edits: str) -> list[str]:
    """The host's base policy written by ``sed -e "<edits>"``: with a line for kms:Decrypt on the
    stream's customer managed key, which the edits fill in (``$KMS_EDIT``) or delete."""
    document = replicator_policy(cfg, n)
    kms = {"Sid": "KinesisKmsDecrypt", "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": KMS_KEY,
           "Condition": {"StringEquals": {"kms:ViaService": f"kinesis.{n.region}.amazonaws.com"}}}
    statements = [_marked(statement, n) for statement in document["Statement"]]
    return [f'sed -e "{edits}" -e "s|{_STREAM_MARK}|$STREAM_ARN|" >dfr-replicator-policy.json <<\'JSON\'',
            f'{{"Version":"{document["Version"]}","Statement":[', f"  {_tight(kms)},",
            *[f"  {statement}," for statement in statements[:-1]], f"  {statements[-1]}", "]}", "JSON"]


def _kms_lines() -> list[str]:
    """``KMS_EDIT``: the policy's kms:Decrypt line filled in with the stream's key when it is customer
    managed, deleted otherwise (the AWS managed key needs no KMS permission). Attaching the policy
    replaces the whole policy, a statement added by hand too, so the script works it out each time.
    The key's ARN goes into sed's script: one that is not a KMS key ARN (``KMS_KEY_ARN_PATTERN``)
    stops the script before the policy is written (``valid``)."""
    return [
        "KEY_ID=$(summary KeyId)",
        f'KMS_EDIT="/{KMS_KEY}/d"; KMS_NOTE=""',
        'if [[ -n $KEY_ID && $KEY_ID != None ]]; then',
        '  KEY=$(aws kms describe-key --key-id "$KEY_ID" --region "$REGION" \\',
        "    --query 'KeyMetadata.[KeyManager,Arn]' --output text)",
        '  if [[ $KEY == CUSTOMER* ]]; then',
        "    KEY_ARN=${KEY##*[[:space:]]}",
        *_valid("$KEY_ARN", KMS_KEY_ARN_PATTERN, 2048, "the Kinesis stream's KMS key", "a KMS key ARN",
                indent="    "),
        f'    KMS_EDIT="s|{KMS_KEY}|$KEY_ARN|"',
        '    KMS_NOTE=", kms:Decrypt on the stream\'s customer managed key $KEY_ARN"',
        "  fi",
        "fi",
    ]


def _fetch_run_lines(fetch: str, fetcher: str) -> list[str]:
    """dfr-fetch and dfr-run, written before the first AWS step (D25), so that a run that stops
    later still leaves them. Each is written beside and then moved in place: ``./dfr-run prepare``
    runs this script, and a bash script rewritten in place under the running dfr-run would go on
    reading the new file at the old offset. With ``DFR_TOOLS_ONLY=yes`` (the bootstrap block, and
    the tools-only block of an admin shell whose tools are older, S35) the script ends there, before
    its guards and any AWS call, with that one line; a whole run says nothing of the tools (they
    are the copy that runs it; re-test Q-29)."""
    lines = ['TOOLS_DIR=$HOME/dfr-setup; mkdir -p "$TOOLS_DIR"',
             'put() { local temp=$TOOLS_DIR/.$1.new; cat >"$temp"; chmod 755 "$temp"; mv -f "$temp" "$TOOLS_DIR/$1"; }']
    for name, text in ((fetcher, fetch), ("dfr-run", run_script())):
        lines += [f"put {shlex.quote(name)} <<'DFR_SCRIPT'", *text.rstrip("\n").split("\n"), "DFR_SCRIPT"]
    return lines + ['[[ ${DFR_TOOLS_ONLY-} != yes ]] || '
                    f'{{ say "" "" "{_in_quotes(fetcher)} and dfr-run written in ~/dfr-setup"; return 0; }}']


def render_cli(cfg: ReplicatorConfig, config_label: str, role: Optional[str] = None, *,
               instance_id: Optional[str] = None, now: Optional[datetime] = None) -> str:
    """``setup`` (form ``prepare``, also bare): the preparation script, run in the admin shell. ``role`` and
    ``instance_id``: the replicator host's instance role and id (IMDS), when setup runs there; else
    a placeholder the script refuses to run with, and a dfr-fetch that asks for the host's id. On
    the host (``instance_id`` given), the configuration dfr-fetch gets the next scripts for is the
    one this was printed from (a rehearsal's has names of its own); else the service's: the run
    line it names follows ``_host_config_path``, as every form's does. ``now``: the print time."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    path = _host_config_path(config_label, instance_id is not None)
    fetcher = PurePosixPath(fetch_command("clone", path).text.split()[-2]).name
    rds_mysql = _rds_mysql(cfg)
    # A database that exists now (target.existing, NC-15): no parameter group is made for it.
    existing = cfg.target.existing
    family = rds_mysql and not cfg.target.clone_of and not existing
    printed = _printed_at(now)
    header = [
        "#!/usr/bin/env bash",
        f"# dsql-fallback-replicator {__version__}: the AWS preparation for {_comment(config_label)}",
        f"# Printed by dfr setup on {printed}. Safe to run again. Values",
        # No line but the last may end in dfr-end: the bootstrap block's grep looks for it.
        "# below can be given on the run line; VERBOSE=yes shows each aws call. Cut short (no",
        "# dfr-end last line), it runs nothing.",
    ]
    source = ([] if not cfg.target.clone_of or cfg.target.engine != "aurora-mysql" else
              _variable("SOURCE_INSTANCE" if cfg.target.platform == "rds" else "SOURCE_CLUSTER",
                        cfg.target.clone_of, "the original, whose parameter group the target's copies"))
    lines = [
        *_variable("REGION", n.region),
        *_variable("DSQL_CLUSTER", n.cluster),
        *_variable("REPLICATOR_ROLE", role or REPLICATOR_ROLE,
                   "the replicator host's instance role" + ("" if role is None else " (read on it)")),
        *source,
        *(_variable("PARAMETER_GROUP_FAMILY", RDS_FAMILY, "the original instance's parameter group family")
          if family else []),
        *_helper_lines(ask=False, not_found=PREPARE_NOT_FOUND, rds=False),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("preparation not done", "prepare", path),
        *_valid_lines(),
        # The tools first, before the guards and any AWS call: a tools-only run ends there.
        *_fetch_run_lines(fetch_script(instance_id, n.region, path), fetcher),
        "",
        # dfr-prepare.sh (the 2026-12-07 rename) is 2 characters longer than dfr-setup.sh: "AWS
        # preparation", without "the", keeps a 26-character cluster id on the first line (76).
        f'say "" "" "$(basename "$0"): AWS preparation of DSQL cluster $DSQL_CLUSTER in $REGION, for'
        f' {_in_quotes(path)}"',
        # Before step 1, after the line that says what this is: with a placeholder left in, steps
        # 1-3 would create resources and a later step fail. The RDS for MySQL family has no default:
        # a wrong one is only refused when the cut over day's restore attaches the group, the moment
        # the fallback is needed.
        f"guard REPLICATOR_ROLE{' PARAMETER_GROUP_FAMILY' if family else ''}",
        # Its sections apart (R-B): the first line, the steps, next:, the verdict. After the guard,
        # whose stop's verdict has its own blank line (end); BLANK=1: a Ctrl-C at the first AWS call
        # gets no second one (L1), as the clone's.
        "echo; BLANK=1",
        "",
        *_stream_lines(cfg, n),
        "",
        *_cdc_lines(n, names),
        "",
        ("# 4. The host's base policy (the access script writes the target policy)." if existing else
         "# 4. The replicator host's base policy (the clone script writes its target policy)."),
        'WHERE="at the host\'s base policy"',
        *_kms_lines(),
        *_policy_heredoc(cfg, n, edits="$KMS_EDIT"),
        f'aws iam put-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {names.host_policy} \\',
        "  --policy-document file://dfr-replicator-policy.json",
        # The kind first, as the guide's table names it (the 2026-12-07 output review, ADM-28, X8).
        # written: put again on every run, whole (re-test Q-32); "role" glued to its name, never
        # alone at a line's end (_CITE_GLUE, 0 bytes; re-test Q-08).
        f'step ✓ "the host\'s base policy {names.host_policy} on the role{_CITE_GLUE}$REPLICATOR_ROLE: written;'
        f' Kinesis, DSQL, CloudWatch metrics{", SNS" if cfg.observability.sns_topic_arn else ""}$KMS_NOTE"',
        f'if exists iam get-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {LEGACY.host_policy}; then',
        f'  step · "{LEGACY.host_policy}, the policy of an earlier preparation, stays on the role (dfr teardown'
        ' deletes both)"',
        "fi",
        *(['step · "the target exists (target.existing): no parameter group is made for it (init checks its'
           ' settings)"'] if existing else _target_preparation_lines(cfg, names)),
        "# Dedicated accounts instead of the admin users: dfr setup sql prints their SQL.",
        "",
        # Here, not [admin shell]: the commands run where this script runs (output.command_lines'
        # rule, the X17 skeptic). The note says what to do and when, and the citation is whole
        # (NS9). Through say, as every next: of a script, so that it is bold cyan on a terminal
        # (V2-18). The verdict alone, lowercase as every verdict (ADM-23): next: says "on the cut
        # over day, once the migration's replication has stopped" (V2-12 of the visual style v2; a
        # rehearsal's: its own clone, any day, re-test Q-27). A database that exists now: its
        # access, any day before the cut over (NC-15).
        *([f'echo; say "" "" "next: grant the host\'s access to {_in_quotes(existing)} (getting started, Grant'
           ' access to an existing database):"', _blk(run_command("access", path))] if existing else [
            'echo; say "" "" "next: on the cut over day, once the migration\'s replication has stopped, create'
            ' the clone here (getting started, Create the clone):"' if path == SERVICE_CONFIG else
            'echo; say "" "" "next: create the rehearsal clone here (runbook, Rehearsal before the cut over):"',
            _blk(run_command("clone", path))]),
        "echo $'\\npreparation done'",
    ]
    return _fits(_wrapped(header, lines), "preparation", _long_values(cfg, path, role))


def _stream_lines(cfg: ReplicatorConfig, n: Names) -> list[str]:
    """Step 1: the Kinesis stream, made or brought up to what run needs: records up to 10 MiB (a
    stream of an earlier preparation may have 1 MiB), the retention, encryption. A stream in any
    other state than ACTIVE, or on its way there, stops the script."""
    hours = max(cfg.source.min_retention_hours, 168)
    on = '--stream-name "$STREAM" --region "$REGION"'
    wait = "  kinesis_wait"
    # Each step's line has one shape, '<the kind> <name>: <created | written | there already |
    # updated>; <details>' (written: a policy put again on every run, re-test Q-32), and the
    # retention is written 168h, the AWS unit (the 2026-12-07 output review, X8).
    # The stream's name once: its ARN and the policies' resources are made from it (_STREAM_MARK),
    # since a name may have 128 characters (SSM_LIMIT; the review of K5). A failed create is a
    # step's ✗, as a check's (failed).
    return [
        f"# 1. The Kinesis stream: records up to 10 MiB, kept {hours}h (the longest outage run survives).",
        f'STREAM={shlex.quote(n.stream)}; STREAM_ARN="{n.stream_arn[:-len(n.stream)]}$STREAM"',
        'WHERE="at the Kinesis stream"',
        f"summary() {{ aws kinesis describe-stream-summary {on} \\",
        '  --query "StreamDescriptionSummary.$1" --output text; }',
        'kinesis_wait() { wait_until 10 ACTIVE "the Kinesis stream $STREAM" summary StreamStatus; }',
        'MADE=""; SET=""',
        f"if ! exists kinesis describe-stream-summary {on}; then",
        f"  E=$(aws kinesis create-stream {on} --stream-mode-details StreamMode=ON_DEMAND \\",
        '    --max-record-size-in-ki-b 10240 2>&1 > /dev/null) || failed "the Kinesis stream $STREAM was not created:"'
        ' "$E"',
        "  MADE=1",
        "fi",
        "STATUS=$(summary StreamStatus)",
        'if [[ ! $STATUS =~ ^(ACTIVE|UPDATING|CREATING)$ ]]; then',
        # The replicator, not run: the subcommand read as a verb (ADM-10).
        '  say "" "" "the Kinesis stream $STREAM is $STATUS, not ACTIVE: the replicator could not read it;'
        ' this step changed nothing; to see it:" >&2',
        '  blk "$(cmd aws kinesis describe-stream-summary --stream-name "$STREAM" --region "$REGION")" >&2',
        "  exit 1",
        "fi",
        wait.strip(),
        "read -r SIZE HOURS ENCRYPTION <<<\"$(summary '[MaxRecordSizeInKiB,RetentionPeriodHours,EncryptionType]')\""
        " || true",
        'if [[ $SIZE == None || $SIZE -lt 10240 ]]; then',
        '  aws kinesis update-max-record-size --stream-arn "$STREAM_ARN" \\',
        '    --max-record-size-in-ki-b 10240 --region "$REGION" >/dev/null',
        wait, '  SET+=", records up to 10 MiB"',
        "fi",
        f'if [[ $HOURS -lt {hours} ]]; then',
        f"  aws kinesis increase-stream-retention-period {on} --retention-period-hours {hours} >/dev/null",
        wait, f'  SET+=", kept {hours}h"',
        "fi",
        'if [[ $ENCRYPTION != KMS ]]; then',
        f"  aws kinesis start-stream-encryption {on} --encryption-type KMS --key-id alias/aws/kinesis \\",
        "    >/dev/null",
        wait, '  SET+=", encrypted"',
        "fi",
        f'WHAT="records up to 10 MiB, kept {hours}h, encrypted"',
        'if [[ -n $MADE ]]; then step ✓ "the Kinesis stream $STREAM: created; $WHAT"',
        'elif [[ -n $SET ]]; then step ✓ "the Kinesis stream $STREAM: updated; ${SET#, }"',
        'else step · "the Kinesis stream $STREAM: there already; $WHAT"; fi',
    ]


# A role created a moment ago is refused by create-stream until IAM has propagated it, usually
# within a minute: the script retries for three.
CDC_STREAM_TRIES = 9
CDC_STREAM_WAIT_SECONDS = 20
# The step both scripts print while it does (the 2026-12-07 output review, ADM-02 and X9): not
# "the new role", which it may not be (one there already, its trust just written again); and
# "usually", as the tries go on past a minute (re-test Q-31).
_ROLE_NOT_YET = ("DSQL cannot use the role {role} yet (IAM usually passes it on within a minute):"
                 f" retrying in {CDC_STREAM_WAIT_SECONDS}s")


def _cdc_lines(n: Names, names: SetupNames) -> list[str]:
    """Steps 2 and 3: the CDC role and the CDC stream. A CDC stream that already delivers to the
    Kinesis stream is looked for first, and its role used (an earlier preparation's, the legacy
    shared ``dfr-dsql-cdc`` among them); else the deployment's own ``dfr-dsql-cdc-<h8>`` (D12). A
    role with a trust other than all of this cluster's streams may belong to another deployment:
    the script stops before it changes anything. The trust is always written again (this cluster's
    streams), and the stream's permissions go in an inline policy of its own, so that a second
    deployment never repoints the first one's role. The stream's id need not be copied: init finds
    it by the Kinesis stream. ``dsql`` is ``aws dsql`` on this cluster, in its Region: four calls,
    each without its 59 bytes of options (SSM_LIMIT; the review of K5)."""
    trust = f"{n.cluster_arn}/stream/*"
    role_arn = f"arn:{n.partition}:iam::{n.account}:role/"
    query = "[targetDefinition.kinesis.streamArn,status,targetDefinition.kinesis.roleArn,statusReason.error]"
    return [
        f"# 2. The role DSQL writes CDC records with: the CDC stream's, else {names.cdc_role}.",
        'WHERE="at the CDC role"',
        "cat >dfr-cdc-trust.json <<'JSON'",
        _tight(cdc_trust_policy(n)),
        "JSON",
        f"sed \"s|{_STREAM_MARK}|$STREAM_ARN|g\" >dfr-cdc-permissions.json <<'JSON'",
        _marked(cdc_permissions_policy(n), n),
        "JSON",
        f'STREAM_ID=""; CDC_ROLE={names.cdc_role}',
        'dsql() { aws dsql "$1" --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" "${@:2}"; }',
        "STREAMS=$(dsql list-streams --query 'streams[].streamIdentifier' --output text)",
        "for S in $STREAMS; do",
        '  [[ $S != None ]] || continue',
        "  read -r INTO STATE ROLE WHY <<<\"$(dsql get-stream --stream-identifier \"$S\" \\",
        f"    --query '{query}' --output text)\" || true",
        '  if [[ $INTO != "$STREAM_ARN" || $STATE =~ ^(FAILED|DELETING|DELETED)$ ]]; then continue; fi',
        '  if [[ $STATE == IMPAIRED ]]; then',
        '    say "" "" "the CDC stream $S is IMPAIRED ($WHY): fix that first (runbook, CDC stream IMPAIRED);'
        ' this step changed nothing" >&2',
        # The verdict names the stream, not the role this loop looks for (STYLE rule 9).
        '    WHERE="at the CDC stream $S"; exit 1',
        "  fi",
        '  STREAM_ID=$S; CDC_ROLE=${ROLE##*/}',
        "done",
        'if exists iam get-role --role-name "$CDC_ROLE"; then',
        '  ROLE_HOW="there already"',
        "  read -r -a TRUSTS <<<\"$(aws iam get-role --role-name \"$CDC_ROLE\" --output text \\",
        # Flattened: a statement's SourceArn may be a list, which the text output puts on a line of its own.
        "    --query 'Role.AssumeRolePolicyDocument.Statement[].Condition.ArnLike.\"aws:SourceArn\" | []')\" || true",
        '  for T in ${TRUSTS[@]+"${TRUSTS[@]}"}; do',
        f'    if [[ $T != None && $T != "{trust}" ]]; then',
        # "other than all of this cluster's streams", not "another cluster's": a trust of one stream
        # of this cluster is one too (re-test C-07).
        '      say "" "" "the role $CDC_ROLE has a trust other than all of this cluster\'s streams: it may belong'
        ' to another deployment; this step changed nothing" >&2',
        "      exit 1",
        "    fi",
        "  done",
        "else",
        '  aws iam create-role --role-name "$CDC_ROLE" --assume-role-policy-document file://dfr-cdc-trust.json \\',
        "    >/dev/null",
        '  ROLE_HOW=created',
        "fi",
        'aws iam update-assume-role-policy --role-name "$CDC_ROLE" --policy-document file://dfr-cdc-trust.json',
        f'aws iam put-role-policy --role-name "$CDC_ROLE" --policy-name {names.cdc_policy} \\',
        "  --policy-document file://dfr-cdc-permissions.json",
        f'step ✓ "the CDC role $CDC_ROLE: $ROLE_HOW; this cluster\'s streams write to $STREAM'
        f' (policy {names.cdc_policy})"',
        "",
        "# 3. The CDC stream, unless there is one (the caller needs iam:PassRole on the role).",
        'WHERE="at the CDC stream"',
        'STREAM_HOW="there already"',
        'if [[ -z $STREAM_ID ]]; then',
        "  TARGET=$(printf '{\"kinesis\":{\"streamArn\":\"%s\",\"roleArn\":\"%s\"}}' \\",
        f'    "$STREAM_ARN" "{role_arn}$CDC_ROLE")',
        f"  for TRY in {{1..{CDC_STREAM_TRIES}}}; do",
        # Its error apart from its output: a warning on stderr is not part of the stream's id.
        '    if OUT=$(dsql create-stream --target-definition "$TARGET" \\',
        "        --ordering UNORDERED --format JSON --query streamIdentifier --output text 2>/dev/null); then",
        '      STREAM_ID=$OUT; break',
        "    fi",
        "    ERR=$(<dfr-aws.err)",
        '    case $ERR in',
        # A step of the list, as the stream script's, and why the wait is expected (ADM-02, X9).
        f'      *"IAM role"*) step · "{_ROLE_NOT_YET.format(role="$CDC_ROLE")} ($TRY/{CDC_STREAM_TRIES})"',
        f"                    sleep {CDC_STREAM_WAIT_SECONDS};;",
        '      *) failed "the CDC stream was not created:" "$ERR";;',
        "    esac",
        "  done",
        '  if [[ -z $STREAM_ID ]]; then say "" "" "create-stream kept failing on the role $CDC_ROLE" >&2; exit 1; fi',
        '  STREAM_HOW=created',
        "fi",
        'wait_until 10 ACTIVE "the CDC stream $STREAM_ID" dsql get-stream --stream-identifier "$STREAM_ID" \\',
        "  --query status --output text",
        'step ✓ "the CDC stream $STREAM_ID: $STREAM_HOW, ACTIVE; into $STREAM"',
    ]


# The original's settings a copy leaves out: the binlog and GTIDs are the original's own (the
# forward CDC read them; the clone has no reader of its binlog).
_NOT_COPIED = "!starts_with(ParameterName, 'binlog_') && !starts_with(ParameterName, 'gtid') && " \
              "ParameterName != 'enforce_gtid_consistency'"


def _target_preparation_lines(cfg: ReplicatorConfig, names: SetupNames) -> list[str]:
    """Step 5, MySQL only: the parameter group the target gets on the cut over day, ``dfr-<h8>``
    (D12), of the original's family, with the original's own settings (``--source user``, in
    batches of 20) but its binlog and GTIDs, then the replicator's three. Without ``clone_of`` the
    family is Aurora MySQL 8.0's (Aurora) or the one given at the top (RDS)."""
    if cfg.target.engine != "aurora-mysql":
        return []
    rds = cfg.target.platform == "rds"
    group = names.parameter_group
    kind = "db" if rds else "db-cluster"
    plural = "DBParameterGroups" if rds else "DBClusterParameterGroups"
    binlog = "ROW" if rds else "OFF"
    lines = ["", "# 5. The target's parameter group: the original's settings but the binlog's and GTIDs'.",
             'WHERE="at the parameter group"']
    if cfg.target.clone_of:
        original = ("instances --db-instance-identifier \"$SOURCE_INSTANCE\"",
                    "'DBInstances[0].DBParameterGroups[0].DBParameterGroupName'") if rds else \
            ("clusters --db-cluster-identifier \"$SOURCE_CLUSTER\"", "'DBClusters[0].DBClusterParameterGroup'")
        lines += [
            f"ORIGINAL_GROUP=$(aws rds describe-db-{original[0]} --region \"$REGION\" \\",
            f"  --query {original[1]} --output text)",
            f'FAMILY=$(aws rds describe-{kind}-parameter-groups --{kind}-parameter-group-name "$ORIGINAL_GROUP" \\',
            f"  --region \"$REGION\" --query '{plural}[0].DBParameterGroupFamily' --output text)",
        ]
    else:
        lines.append('FAMILY="$PARAMETER_GROUP_FAMILY"' if rds else "FAMILY=aurora-mysql8.0")
    lines += [
        f"if ! exists rds describe-{kind}-parameter-groups --{kind}-parameter-group-name {group} \\",
        '    --region "$REGION"; then',
        f"  aws rds create-{kind}-parameter-group --{kind}-parameter-group-name {group} \\",
        '    --db-parameter-group-family "$FAMILY" --description "dsql-fallback-replicator target" \\',
        '    --region "$REGION" >/dev/null',
        '  GROUP_HOW=created',
        "fi",
    ]
    if cfg.target.clone_of:
        params = "describe-db-parameters --db-parameter-group-name" if rds else \
            "describe-db-cluster-parameters --db-cluster-parameter-group-name"
        lines += [
            f'Q="Parameters[?ParameterValue && {_NOT_COPIED}].{{ParameterName: ParameterName, '
            "ParameterValue: ParameterValue, ApplyMethod: 'pending-reboot'}\"",
            f'params() {{ aws rds {params} "$ORIGINAL_GROUP" --source user --region "$REGION" --query "$1" \\',
            '  --output "$2"; }',
            # JSON: the text output applies the query to each page, a count per page.
            'COPIED=$(params "length($Q)" json)',
            "for ((i = 0; i < COPIED; i += 20)); do",
            '  BATCH=$(params "$Q | [$i:$((i + 20))]" json)',
            f'  aws rds modify-{kind}-parameter-group --{kind}-parameter-group-name {group} --parameters "$BATCH" \\',
            '    --region "$REGION" >/dev/null',
            "done",
        ]
    # What was copied, and what is set (the 2026-12-07 output review, ADM-03): "0 settings of the
    # original" read as a copy that failed, and there may be no original at all. The original's
    # group may set binlog values of its own (the forward CDC's), which are never copied: "left
    # out", which reads after "nothing to copy" too (re-test Q-30).
    copied = ['case $COPIED in 0) C="nothing to copy";; 1) C="1 setting copied";;'
              ' *) C="$COPIED settings copied";; esac',
              'COPIED="$C from the original\'s group $ORIGINAL_GROUP (binlog and GTID ones left out); "']
    return lines + [
        f"aws rds modify-{kind}-parameter-group --{kind}-parameter-group-name {group} \\",
        f'  --parameters "ParameterName=binlog_format,ParameterValue={binlog},ApplyMethod=pending-reboot" \\',
        '    "ParameterName=max_allowed_packet,ParameterValue=67108864,ApplyMethod=immediate" \\',
        '    "ParameterName=log_bin_trust_function_creators,ParameterValue=1,ApplyMethod=immediate" \\',
        '  --region "$REGION" >/dev/null',
        *(copied if cfg.target.clone_of else ['COPIED=""']),
        # "64 MiB" one word to the wrap (_CITE_GLUE, 0 bytes): never 64 and MiB on two lines (Q-30).
        f'step ✓ "the parameter group {group} ($FAMILY): ${{GROUP_HOW:-there already}}; ${{COPIED}}set:'
        f' binlog_format {binlog},'
        f' max_allowed_packet {_glued("64 MiB")}, log_bin_trust_function_creators 1"',
    ]


# --------------------------------------------------------------------------- dfr-fetch and dfr-run (D25)


# paint: whether a line the tools print themselves may have color: the fd it is written to (1,
# which a call's >&2 makes stderr) a terminal at the time it is printed, NO_COLOR unset or empty
# and TERM not dumb (STYLE rule 3; P9 of the packed transport's review). Run outside the $(...)
# that folds a line, where fd 1 is a pipe: ``./dfr-fetch clone 2> err.log`` writes no escape there
# (dfr-run's question goes to stderr too: the docs' example is dfr-fetch's, OPV-3 of the review).
_PAINT = "paint() { [[ -t 1 && -z ${NO_COLOR-} && ${TERM-} != dumb ]]; }"
# dfr-fetch's and dfr-run's lines are at most 76 columns, whatever the stem (H15): folded at
# spaces (POSIX fold, on a Mac and in CloudShell), without the space fold leaves at a line's end.
# A leading next: or then: (after the blank lines the text starts with) bold cyan once folded, when
# paint (V2-10; the packed transport's extra 4; then: for dfr-fetch's run line, OPV-1 of its
# review): the fold is the plain text's. text: the folded text; lead: the blank lines it starts with.
_SAY = [
    "say() { local text lead; text=$(printf '%s\\n' \"$*\" | fold -s -w 76 | sed 's/ *$//');"
    " lead=${text%%[!$'\\n']*}",
    "  case ${text#\"$lead\"} in next:*|then:*) ! paint ||"
    " text=$lead$'\\e[1;36m'${text:${#lead}:5}$'\\e[m'${text:${#lead}+5};; esac",
    "  printf '%s\\n' \"$text\"; }",
]
# No form's name, as a case pattern: a word with anything but lower-case ASCII letters in it. The
# tools take any other one word as a form a newer host may add (the no-clone spec's Q2, b); the
# host's argparse refuses one it does not have. Spelled out, not [a-z]: before bash 5.0 (or without
# globasciiranges) a range is the locale's collation: a Mac's /bin/bash 3.2 in en_US.UTF-8 takes A
# to Y in [a-z] (measured).
_NOT_A_FORM = f"*[!{string.ascii_lowercase}]*"
# The words dfr setup takes that are no admin-shell script, which the tools give the usage, as
# before (the review of the generic forms, F1 and F2): the forms for the host's operator, setup aws
# (surface.ALIASES), the preparation's name before prepare, which would save it under another name
# with no word of what it creates, and setup tools, the tools-only block's (a form of its own since
# batch C, an alias before), which would run a whole preparation the host logs as a tools refresh.
# A test pins the list to main's setup choices and the setup aliases, less FETCH_FORMS. A literal,
# in the order it had when tools was an alias: the tools embed its text (fetch_script's and
# run_script's usage arms), so dfr-fetch and dfr-run stay byte for byte those of tools 5 (a test
# pins the tuple).
NOT_FETCHED = ("cloudformation", "sql", "ddl", "aws", "tools")
# The longest form the tools take: a longer one would make send-command's comment longer than the
# 100 characters AWS takes, and the host's error would wrap its name onto a line of its own (the
# review of the generic forms, F4). The forms dfr has are at most 8 letters.
FORM_MAX = 32
# The forms of FETCH_FORMS in prose, as the tools' next: names them.
_LISTED = f"{', '.join(FETCH_FORMS[:-1])} or {FETCH_FORMS[-1]}"
# The tools' commands (R5, R-A): add WORD... puts a command's lines into BLOCK, at indent 4 and
# wrapped with a backslash past 76 columns, since a rehearsal's long name makes its line longer;
# show prints BLOCK as one block, between copy markers from 2 lines on (mark: output.copy_marker's
# text, dim when paint; the packed transport's extra 5), each line bold after its indent when paint
# (extra 6); cmd WORD... is one command, its own block (BLOCK emptied first: never the environment's).
_CMD = [
    'mark() { local text="-- to here "; [[ -z ${1-} ]] || text="-- copy from here: $1 lines "',
    "  while ((${#text} < 74)); do text+=-; done; ! paint || text=$'\\e[2m'$text$'\\e[m';"
    " printf '  %s\\n' \"$text\"; }",
    'add() { local word line=; for word; do if [[ $line ]] && ((${#line} + ${#word} > 73)); then'
    ' BLOCK+=("$line \\\\"); line="      $word"',
    '  else line="${line:-   } $word"; fi; done; BLOCK+=("$line"); }',
    "show() { local count=${#BLOCK[@]} line; ((count < 2)) || mark \"$count\"; for line in \"${BLOCK[@]}\"; do",
    "  ! paint || line=${line%%[! ]*}$'\\e[1m'${line#\"${line%%[! ]*}\"}$'\\e[m'; printf '%s\\n' \"$line\"; done;"
    " ((count < 2)) || mark; BLOCK=(); }",
    'cmd() { BLOCK=(); add "$@"; show; }',
]
# How long ``aws ssm wait command-executed`` waits at most: botocore's CommandExecuted waiter, 20
# tries 5 seconds apart, in format_duration's spelling (STYLE rule 4). dfr-fetch says it before it
# asks, and names it when the host gave no answer in that time.
SSM_WAITER = "1m 40s"
# The admin shell's tools say their version on their second line (S35).
TOOLS_LINE = f"# dfr-tools {TOOLS_VERSION}"


def _with_aliases(form: str) -> str:
    """A form and its old names (``runnable.FETCH_ALIASES``), as the tools' case arms take them."""
    return "|".join([form, *(old for old, new in FETCH_ALIASES.items() if new == form)])


def fetch_script(instance_id: Optional[str], region: str, config: Optional[str] = None) -> str:
    """``~/dfr-setup/dfr-fetch`` (``dfr-fetch-<stem>`` for a configuration other than the service's):
    ``./dfr-fetch FORM`` runs ``dfr setup FORM`` on the replicator host through Session Manager
    (``sudo -u dfr <binary> <file> setup FORM`` for a rehearsal's file; ``dfr setup`` alone for
    ``prepare``, which every host version prints), shows the host's stderr, and saves its output as
    ``dfr-FORM.sh`` (with the stem) only when it came whole (its last line); else it says so and
    exits 1, and a copy fetched before stays as it was. Then it shows the script's values, the
    ``less`` line under ``next:`` and its run line, ``./dfr-run NAME --local``, which runs the copy
    just read, under ``then:``: two blocks, since less reads the terminal. With ``DFR_RUN=1``
    (dfr-run gets the script through it) it says only where it got it from. FORM is one of
    ``runnable.FETCH_FORMS``, or ``setup``, the preparation's old name (S7), which gets the same
    script under its own name, ``dfr-setup.sh``: an earlier bootstrap block's last line runs that
    copy. Any other one word of at most ``FORM_MAX`` lower-case letters (``_NOT_A_FORM``) that is
    not one of ``NOT_FETCHED`` (dfr setup's words that are no admin-shell script) is a form a newer
    host may have (the no-clone spec's Q2, b): asked as a known one is, and saved the same way when
    it comes whole. The host's own argparse refuses a form it does not have (``invalid choice:
    'FORM'``): dfr-fetch then says ``the host has no form FORM: nothing saved`` after the host's
    error; a text that unpacked whole without the last line, ``the host's form FORM is not a
    script for the admin shell: nothing saved``; each with the forms it knows under ``next:``, exit
    2 (with ``DFR_RUN`` exit 4, no next:, which dfr-run tells from dfr-fetch's own usage). Anything
    else gets the usage, which names the forms only (exit 2). The host and its
    Region are baked in, and ``I=…`` or ``R=…`` on the line override them. Only a dfr-fetch that
    does not know the host (printed off it) checks that ``I`` was given: on the host the check
    could never stop it (the preparation's bytes; the review of K5).

    Since tools 5 it asks the script packed (``runnable.PACKED``, ``packed``) and unpacks it with
    ``base64 --decode | gunzip -c``, both decoders' stderr to /dev/null: gunzip's status alone
    decides (``|| :`` takes base64's out under pipefail), as in the blocks, so a cut or a changed
    byte is "came incomplete" and nothing is saved; ``# dfr-end`` is checked on what it unpacked.
    A host older than ``--packed`` answers nothing and argparse's ``unrecognized arguments: …
    --packed``: then, and only then, it asks again plain (a second send-command). A shell without
    the two decoders is told so before any aws call (exit 1, nothing saved).

    While it waits for the host, a terminal's stderr (not a dumb one) shows one live line, taken away
    once the host answered: whom it asks and for how long at most (``SSM_WAITER``), under
    ``DFR_RUN`` too; the wait was 1m 40s of silence (the benchmark review of 2026-12-09, rank 12
    (1)). Without a terminal nothing new is printed (STYLE rule 7). A copy that did not come whole is said by the host's command's state
    (``Status``, read once then, and only then): ``Pending`` or ``Delayed``, ``no answer from I``
    (its SSM agent is not online, or the host is stopped); ``InProgress``, ``did not finish``; each
    with ``next:`` and its own line again (none under ``DFR_RUN``: dfr-run gives its own). Any other
    state is ``came incomplete``, and ``the host's error is above`` only when the host wrote one.
    Exit 1 in all three. A send-command refused for the shell's clock (``CLOCK``) says to set it
    right, with the time it reads."""
    own = config is not None and config != SERVICE_CONFIG
    stem = "-" + PurePosixPath(config).stem if own and config else ""
    remote = f"sudo -u dfr {BINARY} {_plain_path(config or '')}" if own else "/usr/local/bin/dfr"
    forms = " ".join(FETCH_FORMS)
    return "\n".join([
        "#!/usr/bin/env bash",
        TOOLS_LINE,
        "# dfr-fetch FORM: dfr setup FORM on the replicator host, saved as dfr-FORM$STEM.sh.",
        f"# Written by the preparation script ({__version__}). I=... or R=... override the host or its Region.",
        "set -euo pipefail",
        _PAINT,
        *_SAY,
        *_CMD,
        f'I="${{I:-{_default(instance_id or HOST_INSTANCE)}}}"; STEM="{_in_quotes(stem)}"',
        f'R="${{R:-{_default(region)}}}"',
        # A known form, or (NEW_FORM) one word of lower-case letters that a newer host may have;
        # anything else (no word, two, one with a capital, a digit, a / or a -, a word of dfr setup
        # that is no admin-shell script, or one longer than FORM_MAX) is the usage.
        "FORM='' NEW_FORM=''; case $#:${1-} in",
        f"  {'|'.join('1:' + form for form in (*FETCH_FORMS, *FETCH_ALIASES))}) FORM=$1;;",
        f"  {'|'.join('1:' + word for word in (_NOT_A_FORM, *NOT_FETCHED))}) ;;",
        f"  1:?*) ((${{#1}} > {FORM_MAX})) || FORM=$1 NEW_FORM=1;;",
        "esac",
        # Every message of its own starts with a blank line, as its screen does (R-B 1; the review
        # of 2026-12-08, F6).
        f'[[ $FORM ]] || {{ say $\'\\n\'"usage: ./dfr-fetch$STEM FORM, where FORM is one of: {forms}" >&2; exit 2; }}',
        *([] if instance_id else [
            '[[ $I != "<"* ]] || {',
            "  say $'\\n'\"dfr-fetch does not know the replicator host: give its instance id (I=i-...) on the line\" >&2",
            "  exit 2; }"]),
        'cd "$(dirname "$0")"',
        f'WORDS="setup $FORM"; case $FORM in {_with_aliases("prepare")}) WORDS=setup;; esac',
        'NAME=dfr-$FORM$STEM.sh',
        # A call Session Manager refused (expired credentials, AccessDenied) ended the script through
        # set -e, with AWS's status 254 and no line of its own; it is exit 3 now, which dfr-run tells
        # from a script that came incomplete (1), and says to renew the credentials when that is why
        # (the 2026-12-07 output review, ADM-17 and ADM-18). AWS's error is shown once.
        # The advice is the error's: renew the credentials only when they are why (the review of K5).
        # live [TEXT]: while it waits for the host, one line on stderr when that is a terminal (not
        # a dumb one: no cursor), "  ◌ TEXT" cut to 76 columns, its mark dim but with NO_COLOR, as the
        # scripts' live and the host's (STYLE rule 7); live alone takes it away. Nothing new without a
        # terminal: a pipe, a log and dfr-run's screens stay as they were.
        # LIVE: the line shows (a Ctrl-C's trap takes it away, below); glyph: its mark.
        "live() { [[ -t 2 && ${TERM-} != dumb ]] || return 0; local glyph=◌; [[ ${NO_COLOR-} ]] ||"
        " glyph=$'\\e[2m◌\\e[m'",
        "  LIVE=${1:+1}; printf '\\r\\e[K%s' \"${1:+  $glyph ${1:0:72}}\" >&2; }",
        # refused: next, what to do first; headline, what refused.
        "refused() {",
        "  live",
        "  local next=\"fix the error above\" headline=\"could not reach the host through Session Manager\"",
        f"  ! grep -qE '{RENEW}' dfr-fetch.err || next=\"renew this shell's AWS credentials\"",
        # A clock more than 5 minutes off (CLOCK): said with the time it reads (rank 12 (3)), and
        # so is what refused: AWS, not Session Manager's reach (UX-7, A-C3 of batch A's review).
        f"  ! grep -qE '{CLOCK}' dfr-fetch.err ||"
        " next=\"set this shell's clock right (it reads $(date -u +%H:%M) UTC)\""
        " headline=\"AWS refused the call (this shell's clock is off)\"",
        # Its sections apart (R-B): a blank line first, and before next:. The AWS CLI starts its error
        # with a newline of its own (awscli.errorformat.write_error): its blank lines are taken off,
        # one is printed before it (the review of 2026-12-08, PASTE-2).
        '  { echo; say "$(grep . dfr-fetch.err)"; say "$headline: nothing was fetched"',
        "    say $'\\n'\"next: $next, then run it again:\"",
        '    [[ ${DFR_RUN-} ]] || cmd cd \\~/dfr-setup "&&" "./dfr-fetch$STEM" "$FORM"; } >&2',
        "  exit 3",
        "}",
        # The decoders first, before any aws call (a Mac's and GNU's take --decode; BusyBox's -d only).
        "if ! printf '' | base64 --decode >/dev/null 2>&1 || ! command -v gunzip >/dev/null; then",
        # Exit 1; under DFR_RUN 5: running it again does not help (dfr-run gives no line again).
        '  say $\'\\n\'"dfr-fetch needs base64 --decode and gunzip, which this shell lacks: nothing was fetched"'
        ' >&2; [[ -z ${DFR_RUN-} ]] || exit 5; exit 1',
        "fi",
        # ask WORDS: dfr WORDS on the host through Session Manager (its command COMMAND_ID): OUT, what
        # it printed; ERR, its stderr. $(...) drops the newline the text output adds after the script's own.
        "ask() {",
        f"  printf '{{\"commands\":[\"%s\"]}}\\n' \"{_in_quotes(remote)} $1\" >dfr-fetch.json",
        '  COMMAND_ID=$(aws ssm send-command --region "$R" --instance-ids "$I" --document-name AWS-RunShellScript \\',
        '    --comment "dsql-fallback-replicator: dfr $1" --parameters file://dfr-fetch.json \\',
        "    --query Command.CommandId --output text 2>dfr-fetch.err) || refused",
        '  aws ssm wait command-executed --region "$R" --command-id "$COMMAND_ID" --instance-id "$I" 2>/dev/null'
        ' || true',
        "  OUT=$(got StandardOutputContent); ERR=$(got StandardErrorContent)",
        "}",
        'got() { aws ssm get-command-invocation --region "$R" --command-id "$COMMAND_ID" --instance-id "$I"'
        ' --query "$1" \\',
        "  --output text 2>dfr-fetch.err || refused; }",
        # Whom it asks and how long the waiter may take, while it waits (rank 12 (1)): it was 1m 40s
        # of silence. One live line (STYLE rule 7), taken away once the host answered or refused.
        # A Ctrl-C meanwhile takes it away too, puts back the ^C the terminal echoed on it, and
        # ends of the signal, as before the line (dfr-run then says it stopped: UX-6 of batch A's
        # review; it read as if the line still asked).
        "trap '[[ -z ${LIVE-} ]] || { live; printf ^C >&2; }; trap - INT; kill -INT $$' INT",
        f'live "asking $I for $NAME, up to {SSM_WAITER}"',
        f'ask "$WORDS {PACKED}"',
        # A host older than --packed (argparse, nothing printed): asked again plain. Else unpacked,
        # gunzip's status alone deciding, as in the blocks (base64's taken out under pipefail).
        f"if [[ $OUT == None || -z $OUT ]] && [[ $ERR == *'unrecognized arguments:'*{PACKED}* ]]; then ask \"$WORDS\"",
        "elif ! OUT=$(printf '%s\\n' \"$OUT\" | { base64 --decode 2>/dev/null || :; } | gunzip -c 2>/dev/null); then"
        " OUT=; fi",
        "live",
        # Each with a blank line before it (R-B): the host's error, what came, the values, next:.
        '[[ -z $ERR || $ERR == None ]] || printf \'\\n%s\\n\' "$ERR" >&2',
        "[[ $OUT == *'# dfr-end' ]] || {",
        # A form this dfr-fetch does not know that the host's argparse refused (a host older than
        # the form, or a typo), or whose text came whole (packed: OUT is empty unless gunzip took all
        # of it; a host older than --packed has no form these tools do not know) but is no script
        # (a later host's form for its own operator): said so, with the forms this one knows
        # (the host's error above has a next: of the host's own); exit 2, a usage error. Under
        # DFR_RUN exit 4 and no next: (dfr-run says nothing ran, then its own), which dfr-run tells
        # from this one's other exit 2s: its usage, and no host id (F3 of the review). MESSAGE: what
        # it says, here and below.
        "  MESSAGE=; [[ -z $NEW_FORM || $ERR != *\"invalid choice: '$FORM'\"* ]] ||"
        " MESSAGE=\"the host has no form $FORM\"",
        "  [[ -z $NEW_FORM || $MESSAGE || -z $OUT ]] ||"
        " MESSAGE=\"the host's form $FORM is not a script for the admin shell\"",
        "  [[ -z $MESSAGE ]] || { say $'\\n'\"$MESSAGE: nothing saved\"; [[ -z ${DFR_RUN-} ]] || exit 4",
        f"    say $'\\n'\"next: fetch one of its forms, {_LISTED}:\"",
        '    cmd cd \\~/dfr-setup "&&" "./dfr-fetch$STEM" clone; exit 2; } >&2',
        # Not whole: said by the state of the host's command, read now (rank 12 (1)): no answer
        # (Pending, Delayed, Undeliverable: the host's SSM agent is not online, or the host is
        # stopped) or not done (InProgress) in the waiter's time, each with next: and its line again,
        # on lines that fit 76 columns with a whole instance ID and the longest state;
        # else came incomplete, and the host's error is above only when it wrote one. Exit 1. Under
        # DFR_RUN no next: and the state in the exit status, which dfr-run's own next: follows (A-S2,
        # UX-1, UX-8 of batch A's review): 1 cut (run it again), 6 no answer, 7 not done, 5 the host's
        # error (its own next: stands: running it again fails the same way). SSM_STATUS: Session
        # Manager's state of the command (the clone's word for it); EXIT_CODE: dfr-fetch's; ONCE:
        # when to run it again.
        "  SSM_STATUS=$(got Status); MESSAGE=\"$NAME came incomplete: nothing saved\" EXIT_CODE=1 ONCE=; case $SSM_STATUS in",
        f"    Pending|Delayed|Undeliverable) MESSAGE=\"no answer from $I in {SSM_WAITER}: its SSM agent is not"
        " online,\"$'\\n'\"or the host is stopped (Session Manager: $SSM_STATUS): nothing saved\" EXIT_CODE=6"
        " ONCE=\" once the host answers\";;",
        f"    InProgress) MESSAGE=\"$I did not finish $NAME in {SSM_WAITER}\"$'\\n'\"(Session Manager: InProgress):"
        " nothing saved\" EXIT_CODE=7 ONCE=\" once it finishes\";;",
        "    *) [[ -z $ERR || $ERR == None ]] || MESSAGE+=\"; the host's error is above\" EXIT_CODE=5;;",
        "  esac; say $'\\n'\"$MESSAGE\" >&2; [[ -z ${DFR_RUN-} ]] || exit $EXIT_CODE",
        "  [[ -z $ONCE ]] || { say $'\\n'\"next: run it again$ONCE:\"",
        '    cmd cd \\~/dfr-setup "&&" "./dfr-fetch$STEM" "$FORM"; } >&2',
        "  exit 1; }",
        "printf '%s\\n' \"$OUT\" >\"$NAME\"",
        '[[ -z ${DFR_RUN-} ]] || { say $\'\\n\'"dfr-run: got $NAME from $I ($R)"; exit 0; }',
        'echo $\'\\n\'"dfr-fetch: dfr $WORDS on $I ($R),"',
        # Folded: a rehearsal's long name made it 79 columns.
        'say "saved as $NAME (complete)"; echo',
        "awk '/^(if|exec) /{exit} f || /^REGION=/{f=1;print}' \"$NAME\"",
        'RUN=${NAME#dfr-}',
        # The R4 shape, as every other block (ADM-19); the values stay as the file has them, the
        # person is about to read it.
        "say $'\\n'\"next: read it:\"",
        # The ~ is printed for the operator to type: escaped, not quoted (SC2088).
        # Each command its own block, the run line under then: (R4, R8): less reads the terminal,
        # so a paste of both at once (bash before 5.1 has no bracketed paste: a Mac's 3.2) fed the
        # run line to less as keys, and it never ran (OPV-1 of the packed transport's review).
        'cmd less \\~/dfr-setup/"$NAME"',
        'say "then: run that copy:"',
        'cmd cd \\~/dfr-setup "&&" ./dfr-run "${RUN%.sh}" --local',
    ]) + "\n"


# What each form's script creates, as dfr-run says it before it asks (S24); the teardown script
# lists what it would delete itself, then asks for its own word (D38).
RUN_SUMMARIES = {
    # "or updates": a run again writes the stream's settings, the CDC role's trust and policy, the
    # base policy and the group's parameters again (re-test Q-26). True for every mode: one that
    # makes no clone has no group.
    "prepare": "it creates or updates: the Kinesis stream, the CDC role and stream, the host's base policy "
               "and, for a MySQL clone, its parameter group",
    # One name for the secret, the step's (ADM-13). Each with the condition the script makes it on
    # (re-test Q-36): a secret only in place of an RDS-managed one (the original's is), a policy
    # only for a secret or IAM (a password from the env file needs none).
    "clone": "it creates: the clone and its instance (they cost from now on), its own admin user secret if a "
             "configured one is RDS-managed, the host's target policy for a secret or IAM, a security group if "
             "the host cannot reach the clone; it pins cutover_at and writes the host's config.d/50-clone.yaml",
    # A database that exists now (target.existing, batch F): nothing of the database's own changes;
    # a policy only for a secret or IAM, as the clone's (re-test Q-36).
    "access": "it reads the database and changes none of its settings: it writes the host's target policy for "
              "a secret or IAM, adds one tagged ingress rule only with INGRESS_GROUP=, and records the access on "
              "the host",
    "stream": "it creates: a new CDC stream; FAILED ones are listed, DELETE_FAILED=yes deletes them",
    "teardown": "it lists what it would delete, then asks you to type teardown",
}
# A form dfr-run does not know (one word of lower-case letters, a form a newer host adds: the
# no-clone spec's Q2, b): its script is shown and asked for as a known one's, with this in place of
# what it creates ($script: dfr-NAME.sh, the copy here): how to read it first, at the question that
# would run it (F5 of its review: no screen of dfr-run has a less line).
NEW_FORM_SUMMARY = ("this dfr-run does not know what it creates: to read it first, answer no, then less"
                    " ~/dfr-setup/$script")


def run_script() -> str:
    """``~/dfr-setup/dfr-run``: ``./dfr-run NAME [--yes] [--local]`` (S24) gets ``dfr-NAME.sh``
    from the host through ``dfr-fetch`` (``DFR_RUN=1``; ``--local``: the copy already fetched,
    with its fetch time), shows its first line, the values as the run will use them
    (``NAME=value``, ``(set by you)`` when the environment or the run line gives it) and what it
    creates, asks ``Type yes to run dfr-NAME.sh`` on stderr in a terminal (teardown: the script
    asks its own word, and ``--yes`` passes ``TEARDOWN=yes``), then runs it under bash with
    pipefail and adds its output to ``NAME.log``, each run after a line that names it and its time
    (``# ./dfr-run clone, 2026-12-11 09:41 UTC``); its exit status is the script's, not tee's.
    Without a terminal and without ``--yes``: ``dry run: nothing ran`` and the confirmed command,
    exit 2; it runs what was shown: the values set by you on its line, ``--local`` kept. Anything
    but ``yes`` at the question: nothing ran, exit 0. A NAME of no form is the usage (exit 2). A fetch that fails runs
    nothing (exit 1) and names a whole copy fetched before, or, with none here, after dfr-fetch's
    exit 1 (no answer, not finished, cut), ``next:`` with its line again; a NAME whose dfr-fetch is not here
    (a rehearsal's stem mistyped, or not prepared yet) too. A form it does not know, taken as
    dfr-fetch takes one (a form a newer host adds), runs as a known one other than the teardown
    does, with ``NEW_FORM_SUMMARY`` for what it creates; when the host has no such form, or what
    came is no script (dfr-fetch's exit 4 under ``DFR_RUN``), nothing ran and, unless a whole copy
    is here to offer as for any failed fetch, the forms it knows under next:, exit 2. One file for
    every configuration:
    NAME carries a rehearsal's stem (``clone-rehearsal``). Its body is one function its last line
    calls, so bash has read all of it before it runs anything (the preparation script it runs
    writes dfr-run again). The script gets dfr-run's stderr, the terminal, on fd 4 (the live wait
    line). The preparation's old name, ``setup`` (S7, ``runnable.FETCH_ALIASES``), runs its own
    files, ``dfr-setup.sh`` and ``setup.log``, as an earlier bootstrap block saved them, with one
    note on stderr that names the new command; the usage names the forms only.

    Its screen is in sections one blank line apart (R-B): where it got the script, the script's
    first line, the values (indented 2 under their heading), what it creates, the question or the
    dry run, then the run line and the script's own sections. On a terminal without NO_COLOR
    (R-C) each value is cyan (``NAME=`` and ``(set by you)`` plain), and it passes
    ``DFR_COLOR=1`` so that the script colors its marks and its next: (the teardown's: also the
    word to type); NAME.log gets the output with the escapes taken out (sed -u, which writes each
    line at once and ignores Ctrl-C as tee does, and reads bytes, LC_ALL=C). The
    terminal's copy goes through cat to dfr-run's own stdout (tee opens no path to it again), and
    dfr-run ends once the log is whole; one pipeline keeps the script's exit status."""
    summaries = [f'    {_with_aliases(form)}) summary="{text}";;' for form, text in RUN_SUMMARIES.items()]
    # The note and the usage start with a blank line, as the rest of its screen (R-B 1; the review
    # of 2026-12-08, PASTE-5, F5, L5): what follows the note starts with one of its own.
    notes = [f'  [[ $form != {old} ]] || say $\'\\n\'"note: ./dfr-run $name is now ./dfr-run ${{name/{old}/{new}}}" >&2'
             for old, new in FETCH_ALIASES.items()]
    return "\n".join([
        "#!/usr/bin/env bash",
        TOOLS_LINE,
        "# ./dfr-run NAME [--yes] [--local]: get dfr-NAME.sh, show it, ask, run it.",
        "set -euo pipefail",
        _PAINT,
        *_SAY,
        *_CMD,
        "run() {",
        # One name for each use (STYLE rule 45): arg, the arguments' loop, count of the NAMEs given;
        # once, state, line (the values' loop, with key, value, color and by_you) and answer below;
        # code, the exit status dfr-fetch gives (its EXIT_CODE), then the script's (the scripts' aws
        # and waited say code too: a status is a state, Session Manager's or a stream's).
        "  local name='' yes='' here='' arg count=0 once state line key value color by_you answer summary=''"
        " own=() code=0 cut='' esc off=",
        '  for arg; do',
        '    case $arg in --yes) yes=1;; --local) here=1;; *) name=$arg; ((++count));; esac',
        "  done",
        # script: dfr-NAME.sh, the copy here; fetcher: the dfr-fetch of its configuration.
        '  local form=${name%%-*} script=dfr-$name.sh fetcher=./dfr-fetch',
        # summary: what the form's script creates, the generic one for a form it does not know
        # (taken as dfr-fetch takes it: a newer host's); no summary, no such form (none, upper case,
        # a leading -).
        '  case $form in',
        *summaries,
        f"    {'|'.join((_NOT_A_FORM, *NOT_FETCHED))}) ;;",
        f'    ?*) ((${{#form}} > {FORM_MAX})) || summary="{NEW_FORM_SUMMARY}";;',
        "  esac",
        # The forms in prose, as _LISTED names them (a test takes a later form out of it and finds the
        # usage of tools 5 before it: the no-clone spec's golden test).
        '  [[ $count == 1 && $summary && $name != */* ]] || { say $\'\\n\'"usage: ./dfr-run NAME [--yes] [--local],'
        f' which runs dfr-NAME.sh: {_LISTED}" >&2; exit 2; }}',
        *notes,
        '  cd "$(dirname "$0")"',
        "  unset DFR_TOOLS_ONLY",
        '  [[ $name != *-* ]] || fetcher=./dfr-fetch-${name#*-}',
        # again OPTION...: this command, to paste, with the values set by you (own); fetched: when
        # the copy here was fetched (stamp), its date left out on the day (STYLE rule 4, ADM-17).
        '  again() { cmd cd \\~/dfr-setup "&&" ${own[@]+"${own[@]}"} ./dfr-run "$name" "$@"; }',
        "  fetched() { local stamp; stamp=$(date -u -r \"$script\" +'%F %H:%M UTC');"
        " echo \"${stamp#\"$(date -u +%F) \"}\"; }",
        # whole: the copy here ends in its last line, past the blank line the AWS CLI's text output
        # adds after the script's own.
        "  whole() { [[ -e $script && \"$(awk 'NF{l=$0}END{print l}' \"$script\")\" == *'# dfr-end' ]]; }",
        # Ctrl-C before the script runs: nothing ran, said so (STYLE rule 8), apart from the line the
        # ^C ended (R-B). Taken off before it runs: the script says its own, and dfr-run then ends
        # with its status.
        "  trap 'echo; echo; say \"stopped (Ctrl-C): nothing ran\"; exit 130' INT",
        # dfr-fetch saves only a whole script: a copy fetched before is still there. Its exit 3:
        # Session Manager refused the call, and dfr-fetch said why and what to do first (renew the
        # credentials when that is why): a copy here would fail the same way. Else the host's error
        # is above (ADM-17). Its exit 4: the host has no such form, or what came is no script
        # (dfr-fetch said which): exit 2, a usage error, as dfr-fetch's; a whole copy here is offered
        # as for any fetch that failed, else the forms it knows (the stem kept).
        # Each part of its screen apart (R-B): dfr-fetch's blank line first, then a blank line before
        # each of what follows; its values indented by 2. A dfr-fetch that is not here (a stem
        # mistyped, or a rehearsal not prepared yet) is said so, not bash's error (F6 of the review).
        '  [[ $here || -e $fetcher ]] || { say $\'\\n\'"nothing ran: $fetcher is not here (the preparation of its configuration'
        ' writes it)" >&2; exit 1; }',
        '  [[ $here ]] || DFR_RUN=1 "$fetcher" "$form" || code=$?',
        '  if [[ $code == 3 ]]; then again >&2; exit 1',
        '  elif [[ $code != 0 ]]; then',
        "    { echo $'\\nnothing ran'; if whole; then say \"to run the copy fetched at $(fetched) instead:\"; again --local",
        f"      elif [[ $code == 4 ]]; then say $'\\n'\"next: run one of its forms, {_LISTED}:\"",
        '        cmd cd \\~/dfr-setup "&&" ./dfr-run "clone${name#"$form"}"',
        # No whole copy here, and dfr-fetch said why: 1, what came was cut; 6, the host gave no
        # answer; 7, it did not finish (rank 12 (1) of the benchmark review): the line that runs it
        # again, said for that state. 5 (the host's own error, whose next: stands; a shell without
        # the decoders): none, since it would fail the same way (A-S2, UX-1, A-C2 of batch A's review).
        "      elif [[ $code == [167] ]]; then once=; [[ $code != 6 ]] || once=' once the host answers'",
        "        [[ $code != 7 ]] || once=' once it finishes'; say $'\\n'\"next: run it again$once:\"; again; fi;"
        " } >&2",
        '    [[ $code != 4 ]] || exit 2; exit 1',
        "  fi",
        "  if ! whole; then",
        '    state="is not here"; [[ ! -e $script ]] || state="is incomplete"',
        '    say $\'\\n\'"$script $state: nothing ran; to get it and run it:" >&2; again >&2; exit 1',
        "  fi",
        '  [[ -z $here ]] || { echo; say "dfr-run: $script, the copy fetched at $(fetched)"; }',
        "  sed -n '2s/^# //p' \"$script\" | fold -s -w 74 | sed 's/ *$//; s/^/# /'",
        # The values as the run resolves them: NAME="${NAME:-DEFAULT}" is the environment's, else
        # DEFAULT, shown without the backslashes that escape it (_default: each escapes the character
        # after it; the view's other lines hold none). Not in a pipe: own, the ones set by you, goes
        # into the confirmed command. A heading says what they are, and an empty one gets its note
        # (the line above it in the script), which says what empty means (ADM-14).
        # Each NAME=value line pastes in front of ./dfr-run as it is (V2 of 2026-12-08), in bash and
        # in zsh: a value bare when it is plain (shlex.quote's safe characters) and zsh expands
        # nothing in it (no = first and no :=, its EQUALS expansion: =ls would read /bin/ls; the
        # review of V1-V7, COPY-3), else in single quotes, or printf %q's form when it holds one;
        # the record's fixed lines (setup_forms._fixed) are quoted the same way: as they are. One
        # with spaces is one shell word however long (its line cannot be broken and still paste).
        # On a terminal (not with NO_COLOR) the heading is bold and each value colored, NAME= and
        # (set by you) plain (R-C, V1), its color: the script's cyan (color=36), yours yellow (33),
        # one still to fill, a <placeholder> (guard's) or an empty default without a note, red (31).
        # esc: an escape's start (local, unset until a terminal sets it: an esc of the environment
        # would be printed, COPY-2), off: its end.
        # paint: a terminal, no NO_COLOR, and not a dumb one (TERM=dumb, STYLE rule 3; the packed
        # transport's extra 1): DFR_COLOR stays empty for the script otherwise.
        "  ! paint || esc=$'\\e[' off=$'\\e[m'",
        "  echo $'\\n'\"${esc:+${esc}1m}the values it runs with (NAME=value in front of ./dfr-run changes one):$off\"",
        "  local pattern='^([A-Z0-9_]+)=\"\\$\\{[A-Z0-9_]+:-(.*)\\}\"$' note=",
        "  while IFS= read -r line; do",
        "    key=${line%%=*} value=${line#*=} color=36 by_you=",
        '    if [[ $line =~ $pattern ]]; then',
        "      value=${BASH_REMATCH[2]}",
        '      if [[ ${!key-} ]]; then value=${!key} color=33 by_you=1; own+=("$key=$(printf %q "$value")")',
        '      elif [[ -z $value && $note ]]; then echo "  $note"; fi',
        "      if [[ $value == *\\'* ]]; then value=$(printf %q \"$value\")",
        "      elif [[ -z $value || $value == *[!A-Za-z0-9_./:@%+,=-]* || :$value == *:=* ]]; then"
        " value=\"'$value'\"; fi",
        "    fi",
        # Red: still to fill, a '<...>' (guard's), the fixed lines' too, or an empty default with no
        # note above it. An empty value with its note says what empty means, and an empty fixed line
        # the run line cannot change: the script's (the packed transport's extra 2; _variable gives
        # every empty default its note).
        "    [[ $value != \\'\\<*\\>\\' && ( $value != \"''\" || $note || $line != *':-}\"' ) ]] || color=31",
        # A value set by you: "(set by you)" after it, on a line of its own (indent 4) when the line
        # would pass 76 columns (2 + NAME + = + value + 15: NAME and value as shown 59 or more; the
        # value alone is one word; the review of 2026-12-08, L6): cut, the 59th character, if any,
        # puts a newline and a space before the note's 3 spaces.
        '    [[ $line == "#"* ]] || { cut=$key$value; cut=${cut:58:1}',
        '      echo "  $key=${esc:+$esc${color}m}$value$off${by_you:+${cut:+$\'\\n\' }   (set by you)}"; }',
        '    note=; [[ $line != "# "* ]] || note=$line',
        "  done < <(awk '/^(if|exec) /{exit} f || /^REGION=/{f=1;print}' \"$script\" | sed 's/\\\\\\(.\\)/\\1/g')",
        "  say $'\\n'\"$summary\"; echo",
        '  if [[ $form == teardown ]]; then',
        '    [[ -z $yes ]] || export TEARDOWN=yes',
        '  elif [[ -z $yes ]]; then',
        "    if [ ! -t 0 ]; then",
        '      echo "dry run: nothing ran"',
        "      say $'\\n'\"next: run $script, confirmed:\"",
        '      again --yes ${here:+--local}',
        "      exit 2",
        "    fi",
        "    printf 'Type yes to run %s: ' \"$script\" >&2",
        # An end of input (Ctrl-D) echoes no newline: one first, so that the refusal is apart (L4).
        "    read -r answer || { answer=; echo >&2; }",
        # Not a dead end (NS17): the copy fetched, to read, and its run line.
        '    if [[ $answer != yes ]]; then',
        "      echo $'\\nnothing ran: yes was not typed'; say \"to run this copy later (it is ~/dfr-setup/$script):\"",
        "      again --local; exit 0",
        "    fi",
        "  fi",
        # Where the output is kept, said before it runs (the verdict stays the last line, ADM-29),
        # on the terminal only: the log is the script's own output. One line of 67 columns for the
        # preparation (V2-18 of the visual style v2: "its output goes to ... too" wrapped "too").
        '  say "dfr-run: running $script (logged to ~/dfr-setup/$name.log)"; echo',
        # NAME.log keeps every run, each after a line that says which and when (a blank line before
        # it from the second run on): the log of the run before is not lost (qw18 of the benchmark
        # review of 2026-12-09).
        "  { [[ ! -s $name.log ]] || echo; echo \"# ./dfr-run $name, $(date -u +'%F %H:%M UTC')\"; } >>\"$name.log\"",
        "  trap - INT",
        # tee, sed and cat ignore Ctrl-C: the script's verdict after a stop reaches the screen and the
        # log (CRIT-02). The script colors its marks when dfr-run's screen is a terminal (DFR_COLOR,
        # set for each run, empty without one or with NO_COLOR; R-C). tee gives the screen its
        # output as it comes, through cat on the stdout it got (no path opened again: /dev/fd/1 of a
        # socket or of another user's terminal cannot be on Linux, PASTE-4), and the log, without
        # the escapes, to sed -u, which writes each line as it comes (a hang-up keeps what was
        # printed, PASTE-1). sed keeps cat's pipe (2>&1, its errors on the screen), so that cat, and
        # dfr-run with it, ends only once the log has every line. sed reads bytes (LC_ALL=C): in a
        # UTF-8 locale a Mac's sed stops at a byte that is not UTF-8 ("RE error: illegal byte
        # sequence"), and tee, and the script with it, then died of SIGPIPE (V2-18).
        '  DFR_COLOR=${off:+1} AWS_DEFAULT_OUTPUT=json bash "$script" 4>&2 2>&1 |',
        "    (trap '' INT; tee >(LC_ALL=C sed -u $'s/\\e[^m]*m//g' 2>&1 >>\"$name.log\") | cat) || code=$?",
        '  exit "$code"',
        "}",
        'run "$@"',
    ]) + "\n"


# The clone must be taken after the forward CDC drained (runbook b, D62): a clone created on a
# preparation day misses every update made after it, which the baseline row count cannot see.
# So it has a script of its own, dfr setup clone, run on the cut over day. No command line may hold
# an unquoted <placeholder>: bash reads <name> as a redirection. The values left to fill in are
# variables at the top, which the script refuses to run with.
RDS_FAMILY = "<mysql8.0-or-mysql8.4>"
HOST_INSTANCE = "<replicator-instance-id>"
HOST_GROUPS = "<replicator-security-group-ids>"
RESTORE_TIME = "<after-the-forward-cdc-drained>"
HOST_CONFIG = SERVICE_CONFIG                  # the service's configuration file
# The stop when the host has no security group of its own names one: a value only the operator knows.
OWN_GROUP = "<security-group-id>"


# Inside a bash double-quoted string these still mean something: escaped with a backslash.
_DOUBLE_QUOTED = re.compile(r'["\\$`]')
# A control character (C0, DEL, C1) would end the line (a newline: the rest is a command) or
# reach the operator's terminal as it is (an escape sequence).
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
# A backslash escape is safe only after an ASCII character: in a Shift_JIS, Big5, GBK or GB18030
# locale bash reads the 0x5C of \\$ as the second byte of the character before it (review of F1).
_NOT_PRINTABLE_ASCII = re.compile(r"[^\x20-\x7e]")
# What "${NAME:-value}" cannot hold whatever the escaping (finding F1): bash 3.2 (a Mac's) keeps
# the backslash of \} (bash 5 drops it) and of \', and reads a lone ' as an open quote; and a
# character that is not printable ASCII.
_NOT_A_DEFAULT = re.compile(r"[^\x20-\x7e]|[}']")


def _in_quotes(text: str) -> str:
    """``text`` for inside a bash double-quoted string, read back as it is: ``\\ " $`` and the
    backquote escaped with a backslash, so that nothing in it expands (the script's own ``$NAME``
    go around it, never in it). Every value that is not a constant of this code goes through it
    there (finding F1). ValueError for a control character."""
    if _NOT_PRINTABLE_ASCII.search(text):
        raise ValueError(f"only printable ASCII goes into an admin script's quotes: {text!r}")
    return _DOUBLE_QUOTED.sub(lambda found: "\\" + found.group(), text)


def _comment(text: str) -> str:
    """``text`` for a comment line of a script, as it is: a newline in it would make the rest a
    command. ValueError for a control character (finding F1)."""
    if _CONTROL.search(text):
        raise ValueError(f"a control character cannot go into an admin script: {text!r}")
    return text


def _default(value: str) -> str:
    """``value`` for ``"${NAME:-value}"``, escaped as ``_in_quotes`` does. ValueError for a ``}``,
    a ``'`` or a character that is not printable ASCII (``_NOT_A_DEFAULT``): the callers' values are checked before
    (the configuration, IMDS, the teardown record), so this is a guard."""
    if _NOT_A_DEFAULT.search(value):
        raise ValueError(f"a value at the top of an admin script holds only printable ASCII, without }} or ': {value!r}")
    return _in_quotes(value)


def paste_word(value: str) -> str:
    """``value`` as dfr-run's values view shows it (V2 of 2026-12-08), so that ``NAME=value``
    pastes in front of ``./dfr-run`` in bash and in zsh as it is: shlex.quote's form, single
    quotes also around a value zsh would expand in an assignment (``=`` first or a ``:=``, its
    EQUALS expansion: ``=ls`` reads ``/bin/ls``; the review of V1-V7, COPY-3)."""
    word = shlex.quote(value)
    if word == value and (value.startswith("=") or ":=" in value):
        return f"'{value}'"
    return word


def _variable(name: str, value: str, note: str = "") -> list[str]:
    """A value at the top of the script, which the run line can override (``HOST_GROUPS=sg-x
    ./dfr-run clone``). Its note goes on the line above it, so that the values view (``sed -n
    '/^REGION=/,/^if /p'``) stays within 76 columns too (H15). The value is escaped (``_default``):
    dfr-run shows it as it is, and runs nothing it holds (finding F1). An empty value needs its
    note, which says what empty means (ADM-14): dfr-run shows it in the script's color, not as one
    still to fill (red), and ValueError without one (the packed transport's extra 2)."""
    if not value and not note:
        raise ValueError(f"an empty value at the top of an admin script needs a note that says what empty means: {name}")
    return [*([f"# {note}"] if note else []), f'{name}="${{{name}:-{_default(value)}}}"']


# A configuration's path, as the scripts hold it as it is: refused unless plain (finding F1). The
# rule is runnable's, which the admin shell's blocks follow too (admin_shell_setup).
_plain_path = plain_path
# A value known only when the script runs, inside a printed command: @NAME@ becomes ${NAME}.
_MARK = re.compile(r"@([A-Z_]+)@")
_PLAIN_WORD = PLAIN_WORD


def _bash_word(word: str) -> str:
    """``word`` as bash reads it back: as it is when it needs nothing, a marker filled in. A ``~``
    in front (``~/dfr-setup``) is printed for the operator to type, so it is escaped, not quoted
    (ShellCheck reads a quoted one as a tilde meant to expand, SC2088)."""
    if _PLAIN_WORD.fullmatch(word):
        return word
    if word.startswith("~") and _PLAIN_WORD.fullmatch(word[1:]):
        return "\\" + word
    if _MARK.search(word):
        escaped = re.sub(r'(["\\$`])', r"\\\1", word)
        return '"' + _MARK.sub(lambda m: "${" + m.group(1) + "}", escaped) + '"'
    return "'" + word.replace("'", "'\\''") + "'"


def _cmd(command: Command | str) -> str:
    """The bash line that prints ``command`` as it runs, wrapped per R5 (the script's ``cmd``)."""
    return "cmd " + " ".join(_bash_word(word) for word in split_words(_text(command)))


def _blk(*commands: Command | str) -> str:
    """The bash line that prints ``commands`` as one block to copy, between copy markers when they
    take 2 lines or more (the script's ``blk``; R-A, the packed transport's extra 5). A command that
    asks (``runnable.asks``) can only be its last: pasted with a line after it, it would read that
    line as its answer, so a block that has one earlier is refused here, where the script is made
    (``_steps`` cuts the block instead)."""
    for command in commands[:-1]:
        if asks(command if isinstance(command, Command) else Command(command)):
            raise ValueError(f"{_text(command)!r} asks, so it is the last line of its block: _steps cuts it")
    return 'blk "$(' + "; ".join(_cmd(command) for command in commands) + ')"'


def _text(command: Command | str) -> str:
    return command.text if isinstance(command, Command) else command


def _steps(*commands: Command, indent: str = "") -> list[str]:
    """The bash lines that print ``commands`` as blocks to copy, in their order, each cut after a
    command that asks (``output.steps``, the host's rule: such a command is the last line of its
    block); the first block goes under the caller's label line, each later one under ``then:``
    with the machine's tag and what its step does (``then: [host] start replication:``, as an
    item's on the host's screens, ``output.step_note``). ``indent``: the lines' place in the
    script."""
    from .output import step_note, steps, tag

    lines: list[str] = []
    groups = steps(commands)
    for number, (where, group) in enumerate(groups):
        if number:
            said = step_note(groups[number - 1][1][-1], group[0])
            lines.append(f'{indent}say "" "" "then: {tag(where)}{" " + said if said else ""}:"')
        lines.append(indent + _blk(*group))
    return lines


def _secret_arns(cfg: ReplicatorConfig) -> list[str]:
    """The target's secrets. The one that is the original's admin user secret (the default setup,
    one account: dfr configure's) is replaced by the clone's own on the cut over day; the script
    works out which (a dedicated account's secret stays as it is)."""
    return sorted({c.secret_arn for c in (cfg.target.credentials, cfg.target.admin_credentials)
                   if c is not None and c.secret_arn})


def _credential_secrets(cfg: ReplicatorConfig) -> list[tuple[str, str, str]]:
    """(key, bash variable, secret ARN) of each credential that holds a secret."""
    return [(name, variable, c.secret_arn) for name, variable, c in (
        ("credentials", "CREDENTIALS_SECRET", cfg.target.credentials),
        ("admin_credentials", "ADMIN_SECRET", cfg.target.admin_credentials)) if c is not None and c.secret_arn]


def _target_kind(cfg: ReplicatorConfig) -> tuple[str, str, str, str]:
    """The fallback target's describe kind, its list in the answer, its variable and the field
    with its creation time: an Aurora clone, or an RDS instance restored to a point in time."""
    if cfg.target.platform == "rds":
        return "instance", "DBInstances", "$FALLBACK_INSTANCE", "InstanceCreateTime"
    return "cluster", "DBClusters", "$FALLBACK_CLUSTER", "ClusterCreateTime"


def target_policy(cfg: ReplicatorConfig, n: Names) -> dict[str, Any]:
    """The host's target policy (``dsql-fallback-replicator-target-<h8>``, D12): the target's
    secrets and, with IAM database authentication, rds-db:connect on the target; nothing else. The
    clone script writes it once the target exists: its resource id, and its own admin user
    secret, are known only then. The base policy of the preparation holds the rest."""
    statements: list[dict[str, Any]] = []
    secrets = _secret_arns(cfg)
    if secrets:
        statements.append({"Sid": "TargetSecrets", "Effect": "Allow", "Action": ["secretsmanager:GetSecretValue"],
                           "Resource": secrets})
    if _iam_auth(cfg):
        statements.append(target_iam_statement(cfg, n, _resource_id(cfg)))
    return {"Version": "2012-10-17", "Statement": statements}


# The clone script's answers of AWS that reach the host (security review F3): Session Manager runs the host's
# commands as root, with the endpoint inside a bash -c and each value inside single quotes, so a
# value that is not what AWS gives (a host name, a Secrets Manager ARN) stops the script before.
HOST_NAME_PATTERN = r"^[A-Za-z0-9-]{1,63}(\.[A-Za-z0-9-]{1,63})*$"
SECRET_ARN_PATTERN = r"^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@!-]+$"
# The answers that go into a sed script: the target's resource id (the clone script's
# s/<DbClusterResourceId>/.../g) and the stream's KMS key (the preparation script's s|@KMS_KEY_ARN@|...|).
# A /, a |, a space or a newline in one would end the s command, and sed would read the rest as
# flags (w writes a file) or as commands (GNU sed's e runs one), so neither may hold them.
RESOURCE_ID_PATTERN = r"^(cluster|db)-[A-Za-z0-9]{1,255}$"
KMS_KEY_ARN_PATTERN = r"^arn:aws[a-z-]*:kms:[a-z0-9-]+:[0-9]{12}:key/[A-Za-z0-9-]+$"


def _valid_lines() -> list[str]:
    """``valid``: an answer of AWS that goes to the host or into a sed script, as it must be (a
    pattern, a length), else the script stops there, saying what is done and what is not; the
    trap then says to run it again. The value is shown as one word, each character that no ARN or
    host name has a ``?`` (spaces, quotes, ``$``, newlines), with its end kept when it is longer
    than 70 (where an ARN differs), so the line pastes (H15)."""
    return [
        "valid() {   # VALUE REGEX MAX WHAT IS",
        '  [[ ${#1} -gt $3 || ! $1 =~ $2 ]] || return 0',
        '  local shown; shown=$(printf %s "$1" | LC_ALL=C tr -c "A-Za-z0-9.:/_+=@!-" "?")',
        '  ((${#shown} <= 70)) || shown="...${shown: -67}"',
        '  say "" "" "$4, $shown, is not $5" >&2',
        "  exit 1",
        "}",
    ]


# What a refused answer of AWS in the clone script did not do (security review F3); the verdict after it says
# where it stopped and that the ✓ steps above are done.
_NOTHING_SENT = "nothing was sent to the host"


def _valid(value: str, pattern: str, longest: int, what: str, done: str, indent: str = "") -> list[str]:
    """The ``valid`` line of ``value`` (a bash word, such as ``$ENDPOINT``)."""
    return [f"{indent}valid \"{value}\" '{pattern}' {longest} \"{what}\" \\", f'{indent}  "{done}"']


def _target_policy_lines(cfg: ReplicatorConfig, n: Names, target: str, *, instance: bool, policy: str) -> list[str]:
    """The target policy, now that the target exists: with rds-db:connect on it (IAM database
    authentication; its resource id was unknown at preparation), and with its own admin user
    secret. An RDS-managed secret rotates its own cluster's password (every 7 days by default):
    the original's secret, which the clone's admin user matches at first, stops matching the
    clone at its first rotation, and run could no longer connect. Only a secret of the
    configuration that is the original's admin user secret (or an RDS-managed one, of an earlier
    clone) is replaced: a dedicated account's secret stays. ``OLD_SECRETS`` and ``SECRET_ARN`` are
    what the host step writes.

    Two parts since batch F (the no-clone spec's NC-25, its plan's G2-C), the clone's bytes as they
    were: the clone's secret swap (``_secret_swap_lines``), then the policy itself
    (``_put_target_policy_lines``), which the access script of a database that exists now uses
    without the swap (``setup_access``)."""
    iam, secrets = _iam_auth(cfg), _secret_arns(cfg)
    if not (iam or secrets):
        return []
    lines = ['WHERE="at the host\'s target policy"; EDITS=""']
    if secrets:
        lines += _secret_swap_lines(cfg, target, instance=instance)
    return lines + _put_target_policy_lines(cfg, n, target, instance=instance, policy=policy)


def _secret_swap_lines(cfg: ReplicatorConfig, target: str, *, instance: bool) -> list[str]:
    """The clone's own admin user secret in place of the original's (``_target_policy_lines``):
    ``ORIGINAL_SECRET``, ``OLD_SECRETS``, ``SECRET_ARN`` (``--manage-master-user-password`` on the
    clone when it has none) and the ``EDITS`` that put it in the policy. The clone's only: never
    the access script's, which changes nothing of a database dfr did not make (NC-25, NC-29)."""
    kind = "instance" if instance else "cluster"
    plural = "DBInstances" if instance else "DBClusters"
    # Its owner as _made_lines names it: the clone, or the restored instance on RDS (ADM-13).
    owner = "the clone's" if cfg.target.platform == "aurora" else "the restored instance's"
    source_kind, source = ("instance", "$SOURCE_INSTANCE") if cfg.target.platform == "rds" else \
        ("cluster", "$SOURCE_CLUSTER")
    secret = f"rds_get {kind} \"{target}\" '{plural}[0].MasterUserSecret.SecretArn'"
    status = "DBInstanceStatus" if instance else "Status"
    return [
        f"ORIGINAL_SECRET=$(rds_get {source_kind} \"{source}\" "
        f"'{'DBInstances' if source_kind == 'instance' else 'DBClusters'}[0].MasterUserSecret.SecretArn')",
        'OLD_SECRETS=""',
        *[f"{variable}={shlex.quote(secret)}" for _, variable, secret in _credential_secrets(cfg)],
        f"for S in {' '.join('$' + variable for _, variable, _ in _credential_secrets(cfg))}; do",
        '  if [[ $S == "$ORIGINAL_SECRET" || $S == *":secret:rds!"* ]]; then OLD_SECRETS="$OLD_SECRETS $S"; fi',
        "done",
        'SECRET_ARN=""',
        'if [[ -n $OLD_SECRETS ]]; then',
        f"  SECRET_ARN=$({secret})",
        '  if [[ $SECRET_ARN == None ]]; then',
        f'    aws rds modify-db-{kind} --db-{kind}-identifier "{target}" --manage-master-user-password \\',
        '      --apply-immediately --region "$REGION" >/dev/null',
        f'    wait_until 30 available "{target}" rds_get {kind} "{target}" \'{plural}[0].{status}\'',
        "  fi",
        f'  wait_until 15 "available*active" "{owner} admin user secret" rds_get {kind} "{target}" \\',
        f"    '{plural}[0].[{status},MasterUserSecret.SecretStatus]'",
        f"  SECRET_ARN=$({secret})",
        *_valid("$SECRET_ARN", SECRET_ARN_PATTERN, 2048, f"the admin user secret of {target}",
                f"a Secrets Manager ARN: {_NOTHING_SENT}", indent="  "),
        # Its name is enough to know it: the whole ARN is in what the host is given.
        f'  step ✓ "{owner} own admin user secret ${{SECRET_ARN##*:secret:}}, in place of the original\'s"',
        "else",
        # The summary's condition, in its words (re-test Q-36): the original's secret is RDS-managed too.
        '  step · "the configuration\'s secrets stay: none is RDS-managed"',
        "fi",
        'for S in $OLD_SECRETS; do EDITS="${EDITS:+$EDITS;}s|$S|$SECRET_ARN|g"; done',
    ]


def _put_target_policy_lines(cfg: ReplicatorConfig, n: Names, target: str, *, instance: bool, policy: str,
                             key_lines: Sequence[str] = (), read_resource_id: bool = True,
                             granted_note: str = "") -> list[str]:
    """The target policy put on the host's role (``_target_policy_lines``' second part): with IAM
    database authentication the target's resource id read (``read_resource_id``; the access script
    read it with the rest of the database's facts) and checked (``valid``) and the sed edit that
    puts it in, the document from a heredoc through ``sed -e "$EDITS"``, ``put-role-policy`` and the
    ✓ line. ``key_lines`` (the access script's): statement lines first in the document, each ending
    in a comma, which the edits fill in or delete (kms:Decrypt on a secret's customer managed key,
    NC-58); ``granted_note``: what the ✓ line adds for them (a bash word, ``$KEY_NOTE``). The
    caller sets ``EDITS`` first. The same document on every run: running it again puts it again."""
    iam = _iam_auth(cfg)
    lines: list[str] = []
    if iam:
        # g: every IAM user's ARN is on the statement's one line.
        if read_resource_id:
            describe = _describe_resource_id(cfg, target, '"$REGION"')
            lines += [f"RESOURCE_ID=$({describe[0]}", f"{describe[1]})",
                      # Into sed's script: a / or a newline in it would end the s and add flags or commands.
                      *_valid("$RESOURCE_ID", RESOURCE_ID_PATTERN, 263, f"the resource id of {target}",
                              f"a {_resource_id(cfg)[1:-1]}: {_NOTHING_SENT}")]
        lines.append(f'EDITS="${{EDITS:+$EDITS;}}s/{_resource_id(cfg)}/$RESOURCE_ID/g"')
    document = target_policy(cfg, n)
    statements = [json.dumps(statement) for statement in document["Statement"]]
    lines += ['sed -e "$EDITS" > dfr-target-policy.json <<\'JSON\'',
              f'{{"Version": "{document["Version"]}", "Statement": [', *key_lines,
              *[f"  {statement}," for statement in statements[:-1]], f"  {statements[-1]}", "]}", "JSON"]
    if iam:
        lines += ["if grep -q 'ResourceId>' dfr-target-policy.json; then",
                  '  echo "dfr-target-policy.json still has a resource id placeholder: not attached" >&2; exit 1',
                  "fi"]
    if key_lines:
        # A key statement neither filled in nor deleted: never put (its Resource is no key).
        lines += ["if grep -q '@KEY_' dfr-target-policy.json; then",
                  '  echo "dfr-target-policy.json still has a key placeholder: not attached" >&2; exit 1',
                  "fi"]
    granted = " and ".join((["the target's secrets"] if _secret_arns(cfg) else []) + (["rds-db:connect"] if iam else []))
    return lines + [
        f'aws iam put-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {policy} \\',
        "  --policy-document file://dfr-target-policy.json",
        # As the base policy's line (re-test Q-32, Q-08): written, and "role" glued to its name.
        f'step ✓ "the host\'s target policy {policy} on the role{_CITE_GLUE}$REPLICATOR_ROLE: written;'
        f' {granted}{granted_note}"',
    ]


def _group_lines(cfg: ReplicatorConfig, names: SetupNames, path: str) -> list[str]:
    """MySQL: the target's parameter group, which the preparation creates: ``dfr-<h8>``, or the
    legacy one of an earlier preparation when only that is there (D12). Asked before the pin, so
    that a stop here changes nothing. Not there: the verdict gives the preparation's run line,
    not this script's, which would stop the same way (NS10)."""
    if cfg.target.engine != "aurora-mysql":
        return []
    describe = ("describe-db-parameter-groups --db-parameter-group-name" if cfg.target.platform == "rds"
                else "describe-db-cluster-parameter-groups --db-cluster-parameter-group-name")
    new, old = names.parameter_group, LEGACY.parameter_group
    return [
        'if [[ $TARGET_EXISTS == no ]]; then',
        f'  if exists rds {describe} {new} --region "$REGION"; then',
        f"    PARAMETER_GROUP={new}",
        f'  elif exists rds {describe} {old} --region "$REGION"; then',
        f"    PARAMETER_GROUP={old}",
        f'    step · "{old}: the parameter group of an earlier preparation"',
        "  else",
        f'    say "" "" "the parameter group {new} is not there: the preparation creates it (getting started,'
        ' Create the AWS resources)" >&2',
        f'    NEXT="run the preparation first, then this script again" AGAIN={_run_name("prepare", path)}; exit 1',
        "  fi",
        "fi",
    ]


def _writer_lines(cfg: ReplicatorConfig) -> list[str]:
    """``OPTIONS``: the original writer's settings for the clone's instance (``None`` leaves an
    option out): its instance class, its parameter group unless it is a default one, its CA,
    Enhanced Monitoring, Performance Insights and public access."""
    fields = ("DBInstanceClass,DBParameterGroups[0].DBParameterGroupName,CACertificateIdentifier,MonitoringInterval,"
              "MonitoringRoleArn,PerformanceInsightsEnabled,PerformanceInsightsKMSKeyId,"
              "PerformanceInsightsRetentionPeriod,PubliclyAccessible")
    return [
        "  WRITER=$(rds_get cluster \"$SOURCE_CLUSTER\" \\",
        "    'DBClusters[0].DBClusterMembers[?IsClusterWriter].DBInstanceIdentifier | [0]')",
        f"  SETTINGS=$(rds_get instance \"$WRITER\" 'DBInstances[0].[{fields}]')",
        '  read -r CLASS GROUP CA EM EM_ROLE PI PI_KEY PI_DAYS PUBLIC <<< "$SETTINGS" || true',
        '  OPTIONS=(--db-instance-class "$CLASS")',
        '  if given "$GROUP" && [[ $GROUP != default.* ]]; then OPTIONS+=(--db-parameter-group-name "$GROUP"); fi',
        '  if given "$CA"; then OPTIONS+=(--ca-certificate-identifier "$CA"); fi',
        '  if given "$EM" && [[ $EM != 0 ]]; then OPTIONS+=(--monitoring-interval "$EM" --monitoring-role-arn'
        ' "$EM_ROLE"); fi',
        '  if [[ $PI == True ]]; then OPTIONS+=(--enable-performance-insights)',
        '    if given "$PI_KEY"; then OPTIONS+=(--performance-insights-kms-key-id "$PI_KEY"); fi',
        '    if given "$PI_DAYS"; then OPTIONS+=(--performance-insights-retention-period "$PI_DAYS"); fi',
        "  fi",
        '  case $PUBLIC in True) OPTIONS+=(--publicly-accessible);; False) OPTIONS+=(--no-publicly-accessible);; esac',
    ]


def _made_lines(cfg: ReplicatorConfig, *, instance: bool, name: str, member: Optional[str]) -> list[str]:
    """Once the target is available: the line that says so (``available``, on a first run and on a
    run again alike: ADM-08), its tags (candidate 13: the clone inherits the original's,
    ``Name=<original>`` among them; other inherited tags stay), and whether deletion protection is
    on, as a fact: the command that turns it off is the teardown's, which keeps the clone, and the
    runbook's (ADM-07), not a line to paste on the cut over day."""
    kind, plural, arn = ("instance", "DBInstances", "DBInstanceArn") if instance else \
        ("cluster", "DBClusters", "DBClusterArn")
    source = "$SOURCE_INSTANCE" if cfg.target.platform == "rds" else "$SOURCE_CLUSTER"
    what = "clone" if cfg.target.platform == "aurora" else "the restored instance"
    tagged = ["TARGET_ARN", *(["MEMBER_ARN"] if member else [])]
    return [
        f"MADE=$(rds_get {kind} \"{name}\" '{plural}[0].[Engine,EngineVersion,DeletionProtection,{arn}]')",
        'read -r ENGINE VERSION PROTECTED TARGET_ARN <<< "$MADE" || true',
        *([f'MEMBER_ARN="${{TARGET_ARN%:cluster:*}}:db:{member}"'] if member else []),
        f"for ARN in {' '.join('$' + v for v in tagged)}; do",
        '  aws rds add-tags-to-resource --resource-name "$ARN" --region "$REGION" \\',
        f'    --tags "Key=Name,Value={name}" "Key={FALLBACK_TAG},Value={source}"',
        "done",
        'P=""; [[ $PROTECTED != True ]] || P=", deletion protection on"',
        # The engine said once, with its version, one word to the wrap (re-test Q-37).
        f'step ✓ "{what} {name} available ($ENGINE{_CITE_GLUE}$VERSION), tagged as the fallback of {source}$P"',
    ]


def _aurora_clone_lines(cfg: ReplicatorConfig, n: Names, names: SetupNames) -> list[str]:
    """The fallback target is a copy-on-write clone of the original cluster (runbook b), so the
    replicator never writes to the original, which stays as it was at the cut over. Safe to run
    again: after a failure, fix the cause and run the script again."""
    mysql = cfg.target.engine == "aurora-mysql"
    return [
        'WHERE="at the clone"',
        'if [[ $TARGET_EXISTS == no ]]; then',
        "  SUBNET_GROUP=$(rds_get cluster \"$SOURCE_CLUSTER\" 'DBClusters[0].DBSubnetGroup')",
        "  SECURITY_GROUPS=$(rds_get cluster \"$SOURCE_CLUSTER\" \\",
        "    'DBClusters[0].VpcSecurityGroups[].VpcSecurityGroupId')",
        # The ids into an array once (the text output's tabs between them), passed one word each;
        # ${A[@]+...}: none when there is none, as before, under bash 3.2's set -u too.
        '  read -r -a SG_IDS <<< "$SECURITY_GROUPS"',
        '  aws rds restore-db-cluster-to-point-in-time --source-db-cluster-identifier "$SOURCE_CLUSTER" \\',
        '    --db-cluster-identifier "$FALLBACK_CLUSTER" --restore-type copy-on-write --use-latest-restorable-time \\',
        '    --db-subnet-group-name "$SUBNET_GROUP" --vpc-security-group-ids ${SG_IDS[@]+"${SG_IDS[@]}"}'
        ' --deletion-protection \\',
        # dfr's from its creation (D-SAFE-3): a run again, here or in another admin shell, knows it.
        f'    --tags "Key={FALLBACK_TAG},Value=$SOURCE_CLUSTER" \\',
        *(['    --db-cluster-parameter-group-name "$PARAMETER_GROUP" \\'] if mysql else []),
        '    --region "$REGION" >/dev/null',
        *(["  pin made"] if cfg.baseline.mode != "snapshot" else []),
        '  step ✓ "clone $FALLBACK_CLUSTER asked for: a copy-on-write clone of $SOURCE_CLUSTER"',
        "else",
        '  step · "the clone $FALLBACK_CLUSTER is there already"',
        "fi",
        'if ! exists rds describe-db-instances --db-instance-identifier "$FALLBACK_CLUSTER-1" --region "$REGION" \\',
        "    --query 'DBInstances[0].DBInstanceIdentifier'; then",
        *_writer_lines(cfg),
        '  aws rds create-db-instance --db-instance-identifier "$FALLBACK_CLUSTER-1" \\',
        f'    --db-cluster-identifier "$FALLBACK_CLUSTER" --engine {cfg.target.engine} "${{OPTIONS[@]}}" \\',
        '    --region "$REGION" >/dev/null',
        '  step ✓ "the clone\'s instance $FALLBACK_CLUSTER-1 asked for: $CLASS, with $WRITER\'s settings;'
        ' 10 to 20 minutes"',
        "else",
        '  step · "the clone\'s instance $FALLBACK_CLUSTER-1 is there already"',
        "fi",
        "wait_until 45 available \"$FALLBACK_CLUSTER-1\" rds_get instance \"$FALLBACK_CLUSTER-1\" \\",
        "  'DBInstances[0].DBInstanceStatus'",
        *_made_lines(cfg, instance=False, name="$FALLBACK_CLUSTER", member="$FALLBACK_CLUSTER-1"),
        *_target_policy_lines(cfg, n, "$FALLBACK_CLUSTER", instance=False, policy=names.target_policy),
        "WHERE=\"at the host's reach of the clone\"",
        "ENDPOINT=$(rds_get cluster \"$FALLBACK_CLUSTER\" 'DBClusters[0].Endpoint')",
    ]


def _rds_restore_lines(cfg: ReplicatorConfig, n: Names, names: SetupNames) -> list[str]:
    """RDS has no copy-on-write clone: restore the original instance to a point in time instead."""
    mysql = cfg.target.engine == "aurora-mysql"
    return [
        'WHERE="at the restored instance"',
        'if [[ $TARGET_EXISTS == no ]]; then',
        # RESTORE_TIME after the latest time RDS can restore the original to (the benchmark review
        # of 2026-12-09, other13; batch D, D4): said before the restore, the run line keeping it.
        # Before a restore only: a run again after it is never stopped by AWS's moving clock. AWS's
        # text form (a fraction, +00:00) read as the clone's CUTOVER_AT is; a value it cannot read
        # (None, empty) skips the check, and RDS's own refusal stands. No new IAM action.
        "  LATEST=$(rds_get instance \"$SOURCE_INSTANCE\" 'DBInstances[0].LatestRestorableTime')",
        '  if [[ $LATEST =~ ^(.{19})(\\.[0-9]+)?(Z|\\+00:00)$ ]] && LATEST=${BASH_REMATCH[1]}Z &&'
        ' LATEST_EPOCH=$(epoch "$LATEST") && (($(epoch "$RESTORE_TIME") > LATEST_EPOCH)); then',
        '    say "" "" "RESTORE_TIME $RESTORE_TIME is after $LATEST, the latest time RDS can restore'
        ' $SOURCE_INSTANCE to" >&2',
        '    NEXT="wait a few minutes and run it again, or give an earlier RESTORE_TIME on the run line"'
        " KEEP=(\"RESTORE_TIME='$RESTORE_TIME'\"); exit 1",
        "  fi",
        "  SUBNET_GROUP=$(rds_get instance \"$SOURCE_INSTANCE\" 'DBInstances[0].DBSubnetGroup.DBSubnetGroupName')",
        "  SECURITY_GROUPS=$(rds_get instance \"$SOURCE_INSTANCE\" \\",
        "    'DBInstances[0].VpcSecurityGroups[].VpcSecurityGroupId')",
        '  read -r -a SG_IDS <<< "$SECURITY_GROUPS"',
        "  MULTI_AZ=$(rds_get instance \"$SOURCE_INSTANCE\" 'DBInstances[0].MultiAZ')",
        '  if [[ $MULTI_AZ == True ]]; then AZ=--multi-az; else AZ=--no-multi-az; fi',
        '  aws rds restore-db-instance-to-point-in-time --source-db-instance-identifier "$SOURCE_INSTANCE" \\',
        '    --target-db-instance-identifier "$FALLBACK_INSTANCE" --restore-time "$RESTORE_TIME" \\',
        '    --db-subnet-group-name "$SUBNET_GROUP" --vpc-security-group-ids ${SG_IDS[@]+"${SG_IDS[@]}"} "$AZ" \\',
        f'    --deletion-protection --tags "Key={FALLBACK_TAG},Value=$SOURCE_INSTANCE" \\',
        *(['    --db-parameter-group-name "$PARAMETER_GROUP" \\'] if mysql else []),
        '    --region "$REGION" >/dev/null',
        *(["  pin made"] if cfg.baseline.mode != "snapshot" else []),
        '  step ✓ "$FALLBACK_INSTANCE asked for: $SOURCE_INSTANCE restored to $RESTORE_TIME"',
        "else",
        '  step · "the restored instance $FALLBACK_INSTANCE is there already"',
        "fi",
        "wait_until 120 available \"$FALLBACK_INSTANCE\" rds_get instance \"$FALLBACK_INSTANCE\" \\",
        "  'DBInstances[0].DBInstanceStatus'",
        *_made_lines(cfg, instance=True, name="$FALLBACK_INSTANCE", member=None),
        *_target_policy_lines(cfg, n, "$FALLBACK_INSTANCE", instance=_rds_instance(cfg), policy=names.target_policy),
        "WHERE=\"at the host's reach of the restored instance\"",
        "ENDPOINT=$(rds_get instance \"$FALLBACK_INSTANCE\" 'DBInstances[0].Endpoint.Address')",
    ]


def _reach_lines(cfg: ReplicatorConfig, config: str) -> list[str]:
    """Can the replicator host reach the fallback target? It has the original's security groups,
    which may not let the host in: init found out, minutes later, as a connection timeout. Tried
    from the host itself (Session Manager), which covers every rule (security groups by group or by
    address, network ACLs). Only when the host answers that it cannot does a security group of the
    target's own let the host's groups in on the database port, and only that: the original and
    its groups stay as they are. No first answer (Session Manager failed) changes no security
    group; no answer to a recheck after the change is reported with the group's id and name.

    Finding 14 (H14): a host group that another network interface uses too would let that one in
    as well. A group counts as the host's own when every interface that uses it is attached to the
    host, or is an interface VPC endpoint's (which only takes connections to its service); any
    other (an instance, Lambda, Fargate, a NAT gateway) leaves it out. With none of its own, the
    script changes no security group and says how to give the host one."""
    port = cfg.target.effective_port
    rds_instance = _rds_instance(cfg)
    kind, plural, name = ("instance", "DBInstances", "$FALLBACK_INSTANCE") if rds_instance else \
        ("cluster", "DBClusters", "$FALLBACK_CLUSTER")
    if cfg.target.platform == "rds" and not rds_instance:
        kind, plural, name = "cluster", "DBClusters", "$FALLBACK_INSTANCE"
    check = f"timeout 5 bash -c '</dev/tcp/@ENDPOINT@/{port}' && echo reachable || echo unreachable"
    status = "DBInstanceStatus" if kind == "instance" else "Status"
    own = run_command("clone", config, env=[f"HOST_GROUPS={OWN_GROUP}"])
    # As _made_lines names it: the clone, the restored instance on RDS (the review of K5).
    noun = "the clone" if cfg.target.platform == "aurora" else "the restored instance"
    return [
        *_reach_probe_lines(port),
        'VIA=""; SHARED=""; OWN_GROUPS=""',
        "reach",
        'if [[ $REACH == unreachable && $HOST_GROUPS != "<"* ]]; then',
        *_own_group_lines("  "),
        "fi",
        '[[ -z $SHARED || -z $OWN_GROUPS ]] || step · "left out, shared with other network interfaces: $SHARED"',
        'if [[ -n $OWN_GROUPS ]]; then',
        f"  TARGET_GROUPS=$(rds_get {kind} \"{name}\" '{plural}[0].VpcSecurityGroups[].VpcSecurityGroupId')",
        # The ids into an array once, passed one word each (${A[@]+...}: none when there is none,
        # as before, under bash 3.2's set -u too); the string stays for the check below.
        '  read -r -a TARGET_IDS <<< "$TARGET_GROUPS"',
        '  VPC_ID=$(aws ec2 describe-security-groups --region "$REGION" \\',
        "    --group-ids ${TARGET_IDS[@]+\"${TARGET_IDS[0]}\"} --query 'SecurityGroups[0].VpcId' --output text)",
        f'  DB_GROUP_NAME="dfr-fallback-db-{name}"',
        '  DB_GROUP=$(aws ec2 describe-security-groups --region "$REGION" \\',
        '    --filters "Name=group-name,Values=$DB_GROUP_NAME" "Name=vpc-id,Values=$VPC_ID" \\',
        "    --query 'SecurityGroups[0].GroupId' --output text)",
        '  if [[ $DB_GROUP == None ]]; then',
        '    DB_GROUP=$(aws ec2 create-security-group --region "$REGION" --group-name "$DB_GROUP_NAME" \\',
        f'      --description "dsql-fallback-replicator: port {port} from the replicator host" \\',
        '      --vpc-id "$VPC_ID" --query GroupId --output text \\',
        '      --tag-specifications "ResourceType=security-group,Tags=[{Key=Name,Value=$DB_GROUP_NAME}]")',
        "  fi",
        "  for group in $OWN_GROUPS; do",
        '    if ! out=$(aws ec2 authorize-security-group-ingress --region "$REGION" --group-id "$DB_GROUP" \\',
        f'        --protocol tcp --port {port} --source-group "$group" 2>&1); then',
        '      [[ $out == *InvalidPermission.Duplicate* ]] || { echo "$out" >&2; exit 1; }',
        "    fi",
        "  done",
        # The CLI's text output puts tabs between the ids.
        '  if [[ " $TARGET_GROUPS " != *[[:space:]]"$DB_GROUP"[[:space:]]* ]]; then',
        f'    aws rds modify-db-{kind} --db-{kind}-identifier "{name}" --region "$REGION" \\',
        '      --vpc-security-group-ids ${TARGET_IDS[@]+"${TARGET_IDS[@]}"} "$DB_GROUP" --apply-immediately'
        ' >/dev/null',
        f"    wait_until 20 available \"{name}\" rds_get {kind} \"{name}\" '{plural}[0].{status}'",
        "  fi",
        '  for _ in 1 2 3 4 5 6; do reach; [[ $REACH == unreachable ]] || break; sleep 10; done',
        '  VIA=1',
        "fi",
        f'NO="the replicator host does not reach $ENDPOINT:{port}"',
        'case "$REACH" in',
        f'  reachable) step ✓ "the replicator host reaches $ENDPOINT:{port}'
        '${VIA:+ through $DB_GROUP ($DB_GROUP_NAME)}";;',
        '  unreachable) if [[ -n $SHARED && -z $OWN_GROUPS ]]; then',
        '    need "$NO; its security groups are shared with other network interfaces ($SHARED), and a rule for them'
        ' would let those in too" "give the host a security group of its own, then run this script again with'
        f' it:" "$({_blk(own)})"',
        "  else",
        # Once the network lets it, the next step is the host's: its configuration is written (NS11).
        f'    need "$NO${{VIA:+, even with $DB_GROUP ($DB_GROUP_NAME) on {noun}, which lets it in}}; check the'
        ' security groups (the host\'s outbound rules too), the routes and the network ACLs between the two'
        f' subnets" "[host] once it does, {"start replication (it checks the connection first)" if config == SERVICE_CONFIG else "see what to do next for it"}:"'
        f' "$({_cmd(_after_clone(config))})"',
        "  fi;;",
        # A recheck with no answer, after the group was made and added: say so, it is there now.
        '  *) CHANGED="no security group was changed for it"',
        f'  [[ -z $VIA ]] || CHANGED="{noun} has $DB_GROUP ($DB_GROUP_NAME) now"',
        f'    need "the host\'s reach of {noun}: not checked (Session Manager: $SSM_STATUS); $CHANGED"'
        ' "[host] check that it reaches it (if it prints unreachable, run this script again once Session'
        f' Manager reaches the host):" "$({_blk(check)})";;',
        "esac",
    ]


def _reach_probe_lines(port: int) -> list[str]:
    """``dfr-reach.json`` and ``reach``, the probe from the host itself through Session Manager:
    ``REACH`` reachable, unreachable or unknown (no answer, or Session Manager offline), of
    ``$ENDPOINT`` on ``port``. It changes nothing: the clone's ``_reach_lines`` and the access
    script (``setup_access``, its read phase and its rechecks) run it."""
    check = f"timeout 5 bash -c '</dev/tcp/$ENDPOINT/{port}' && echo reachable || echo unreachable"
    return [
        f"printf '{{\"commands\": [\"%s\"]}}\\n' \"{check}\" > dfr-reach.json",
        "reach() {   # REACH: reachable, unreachable or unknown",
        "  REACH=unknown",
        '  [[ $SSM_ONLINE == yes ]] || return 0',
        '  if ssm_run dfr-reach.json "dsql-fallback-replicator: reach the target"; then',
        '    case "$SSM_OUT" in *unreachable*) REACH=unreachable;; *reachable*) REACH=reachable;; esac',
        "  else",
        '    echo "$SSM_ERR" >&2',
        "  fi",
        "}",
    ]


def _own_group_lines(indent: str = "  ") -> list[str]:
    """The host's own groups (H14): for each of ``$HOST_GROUPS``, one whose every network interface
    is the host's, or an interface VPC endpoint's, goes into ``OWN_GROUPS``; another into
    ``SHARED`` (``<group>: <n> not the host's``). It changes nothing. The clone runs it inside its
    ``if`` (``indent``, two spaces), the access script at the top."""
    return [f"{indent}{line}" for line in (
        "for group in $HOST_GROUPS; do",
        '  USERS=$(aws ec2 describe-network-interfaces --region "$REGION" --filters "Name=group-id,Values=$group" \\',
        "    --query 'NetworkInterfaces[].[InterfaceType,Attachment.InstanceId]' --output text)",
        "  OTHERS=0",
        "  while read -r kind instance; do",
        '    if [[ -z $kind || $kind == vpc_endpoint || $instance == "$HOST_INSTANCE" ]]; then continue; fi',
        "    OTHERS=$((OTHERS + 1))",
        '  done <<< "$USERS"',
        '  if [[ $OTHERS == 0 ]]; then OWN_GROUPS="$OWN_GROUPS $group"',
        "  else SHARED=\"${SHARED:+$SHARED, }$group: $OTHERS not the host's\"; fi",
        "done")]


def _after_clone(path: str) -> Command:
    """What the host runs once the clone is in its configuration: ``dfr start`` for the service's
    file; for another, ``dfr --config NAME`` alone (``runnable.file_command``), which says its next
    step (init, then its foreground run): never ``dfr start``, which drives the service's unit."""
    return dfr("start") if path == SERVICE_CONFIG else file_command(path)


def _after_clone_note(path: str) -> str:
    return ("start replication (getting started, Start replication)" if path == SERVICE_CONFIG
            else "see what to do next for it (it changes nothing)")


def _host_config_path(config_label: str, on_host: bool) -> str:
    """The configuration whose host step it writes, and whose script names every re-run line of
    the four forms gives (``run_command(form, <this>)``): the one the script was printed from, on
    the replicator host (the service's, or a rehearsal's), else the service's, because the admin
    shell's dfr-fetch, written by a preparation script printed off the host, gets the service's.
    So one configuration names one script in every form (``clone``, ``clone-rehearsal``). Setup,
    setup clone and setup stream tell the host by its instance id (IMDS); setup teardown is printed
    only on the host, from the host part's record. Its name goes into the scripts as it is
    (``_plain_path``)."""
    return _plain_path(os.path.abspath(config_label)) if on_host else SERVICE_CONFIG


def _host_lines(cfg: ReplicatorConfig, path: str) -> list[str]:
    """The host's configuration, written from here with one command: ``dfr config set --by
    setup-clone``, which replaces ``config.d/50-clone.yaml`` whole and checks that each value is in
    effect (D11). The host has no permission to read the clone (on purpose), so the admin shell,
    which just created it, tells it through Session Manager; without it the same command is listed
    for the operator to run on the host, where the wrapper adds sudo (OP23).

    At print time: which credentials hold a secret, and whether the baseline is declared (snapshot
    mode has no baseline keys). At run time: which of those secrets are old (the original's admin
    user secret, or an RDS-managed one), so get the clone's own. Each value is single-quoted, so no
    shell expands the ``!`` of ``rds!cluster``; the JSON escapes ``"`` and ``\\`` (no value holds
    them). The command sent through Session Manager ends in ``--yes`` (no terminal there: S6);
    the one listed for the operator does not, so that it shows the change and asks (S4)."""
    if path == SERVICE_CONFIG:
        remote, local = "/usr/local/bin/dfr", 'dfr "${SET[@]}"'
    else:                                       # the binary and the file, as root: the wrapper takes no other file
        remote, local = f"{BINARY} {path}", 'sudo "${REMOTE[@]}"'
    words = ["config", "set", "--by", "setup-clone", "\"'target.host=$ENDPOINT'\""]
    lines = [f"SET=({' '.join(words)})"]
    for name, variable, _ in _credential_secrets(cfg):
        lines += [f'if [[ " $OLD_SECRETS " == *" ${variable} "* ]]; then',
                  f"  SET+=(\"'target.{name}.secret_arn=$SECRET_ARN'\")",
                  "fi"]
    if cfg.baseline.mode == "snapshot":
        lines.append('step · "baseline.mode is snapshot: the host gets no cutover_at (dfr admin resync loads the'
                     ' tables after the first start)"')
    else:
        lines += ["SET+=(\"'baseline.start=at-timestamp'\" \"'baseline.cutover_at=$CUTOVER_AT'\")"]
    start = _after_clone(path)
    return lines + [
        # The keys it writes, for the ✓ line: each value's, up to its =.
        "WRITTEN=\"\"; for a in \"${SET[@]:4}\"; do a=${a#\\'}; WRITTEN+=\"${WRITTEN:+, }${a%%=*}\"; done",
        f"REMOTE=({remote} \"${{SET[@]}}\")",
        f"LOCAL=({local})",
        "printf '{\"commands\": [\"%s\"]}\\n' \"$(printf '%s' \"${REMOTE[*]} --yes\" | sed -e 's/\\\\/\\\\\\\\/g' "
        "-e 's/\"/\\\\\"/g')\" > dfr-host-config.json",
        'if [[ $SSM_ONLINE != yes ]]; then',
        # Two blocks: config set shows the change and asks, so it is its block's last line (pasted
        # with dfr start after it, that line was its answer: nothing written, nothing started).
        '  need "the host\'s configuration: not written (Session Manager: $SSM_STATUS)"'
        ' "[host] write it (it shows the change, then asks):" "$(blk "$(cmd "${LOCAL[@]}")")" \\',
        f'    "[host] {"start replication" if path == SERVICE_CONFIG else "then see what to do next for it"}:"'
        f' "$({_blk(start)})"',
        'elif ssm_run dfr-host-config.json "dsql-fallback-replicator: the clone in the configuration"; then',
        '  step ✓ "written to the host\'s config.d/50-clone.yaml: $WRITTEN"',
        "else",
        # The command that takes the value out: dfr config set KEY= (S17), or the older dfr config unset KEY.
        "  UNSET=$(printf '%s\\n%s\\n' \"$SSM_OUT\" \"$SSM_ERR\" | sed -n"
        " 's/^ *\\(dfr config \\(un\\)\\{0,1\\}set .*\\)$/\\1/p')",
        "  REFUSED=$(printf '%s\\n%s\\n' \"$SSM_ERR\" \"$SSM_OUT\" | sed -n 's/^error: //p' | sed -n 1p)",
        '  if [[ -n $UNSET ]]; then',
        '    need "the host did not take its configuration: $REFUSED" "[host] take that value out, then run this'
        ' script again:" "$(blk "$(while read -r line; do read -r -a words <<< "$line"; cmd "${words[@]}"; done'
        ' <<< "$UNSET")")"',
        "  else",
        '    echo "$SSM_OUT"; echo "$SSM_ERR" >&2',
        '    need "the host\'s configuration: not written (Session Manager: $SSM_STATUS; the host\'s error is'
        ' above): fix it, then run this script again"',
        "  fi",
        "fi",
    ]


def _ssm_lines() -> list[str]:
    """``ssm_run`` (a command on the host through Session Manager, waited for; never a failure that
    stops the script: its status says what happened) and ``need`` (what is left to the operator:
    a ``!`` step now, listed again at the end, before the verdict)."""
    return [
        "# ssm_run FILE COMMENT: on the host; sets SSM_STATUS, SSM_OUT and SSM_ERR.",
        "ssm_run() {",
        "  local id",
        '  SSM_STATUS="send-command failed"; SSM_OUT=""; SSM_ERR=""',
        '  if ! id=$(aws ssm send-command --region "$REGION" --instance-ids "$HOST_INSTANCE" --comment "$2" \\',
        '      --document-name AWS-RunShellScript --parameters "file://$1" --query Command.CommandId \\',
        "      --output text 2> dfr-ssm.err); then",
        "    SSM_ERR=$(cat dfr-ssm.err); return 1",
        "  fi",
        "  for _ in {1..60}; do",
        '    SSM_STATUS=$(invocation "$id" Status 2>/dev/null) || SSM_STATUS=Pending',
        '    case "$SSM_STATUS" in Pending|InProgress|Delayed) sleep 2;; *) break;; esac',
        "  done",
        '  SSM_OUT=$(invocation "$id" StandardOutputContent 2>&1) || true',
        '  SSM_ERR=$(invocation "$id" StandardErrorContent 2>&1) || true',
        '  [[ $SSM_STATUS == Success ]]',
        "}",
        "invocation() {",
        '  aws ssm get-command-invocation --region "$REGION" --command-id "$1" --instance-id "$HOST_INSTANCE" \\',
        '    --query "$2" --output text',
        "}",
        *_need_lines(),
    ]


def _need_lines() -> list[str]:
    """``need WHAT [NOTE COMMANDS]``: what is left to the operator, a ``!`` step now that says
    which item it is, then listed again at the end, before the verdict, with its note and its
    commands: the clone's and the teardown's, one form (the 2026-12-07 output review, ADM-24)."""
    return [
        "# need WHAT [NOTE COMMANDS]: left to you, listed at the end (then exit 1)",
        'NEEDS=""; NEED_COUNT=0',
        "need() {",
        "  NEED_COUNT=$((NEED_COUNT + 1))",
        # The step's line, up to the first ;, and the item it is: its note and commands are there.
        '  if [[ $# -gt 1 ]]; then step ! "${1%%;*}: item $NEED_COUNT at the end"; else step ! "$1"; fi',
        '  NEEDS+="$(say "  $NEED_COUNT. " "     " "$1")"$\'\\n\'',
        '  [[ $# -lt 2 ]] || NEEDS+="$(say "     → " "       " "$2")"$\'\\n\'"$3"$\'\\n\'',
        # A 4th and 5th: the step after the block's command that asks, under then: (output.steps).
        '  [[ $# -lt 4 ]] || NEEDS+="$(say "     then: " "           " "$4")"$\'\\n\'"$5"$\'\\n\'',
        "}",
    ]


# A pinned cutover_at older than this share of the Kinesis stream's retention is from another
# attempt (a rehearsal, an earlier day), or leaves run too little time before the stream trims it.
PIN_SHARE = (3, 4)


def _target_exists_lines(cfg: ReplicatorConfig) -> list[str]:
    """``TARGET_EXISTS``, and a target there already that is not dfr's stops the script before it
    tags, changes or adds to it (the review of batch D, D-SAFE-3): a name chosen for a rehearsal
    (``<original>-test``) may be someone else's. dfr's carries ``FALLBACK_TAG`` with the original's
    name from its creation (``--tags`` on the restore), which the teardown reads too."""
    kind, plural, name, _ = _target_kind(cfg)
    source = "$SOURCE_INSTANCE" if cfg.target.platform == "rds" else "$SOURCE_CLUSTER"
    return [
        f'TARGET_EXISTS=no; if exists rds describe-db-{kind}s --db-{kind}-identifier "{name}" --region "$REGION" \\',
        f"    --query '{plural}[0].{'DBInstanceIdentifier' if kind == 'instance' else 'DBClusterIdentifier'}'; then",
        "  TARGET_EXISTS=yes",
        f"  OWNER=$(rds_get {kind} \"{name}\" \"{plural}[0].TagList[?Key=='{FALLBACK_TAG}'].Value|[0]\")",
        f'  if [[ $OWNER != "{source}" ]]; then',
        f'    say "" "" "{name} is there already and is not dfr\'s: it is not tagged {FALLBACK_TAG}={source};'
        ' nothing of it was changed" >&2',
        # The run line keeps the variable (KEEP), with a placeholder quoted as guard's are (pasted
        # as it is, guard refuses it; unquoted, its < and > would be redirections).
        f'    NEXT="give {name.lstrip("$")} a name of its own on the run line, then run it again"'
        f' KEEP=("{name.lstrip("$")}=\'<new-name>\'"); exit 1',
        "  fi",
        "fi",
    ]


def _cutover_lines(cfg: ReplicatorConfig, n: Names, config: Optional[str] = None) -> list[str]:
    """``CUTOVER_AT``, pinned on the first run, before the target is created: a run again after a
    timeout or expired credentials used to take the clock again, later than the application's
    first writes to DSQL, and run then never read them. ``config``: the configuration whose run
    line it prints (a rehearsal's has a name of its own). In snapshot mode the host gets no
    cutover_at: nothing to pin.

    The pin's second line, ``made``, says the target was asked for. Such a pin with no target is
    a clone's that no longer exists (deleted, or a rehearsal's of the same name): it is not used
    (finding 33). A pin without it is a first run's that stopped before the target was asked
    for, and the application may write to DSQL since: it is kept."""
    if cfg.baseline.mode == "snapshot":
        return []
    kind, plural, name, field = _target_kind(cfg)
    share, whole = PIN_SHARE
    return [
        f'PIN="$(dirname "$0")/dfr-clone.${{{name.lstrip("$")}}}.cutover_at"',
        "pin() { printf '%s\\n' \"$CUTOVER_AT\" \"$@\" > \"$PIN\"; }",
        'if [[ $TARGET_EXISTS == no && -s "$PIN" ]] && grep -qx made "$PIN"; then',
        '  step · "the pin $(head -n 1 "$PIN") is of a clone that is gone: not used"',
        '  rm -f "$PIN"',
        "fi",
        "NOW=$(date -u +%FT%TZ)",
        f'RETENTION=$(aws kinesis describe-stream-summary --stream-name {n.stream} --region "$REGION" \\',
        "  --query StreamDescriptionSummary.RetentionPeriodHours --output text)",
        'if [[ -n ${CUTOVER_AT-} ]]; then',
        '  HOW="given with CUTOVER_AT"',
        'elif [[ -s "$PIN" ]]; then',
        '  CUTOVER_AT=$(head -n 1 "$PIN"); HOW="pinned by the first run"',
        'elif [[ $TARGET_EXISTS == yes ]]; then',
        # No pin, and the target is there (the pin was on another admin shell, or deleted): the
        # benchmark review of 2026-12-09, other19 (batch D, D20). Earlier only reads more records
        # again; the age check below still applies. The first run pinned its time just before it
        # asked for the target, so the target's creation time, less 15 minutes, comes before that
        # pin: in this shell's date (GNU's -d, a Mac's -r). A time it cannot read keeps AWS's text,
        # which check_time refuses: it fails closed. RDS: RESTORE_TIME when it is earlier still (an
        # earlier start only reads more again), never a later one, which this run's line may give
        # whatever the restore's was (the review of batch D, D-SAFE-2); an instance has no creation
        # time until it is available: it stops, as before batch D.
        f"  CUTOVER_AT=$(rds_get {kind} \"{name}\" '{plural}[0].{field}')",
        *(['  if [[ $CUTOVER_AT == None ]]; then',
           f'    say "" "" "{name} has no creation time until it is available, and there was no pin" >&2',
           '    NEXT="once it is available, run it again, or give the first run\'s time with CUTOVER_AT"; exit 1',
           "  fi"] if kind == "instance" else []),
        '  [[ $CUTOVER_AT =~ ^(.{19})(\\.[0-9]+)?(Z|\\+00:00)$ ]] && CREATED_EPOCH=$(epoch "${BASH_REMATCH[1]}Z") &&',
        "    CUTOVER_AT=$(date -u -d @$((CREATED_EPOCH-900)) +%FT%TZ 2>/dev/null || date -u -r $((CREATED_EPOCH-900))"
        " +%FT%TZ)"
        + (" &&" if kind == "instance" else ""),
        *(['    (($(epoch "$RESTORE_TIME") < CREATED_EPOCH-900)) && CUTOVER_AT=$RESTORE_TIME',
           "  HOW=\"15m before the target's creation, or RESTORE_TIME if earlier: there was no pin\""]
          if kind == "instance" else ["  HOW=\"15m before the clone's creation: there was no pin\""]),
        "else",
        '  CUTOVER_AT="$NOW"; HOW="now, before the target is created"',
        "fi",
        'check_time "$CUTOVER_AT" "cutover_at ($HOW)" "replication would skip the changes until then"',
        'AGE=$(( $(epoch "$NOW") - $(epoch "$CUTOVER_AT") ))',
        f'if [[ $HOW != given* && $AGE -gt $((RETENTION * 3600 * {share} / {whole})) ]]; then',
        '  say "" "" "cutover_at $CUTOVER_AT ($HOW) is $(dur $AGE) old: more than three quarters of the'
        ' stream\'s retention (${RETENTION}h), likely from another attempt" >&2',
        # The verdict's command keeps the time (KEEP: before ./dfr-run); the other way, after it
        # (OTHER_WAY), deletes the pin and runs it again, from anywhere (the review of K5).
        '  [[ ! -s "$PIN" ]] || OTHER_WAY=$(say "" "" "or, to pin the time now instead (or the target\'s),'
        ' delete the pin:"',
        f'    blk "$(cmd cd \\~/dfr-setup "&&" rm "$(printf %q "$PIN")" "&&" ./dfr-run {_run_name("clone", config or "")})")',
        '  NEXT="to keep that time, give it on the run line" KEEP=("CUTOVER_AT=$CUTOVER_AT"); exit 1',
        "fi",
        'if [[ $TARGET_EXISTS == yes ]]; then pin made; else pin; fi',
        # One line for the step (D34): the pin's file is named by the stale-pin hint, where it matters.
        # A run again keeps it: the operator who stops here need not note the time (NS8). Not where
        # replication reads from: run starts 5 minutes before it (re-test Q-38).
        'step ✓ "cutover_at $CUTOVER_AT ($HOW): the application may write to DSQL from now on (running it'
        ' again keeps it)"',
    ]


def _time_lines() -> list[str]:
    """``epoch TIME`` (seconds, GNU's date or a Mac's) and ``check_time TIME WHERE WHY``: TIME is a
    UTC time of ``2026-12-03T04:59:00Z``'s form, and not more than 5 minutes ahead of this shell's
    clock, else it stops with WHERE and, for a time ahead, WHY (what it would do). The clone's
    pinned cutover_at and, before any AWS call, an RDS restore's RESTORE_TIME (qw18 of the benchmark
    review of 2026-12-09: AWS's refusal of a malformed time came after the clone's first steps)."""
    return [
        'epoch() { date -u -d "$1" +%s 2>/dev/null || date -u -j -f %Y-%m-%dT%H:%M:%SZ "$1" +%s 2>/dev/null; }',
        "check_time() {   # TIME WHERE WHY",
        '  if [[ ! $1 =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] '
        '|| ! epoch "$1" >/dev/null; then',
        # The one example (timeinput.ISO_EXAMPLE; other11: a fixed November date before).
        f'    say "" "" "$2: \'$1\' is not a UTC time such as {timeinput.ISO_EXAMPLE}" >&2; exit 1',
        '  elif (($(epoch "$1") > $(date -u +%s) + 300)); then',
        '    say "" "" "$2: $1 is in the future: $3" >&2; exit 1',
        "  fi",
        "}",
    ]


def _online_lines() -> list[str]:
    """Is the replicator host in Session Manager? The reach check and the host's configuration go
    through it; without it both are left to the operator, listed at the end."""
    return [
        'SSM_ONLINE=no; SSM_STATUS="HOST_INSTANCE is not set"',
        'if [[ $HOST_INSTANCE != "<"* ]]; then',
        '  SSM_STATUS=$(aws ssm describe-instance-information --region "$REGION" \\',
        '    --filters "Key=InstanceIds,Values=$HOST_INSTANCE" --query \'InstanceInformationList[0].PingStatus\' \\',
        "    --output text)",
        '  [[ $SSM_STATUS != Online ]] || SSM_ONLINE=yes',
        "fi",
        'if [[ $SSM_ONLINE == yes ]]; then',
        '  step ✓ "the replicator host $HOST_INSTANCE is online in Session Manager"',
        "else",
        '  step · "the host is not online in Session Manager ($SSM_STATUS): its steps are listed at the end"',
        "fi",
    ]


def clone_refusal(cfg: ReplicatorConfig, path: str) -> None:
    """``dfr setup clone`` of a database that exists now (NC-20): a ``ConfigError`` (exit 2,
    nothing on stdout), raised in ``cmd_setup`` before any render and again in ``render_clone``."""
    if cfg.target.existing is not None:
        raise ConfigError("target.existing is set: no clone is made; the access script grants the access",
                          action=f"grant the host's access to {cfg.target.noun()} (getting started, Grant access to an"
                                 " existing database)",
                          commands=(run_command("access", path),))


def render_clone(cfg: ReplicatorConfig, config_label: str, role: Optional[str] = None,
                 instance_id: Optional[str] = None, host_groups: Optional[list[str]] = None,
                 now: Optional[datetime] = None) -> str:
    """``setup clone``: the cut over day's script, run in the admin shell. ``role`` and
    ``instance_id`` are the replicator host's (IMDS), when setup runs there; else placeholders.
    On the host (``instance_id`` given), the configuration it writes there is the one it was
    printed from (a rehearsal's is not the service's); else the service's. Its run lines, the
    header's example too, follow ``_host_config_path``. ``now``: the print time in the header.
    A database that exists now (``target.existing``) has no clone: refused (NC-20), its access
    script grants the access; a configuration with neither key renders as before (D3)."""
    clone_refusal(cfg, _host_config_path(config_label, instance_id is not None))
    n = Names(cfg)
    names = setup_names.names(cfg)
    rds = cfg.target.platform == "rds"
    needs_role = _iam_auth(cfg) or bool(_secret_arns(cfg))
    source_var, source_default = ("SOURCE_INSTANCE", "<original-instance>") if rds else \
        ("SOURCE_CLUSTER", "<original-cluster>")
    target_var = "FALLBACK_INSTANCE" if rds else "FALLBACK_CLUSTER"
    path = _host_config_path(config_label, instance_id is not None)
    # The run line as the hints print it, after its cd: this configuration's script name.
    given = run_command("clone", path, env=["HOST_GROUPS=sg-x"]).text.split(" && ", 1)[1]
    header = [
        "#!/usr/bin/env bash",
        # Line 2 is what dfr-run shows before it asks: when, for the service's (re-test Q-35); a
        # rehearsal's clone is made while the migration goes on.
        f"# dsql-fallback-replicator {__version__}: the fallback target for {_comment(config_label)}"
        + (", once the migration finished" if path == SERVICE_CONFIG else ""),
        f"# Printed by dfr setup clone on {_printed_at(now)}. It only reads the original. Safe to run again.",
        f"# Values below can be given on the run line ({given}); VERBOSE=yes shows",
        "# each aws call. Without its last line (dfr-end) the script was cut short, and runs nothing.",
    ]
    body = [
        *_variable("REGION", n.region),
        *(_variable("REPLICATOR_ROLE", role or REPLICATOR_ROLE, "the replicator host's instance role"
                    + ("" if role is None else " (read on it)")) if needs_role else []),
        *_variable("HOST_INSTANCE", instance_id or HOST_INSTANCE, "the replicator host"
                   + (" (read on it)" if instance_id else ": its configuration is written through Session Manager")),
        *_variable("HOST_GROUPS", " ".join(host_groups) if host_groups else HOST_GROUPS,
                   "its security groups" + (" (read on it)" if host_groups else "")),
        *_variable(source_var, cfg.target.clone_of or source_default,
                   "" if cfg.target.clone_of else "target.clone_of fills it in"),
        *_variable(target_var, _fallback_name(cfg)),
        # By AWS's clock (other13): RDS restores to no later than the instance's LatestRestorableTime.
        # Two lines of note, each within 76 columns (H15).
        *([f"# UTC by AWS's clock, such as {timeinput.ISO_EXAMPLE},",
           *_variable("RESTORE_TIME", RESTORE_TIME, "after the forward CDC's last apply")] if rds else []),
        *_helper_lines(ask=False, not_found=CLONE_NOT_FOUND),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("clone not ready", "clone", path),
        *(_time_lines() if rds or cfg.baseline.mode != "snapshot" else []),
        "rds_get() {   # KIND NAME QUERY",
        '  aws rds "describe-db-$1s" "--db-$1-identifier" "$2" --region "$REGION" --query "$3" --output text',
        "}",
        'given() { [[ -n $1 && $1 != None ]]; }',
        *_valid_lines(),
        *_ssm_lines(),
        "",
        'FOR=$HOST_INSTANCE; [[ $FOR != "<"* ]] || FOR="(HOST_INSTANCE not set)"',
        # The engine once, with its version, in the available step (re-test Q-37).
        f'say "" "" "$(basename "$0"): {"restore" if rds else "clone"} ${source_var} → ${target_var}'
        f' in $REGION, for the replicator host $FOR and its {_in_quotes(path)}"',
        # After the line that says what this is, before any AWS call. Then a blank line before the
        # steps (R-B): after the guard, whose stop's verdict has its own (end).
        "guard " + " ".join((["REPLICATOR_ROLE"] if needs_role else []) + [source_var, target_var]
                            + (["RESTORE_TIME"] if rds else [])),
        # BLANK=1: a Ctrl-C at the first AWS call (Session Manager's) gets no second blank line (L1).
        "echo; BLANK=1",
        # RESTORE_TIME as RDS takes it, before any AWS call: a time it cannot be, said so before the
        # clone's first step (qw18 of the benchmark review of 2026-12-09). The verdict's run line
        # keeps the value to correct, as guard's does (KEEP; UX-4 of batch A's review): without it
        # the line pasted as printed met the placeholder's refusal. Only while it is checked.
        *(['NEXT="fix RESTORE_TIME on the run line, then run it again" KEEP=("RESTORE_TIME=\'$RESTORE_TIME\'")',
           'check_time "$RESTORE_TIME" RESTORE_TIME "RDS restores only to a time that has passed"',
           "unset NEXT KEEP"] if rds else []),
        *_online_lines(),
        *_target_exists_lines(cfg),
        *_group_lines(cfg, names, path),
        *_cutover_lines(cfg, n, path),
        "",
        *(_rds_restore_lines(cfg, n, names) if rds else _aurora_clone_lines(cfg, n, names)),
        # Before dfr-reach.json and dfr-host-config.json, which take it to the host (security review F3).
        *_valid("$ENDPOINT", HOST_NAME_PATTERN, 253, f"the endpoint of ${target_var}",
                f"a host name: {_NOTHING_SENT}"),
        "",
        *_reach_lines(cfg, path),
        "",
        *_host_lines(cfg, path),
        "",
        # The verdict apart from the steps, and next: from them (R-B).
        "VERDICT=1; echo",
        'if [[ $NEED_COUNT != 0 ]]; then',
        '  N="$NEED_COUNT items need"; [[ $NEED_COUNT != 1 ]] || N="1 item needs"',
        '  echo "clone created; $N you:"',
        "  printf '%s' \"$NEEDS\"",
        "  exit 1",
        "fi",
        # dfr start says what it prepares, then asks; the ✓ line above names what was written (NS13, ADM-09).
        # A rehearsal's: dfr --config NAME alone, which names its next step (D-SAFE-4 of batch D's
        # review: dfr start drives the service, with the service's file).
        f'say "" "" "next: [host] {_after_clone_note(path)}:"',
        _cmd(_after_clone(path)),
        # The clone's name, one line: its endpoint is in the reach step above (re-test Q-39).
        f'echo; say "" "" "clone ready: ${target_var}"',
    ]
    return _fits(_wrapped(header, body), "clone", _long_values(cfg, path, role))


_TEMPLATE = "dfr-setup.yaml"


def _deploy(names: SetupNames, region: str) -> list[str]:
    """``aws cloudformation deploy`` of the printed template, wrapped as it is printed. The Region is
    pinned, as on every command of the script: with the profile's default Region the stack would
    create the stream elsewhere, and the IAM role (global) would then collide with a deploy in the
    right one."""
    return [f"aws cloudformation deploy --template-file {_TEMPLATE} \\",
            f"  --stack-name {names.cfn_stack} --capabilities CAPABILITY_NAMED_IAM \\",
            f"  --region {region} \\",
            f'  --parameter-overrides ReplicatorRoleName="{REPLICATOR_ROLE}"']


# The parameter's AllowedPattern (CloudFormation matches the whole value): a placeholder left in,
# or an empty value from a command that failed, stops the deploy before anything is created.
_ROLE_NAME = r"^[\w+=,.@-]{1,64}$"         # an IAM role name


def _cloudformation_header(n: Names, names: SetupNames, config_label: str) -> list[str]:
    return [
        f"# dsql-fallback-replicator {__version__}: the AWS preparation for {config_label}, as a template",
        f"# Printed by dfr setup cloudformation; save it as {_TEMPLATE} and deploy it yourself:",
        *[f"#   {line}" for line in _deploy(names, n.region)],
        "# A stack deployed with an earlier version's template is not compatible with this one: keep",
        "# that stack as it is, or take the fallback down (dfr teardown) and prepare again.",
        "# Create the CDC stream once, afterwards, with the command in the CreateCdcStream output (a second",
        "# run makes a second stream). The Kinesis stream stays when the stack is deleted or replaced.",
        "# The target's secrets and rds-db:connect are in the host's target policy, which the clone",
        "# script (dfr setup clone) writes on the cut over day, once the target exists.",
    ]


def render_cloudformation(cfg: ReplicatorConfig, config_label: str) -> str:
    """``setup cloudformation``: the preparation's Kinesis stream, CDC role and the host's base
    policy as a template, named after the deployment (``SetupNames``, D12). The stream is retained
    on a delete or a replacement: it holds the changes run has not read yet."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    hours = max(cfg.source.min_retention_hours, 168)
    role_arn = f"arn:{n.partition}:iam::{n.account}:role/{names.cdc_role}"

    def block(document: dict[str, Any], indent: int) -> str:
        pad = " " * indent
        return "\n".join(pad + line for line in json.dumps(document, indent=2).splitlines())

    create_stream = (f"aws dsql create-stream --cluster-identifier {n.cluster} --target-definition "
                     f"'{{\"kinesis\":{{\"streamArn\":\"{n.stream_arn}\",\"roleArn\":\"{role_arn}\"}}}}' "
                     f"--ordering UNORDERED --format JSON --region {n.region}")
    header = "\n".join(_cloudformation_header(n, names, config_label))
    return f"""{header}
AWSTemplateFormatVersion: "2010-09-09"
Description: dsql-fallback-replicator Kinesis stream and IAM roles

Parameters:
  ReplicatorRoleName:
    Type: String
    Description: Existing IAM role of the replicator host's instance profile
    AllowedPattern: '{_ROLE_NAME}'
    ConstraintDescription: must be the name of the IAM role, not a placeholder

Resources:
  CdcKinesisStream:
    Type: AWS::Kinesis::Stream
    DeletionPolicy: Retain
    UpdateReplacePolicy: Retain
    Properties:
      Name: {n.stream}
      StreamModeDetails:
        StreamMode: ON_DEMAND
      MaxRecordSizeInKiB: 10240
      RetentionPeriodHours: {hours}
      StreamEncryption:
        EncryptionType: KMS
        KeyId: alias/aws/kinesis

  DsqlCdcRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: {names.cdc_role}
      AssumeRolePolicyDocument:
{block(cdc_trust_policy(n), 8)}
      Policies:
        - PolicyName: {names.cdc_policy}
          PolicyDocument:
{block(cdc_permissions_policy(n), 12)}

  ReplicatorPolicy:
    Type: AWS::IAM::Policy
    Properties:
      PolicyName: {names.host_policy}
      Roles: [!Ref ReplicatorRoleName]
      PolicyDocument:
{block(replicator_policy(cfg, n), 8)}

Outputs:
  KinesisStreamArn:
    Value: !GetAtt CdcKinesisStream.Arn
  CdcRoleArn:
    Value: !GetAtt DsqlCdcRole.Arn
  CreateCdcStream:
    Description: Run once the stack is complete
    Value: >-
      {create_stream}
"""


_PLAIN = re.compile(r"[a-z_][a-z0-9_]*")


def _pg(name: str) -> str:
    """A PostgreSQL identifier from the configuration: as it is when plain, quoted otherwise."""
    return name if _PLAIN.fullmatch(name) else '"' + name.replace('"', '""') + '"'


def _my(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _my_user(name: str) -> str:
    return "'" + name.replace("\\", "\\\\").replace("'", "''") + "'"


# dfr setup sql's lines are at most 76 columns, as every screen's (H15; the 2026-12-07 output review,
# CRIT-06): its prose wrapped at spaces, a statement's note on a comment line above it, a long
# statement continued at indent 4 between words, never inside a quoted name or string.
_SQL_WIDTH = 76
_SQL_WORD = re.compile(r"(?:'[^']*'|`[^`]*`|\"[^\"]*\"|\S)+")


def _sql_note(text: str, first: str = "-- ", hang: str = "-- ") -> list[str]:
    """``text`` as comment lines: ``first`` before its first line, ``hang`` before the others."""
    return textwrap.wrap(text, width=_SQL_WIDTH, initial_indent=first, subsequent_indent=hang,
                         break_long_words=False, break_on_hyphens=False)


def _sql_head(number: int, text: str) -> list[str]:
    """A section's lead-in: ``-- 1. text``, its next lines under the text."""
    return _sql_note(f"{number}. {text}", hang="--    ")


def _sql(statement: str, note: str = "") -> list[str]:
    """One statement, with ``note`` (what it is for) on the comment line above it."""
    lines = _sql_note(note) if note else []
    line = ""
    for word in _SQL_WORD.findall(statement):
        if line and len(line) + 1 + len(word) > _SQL_WIDTH:
            lines.append(line)
            line = "    " + word
        else:
            line = f"{line} {word}" if line else word
    return lines + [line]


def render_sql(cfg: ReplicatorConfig, config_label: str) -> str:
    n = Names(cfg)
    src = cfg.source
    role = src.database_role
    run_user = cfg.target.credentials.username or "dfr_run"
    admin = cfg.target.admin_credentials
    admin_user = (admin.username if admin is not None else None) or "dfr_admin"
    out = [
        *_sql_note(f"dsql-fallback-replicator {__version__}: database roles and grants for {config_label}"),
        "-- Printed by `setup sql`; nothing was executed.",
        "",
    ]
    if role == "admin":
        # admin needs no role or grant, and reads every schema: what is replicated is then what
        # mapping.include_schemas and exclude_tables leave in. init creates the canary schema.
        out += [
            *_sql_head(1, "Aurora DSQL: source.database_role is admin, so there is nothing to run: no role to"
                          " create or grant, and init creates the canary schema and table. admin reads every"
                          " schema: every DSQL table is replicated unless mapping.include_schemas or exclude_tables"
                          " leaves it out. The replicator host's instance role needs dsql:DbConnectAdmin (the AWS"
                          " preparation grants it)."),
            "",
        ]
    else:
        out += [
            *_sql_head(1, "Aurora DSQL, connected as admin. Run each statement on its own (autocommit): DSQL"
                          " allows one DDL statement per transaction. Repeat the schema grants for every replicated"
                          " schema: the replicator sees, and replicates, only the tables its role can read."),
            *_sql(f"CREATE ROLE {role} WITH LOGIN;"),
            *_sql(f"AWS IAM GRANT {role} TO 'arn:{n.partition}:iam::{n.account}:role/{REPLICATOR_ROLE}';"),
            *_sql(f"GRANT USAGE ON SCHEMA {SCHEMA} TO {role};"),
            *_sql(f"GRANT SELECT ON ALL TABLES IN SCHEMA {SCHEMA} TO {role};"),
            *_sql(f"CREATE SCHEMA {src.canary_schema};"),
            *_sql(f"GRANT USAGE, CREATE ON SCHEMA {src.canary_schema} TO {role};",
                  "init creates the canary table here"),
            "",
        ]
    schemas = n.target_schemas
    if admin is None:
        out += _one_account_sql(cfg, run_user, schemas)
    elif cfg.target.engine == "aurora-postgresql":
        iam = cfg.target.credentials.iam_auth
        out += [
            *_sql_head(2, f"Aurora PostgreSQL, database {_pg(cfg.target.database)}, connected as the admin user RDS created with the cluster."),
            *_sql(f"CREATE ROLE {_pg(admin_user)} LOGIN;",
                  f"init and rollback; set its password or GRANT rds_iam TO {_pg(admin_user)};"),
            *_sql(f"GRANT CREATE ON DATABASE {_pg(cfg.target.database)} TO {_pg(admin_user)};",
                  f"init creates schema {META_SCHEMA}"),
            *(_sql(f"CREATE ROLE {_pg(run_user)} LOGIN;") + _sql(f"GRANT rds_iam TO {_pg(run_user)};") if iam
              else _sql(f"CREATE ROLE {_pg(run_user)} LOGIN;", "set its password")),
            *_sql(f"GRANT SET ON PARAMETER session_replication_role TO {_pg(run_user)};",
                  "PostgreSQL 15+: lets run skip FK checks and ordinary triggers"),
        ]
        for schema in schemas:
            out += [
                *_sql(f"GRANT USAGE ON SCHEMA {_pg(schema)} TO {_pg(admin_user)}, {_pg(run_user)};"),
                *_sql(f"GRANT SELECT ON ALL TABLES IN SCHEMA {_pg(schema)} TO {_pg(admin_user)};"),
                *_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {_pg(schema)} TO "
                      f"{_pg(run_user)};"),
                *_sql(f"GRANT USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA {_pg(schema)} TO {_pg(admin_user)};",
                      "rollback moves sequences"),
            ]
        out += _sql_note(f"{META_SCHEMA}: every init, as {_pg(admin_user)}, creates or migrates it and grants"
                         f" {_pg(run_user)} DML on it.")
    else:
        iam = cfg.target.credentials.iam_auth
        auth = "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'" if iam else "IDENTIFIED BY '<password>'"
        out += [
            *_sql_head(2, "Aurora MySQL, connected as the admin user RDS created with the cluster."),
            *_sql(f"CREATE USER {_my_user(admin_user)}@'%' IDENTIFIED BY '<password>';", "init and rollback"),
            *_sql(f"GRANT ALL PRIVILEGES ON `{META_SCHEMA}`.* TO {_my_user(admin_user)}@'%';"),
            *_sql(f"CREATE USER {_my_user(run_user)}@'%' {auth};"),
            *_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON `{META_SCHEMA}`.* TO {_my_user(run_user)}@'%';"),
        ]
        for schema in schemas:
            out += [
                *_sql(f"GRANT SELECT, TRIGGER, ALTER ON {_my(schema)}.* TO {_my_user(admin_user)}@'%';",
                      "TRIGGER: drop-and-restore; ALTER: AUTO_INCREMENT at rollback"),
                *_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON {_my(schema)}.* TO {_my_user(run_user)}@'%';"),
            ]
        out += (_definers_note(cfg.target.existing, admin_user) if cfg.target.existing is not None else
                _sql_note(f"rollback --apply re-creates the dropped triggers as {_pg(admin_user)} (Aurora has no"
                          f" SUPER to keep another DEFINER), so they run with {admin_user}'s privileges: also grant"
                          " it what the trigger bodies read and write."))
    out += ["", *_sql_note("Use a different database name per replicated schema where it says <schema>."), ""]
    return "\n".join(out)


def _one_account_sql(cfg: ReplicatorConfig, user: str, schemas: list[str]) -> list[str]:
    """Without admin_credentials one account runs init, run and rollback, so it needs both sets of
    privileges. The admin user has them already; a new account gets them here, connected as the
    admin user: one lead-in (CRIT-06: "Only for a new account" then "Otherwise" read as two)."""
    iam = cfg.target.credentials.iam_auth
    who = "the account in target.credentials.secret_arn" if cfg.target.credentials.secret_arn else user
    on = f" on database {_pg(cfg.target.database)}," if cfg.target.engine == "aurora-postgresql" else ""
    existing = cfg.target.existing
    if existing:
        # A database others use (target.existing, NC-33): its owner runs them.
        lines = _sql_head(2, f"One target account for everything (no admin_credentials): init, run and rollback"
                             f" all use {who}. On {existing}, a database others use, {existing}'s owner runs"
                             f" these{on.rstrip(',')} as an account that may create users.")
    else:
        lines = _sql_head(2, f"One target account for everything (no admin_credentials): init, run and rollback"
                             f" all use {who}. The admin user RDS created with the cluster (the default of dfr"
                             f" configure) has these privileges already: nothing to run. For a new account of its"
                             f" own,{on} connected as that admin user:")
    if cfg.target.engine == "aurora-postgresql":
        lines += [
            *(_sql(f"CREATE ROLE {_pg(user)} LOGIN;") + _sql(f"GRANT rds_iam TO {_pg(user)};") if iam
              else _sql(f"CREATE ROLE {_pg(user)} LOGIN;", "set its password")),
            *_sql(f"GRANT CREATE ON DATABASE {_pg(cfg.target.database)} TO {_pg(user)};",
                  f"init creates schema {META_SCHEMA}"),
            *_sql(f"GRANT SET ON PARAMETER session_replication_role TO {_pg(user)};",
                  "PostgreSQL 15+: lets run skip FK checks and ordinary triggers"),
        ]
        for schema in schemas:
            lines += [
                *_sql(f"GRANT USAGE ON SCHEMA {_pg(schema)} TO {_pg(user)};"),
                *_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {_pg(schema)} TO {_pg(user)};"),
                *_sql(f"GRANT USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA {_pg(schema)} TO {_pg(user)};",
                      "rollback moves sequences"),
            ]
        return lines
    auth = "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'" if iam else "IDENTIFIED BY '<password>'"
    lines += [
        *_sql(f"CREATE USER {_my_user(user)}@'%' {auth};"),
        *_sql(f"GRANT ALL PRIVILEGES ON `{META_SCHEMA}`.* TO {_my_user(user)}@'%';"),
    ]
    for schema in schemas:
        lines += _sql(f"GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER, ALTER ON {_my(schema)}.* TO "
                      f"{_my_user(user)}@'%';",
                      "TRIGGER: drop-and-restore; ALTER: AUTO_INCREMENT at rollback")
    if cfg.target.existing is not None:
        return lines + _definers_note(cfg.target.existing, user)
    return lines + _sql_note(f"rollback --apply re-creates the dropped triggers as {user}: also grant it what"
                             " the trigger bodies read and write.")


def _definers_note(existing: str, user: str) -> list[str]:
    """A database dfr did not make (NC-68; F-UX-11): the rollback creates each trigger again only
    as its own definer, so its body keeps its definer's privileges, and one it may not create so
    is printed for the owner."""
    return _sql_note(f"rollback --apply creates the dropped triggers again only as their definers, never as {user}:"
                     f" one whose definer is another account needs SET_USER_ID (or SUPER) for {user}; without it,"
                     f" its statement is printed for {existing}'s owner, who creates it as that definer. The trigger"
                     " bodies keep their definers' privileges: grant nothing for them.")


def render(cfg: ReplicatorConfig, form: str, config_label: str) -> str:
    """A form printed away from the replicator host: no host values (role, instance id), so
    placeholders the scripts refuse to run with."""
    if form == "clone":
        return render_clone(cfg, config_label)
    if form == "access":
        from .setup_access import render_access

        return render_access(cfg, config_label)
    if form == "cloudformation":
        return render_cloudformation(cfg, config_label)
    if form == "sql":
        return render_sql(cfg, config_label)
    return render_cli(cfg, config_label)
