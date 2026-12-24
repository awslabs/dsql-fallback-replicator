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
  setup-clone`` (the endpoint, the secret, ``baseline.cutover_at``). Last, it waits until AWS has
  applied the target policy: until the host reads the secret steadily (``_permission_lines``).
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
# The action AWS names when IAM denies a call ("... is not authorized to perform: <action> on
# resource: ..."), a grep -o pattern whose match, after its first word, is the action; and the
# next: that fixes it (the retest of 2026-12-23). The scripts' end and dfr-fetch's refused say
# "<action> denied" with them alike: a denied ssm:SendCommand is named as a denied
# kinesis:DescribeStreamSummary is. An answer that names no action reads as before.
DENIED_ACTION = "perform: [a-z0-9-]*:[A-Za-z0-9]*"
DENIED_NEXT = "once this shell's credentials allow it, run it again"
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
    - ``ask_word``: a question only in a terminal, after what was typed before it is drained (bash
      3.2: ``read -t 1``), on fd 5 (dfr-run's screen, or stderr: D35); ``declined`` and ``got``
      say a cancel (conventions §5); ``account`` checks the shell's AWS account first.
    - ``live``: with a terminal on fd 4 (dfr-run's own stderr: it pipes the script's 1 and 2 to
      tee) or on stderr (bash run by hand), ``wait_until`` keeps one line there that changes every
      second (the state, the time waited); ``say`` takes it away first, and the next one waits a
      second, so that tee has written the line said. A ``✓`` 10 s or more after the step before it
      (a ``·`` is no step) says how long (``dur``, ``output.format_duration``'s spelling: ``4s``,
      ``2m``, ``14m 20s``, ``1h 5m``). The log gets only the steps: the 2026-12-07 hands-on test
      asked to see a wait go on, not a line every two minutes.
    - Progress counts (the 2026-12-20 retest, decision A): a run that walks through several steps
      after its question keeps one live line that says how far it is, ``◌ creating the CDC stream
      (2 of 5 done), 41s · safe to Ctrl-C``: ``STEPS`` (n) is fixed by the script when the work
      starts, ``STEPS_DONE`` (k) counts the finished steps (one not needed counts as done), and a
      resumed preparation starts at what its stopped run did (``DONE_BEFORE``, the kinds the
      preview counted as done). A counted line's time is the run's since the answer
      (``RUN_START``), one clock as on the host (``live_line.Steps``), and a step's estimate is
      rebased to it, said rounded up to whole minutes from a minute on (``of about 10m``, as the
      host's verify: the retest guide check of 2026-12-21). ``tick`` never lets the 76-column cut
      take the count or the time: `` · safe to Ctrl-C`` goes first, then `` of about <estimate>``,
      before the text is cut.
    - ``end``: the EXIT trap's screen of a run that stopped (the 2026-12-18 redesign, G04 and
      conventions §6; it replaces the verdict as the last line, V2-12, and the "(it continues from
      there)" note): line 1 first, ``stopped (Ctrl-C) <WHERE>`` (bold), ``stopped <WHERE>:
      <CAUSE>`` (bold red) or the script's own ``LEAD`` (``refused:``, ``waiting:``), ending in
      the run's total from a minute on (dropped, after AWS's error code, to stay in 76 columns);
      then, when the script names its steps' kinds (``STEP_KINDS``), ``done`` and ``to do`` rows
      (``DONE_KINDS``, and what AWS goes on doing by itself, ``GOES_ON``); a blank line, one
      ``next: [admin shell] …:`` with the run line (``again``), ``OTHER_WAY``, and a dim
      ``details: ~/dfr-setup/NAME.log`` when dfr-run keeps the log (``DFR_LOG``). ``CAUSE`` is the
      script's, else read from AWS's answer (``creds``: expired, missing or unknown credentials,
      a clock AWS refused, each with its NEXT), else ``<action> denied`` when AWS names it (``is
      not authorized to perform: <action>``, ``DENIED_ACTION``), its NEXT "once this shell's
      credentials allow it" (``DENIED_NEXT``, as dfr-fetch's) over the script's own, else ``AWS
      refused a call (<code>)``. ``NEXT``
      replaces "fix what the log shows" (a wait that ran out, a stop); ``AGAIN`` names another
      script to run first (the preparation, NS10); ``KEEP`` goes on the run line before
      ``./dfr-run`` (the value to give: a placeholder ``guard`` refused, the pinned cutover_at);
      ``VERDICT`` keeps it quiet once the script said its own. Each of these is emptied in the
      helpers' first lines, never read from the person's environment (the review of batch E: an
      exported ``AGAIN`` or ``KEEP`` rewrote the run line). The advice is said once.
    - Ctrl-C (CRIT-02): the live line (and the ``^C`` on it) goes, then the same screen, its line 1
      ``stopped (Ctrl-C) <WHERE>``; before the yes (``ASKING``) it is a cancel: ``cancelled
      (Ctrl-C): nothing changed``, the question's line kept (``BLANK=q``). dfr-run's sed ignores
      the signal, so the end reaches the log. dfr-aws.err is made after the traps (``_trap``),
      and ``end`` reads it with ``grep -s``, so that a stop before it is there says nothing more.
    - The screen (``SCREEN``): under dfr-run 6, stdout and stderr go to NAME.log only, and what the
      person sees goes through ``show`` (dfr-run's stdout, fd 5, and the log): the preview, the
      question (``ask_word``, after typed input is drained), the live line (fd 4) and the end.
      Without it (by hand, tools 5's dfr-run, VERBOSE=yes) every line is on the screen as before.
    - Colors (R-C): with ``DFR_COLOR`` (dfr-run sets it for a run on a terminal without
      NO_COLOR; the script clears it on a dumb terminal, TERM=dumb, since tools 4's dfr-run set it
      there too), ``step`` colors its mark only, after the wrap (widths are of the plain text):
      ``✓`` green, ``✗`` red, ``·`` dim; a ``!`` row is yellow on its whole line, each of its
      lines (``paint``, which ``cmd``'s bold shares; decision C (colors) of the 2026-12-20
      retest, over R-C's mark-only rule for ``!``);
      ``live`` makes its ``◌`` dim and the ticking time (the elapsed value and its `` of about
      <estimate>``) cyan, 36, not bold: the count and a fixed wait (``up to 1m 40s``) stay plain
      (decision C); ``say``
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
        # SCREEN: dfr-run 6 keeps the script's stdout and stderr for NAME.log only (DFR_SCREEN) and
        # gives its own screen on fd 5: what the person sees there is said through show (the
        # preview, the question, the end lines); the steps, AWS's answers and the heartbeats go to
        # the log. Else (bash by hand, tools 5's dfr-run, VERBOSE=yes) fd 5 is stderr and every line
        # is on the screen, as before (G04, canonical 3).
        'SCREEN=; if [[ ${DFR_SCREEN-} == 1 ]] && { true >&5; } 2>/dev/null; then SCREEN=1; else exec 5>&2; fi',
        # BLANK: the last line said is a section's blank line (1; say and step clear it), or (q)
        # the cursor is after a question (ask_word): what a Ctrl-C's verdict starts with (end, R-B).
        # STEP_START: when the step before began (step's duration).
        'DFR_TTY=1; [ -t 4 ] || { [ -t 2 ] && exec 4>&2; } || DFR_TTY=; STEP_START=$SECONDS BLANK=',
        # What end and live read, which the script sets only where it needs one, emptied before
        # anything reads them: one exported in the person's shell (dfr-run passes it on) never
        # changes a verdict or the run line it gives (AGAIN='teardown --yes' made a failed clone's
        # run line skip the teardown's typed word; VERDICT=1 hid the verdict; the review of batch E).
        # LEAD: end's line 1 when the script chose it (refused:, waiting:); CAUSE: why a step
        # stopped, in the person's words; KIND: the step's kind (begin), DONE_KINDS the kinds in
        # place, STEP_KINDS all of them (|-separated), GOES_ON what AWS goes on doing by itself;
        # ASKING=1 while nothing can have changed (the preview, the question); DONE and TODO: a stop's
        # rows in the script's own words, in place of the kinds' (the clone's, G05-clone-ctrl-c);
        # MILESTONE: a line the person acts on was shown (the clone's cutover_at), and line 1 then
        # follows one blank line; ABOUT: the step's estimate in seconds, which the live line names;
        # LOOK: a ! row under the to do row, what a stop left changed (the teardown's clone, its
        # deletion protection off: G11-07). STEPS and STEPS_DONE: the live line's count, n and k (0
        # of 0: none), DONE_BEFORE the kinds a stopped preparation did, which its resume counts
        # (the 2026-12-20 retest, decision A).
        # '' but for the last: an empty one followed by another is SC1007.
        "NEXT='' KEEP=() AGAIN='' OTHER_WAY='' VERDICT='' STOPPED='' LEAD='' CAUSE='' KIND='' LIVE_TEXT=''"
        " GOES_ON='' GOING='' WAITING='' DONE_KINDS='' STEP_KINDS='' ASKING='' DONE='' TODO='' MILESTONE=''"
        " LOOK='' ABOUT=0 STEPS=0 STEPS_DONE=0 DONE_BEFORE='' RUN_START=$SECONDS LIVE=",
        # The values set by the person on dfr-run's line (DFR_OWN, printf %q's words), kept on every
        # run line the script gives (again).
        'RUN_OWN=(); read -r -a RUN_OWN <<<"${DFR_OWN-}" || :',
        # A dumb terminal (TERM=dumb) moves no cursor: no live line (\r\e[K) and no cursor up at
        # ask_word (\e[A), as the host's cursor_ok (STYLE rule 15; the packed transport's extra 1).
        # It gets no color either, whoever passed DFR_COLOR: tools 4's dfr-run never checks TERM
        # (the review of the packed transport, F1). '' since an empty first one is SC1007.
        "[[ ${TERM-} != dumb ]] || DFR_TTY='' DFR_COLOR=",
        # ESC: an escape's start when dfr-run's screen is a terminal (DFR_COLOR, which it sets for
        # each run: empty without one, or with NO_COLOR); dfr-run takes the escapes out of the log
        # (R-C). WHERE: where a run stopped, which each step sets (end's line 1).
        "ESC=${DFR_COLOR:+$'\\e['}; WHERE=\"before anything was created\"",
        # live TEXT [TIME [AFTER]]: "  ◌ TEXTTIMEAFTER", TEXT cut so that the line is 76 columns at
        # most, before the ◌ is made dim and TIME, the ticking time, cyan (36, not bold: decision C
        # (colors) of the 2026-12-20 retest; the widths are of the plain text). live "" takes it away
        # only while one shows (LIVE): fd 4 is the terminal itself, the script's lines come later
        # through tee and cat, so an erase with no line up could cut into a line still on its way
        # (say calls live "" before every line; the flake of 2026-12-11). TIME and AFTER are a few
        # columns each: the cut is never below 0.
        'live() { [[ -z $DFR_TTY || -z $1$LIVE ]] || { LIVE=$1; set -- "$1" "${2-}" "${3-}"; printf \'\\r\\e[K%s\''
        ' "${1:+  ${ESC:+${ESC}2m}◌${ESC:+${ESC}m} ${1:0:72 - ${#2} - ${#3}}${2:+${ESC:+${ESC}36m}$2${ESC:+${ESC}m}}$3}" >&4; }; }',
        # tick: the step's live line (LIVE_TEXT, the time since it began: G04-prepare-progress), with
        # how far the run is (STEPS_DONE of STEPS, decision A of the 2026-12-20 retest), its estimate
        # while under it (ABOUT, G05-clone-progress), and safe to Ctrl-C once nothing is asked (the
        # reads before a question are a cancel: G05-clone-fetch-wait). A counted line (STEPS) has one
        # clock, the run's since the answer (RUN_START), as the host's (live_line.Steps): a time that
        # fell back to 0s at each step next to a count that went on read as a restart (the review of
        # decision A, conventions §5). The step's estimate is then the run's time when the step should
        # be done (its start on that clock plus ABOUT), shown while the step is under ABOUT. The count
        # and the time are never cut (decision A): past 76 columns safe to Ctrl-C goes first, then
        # the estimate, and only then is the text cut, measured with the time at its widest (wide).
        # The estimate is said rounded up to whole minutes from a minute on, as the host's verify
        # (verify_cmd._shown_total; the of its arithmetic assigns is the subshell's), and still goes
        # at ABOUT itself: a resumed clone's "of about 9m 41s" put the line over 76 columns from 1m
        # on, and safe to Ctrl-C was gone for the rest of it; "of about 10m" keeps it, as a first
        # run's "of about 15m" (the retest guide check of 2026-12-21, resumed clone).
        # doing TEXT [ABOUT]: what the live line says from now on; begin KIND [TEXT [ABOUT]]: a step
        # starts (where a stop names), its line drawn here, in the script's own shell, so that end
        # knows to take it away.
        'tick() { [[ -z $LIVE_TEXT ]] || { local from=$STEP_BEGAN count=", " of=\'\' safe=\'\' took room',
        '  ((STEPS == 0)) || { from=$RUN_START; count=" ($STEPS_DONE of $STEPS done), "; }',
        '  ((SECONDS - STEP_BEGAN >= ABOUT)) ||'
        ' of=" of about $(dur $(((of = STEP_BEGAN - from + ABOUT) < 60 ? of : (of + 59) / 60 * 60)))"',
        '  [[ $ASKING ]] || safe=" · safe to Ctrl-C"; took=$(dur $((SECONDS - from))); room=$((72 - ${#count} - $(wide "$took")))',
        '  ((${#LIVE_TEXT} + ${#of} + ${#safe} <= room)) || safe=; ((${#LIVE_TEXT} + ${#of} <= room)) || of=',
        '  live "${LIVE_TEXT:0:room - ${#of}}$count" "$took$of" "$safe"; }; }',
        'doing() { LIVE_TEXT=$1 STEP_BEGAN=$SECONDS ABOUT=${2:-0}; tick; }',
        'begin() { KIND=$1 WHERE="at the $1"; doing "${2:-creating the $1}" "${3-}"; }',
        # kind_done: the step's kind is in place (a ✓ step, or one found there already); in the
        # preparation (the only script with STEP_KINDS) one more of its steps is done, unless the
        # stopped run it resumes did it (DONE_BEFORE, counted when the work started: decision A).
        'kind_done() { [[ -z $KIND || ", $DONE_KINDS, " == *", $KIND, "* ]] || { DONE_KINDS+=${DONE_KINDS:+, }$KIND',
        '  [[ -z $STEP_KINDS || ", $DONE_BEFORE, " == *", $KIND, "* ]] || ((++STEPS_DONE)); }; }',
        # wide TIME: the columns dur's TIME takes at its widest while its first part stays (59s,
        # 6m 59s, 1h 59m), as the host's live_line.widest: a line fitted with it keeps one shape for
        # the whole minute (6m is shorter than 6m 1s: the hint came back for the one second at each
        # whole minute, the retest guide check of 2026-12-21).
        'wide() { local first=${1%% *}; if [[ $first == *s ]]; then echo 3; else echo $((${#first} + 4)); fi; }',
        # format_duration's two largest units: 4s, 2m, 14m 20s, 1h 5m, 3d 2h.
        'dur() { local parts=() left=$1 unit size; for unit in 86400d 3600h 60m 1s; do size=${unit%?};'
        ' ((left < size)) ||',
        '  { parts+=("$((left / size))${unit: -1}"); left=$((left % size)); }; done;'
        ' echo "${parts[0]:-0s}${parts[1]:+ ${parts[1]}}"; }',
        # With VERBOSE=yes each call's line, the live line taken away first (it comes through
        # tee, after the live line: on its row otherwise); else the step's live line, its time.
        "aws() {",
        '  if [[ ${VERBOSE-} == yes ]]; then live ""; printf \'+ aws %s\\n\' "$*" >&3; else tick; fi',
        # AWS's answer as it is kept, folded to the screen's 76 columns as every line (R5): in the
        # log only when dfr-run keeps the output (SCREEN).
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
        # labelled: a leading next: or then: bold cyan, and [host] or [admin shell] right after it or
        # after a "→ " FIRST bold blue (the packed transport's extra 7), the label (or the →) apart
        # from the text. An item's "then: " FIRST (need's step after a command that asks) is painted
        # as next: is. With SCREEN a line said goes to the log, and the live line stays.
        'say() { local words=() text tag label=; BLANK=; [[ $SCREEN ]] || live ""; read -r -a words <<<"$3"; text=$(wrap "$1" "$2" ""'
        ' ${words[@]+"${words[@]}"})',
        '  [[ -z $ESC ]] || { case $text in next:*|then:*) label="${ESC}1;36m${text:0:5}${ESC}m" text=${text:5};;',
        '  *) [[ $1 != *"→ " && $1 != *"then: " ]] || label=${1% } text=${text#"${1% }"}'
        ' label=${label/then:/${ESC}1;36mthen:${ESC}m};; esac',
        '  case $text in " [host]"*|" [admin shell]"*) tag=${text%%]*}]; text=" ${ESC}1;34m${tag:1}${ESC}m${text:${#tag}}";; esac'
        '; }; echo "$label$text"; }',
        # show COMMAND...: what COMMAND prints, on dfr-run's screen too when the output is kept for
        # the log (SCREEN), the live line taken away first.
        'show() { local text; text=$("$@"); [[ -z $SCREEN ]] || { live ""; printf \'%s\\n\' "$text" >&5; }; printf \'%s\\n\' "$text"; }',
        # lead LINE: a line 1, its lead painted as the host's (output.lead): up to its first colon,
        # or the whole of a stop's with no colon but its total; done green, a stop by an error,
        # refused and cannot tell bold red, the rest bold (conventions §1). Wrapped only past 76.
        'lead() { local head=${1%%:*} color="1;31" text; [[ $head == "$1" ]] && { [[ $1 != *")" ]] || head=${1% (*}; } || head+=:',
        '  case $1 in done:*) color=32;; "stopped (Ctrl-C)"*|waiting:*|cancelled*|"dry run:"*|"nothing to do:"*) color=1;; esac',
        # Painted line by line, once wrapped: a lead that wraps (a long WHERE) is painted on each of
        # its lines, after the indent; left, its characters still to paint (a break takes a space).
        '  text=$(say "" "  " "$1"); [[ $ESC ]] || { echo "$text"; return 0; }; local left=${#head} line pad part',
        '  while IFS= read -r line; do pad=${line%%[! ]*} part=${line#"$pad"}; if ((left <= 0)); then echo "$line"',
        '    elif ((${#part} >= left)); then echo "$pad$ESC${color}m${part:0:left}${ESC}m${part:left}"; left=0',
        '    else echo "$pad$ESC${color}m$part${ESC}m"; left=$((left - ${#part} - 1)); fi; done <<<"$text"; }',
        # paint SGR: each line it reads painted after its indent with DFR_COLOR, opened again after
        # a reset inside it, so that no line is half painted (decision C (colors) of the 2026-12-20
        # retest); as it came without.
        'paint() { local on=${ESC:+$ESC$1m} off=${ESC:+${ESC}m} line pad; while IFS= read -r line; do'
        ' pad=${line%%[! ]*} line=${line#"$pad"}; echo "$pad$on${line//"$off"/$off$on}$off"; done; }',
        # The mark is colored once the line is wrapped (R-C): ✓ green, ✗ red, · dim. A ! row is
        # yellow on the whole of each of its lines (decision C (colors) of the 2026-12-20 retest;
        # R-C painted its mark only).
        'step() { local took=$((SECONDS - STEP_START)) text=$2 color=2; BLANK=; [[ $1 == · ]] || STEP_START=$SECONDS',
        f'  [[ $1 != ✓ ]] || {{ kind_done; ((took < 10)) || text+=" ($(dur $took | tr \' \' \'{_CITE_GLUE}\'))"; }}',
        '  text=$(say "  $1 " "    " "$text"); case $1 in ✓)color=32;;✗)color=31;;!)paint 33 <<<"$text"; return 0;;esac',
        '  echo "${text/"$1"/${ESC:+$ESC${color}m}$1${ESC:+${ESC}m}}"; }',
        # cmd WORD...: a command as a person copies it, wrapped; each line bold after its indent
        # with DFR_COLOR, as the host's (output.copy_block; the packed transport's extra 6).
        'cmd() { wrap "    " "      " " \\\\" "$@" | paint 1; }',
        # again: this script's run line, with the values set by the person (RUN_OWN) and a
        # placeholder to fill in (KEEP) in front of ./dfr-run, as one command to paste.
        'again() { cmd cd \\~/dfr-setup "&&" ${KEEP[@]+"${KEEP[@]}"} ${RUN_OWN[@]+"${RUN_OWN[@]}"} ./dfr-run "${AGAIN:-$RUN_NAME}"; }',
        # mark [N]: a copy marker (R-A, output.copy_marker's text) at indent 2, its dashes to column
        # 76, dim with DFR_COLOR: before a block of N lines, or (no N) after it.
        'mark() { local text="-- to here "; [[ -z ${1-} ]] || text="-- copy from here: $1 lines "',
        "  while ((${#text} < 74)); do text+=-; done; printf '  %s\\n' \"${ESC:+${ESC}2m}$text${ESC:+${ESC}m}\"; }",
        # blk LINES: the commands a person copies under one label (cmd's lines) as one block, between
        # copy markers from 2 lines on (R-A; the packed transport's extra 5), its lines as they are.
        "blk() { local count=${1//[!$'\\n']/}; count=$((${#count} + 1)); ((count < 2)) || mark $count; printf '%s\\n'"
        " \"$1\"; ((count < 2)) || mark; }",
        # A placeholder (<...>) the run line did not fill in: refused, and its run line has it in
        # front, quoted, to fill in: pasted as it is, it is refused again, no redirection (the
        # review of K5). KEEP is an array: a quote in a plain variable is ShellCheck's SC2089.
        'guard() { local name; for name; do [[ ${!name} != "<"* ]] || { LEAD="refused: $name is not filled in"',
        "  NEXT=\"fill in $name, then run it again\" KEEP=(\"$name='${!name}'\"); exit 1; }; done; }",
        # creds: CAUSE and NEXT from AWS's answer kept in dfr-aws.err when it is the shell's
        # credentials (RENEW) or its clock (CLOCK, with the time it reads); 1 when neither.
        "creds() {",
        # The time it reads and its UTC glued (_CITE_GLUE), never parted by the wrap.
        f"  if grep -sqE '{CLOCK}' dfr-aws.err; then CAUSE=\"this shell's clock is off"
        f" {_glued('(it reads ')}$(date -u +%H:%M){_glued(' UTC)')}\"",
        "    NEXT=\"set this shell's clock right, then run it again\"; return 0; fi",
        f"  grep -sqE '{RENEW}' dfr-aws.err || return 1",
        "  NEXT=\"renew this shell's AWS credentials, then run it again\"; case $(<dfr-aws.err) in",
        "    *ClientTokenId*|*nrecognizedClient*) CAUSE=\"AWS does not know this shell's credentials\";;",
        "    *locate\\ cred*) CAUSE=\"this shell has no AWS credentials\";; *) CAUSE=\"this shell's AWS credentials expired\";;",
        "  esac; }",
        *([] if not ask else [
            # The question on dfr-run's screen (fd 5), after what was typed before it is taken away
            # (bash 3.2 has no read -t 0: one second with nothing typed), and in the log with its
            # answer. Without SCREEN, on stderr: its line ends the same on the screen and in the log
            # (STYLE rules 4 and 16, re-test Q-04): an answer's Enter, which the terminal echoes and
            # the log does not get, is taken back first (cursor up) on the terminal of fd 4; an end
            # of input (Ctrl-D) echoes none. On a dumb terminal (no cursor up) the screen keeps the
            # echo's line: one blank line the log has not.
            "ask_word() {",
            "  local eof=; ANSWER=; [ -t 0 ] || return 1",
            "  while read -r -t 1 _; do :; done",
            "  printf '%s: ' \"$2\" >&5; BLANK=q ASKED=$2",
            "  if read -r ANSWER; then [[ $SCREEN || -z $DFR_TTY ]] || printf '\\e[A' >&4; else ANSWER='' eof=1; fi",
            "  if [[ -z $SCREEN ]]; then echo >&2; else [[ -z $eof ]] || echo >&5; printf '%s: %s\\n' \"$2\" \"$ANSWER\"; fi",
            "  STEP_START=$SECONDS RUN_START=$SECONDS BLANK=",
            '  [ "$ANSWER" = "$1" ]',
            "}",
            # account ID [NOTE]: the shell's AWS credentials are for account ID, checked before the
            # preview (sts get-caller-identity; --region: an admin shell may have no default one):
            # else refused, or cannot tell when AWS does not answer or refuses the check; nothing has
            # changed yet. NOTE: where ID comes from, for the log (the teardown's: the record's).
            "account() {",
            '  local seen id; if ! seen=$(aws sts get-caller-identity --region "$REGION" --query "[Account,Arn]" --output text)',
            # Expired or missing credentials: refused; AWS's refusal with an error code (AccessDenied,
            # an opt-in Region's RegionDisabledException, a wrong secret key's SignatureDoesNotMatch):
            # "cannot tell: AWS refused the account check (<code>)", a check before the preview, not
            # a stopped run (no done or to do rows); no answer at all: cannot tell either.
            '  then if creds; then LEAD="refused: $CAUSE"; else'
            " id=$(sed -n 's/.*An error occurred (\\([A-Za-z0-9.]*\\)).*/\\1/p' dfr-aws.err 2>/dev/null | head -n 1) || :",
            '    if [[ $id ]]; then LEAD="cannot tell: AWS refused the account check ($id)"; else',
            '    LEAD="cannot tell: AWS does not answer this shell (could not connect)"',
            '    NEXT="once this shell reaches AWS, run it again"; fi; fi; exit 1; fi',
            '  id=${seen%%[[:space:]]*}; [[ $id != "$1" ]] || { echo "this shell\'s AWS account: $id (${2:-checked})"; return 0; }',
            '  echo "this shell\'s AWS account: $id, not $1${2:+ ($2)}"; echo "  ${seen#*[[:space:]]}"',
            '  LEAD="refused: this shell\'s AWS credentials are for account $id"',
            '  NEXT="sign in to account $1, then run it again"; exit 1',
            "}",
            # declined [ (Ctrl-C)] [GOT]: the answer was not the word; nothing changed (conventions §5).
            "declined() {",
            '  show lead "cancelled$1: nothing changed${2-}"; show echo',
            '  show say "" "" "next: [admin shell] to go ahead after all, run it again:"; show blk "$(again)"',
            "}",
            # got: what came instead of the word, for declined: an empty line (Ctrl-D too), the
            # answer quoted when it is short and printable, else another answer.
            "got() {",
            '  local text="an empty line"; [[ -z $ANSWER ]] || text="another answer"',
            '  [[ -z $ANSWER || ${#ANSWER} -gt 20 || $ANSWER == *[![:print:]]* || $ANSWER == *\\"* ]] || text="\\"$ANSWER\\""',
            '  echo " (got $text, not $1)"; }']),
        # exists AWS-ARGS: 1 only when AWS says it is not there; failed WHAT ERROR: a step that
        # failed, AWS's answer folded under it once (ADM-04, F13), in the log with SCREEN.
        "exists() {",
        '  local err; err=$(aws "$@" 2>&1 >/dev/null) && return 0',
        '  case $err in',
        # One arm, its patterns continued at each |\ (bytes: SSM_LIMIT, the review of 2026-12-08).
        # Not there is an answer, not a refusal: dfr-aws.err is emptied, so that a stop of the
        # script's own after it is never "AWS refused a call" (end).
        *[f"    {arm}|\\" for arm in arms[:-1]], f"    {arms[-1]}) : >dfr-aws.err; return 1;;",
        "  esac",
        # The note one word to the wrap (_CITE_GLUE; V2-03): never "nothing):" alone on a line.
        f'  failed "could not ask AWS about ${{4:-it}} {_glued("(this step changed nothing):")}" "$err"',
        "}",
        'failed() { step ✗ "$1" >&2; say "    " "    " "${2//$\'\\n\'/ }" >&2; exit 1; }',
        # wait_until MINUTES WANTED WHAT COMMAND...: raw, the state as COMMAND prints it (state, with
        # its tabs as commas). While it waits, AWS goes on by itself (GOES_ON, end's done row) and
        # what it waits for is kept for the log (WAITING), which end writes after a stop.
        "wait_until() {",
        "  local minutes=$1 wanted=$2 what=$3 raw state tries=0 began=$SECONDS text line; shift 3",
        '  [[ -z $KIND ]] || GOES_ON="AWS goes on ${GOING:-creating} the $KIND"',
        "  while :; do",
        "    raw=$(\"$@\"); state=${raw//$'\\t'/, }; text=$(dur $((SECONDS - began))); WAITING=\"$what was $state ($text)\"",
        # wanted is a pattern: unquoted.
        "    # shellcheck disable=SC2254",
        '    case $raw in',
        '      $wanted) [[ $LIVE_TEXT ]] || live ""; GOES_ON=\'\' WAITING=; return 0;;',
        *[f"      {line}" for line in bad],
        '        GOES_ON=\'\' WAITING=\'\' CAUSE="it will not become ready (${state%%,*})"',
        '        say "" "" "$what is $state: it will not become ready" >&2; exit 1;;',
        "    esac",
        # A wait that runs out keeps GOES_ON: AWS goes on by itself, so the kind counts as done, as
        # after a stop (the 2026-12-19 retest, problem 19: it sat under to do, and the run again
        # previewed it as if it would make another).
        "    ((tries < minutes * 6)) || { say \"\" \"\" \"$what is still $state after $text: nothing failed\" >&2",
        '      LEAD="waiting: $what is still $state ($text)"; WAITING=\'\' NEXT="run it again to go on waiting"',
        '      [[ -z $KIND ]] || LEAD="waiting: AWS is still ${GOING:-creating} the $KIND ($text)"; exit 1; }',
        # From two minutes on, every two minutes; the advice on the first only (ADM-01), and none
        # where the live line says it (LIVE_TEXT).
        "    if ((tries && tries % 12 == 0)); then",
        '      ((tries > 12)) || [[ $LIVE_TEXT ]] || text+="; safe to stop (Ctrl-C): running it again continues from here"',
        '      step · "$what: $state, $text"',
        "    fi",
        "    ((++tries))",
        # Without a step's live line, the state and the time waited, which ticks too: cyan, and
        # never cut (decision C); its words (line) cut with the time at its widest (wide), as tick's,
        # and the ", " before the time kept.
        '    if [[ -z $DFR_TTY ]]; then sleep 10; else',
        '      for _ in {1..10}; do sleep 1; if [[ $LIVE_TEXT ]]; then tick; else line="$what: $state"',
        '        text=$(dur $((SECONDS - began))); live "${line:0:70 - $(wide "$text")}, " "$text"; fi; done',
        "    fi",
        "  done",
        "}",
        # end CODE: the EXIT trap's screen of a run that stopped (G04, conventions §6): line 1 (a
        # Ctrl-C's stop, the script's own LEAD, or "stopped <WHERE>: <CAUSE>", the cause read from
        # AWS's answer when the script gave none), with the run's total from a minute on; the done
        # and to do rows by kind (STEP_KINDS); next: with the run line; details: when dfr-run keeps
        # the log. Before the yes (ASKING) a Ctrl-C is a cancel: nothing changed. A cause read from
        # AWS's answer is the action it names ("not authorized to perform: <action>") as "<action>
        # denied", one word to the wrap (_CITE_GLUE, V2-03), whose next: wins over the script's
        # (as creds'); else "AWS refused a call (<code>)". Line 1 drops AWS's error code first,
        # then the total, to stay in 76 columns; longer, it wraps.
        "end() {",
        '  [[ $1 != 0 && -z $VERDICT ]] || return 0; local line code act total=\'\' kind todo=',
        '  if [[ $1 == 130 && $ASKING ]]; then declined " (Ctrl-C)"; return 0; fi',
        '  live ""; [[ -z $WAITING ]] || step · "$WAITING"',
        "  code=$(sed -n 's/.*An error occurred (\\([A-Za-z0-9.]*\\)).*/\\1/p' dfr-aws.err 2>/dev/null | head -n 1) || :",
        # || : as for code: under pipefail, a grep that finds nothing would end the trap.
        f"  act=$(grep -so '{DENIED_ACTION}' dfr-aws.err | head -n 1) || :",
        '  if [[ $1 == 130 && $STOPPED ]]; then line="stopped (Ctrl-C) $WHERE"',
        '  elif [[ $LEAD ]]; then line=$LEAD',
        '  else creds || [[ $CAUSE ]] || { CAUSE="a step failed"; [[ ! -s dfr-aws.err ]] || CAUSE="AWS refused a call${code:+ ($code)}"',
        f'    [[ -z $act ]] || CAUSE="${{act#* }}{_CITE_GLUE}denied" NEXT="{DENIED_NEXT}"; }}',
        '    line="stopped $WHERE: $CAUSE"; fi',
        '  ((SECONDS - RUN_START < 60)) || total=" ($(dur $((SECONDS - RUN_START))))"',
        '  [[ $line != stopped* ]] || { line+=$total; ((${#line} < 77)) || line=${line/" ($code)"/}'
        '; ((${#line} < 77)) || line=${line%"$total"}; }',
        # The script's own NEXT stands (a teardown's "once AWS has deleted it"); the INT trap empties it.
        '  [[ -z $STOPPED || ${NEXT-} ]] || NEXT="to go on from there, run it again"',
        '  kind=${DFR_LOG:+what the log shows}; [[ ${NEXT-} ]] || NEXT="fix ${kind:-the error above}, then run it again"',
        # A blank line before it (in the log only, with SCREEN; on the screen too after a milestone
        # kept above it, G05-clone-ctrl-c), but none of its own after a section's blank line when it
        # is a Ctrl-C's (BLANK=1): one, not two (the review of 2026-12-08, L1).
        '  if [[ $MILESTONE ]]; then show echo; elif [[ $1$BLANK != 1301 ]]; then echo; fi; show lead "$line"',
        # The rows: none for a refusal; the script's own (DONE, TODO); else by kind (STEP_KINDS).
        '  if [[ $line == refused:* || $line == "cannot tell:"* ]]; then DONE=',
        '  elif [[ $DONE ]]; then todo=$TODO',
        '  elif [[ $STEP_KINDS ]]; then',
        '    while read -r -d "|" kind; do [[ ", $DONE_KINDS, " == *", $kind, "* || $GOES_ON == *" $kind" ]] ||'
        ' todo+=${todo:+, }$kind; done <<<"$STEP_KINDS|"',
        '    DONE=${DONE_KINDS:-nothing yet}${GOES_ON:+; $GOES_ON}',
        "  fi",
        '  [[ -z $DONE ]] || show say "  done   " "         " "$DONE"',
        '  while IFS= read -r kind; do [[ -z $kind ]] || show say "  to do  " "         " "$kind"; done <<<"$todo"'
        '; [[ -z $LOOK ]] || show step ! "$LOOK"',
        f'  show echo; show say "" "" "next: [admin{_CITE_GLUE}shell] $NEXT:"; show blk "$(again)"',
        '  [[ -z $OTHER_WAY ]] || show echo "$OTHER_WAY"',
        '  [[ -z ${DFR_LOG-} || $line == refused:* ]] ||'
        ' { show echo; show echo "${ESC:+${ESC}2m}details: ~/dfr-setup/$DFR_LOG${ESC:+${ESC}m}"; }',
        # A stop exits 1, a Ctrl-C's 130: never the AWS CLI's 254 or 255 that set -e passed on (the
        # 2026-12-19 retest, problems 20 and 78; G04-prepare-failed: exit 1).
        '  [[ $1 == 130 ]] || exit 1',
        # To fd 3, the script's own stderr (its first line): a Ctrl-C during a call of the aws
        # function runs the traps with that call's 2>dfr-aws.err still in place (command is a
        # builtin, its redirection the shell's), and end's lines went into the file, on neither the
        # screen (tools 5) nor the log (SCREEN).
        "} >&3",
        # The ^C's line is taken away (a terminal's only): line 1 takes its place, on the screen as
        # in the log; a Ctrl-C at a question (BLANK=q) keeps the question and ends its line.
        # int_trap=False: the script sets its own before anything runs (the teardown's, which also
        # stops its waiter). LIVE=1: the ^C is there to take away, whether or not a live line was up.
        *(["""trap '[[ $BLANK == q ]] && { echo >&5; [[ -z $SCREEN ]] || echo "$ASKED:"; } || LIVE=1 live ""; STOPPED=1 NEXT=; exit 130' INT"""] if int_trap else []),
    ]


def _run_name(form: str, path: str) -> str:
    """The NAME of ``./dfr-run NAME`` for this configuration (``run_command``: a rehearsal's
    ``clone-<stem>``)."""
    return run_command(form, path).text.rsplit(" ", 1)[1]


def _trap(verdict: str, form: str, path: str, note: str = "") -> str:
    """The EXIT trap of an admin script (``end``), right after its helpers (before them only its
    values are set, and an exit there would find no ``end``), so that any stop ends with its
    screen (G04, conventions §6), and ``RUN_NAME``, the name of this configuration's script, which
    every run line the script gives runs (``again``). ``verdict`` and ``note`` are the words of the
    verdict line before the 2026-12-18 redesign, kept for the callers: line 1 now says where it
    stopped and why. Then dfr-aws.err, which the ``aws`` function keeps AWS's answer in: once both
    traps are set (the review of K5)."""
    del verdict, note
    return f"RUN_NAME=${{DFR_NAME:-{_run_name(form, path)}}}; trap 'end $?' EXIT; :>dfr-aws.err"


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


def _fetch_run_lines(fetch: str, fetcher: str, *, log: str = "prepare.log", say_it: bool = True) -> list[str]:
    """dfr-fetch and dfr-run, written before the first AWS step (D25), so that a run that stops
    later still leaves them. Each is written beside and then moved in place: ``./dfr-run prepare``
    runs this script, and a bash script rewritten in place under the running dfr-run would go on
    reading the new file at the old offset. With ``DFR_TOOLS_ONLY=yes`` (the bootstrap block, and
    the tools-only block of an admin shell whose tools are older, S35) the script ends there, before
    its guards and any AWS call: the line that says so goes into the preparation's log ``log``
    (with its time: the log's first line before dfr-run's record, G04), and, ``say_it``, on the
    screen too, so that a tools-only block never ends on an empty screen (G12-14); the bootstrap
    block, whose ``./dfr-run prepare --local`` follows at once, says nothing of them. A whole run
    says nothing of the tools (they are the copy that runs it; re-test Q-29)."""
    lines = ['TOOLS_DIR=$HOME/dfr-setup; mkdir -p "$TOOLS_DIR"',
             'put() { local temp=$TOOLS_DIR/.$1.new; cat >"$temp"; chmod 755 "$temp"; mv -f "$temp" "$TOOLS_DIR/$1"; }']
    for name, text in ((fetcher, fetch), ("dfr-run", run_script())):
        lines += [f"put {shlex.quote(name)} <<'DFR_SCRIPT'", *text.rstrip("\n").split("\n"), "DFR_SCRIPT"]
    written = f"{_in_quotes(fetcher)} and dfr-run written in ~/dfr-setup"
    return lines + [
        f'[[ ${{DFR_TOOLS_ONLY-}} != yes ]] || {{ W="{written}" L=$TOOLS_DIR/{log}'
        '; { [[ ! -s $L ]] || echo; echo "$W ($(date -u +%H:%M) UTC)"; } >>"$L"'
        + ('; say "" "" "$W"' if say_it else "") + "; return 0; }"]


def render_cli(cfg: ReplicatorConfig, config_label: str, role: Optional[str] = None, *,
               instance_id: Optional[str] = None, now: Optional[datetime] = None,
               tools_line: bool = True) -> str:
    """``setup`` (form ``prepare``, also bare): the preparation script, run in the admin shell. ``role`` and
    ``instance_id``: the replicator host's instance role and id (IMDS), when setup runs there; else
    a placeholder the script refuses to run with, and a dfr-fetch that asks for the host's id. On
    the host (``instance_id`` given), the configuration dfr-fetch gets the next scripts for is the
    one this was printed from (a rehearsal's has names of its own); else the service's: the run
    line it names follows ``_host_config_path``, as every form's does. ``now``: the print time.
    ``tools_line``: a tools-only run (``DFR_TOOLS_ONLY=yes``) says that it wrote the tools, as
    the tools-only blocks need (``dfr setup tools``); False for the bootstrap block, whose
    ``./dfr-run prepare --local`` follows at once: the line then goes to the log only (G04).

    Under dfr-run 6 (``DFR_TOOLS=6``) it checks the shell's AWS account, previews what it creates
    and asks for yes itself (``_preview_lines``); its steps go to the log, and the screen gets
    line 1 and one next: (G04)."""
    n = Names(cfg)
    names = setup_names.names(cfg)
    path = _host_config_path(config_label, instance_id is not None)
    fetcher = PurePosixPath(fetch_command("clone", path).text.split()[-2]).name
    rds_mysql = _rds_mysql(cfg)
    # A database that exists now (target.existing, NC-15): no parameter group is made for it.
    existing = cfg.target.existing
    family = rds_mysql and not cfg.target.clone_of and not existing
    printed = _printed_at(now)
    group = [] if existing else _target_preparation_lines(cfg, names)
    header = [
        "#!/usr/bin/env bash",
        f"# dsql-fallback-replicator {__version__}: the AWS preparation for {_comment(config_label)}",
        f"# Printed by dfr setup on {printed}. Safe to run again. Values",
        # No line but the last may end in dfr-end: the bootstrap block's grep looks for it.
        "# below can be given on the run line; VERBOSE=yes shows each aws call. Cut short (no",
        "# dfr-end last line), it runs nothing.",
        # dfr-run 6 shows no view of its own for a script that previews and asks itself (G04).
        ASKS_MARK,
    ]
    source = ([] if not cfg.target.clone_of or cfg.target.engine != "aurora-mysql" else
              _variable("SOURCE_INSTANCE" if cfg.target.platform == "rds" else "SOURCE_CLUSTER",
                        cfg.target.clone_of, "the original, whose parameter group the target's copies"))
    # The preview's rows, by kind (end's done and to do rows name the same kinds).
    rows = [("Kinesis stream", "$STREAM"), ("CDC role", names.cdc_role),
            ("CDC stream", "from DSQL cluster $DSQL_CLUSTER"),
            ("host policy", f"{names.host_policy} on $REPLICATOR_ROLE"),
            *([("parameter group", names.parameter_group)] if group else [])]
    lines = [
        *_variable("REGION", n.region),
        *_variable("DSQL_CLUSTER", n.cluster),
        *_variable("REPLICATOR_ROLE", role or REPLICATOR_ROLE,
                   "the replicator host's instance role" + ("" if role is None else " (read on it)")),
        *source,
        *(_variable("PARAMETER_GROUP_FAMILY", RDS_FAMILY, "the original instance's parameter group family")
          if family else []),
        *_helper_lines(not_found=PREPARE_NOT_FOUND, rds=False),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("preparation not done", "prepare", path),
        *_valid_lines(),
        # The tools first, before the guards and any AWS call: a tools-only run ends there.
        *_fetch_run_lines(fetch_script(instance_id, n.region, path), fetcher,
                          log="$RUN_NAME.log", say_it=tools_line),
        "",
        # Before step 1: with a placeholder left in, steps 1-3 would create resources and a later
        # step fail. The RDS for MySQL family has no default: a wrong one is only refused when the
        # cut over day's restore attaches the group, the moment the fallback is needed.
        f"guard REPLICATOR_ROLE{' PARAMETER_GROUP_FAMILY' if family else ''}",
        # The stream's name once (_stream_lines), before the preview that names it.
        _stream_name(n),
        f'STEP_KINDS="{"|".join(kind for kind, _ in rows)}"; MADE_ANY=',
        *_preview_lines(n.account, rows, teardown_log=f"{_run_name('teardown', path)}.log"),
        # The live line's count from here (decision A of the 2026-12-20 retest): the preview's rows,
        # each kind one step; a resume starts at what its stopped run did (the preview's DONE_BEFORE).
        f"STEPS={len(rows)}",
        # dfr-prepare.sh (the 2026-12-07 rename) is 2 characters longer than dfr-setup.sh: "AWS
        # preparation", without "the", keeps a 26-character cluster id on the first line (76).
        f'say "" "" "$(basename "$0"): AWS preparation of DSQL cluster $DSQL_CLUSTER in $REGION, for'
        f' {_in_quotes(path)}"',
        # Its sections apart (R-B): the first line, the steps, the end. BLANK=1: a Ctrl-C at the
        # first AWS call gets no second one (L1), as the clone's.
        "echo; BLANK=1",
        "",
        *_stream_lines(cfg, n),
        "",
        *_cdc_lines(n, names),
        "",
        ("# 4. The host's base policy (the access script writes the target policy)." if existing else
         "# 4. The replicator host's base policy (the clone script writes its target policy)."),
        'begin "host policy" "writing the host policy"',
        *_kms_lines(),
        *_policy_heredoc(cfg, n, edits="$KMS_EDIT"),
        # The earlier preparation's policy asked about before the step writes (a refused question
        # then changed nothing, as exists says) and so before its ✓, which counts it done: no call
        # runs under a finished step's label (the retest guide check of 2026-12-21).
        f'OLD=; if exists iam get-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {LEGACY.host_policy}; then OLD=1; fi',
        f'aws iam put-role-policy --role-name "$REPLICATOR_ROLE" --policy-name {names.host_policy} \\',
        "  --policy-document file://dfr-replicator-policy.json",
        # The kind first, as the guide's table names it (the 2026-12-07 output review, ADM-28, X8).
        # written: put again on every run, whole (re-test Q-32); "role" glued to its name, never
        # alone at a line's end (_CITE_GLUE, 0 bytes; re-test Q-08).
        f'step ✓ "the host\'s base policy {names.host_policy} on the role{_CITE_GLUE}$REPLICATOR_ROLE: written;'
        f' Kinesis, DSQL, CloudWatch metrics{", SNS" if cfg.observability.sns_topic_arn else ""}$KMS_NOTE"',
        f'[[ -z $OLD ]] || step · "{LEGACY.host_policy}, the policy of an earlier preparation, stays on the role'
        ' (dfr teardown deletes both)"',
        *(['step · "the target exists (target.existing): no parameter group is made for it (init checks its'
           ' settings)"'] if existing else group),
        "# Dedicated accounts instead of the admin users: dfr setup sql prints their SQL.",
        "",
        *_prepare_end_lines(cfg, path, existing),
    ]
    return _fits(_wrapped(header, lines), "preparation", _long_values(cfg, path, role))


# The marker of a script that previews and asks for its word itself (G04, G05): dfr-run 6 then
# keeps its own view (line 2, the values) for the log and runs it with DFR_TOOLS=6; tools 5's
# dfr-run, which asks first, passes none, and the script then runs as it always did.
ASKS_MARK = "# dfr-asks"


def _preview_lines(account: str, rows: Sequence[tuple[str, str]], *, teardown_log: str) -> list[str]:
    """Under dfr-run 6 (``DFR_TOOLS=6``), before any step: the shell's AWS account checked
    (``account``), then the preview and the question (G04). The preview is one of three: the first
    run's (``would create in <Region>, account <id> (billed from now on):``), a run again after a
    complete one (``would create or update … (billed):``), or the rest of one that stopped
    (``would finish the preparation started <time> (n of m done):``, the rows left), told from this
    admin shell's log (``DFR_LOG``): its last run that got past the question, with the same full
    preview, and no teardown since. The log gets the full preview; the screen the one chosen.
    Without a terminal: the dry run (exit 2); with ``--yes`` (``DFR_YES``) the preview, then the
    steps; else the question, and anything but yes cancels (exit 0)."""
    def bash_rows(indent: str) -> list[str]:
        return [f'{indent}"{kind}|{text}"' for kind, text in rows]
    first = f"would create in $REGION, account {account} (billed from now on):"
    again_header = f"would create or update in $REGION, account {account} (billed):"
    return [
        'if [[ ${DFR_TOOLS-} == 6 ]]; then',
        f"  ASKING=1; account {account}",
        "  ROWS=(", *bash_rows("    "), "  )",
        # row KIND|TEXT: a preview row, its text at column 19, wrapped there past 76.
        "  row() { say \"$(printf '  %-15s  ' \"${1%%|*}\")\" \"                   \" \"${1#*|}\"; }",
        f'  HEAD="{first}" VERB=create SHOWN=("${{ROWS[@]}}"); FULL=$HEAD',
        '  for R in "${ROWS[@]}"; do FULL+=$\'\\n\'$(row "$R"); done',
        # The last run past the question (a section of the log after its stamp line): its start
        # (20 characters), how it ended, the kinds its done row names (the one AWS went on with
        # after a stop counted as done, as the teardown's resume counts it), then its full
        # preview; none when the teardown's log has a later stamp.
        "  LAST=; [[ ! -s ${DFR_LOG-} ]] || LAST=$(awk -v t=\"$(sed -n \\",
        f"    's/^# \\.\\/dfr-run [^,]*, //p' {teardown_log} 2>/dev/null | tail -n 1)\" '",
        '    function k() { if (q && e) L = s "|" e "|" d "\\n" p }',
        '    /^# \\.\\/dfr-run / { k(); s = substr($0, index($0, ", ") + 2); p = q = e = d = f = ""; next }',
        "    /^would create in / && !q { p = $0; f = 1; next }",
        '    f && $0 { p = p "\\n" $0; next }',
        '    { f = "" }',
        "    /^Type yes to .*: yes( \\(--yes\\))?$/ { q = 1 }",
        '    q && /^(done: |stopped |waiting: )/ { e = $0; d = "" }',
        '    q && e && /^  done   / { d = substr($0, 10); sub(/; AWS goes on [a-z]+ the /, ", ", d) }',
        "    END { k(); if (L && !(t && t >= substr(L, 1, 20))) print L }' \"$DFR_LOG\") || :",
        '  if [[ $LAST && ${LAST#*$\'\\n\'} == "$FULL" ]]; then',
        '    LAST=${LAST%%$\'\\n\'*}; SINCE=${LAST%%|*} GONE=${LAST##*|}',
        f'    if [[ ${{LAST#*|}} == done:* ]]; then HEAD="{again_header}" VERB="create or update"',
        '    elif [[ $GONE && $GONE != "nothing yet" ]]; then',
        "      SHOWN=(); for R in \"${ROWS[@]}\"; do [[ \", $GONE, \" == *\", ${R%%|*}, \"* ]] || SHOWN+=(\"$R\"); done",
        '      [[ ${SINCE%% *} != "$(date -u +%F)" ]] || SINCE=${SINCE#* }',
        # The live line counts the whole job (decision A): it starts at the rows done then.
        '      DONE_BEFORE=$GONE STEPS_DONE=$((${#ROWS[@]} - ${#SHOWN[@]}))',
        '      HEAD="would finish the preparation started $SINCE ($STEPS_DONE of ${#ROWS[@]} done):"',
        "    fi",
        "  fi",
        '  THEM=them; ((${#SHOWN[@]} > 1)) || THEM=it',
        # The log keeps the full preview, the screen gets the one chosen (with SCREEN; else one).
        '  [[ -z $SCREEN ]] || printf \'\\n%s\\n\\n\' "$FULL"',

        "  if [[ ! -t 0 && -z ${DFR_YES-} ]]; then",
        '    VERDICT=1; show lead "dry run: nothing changed (no terminal to ask in)"',
        '    for R in "${SHOWN[@]}"; do show row "$R"; done',
        f'    LABEL="next: [admin{_CITE_GLUE}shell] $VERB $THEM in $REGION, account {account}:"',
        '    ((${#LABEL} < 77)) || LABEL=${LABEL/ $THEM/}',
        '    AGAIN="$RUN_NAME --yes${DFR_LOCAL:+ --local}"; show echo; show say "" "" "$LABEL"; show blk "$(again)"; exit 2',
        "  fi",
        '  { echo "$HEAD"; for R in "${SHOWN[@]}"; do row "$R"; done; echo; } >&5',
        "  if [[ ${DFR_YES-} ]]; then",
        '    [[ -z $SCREEN ]] || echo "Type yes to $VERB $THEM (Enter cancels): yes (--yes)"',
        f'  elif ! ask_word yes "Type ${{ESC:+${{ESC}}1m}}yes${{ESC:+${{ESC}}m}} to $VERB $THEM (Enter cancels)"; then',
        '    VERDICT=1; declined "" "$(got yes)"; exit 0',
        "  fi",
        "  ASKING=; RUN_START=$SECONDS; echo",
        "fi",
    ]


def _prepare_end_lines(cfg: ReplicatorConfig, path: str, existing: Optional[str]) -> list[str]:
    """The preparation's end (G04-prepare-done): line 1, ``done: 5 AWS resources are created``
    when a step created one (``MADE_ANY``), else ``up to date``, counting the whole job's resources
    (decision A of the 2026-12-20 retest), with the run's total from a minute on; then one next:, picked here by the host's state: a database that exists now gets its
    access; a rehearsal, its own clone; the service's configuration whose clone is made (a run again
    after an SNS topic or namespace change), bare dfr on the host, never a second clone; else the
    clone, once the migration's replication has stopped. No citation: the guide's step names it."""
    from ..host_state import _clone_made

    made = None if existing or path != SERVICE_CONFIG else _clone_made(cfg, path)
    if existing:
        label, command = "[admin shell] grant the host access to the database", run_command("access", path)
    elif path != SERVICE_CONFIG:
        label, command = "[admin shell] create the rehearsal clone", run_command("clone", path)
    elif made is not None and made[0]:
        label, command = "[host] see what to do next", Command("dfr")
    else:
        label, command = "[admin shell] once the migration's replication has stopped", run_command("clone", path)
    return [
        'TOTAL=; ((SECONDS - RUN_START < 60)) || TOTAL=" ($(dur $((SECONDS - RUN_START))))"',
        'HOW="up to date"; [[ -z $MADE_ANY ]] || HOW=created',
        # Its subject is a set of AWS resources: line 1 counts them, the whole job's (STEPS, a
        # resumed run's too: decision A of the 2026-12-20 retest).
        'live ""; echo; show lead "done: $STEPS AWS resources are $HOW$TOTAL"',
        f'show echo; show say "" "" "next: {label.replace(" shell]", _CITE_GLUE + "shell]")}:"',
        "show " + _blk(command),
    ]


def _stream_name(n: Names) -> str:
    """STREAM and STREAM_ARN, set before the preview (render_cli): the name once in the script."""
    return f'STREAM={shlex.quote(n.stream)}; STREAM_ARN="{n.stream_arn[:-len(n.stream)]}$STREAM"'


def _stream_lines(cfg: ReplicatorConfig, n: Names) -> list[str]:
    """Step 1: the Kinesis stream, made or brought up to what the replicator needs: records up to
    10 MiB (a stream of an earlier preparation may have 1 MiB), the retention, encryption. A stream
    in any other state than ACTIVE, or on its way there, stops the script."""
    hours = max(cfg.source.min_retention_hours, 168)
    on = '--stream-name "$STREAM" --region "$REGION"'
    wait = "  kinesis_wait"
    # Each step's line has one shape, '<the kind> <name>: <created | written | there already |
    # updated>; <details>' (written: a policy put again on every run, re-test Q-32), and the
    # retention is written 168h, the AWS unit (the 2026-12-07 output review, X8).
    # The stream's name once (_stream_name, set before the preview): its ARN and the policies'
    # resources are made from it (_STREAM_MARK), since a name may have 128 characters (SSM_LIMIT;
    # the review of K5). A failed create is a step's ✗, as a check's (failed). Line 1 is 99 columns
    # at 168h and 100 at 8760h, the script comments' limit.
    return [
        f"# 1. The Kinesis stream: records up to 10 MiB, kept {hours}h (the longest outage replication survives).",
        'begin "Kinesis stream"',
        f"summary() {{ aws kinesis describe-stream-summary {on} \\",
        '  --query "StreamDescriptionSummary.$1" --output text; }',
        'kinesis_wait() { wait_until 10 ACTIVE "the Kinesis stream $STREAM" summary StreamStatus; }',
        'MADE=""; SET=""',
        f"if ! exists kinesis describe-stream-summary {on}; then",
        f"  E=$(aws kinesis create-stream {on} --stream-mode-details StreamMode=ON_DEMAND \\",
        '    --max-record-size-in-ki-b 10240 2>&1 > /dev/null) || failed "the Kinesis stream $STREAM was not created:"'
        ' "$E"',
        "  MADE=1 MADE_ANY=1",
        "fi",
        "STATUS=$(summary StreamStatus)",
        'if [[ ! $STATUS =~ ^(ACTIVE|UPDATING|CREATING)$ ]]; then',
        # The replicator, not run: the subcommand read as a verb (ADM-10).
        '  say "" "" "the Kinesis stream $STREAM is $STATUS, not ACTIVE: the replicator could not read it;'
        ' this step changed nothing; to see it:" >&2',
        '  blk "$(cmd aws kinesis describe-stream-summary --stream-name "$STREAM" --region "$REGION")" >&2',
        '  CAUSE="it is $STATUS, not ACTIVE"; exit 1',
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
        'else step · "the Kinesis stream $STREAM: there already; $WHAT"; kind_done; fi',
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
        'begin "CDC role"',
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
        '    KIND="CDC stream" WHERE="at the CDC stream" CAUSE="it is IMPAIRED"; exit 1',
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
        '      CAUSE="the role may belong to another deployment"; exit 1',
        "    fi",
        "  done",
        "else",
        '  aws iam create-role --role-name "$CDC_ROLE" --assume-role-policy-document file://dfr-cdc-trust.json \\',
        "    >/dev/null",
        '  ROLE_HOW=created MADE_ANY=1',
        "fi",
        'aws iam update-assume-role-policy --role-name "$CDC_ROLE" --policy-document file://dfr-cdc-trust.json',
        f'aws iam put-role-policy --role-name "$CDC_ROLE" --policy-name {names.cdc_policy} \\',
        "  --policy-document file://dfr-cdc-permissions.json",
        f'step ✓ "the CDC role $CDC_ROLE: $ROLE_HOW; this cluster\'s streams write to $STREAM'
        f' (policy {names.cdc_policy})"',
        "",
        "# 3. The CDC stream, unless there is one (the caller needs iam:PassRole on the role).",
        'begin "CDC stream"',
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
        f"                    for ((W = 0; W < {CDC_STREAM_WAIT_SECONDS}; W++)); do sleep 1; tick; done;;",
        '      *) failed "the CDC stream was not created:" "$ERR";;',
        "    esac",
        "  done",
        '  if [[ -z $STREAM_ID ]]; then say "" "" "create-stream kept failing on the role $CDC_ROLE" >&2'
        '; CAUSE="DSQL kept refusing the CDC role"; exit 1; fi',
        '  STREAM_HOW=created MADE_ANY=1',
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
             'begin "parameter group"']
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
        '  GROUP_HOW=created MADE_ANY=1',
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
    'FORM'``): dfr-fetch then says ``error: the host has no form FORM`` (the host's error not
    shown); a text that unpacked whole without the last line, ``error: FORM is no admin shell
    script``; each a usage mistake with the forms it knows under ``next:`` and ``<form>`` in its
    line, exit 2 (4 under ``DFR_RUN``). Anything else gets the usage, which names the forms only
    (exit 2). The host and its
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
    (1)). Without a terminal nothing new is printed (STYLE rule 7). Every failure is one screen (``fail``, the 2026-12-19 retest, problems 17, 29 and 71):
    line 1 with its lead, one ``next: [admin shell]`` with the line that runs it again (dfr-run's
    under ``DFR_RUN``, which then says nothing more), and ``details:`` when there is a file to read.
    A call Session Manager refused is exit 3: ``refused: this shell's AWS credentials expired`` (or
    unknown, or missing: ``RENEW``), ``refused: this shell's clock is off (it reads HH:MM UTC)``
    (``CLOCK``), else ``error: <action> denied`` when AWS's answer names the action it denied
    (``DENIED_ACTION``: ``ssm:SendCommand``, ``ssm:GetCommandInvocation``, or ``sts:AssumeRole`` for
    a profile's role), with the scripts' end's next: (``DENIED_NEXT``; the retest of 2026-12-23),
    else ``error: Session Manager refused the call (<code>)`` (``error: the call to Session Manager
    failed`` when AWS gave no code: no network, a proxy); these two with AWS's answer in
    dfr-fetch.err under ``details:``, which says whose policy denies. No instance id (a dfr-fetch
    printed off the host): ``error:``, with ``I=<instance-id>`` in its line. A copy that did not
    come whole is said by the host's command's state (``Status``, read once then, and only then):
    ``Pending``, ``Delayed`` or ``Undeliverable``, the host does not answer (stopped, or its SSM
    agent is offline); ``InProgress``, it did not finish; else the host's own error, as it printed
    it (its own line 1 and next:), or ``came incomplete``. Exit 1 in all of them."""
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
        'cd "$(dirname "$0")"',
        f'WORDS="setup $FORM"; case $FORM in {_with_aliases("prepare")}) WORDS=setup;; esac',
        'NAME=dfr-$FORM$STEM.sh',
        # live [TEXT]: while it waits for the host, one line on stderr when that is a terminal (not
        # a dumb one: no cursor), "  ◌ TEXT" cut to 76 columns, its mark dim but with NO_COLOR, as the
        # scripts' live and the host's (STYLE rule 7); live alone takes it away. Nothing new without a
        # terminal: a pipe, a log and dfr-run's screens stay as they were.
        # LIVE: the line shows (a Ctrl-C's trap takes it away, below); glyph: its mark.
        "live() { [[ -t 2 && ${TERM-} != dumb ]] || return 0; local glyph=◌; [[ ${NO_COLOR-} ]] ||"
        " glyph=$'\\e[2m◌\\e[m'",
        "  LIVE=${1:+1}; printf '\\r\\e[K%s' \"${1:+  $glyph ${1:0:72}}\" >&2; }",
        # fail CODE LINE NEXT [DETAILS]: a fetch that failed, said as every admin-shell screen (the
        # 2026-12-19 retest, problems 17, 29 and 71; conventions §1, §3, §7): LINE, line 1 with its
        # lead (refused or error, bold red: conventions §1), first after the live line; one
        # next: [admin shell] NEXT: with the line that runs it again, dfr-run's under DFR_RUN (whose
        # fetch this is: it says nothing more), else this one's; a dim details: DETAILS last. Painted
        # by hand: LINE and the label fit 76 columns, and say's fold would count the escapes. Exit CODE.
        # PRE: a word the run line needs in front of the command (I=<instance-id>).
        "fail() { live; local red='' cyan='' blue='' dim='' off=''; ! paint >&2 ||"
        " red=$'\\e[1;31m' cyan=$'\\e[1;36m' blue=$'\\e[1;34m' dim=$'\\e[2m' off=$'\\e[m'",
        "  { printf '%s\\n\\n%s\\n' \"$red${2%%:*}:$off${2#*:}\" \"${cyan}next:$off ${blue}[admin shell]$off $3:\"",
        '    if [[ ${DFR_RUN-} ]]; then cmd cd \\~/dfr-setup "&&" ${PRE:+"$PRE"} ./dfr-run "$FORM$STEM"',
        '    else cmd cd \\~/dfr-setup "&&" ${PRE:+"$PRE"} "./dfr-fetch$STEM" "$FORM"; fi',
        "    [[ -z ${4-} ]] || printf '\\n%s\\n' \"${dim}details: $4$off\"; } >&2; exit \"$1\"; }",
        # A call Session Manager refused ended the script through set -e, with AWS's status 254 and
        # no line of its own; it is exit 3 (the 2026-12-07 output review, ADM-17, ADM-18). Its cause
        # on line 1, in the words of the scripts' own account check (creds): expired, unknown or
        # missing credentials (RENEW), or the shell's clock (CLOCK, with the time it reads: rank 12
        # (3)), each with its next:, nothing more (a refusal: no details); else the action AWS
        # denied when its answer names it (DENIED_ACTION: "error: ssm:SendCommand denied", with the
        # scripts' end's next:, DENIED_NEXT; the retest of 2026-12-23), else AWS's error code; either
        # with its answer kept in dfr-fetch.err, which details: names (whose policy denies it: an
        # identity policy, an SCP, a boundary). AWS's raw error is no longer shown.
        "refused() {",
        "  local why=\"this shell's AWS credentials expired\" next=\"renew this shell's AWS credentials\" act",
        f"  if grep -qE '{RENEW}' dfr-fetch.err; then case $(<dfr-fetch.err) in",
        "    *ClientTokenId*|*nrecognizedClient*) why=\"AWS does not know this shell's credentials\";;",
        "    *locate\\ cred*) why=\"this shell has no AWS credentials\";; esac",
        f"  elif grep -qE '{CLOCK}' dfr-fetch.err; then",
        "    why=\"this shell's clock is off (it reads $(date -u +%H:%M) UTC)\" next=\"set this shell's clock right\"",
        # set -e is off in an elif's test: a grep that finds nothing (pipefail) goes on to the else.
        f"  elif act=$(grep -o '{DENIED_ACTION}' dfr-fetch.err | head -n 1); [[ $act ]]; then",
        f'    fail 3 "error: ${{act#* }} denied" "{DENIED_NEXT}" \\~/dfr-setup/dfr-fetch.err',
        # Refused only when AWS answered with an error code; else (no network, a proxy) it failed.
        "  else why=$(sed -n 's/.*An error occurred (\\([A-Za-z0-9.]*\\)).*/\\1/p' dfr-fetch.err | head -n 1)",
        "    why=${why:+Session Manager refused the call ($why)}",
        "    fail 3 \"error: ${why:-the call to Session Manager failed}\" \\",
        '    "fix what the log shows, then run it again" \\~/dfr-setup/dfr-fetch.err; fi',
        '  fail 3 "refused: $why" "$next, then run it again"',
        "}",
        # The decoders first, before any aws call (a Mac's and GNU's take --decode; BusyBox's -d only).
        "if ! printf '' | base64 --decode >/dev/null 2>&1 || ! command -v gunzip >/dev/null; then",
        "  fail 1 \"refused: this shell has no gunzip or base64 --decode\" \"install them, then run it again\"",
        "fi",
        # A dfr-fetch printed off the host knows no instance id (exit 2, which dfr-run ends with 1).
        *([] if instance_id else [
            '[[ $I != "<"* ]] || PRE="I=<instance-id>" fail 2 "error: the replicator host\'s instance id is not known" \\',
            '  "put the host\'s instance id in, then run it again"']),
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
        # What it gets and how long the waiter may take (G05-clone-fetch-wait): no instance id.
        f'live "getting the $FORM script from the host, up to {SSM_WAITER}"',
        f'ask "$WORDS {PACKED}"',
        # A host older than --packed (argparse, nothing printed): asked again plain. Else unpacked,
        # gunzip's status alone deciding, as in the blocks (base64's taken out under pipefail).
        f"if [[ $OUT == None || -z $OUT ]] && [[ $ERR == *'unrecognized arguments:'*{PACKED}* ]]; then ask \"$WORDS\"",
        "elif ! OUT=$(printf '%s\\n' \"$OUT\" | { base64 --decode 2>/dev/null || :; } | gunzip -c 2>/dev/null); then"
        " OUT=; fi",
        "live",
        "[[ $OUT == *'# dfr-end' ]] || {",
        # A form this dfr-fetch does not know that the host's argparse refused (a host older than
        # the form, or a typo), or whose text came whole (packed: OUT is empty unless gunzip took all
        # of it; a host older than --packed has no form these tools do not know) but is no script
        # (a later host's form for its own operator): a usage mistake (error:, conventions), the
        # host's error not shown, with the forms this one knows; exit 2 (under DFR_RUN 4, which
        # dfr-run tells from this one's other exit 2s: its usage, no host id; F3 of the review).
        # MESSAGE: what it says.
        "  MESSAGE=; [[ -z $NEW_FORM || $ERR != *\"invalid choice: '$FORM'\"* ]] ||"
        " MESSAGE=\"the host has no form $FORM\"",
        "  [[ -z $NEW_FORM || $MESSAGE || -z $OUT ]] || MESSAGE=\"$FORM is no admin shell script\"",
        "  [[ -z $MESSAGE ]] || FORM=\"<form>\" fail $((${DFR_RUN:-0} ? 4 : 2)) \"error: $MESSAGE\" \\",
        f"    \"run it as {_LISTED}\"",
        # Not whole: said by the state of the host's command, read now (rank 12 (1)): no answer
        # (Pending, Delayed, Undeliverable: the host's SSM agent is not online, or the host is
        # stopped) or not done (InProgress) in the waiter's time; the host's own error (it has its
        # own line 1 and next:, which stand: running it again fails the same way); else cut. Exit 1.
        "  SSM_STATUS=$(got Status); case $SSM_STATUS in",
        "    Pending|Delayed|Undeliverable) fail 1 \"error: the host does not answer (stopped, or its SSM agent is"
        " offline)\" \"once the host answers, run it again\";;",
        f"    InProgress) fail 1 \"error: the host did not finish the script in {SSM_WAITER}\" \"run it again\";;",
        "  esac",
        "  [[ -z $ERR || $ERR == None ]] || { printf '%s\\n' \"$ERR\" >&2; exit 1; }",
        '  fail 1 "error: the script came incomplete from the host" "run it again"; }',
        # The host's stderr beside a whole script (a note of its own), before what follows.
        "[[ -z $ERR || $ERR == None ]] || printf '%s\\n' \"$ERR\" >&2",
        "printf '%s\\n' \"$OUT\" >\"$NAME\"",
        # Under dfr-run, for its log (dfr-run 6 keeps dfr-fetch's stdout there, after its stamp).
        '[[ -z ${DFR_RUN-} ]] || { echo "dfr-run: got $NAME from $I ($R)"; exit 0; }',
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
    nothing (exit 1): dfr-fetch's screen under ``DFR_RUN`` says why, with this command under
    ``next:`` (the 2026-12-19 retest, problems 17 and 29); a NAME whose dfr-fetch is not here (a
    rehearsal's stem mistyped, or not prepared yet) too. A form it does not know, taken as
    dfr-fetch takes one (a form a newer host adds), runs as a known one other than the teardown
    does, with ``NEW_FORM_SUMMARY`` for what it creates; when the host has no such form, or what
    came is no script (dfr-fetch's exit 4), nothing ran, exit 2. One file for every configuration:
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
        # state, line (the values' loop, with key, value, color and by_you) and answer below; code,
        # the script's exit status (the scripts' aws and waited say code too: a status is a state,
        # Session Manager's or a stream's).
        "  local name='' yes='' here='' arg count=0 state line key value color by_you answer summary=''"
        " own=() code=0 cut='' esc off='' got='' tint='' asks=",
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
        # stamp: the log's line before each run, which and when (below). about: the script's line 2
        # (what it is for), folded at 74 as comment lines.
        "  stamp() { echo \"# ./dfr-run $name, $(date -u +'%F %H:%M UTC')\"; }",
        # ended: the log's last line for a script that asks itself (asks), after its own last
        # line, in the stamp's form, with its exit status: prepare.log, clone.log and teardown.log
        # end the same way (G05-clone-ready). The log only, never the screen.
        "  ended() { [[ -z $asks ]] || echo \"# ended $(date -u +'%F %H:%M UTC'), exit $code\" >>\"$name.log\"; }",
        "  about() { sed -n '2s/^# //p' \"$script\" | fold -s -w 74 | sed 's/ *$//; s/^/# /'; }",
        # values: the values as the run resolves them (below), painted with esc and off, own
        # the ones set by you; plain into the log for a script that asks itself.
        "  values() {",
        "    local pattern='^([A-Z0-9_]+)=\"\\$\\{[A-Z0-9_]+:-(.*)\\}\"$' note=",
        "    while IFS= read -r line; do",
        "      key=${line%%=*} value=${line#*=} color=36 by_you=",
        '      if [[ $line =~ $pattern ]]; then',
        "        value=${BASH_REMATCH[2]}",
        '        if [[ ${!key-} ]]; then value=${!key} color=33 by_you=1; own+=("$key=$(printf %q "$value")")',
        '        elif [[ -z $value && $note ]]; then echo "  $note"; fi',
        "        if [[ $value == *\\'* ]]; then value=$(printf %q \"$value\")",
        "        elif [[ -z $value || $value == *[!A-Za-z0-9_./:@%+,=-]* || :$value == *:=* ]]; then"
        " value=\"'$value'\"; fi",
        "      fi",
        # Red: still to fill, a '<...>' (guard's), the fixed lines' too, or an empty default with no
        # note above it. An empty value with its note says what empty means, and an empty fixed line
        # the run line cannot change: the script's (the packed transport's extra 2; _variable gives
        # every empty default its note).
        "      [[ $value != \\'\\<*\\>\\' && ( $value != \"''\" || $note || $line != *':-}\"' ) ]] || color=31",
        # A value set by you: "(set by you)" after it, on a line of its own (indent 4) when the line
        # would pass 76 columns (2 + NAME + = + value + 15: NAME and value as shown 59 or more; the
        # value alone is one word; the review of 2026-12-08, L6): cut, the 59th character, if any,
        # puts a newline and a space before the note's 3 spaces.
        '      [[ $line == "#"* ]] || { cut=$key$value; cut=${cut:58:1}',
        '        echo "  $key=${esc:+$esc${color}m}$value$off${by_you:+${cut:+$\'\\n\' }   (set by you)}"; }',
        '      note=; [[ $line != "# "* ]] || note=$line',
        "    done < <(awk '/^(if|exec) /{exit} f || /^REGION=/{f=1;print}' \"$script\" | sed 's/\\\\\\(.\\)/\\1/g')",
        "  }",
        # Ctrl-C before the script runs: nothing ran, said so (STYLE rule 8), apart from the line the
        # ^C ended (R-B). Taken off before it runs: the script says its own, and dfr-run then ends
        # with its status.
        # paint: a terminal, no NO_COLOR, and not a dumb one (TERM=dumb, STYLE rule 3; the packed
        # transport's extra 1): DFR_COLOR stays empty for the script otherwise.
        "  ! paint || tint=1",
        # The values' heading: the screen's (bold on a terminal), or the log's.
        "  local heading='the values it runs with (NAME=value in front of ./dfr-run changes one):'",
        # Ctrl-C before the script runs: nothing changed, said so (conventions §5) one newline after
        # the line the ^C ended (R-B; G04, G05: as the script's own cancel at its question), with
        # the line that runs it again. The log gets the run too (G05-clone-fetch-wait): its stamp
        # when none is there yet (a Ctrl-C while it gets the script), the cancel, and ended's line;
        # cmd paints nothing there (its stdout is no terminal). Taken off before it runs:
        # the script says its own, and dfr-run then ends with its status.
        # Called by the INT trap only, which ShellCheck does not follow here (SC2329).
        "  # shellcheck disable=SC2329",
        "  cancel() { { [[ $asks ]] || { [[ ! -s $name.log ]] || echo; stamp; }; echo 'cancelled (Ctrl-C): nothing changed'; echo",
        "    echo 'next: [admin shell] to go ahead after all, run it again:'; again; } >>\"$name.log\"; asks=1 code=130; ended",
        "    echo; say \"${tint:+$'\\e[1m'}cancelled (Ctrl-C):${tint:+$'\\e[m'} nothing changed\"; echo",
        "    say \"next: ${tint:+$'\\e[1;34m'}[admin shell]${tint:+$'\\e[m'} to go ahead after all, run it again:\"; again"
        "; exit 130; }",
        "  trap cancel INT",
        # dfr-fetch saves only a whole script: a copy fetched before is still there. A fetch that
        # failed is dfr-fetch's whole screen under DFR_RUN (line 1, next: with this command, details:
        # when it has some: the 2026-12-19 retest, problems 17 and 29), and nothing ran: exit 1, or
        # 2 when the host has no such form (dfr-fetch's 4: a usage error, as dfr-fetch's 2). A dfr-fetch that is not
        # here (a stem mistyped, or a rehearsal not prepared yet) is said so, not bash's error (F6
        # of the review).
        '  [[ $here || -e $fetcher ]] || { say $\'\\n\'"nothing ran: $fetcher is not here (the preparation of its configuration'
        ' writes it)" >&2; exit 1; }',
        # Its line (got: which script, from where) is kept until the script says how it is shown.
        # An older dfr-fetch (no fail(): a rehearsal's, which only its own preparation rewrites) says
        # no line to run it again: said here, as before (3: under its next:; 1, 6, 7: with one).
        '  [[ $here ]] || got=$(DFR_RUN=1 "$fetcher" "$form") || { code=$?',
        "    grep -q '^fail()' \"$fetcher\" || case $code in 3) again >&2;;",
        "      [167]) { say $'\\n'\"next: [admin shell] run it again:\"; again; } >&2;; esac",
        '    [[ $code != 4 ]] || exit 2; exit 1; }',
        "  if ! whole; then",
        '    state="is not here"; [[ ! -e $script ]] || state="is incomplete"',
        '    say $\'\\n\'"$script $state: nothing ran; to get it and run it:" >&2; again >&2; exit 1',
        "  fi",
        # A script that previews and asks itself (ASKS_MARK, G04): where it came from, its line 2
        # and the values it runs with go to the log, and it runs with DFR_TOOLS=6. Its stdout and
        # stderr go to NAME.log only (without the escapes), the screen is on fd 5 (dfr-run's
        # stdout) and the live line on fd 4; VERBOSE=yes keeps every line on the screen as well
        # (tee). DFR_OWN: the values set by you, for its run lines; DFR_YES, DFR_LOCAL: --yes and
        # --local, which its dry run keeps.
        # NAME.log keeps every run, each after a line that says which and when (a blank line before
        # it from the second run on, but not right after the tools' line of the bootstrap block):
        # the log of the run before is not lost (qw18 of the benchmark review of 2026-12-09). For a
        # script that asks itself, first, before what came and the values, so that the log holds
        # the run in the order it happened (G04).
        f'  if grep -qx {shlex.quote(ASKS_MARK)} "$script"; then',
        "    asks=1 line=; [[ ! -s $name.log ]] || line=$(tail -n 1 \"$name.log\")",
        "    { [[ -z $line || $line == *' written in ~/dfr-setup ('*' UTC)' ]] || echo",
        '      stamp; [[ -z $got ]] || echo "$got"',
        '      [[ -z $here ]] || echo "dfr-run: $script, the copy fetched at $(fetched)"',
        "      about; echo $'\\n'\"$heading\"; values; } >>\"$name.log\"",
        '    export DFR_TOOLS=6 DFR_NAME=$name DFR_LOG=$name.log DFR_OWN="${own[*]+${own[*]}}" DFR_YES=$yes DFR_LOCAL=$here',
        "    if [[ ${VERBOSE-} != yes ]]; then trap - INT; exec 6>&1",
        '      DFR_SCREEN=1 DFR_COLOR=$tint AWS_DEFAULT_OUTPUT=json bash "$script" 4>&2 5>&6 6>&- 2>&1 |',
        "        (trap '' INT; LC_ALL=C sed -u $'s/\\e[^m]*m//g' >>\"$name.log\") || code=$?",
        '      ended; exit "$code"',
        "    fi",
        # Else tools 5's view, its line first (R-B: a blank line before it).
        "  else",
        '    [[ -z $got ]] || { echo; say "$got"; }',
        '    [[ -z $here ]] || { echo; say "dfr-run: $script, the copy fetched at $(fetched)"; }',
        "    about",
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
        "    [[ -z $tint ]] || esc=$'\\e[' off=$'\\e[m'",
        "    echo $'\\n'\"${esc:+${esc}1m}$heading$off\"",
        "    values",
        "    say $'\\n'\"$summary\"; echo",
        '    if [[ $form == teardown ]]; then',
        '      [[ -z $yes ]] || export TEARDOWN=yes',
        '    elif [[ -z $yes ]]; then',
        "      if [ ! -t 0 ]; then",
        '        echo "dry run: nothing ran"',
        "        say $'\\n'\"next: run $script, confirmed:\"",
        '        again --yes ${here:+--local}',
        "        exit 2",
        "      fi",
        "      printf 'Type yes to run %s: ' \"$script\" >&2",
        # An end of input (Ctrl-D) echoes no newline: one first, so that the refusal is apart (L4).
        "      read -r answer || { answer=; echo >&2; }",
        # Not a dead end (NS17): the copy fetched, to read, and its run line.
        '      if [[ $answer != yes ]]; then',
        "        echo $'\\nnothing ran: yes was not typed'; say \"to run this copy later (it is ~/dfr-setup/$script):\"",
        "        again --local; exit 0",
        "      fi",
        "    fi",
        # Where the output is kept, said before it runs (the verdict stays the last line, ADM-29),
        # on the terminal only: the log is the script's own output. One line of 67 columns for the
        # preparation (V2-18 of the visual style v2: "its output goes to ... too" wrapped "too").
        '    say "dfr-run: running $script (logged to ~/dfr-setup/$name.log)"; echo',
        '    { [[ ! -s $name.log ]] || echo; stamp; } >>"$name.log"',
        "  fi",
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
        '  DFR_COLOR=$tint AWS_DEFAULT_OUTPUT=json bash "$script" 4>&2 2>&1 |',
        "    (trap '' INT; tee >(LC_ALL=C sed -u $'s/\\e[^m]*m//g' 2>&1 >>\"$name.log\") | cat) || code=$?",
        '  ended; exit "$code"',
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
        '  say "" "" "$4, $shown, is not $5" >&2; CAUSE="$4 is not $5"',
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
    clone at its first rotation, and the replicator could no longer connect. Only a secret of the
    configuration that is the original's admin user secret (or an RDS-managed one, of an earlier
    clone) is replaced: a dedicated account's secret stays. ``OLD_SECRETS`` and ``SECRET_ARN`` are
    what the host step writes.

    Two parts since batch F (the no-clone spec's NC-25, its plan's G2-C), the clone's bytes as they
    were: the clone's secret swap (``_secret_swap_lines``, which ``_secret_read_lines`` began
    before the preview), then the policy itself (``_put_target_policy_lines``), which the access
    script of a database that exists now uses without the swap (``setup_access``)."""
    iam, secrets = _iam_auth(cfg), _secret_arns(cfg)
    if not (iam or secrets):
        return []
    lines = ['WHERE="at the host\'s target policy"; EDITS=""']
    if secrets:
        lines += _secret_swap_lines(cfg, target, instance=instance)
    return lines + _put_target_policy_lines(cfg, n, target, instance=instance, policy=policy)


def _secret_kind(cfg: ReplicatorConfig, target: str, instance: bool) -> tuple[str, str, str]:
    """The target's kind, its list in the answer and the command that prints its admin user
    secret's ARN (``None`` when it has none)."""
    kind, plural = ("instance", "DBInstances") if instance else ("cluster", "DBClusters")
    return kind, plural, f"rds_get {kind} \"{target}\" '{plural}[0].MasterUserSecret.SecretArn'"


def _secret_read_lines(cfg: ReplicatorConfig, target: str, *, instance: bool) -> list[str]:
    """Before the preview (G05-clone-preview): ``ORIGINAL_SECRET`` and ``OLD_SECRETS``, the
    configuration's secrets the clone's own replaces (``_target_policy_lines``), and
    ``NEW_SECRET`` (1: the target gets an admin user secret managed by RDS, a preview row), when
    there are some and the target has none yet; with none, the log says that the configuration's
    stay (the summary's condition in its words, re-test Q-36: the original's secret is not
    RDS-managed). It changes nothing."""
    if not _secret_arns(cfg):
        return []
    _, _, secret = _secret_kind(cfg, target, instance)
    source_kind, source = ("instance", "$SOURCE_INSTANCE") if cfg.target.platform == "rds" else \
        ("cluster", "$SOURCE_CLUSTER")
    return [
        f"ORIGINAL_SECRET=$(rds_get {source_kind} \"{source}\" "
        f"'{'DBInstances' if source_kind == 'instance' else 'DBClusters'}[0].MasterUserSecret.SecretArn')",
        'OLD_SECRETS="" NEW_SECRET=',
        *[f"{variable}={shlex.quote(secret)}" for _, variable, secret in _credential_secrets(cfg)],
        f"for S in {' '.join('$' + variable for _, variable, _ in _credential_secrets(cfg))}; do",
        '  if [[ $S == "$ORIGINAL_SECRET" || $S == *":secret:rds!"* ]]; then OLD_SECRETS="$OLD_SECRETS $S"; fi',
        "done",
        'if [[ -z $OLD_SECRETS ]]; then step · "the configuration\'s secrets stay: none is RDS-managed"',
        f'elif [[ $TARGET_EXISTS == no || $({secret}) == None ]]; then NEW_SECRET=1; fi',
    ]


def _secret_swap_lines(cfg: ReplicatorConfig, target: str, *, instance: bool) -> list[str]:
    """The clone's own admin user secret in place of the original's (``_target_policy_lines``),
    after ``_secret_read_lines``: ``SECRET_ARN`` (``--manage-master-user-password`` on the clone
    when it has none) and the ``EDITS`` that put it in the policy. The clone's only: never the
    access script's, which changes nothing of a database dfr did not make (NC-25, NC-29)."""
    kind, plural, secret = _secret_kind(cfg, target, instance)
    # Its owner as _made_lines names it: the clone, or the restored instance on RDS (ADM-13).
    owner = "the clone's" if cfg.target.platform == "aurora" else "the restored instance's"
    status = "DBInstanceStatus" if instance else "Status"
    making = f"making {owner} own admin user secret"
    return [
        'SECRET_ARN=""',
        'if [[ -n $OLD_SECRETS ]]; then',
        f"  SECRET_ARN=$({secret})",
        '  if [[ $SECRET_ARN == None ]]; then',
        f'    doing "{making}"',
        f'    aws rds modify-db-{kind} --db-{kind}-identifier "{target}" --manage-master-user-password \\',
        '      --apply-immediately --region "$REGION" >/dev/null',
        f'    wait_until 30 available "{target}" rds_get {kind} "{target}" \'{plural}[0].{status}\'',
        "  fi",
        # Line 1 of a timeout names it as a kind (KIND, GOING): AWS's two states are the log's
        # (a line of 76 cells never wraps, G05).
        '  KIND="admin user secret" GOING=making',
        f'  wait_until 15 "available*active" "{owner} admin user secret" rds_get {kind} "{target}" \\',
        f"    '{plural}[0].[{status},MasterUserSecret.SecretStatus]'",
        "  KIND='' GOING=''",
        f"  SECRET_ARN=$({secret})",
        *_valid("$SECRET_ARN", SECRET_ARN_PATTERN, 2048, f"the admin user secret of {target}",
                f"a Secrets Manager ARN: {_NOTHING_SENT}", indent="  "),
        # Its name is enough to know it: the whole ARN is in what the host is given.
        f'  step ✓ "{owner} own admin user secret ${{SECRET_ARN##*:secret:}}, in place of the original\'s"',
        # Back to the host's line after this label only, by its words: the clone's instance wait
        # says "making the instance".
        f'  [[ $LIVE_TEXT != "{making}" ]] || doing "setting up the host"',
        # One of the live line's steps (the preview's admin secret row), made or there already.
        "  ((++STEPS_DONE))",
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
        f'    LEAD="refused: the parameter group {new} is not there"',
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


def _instance_read_lines(cfg: ReplicatorConfig) -> list[str]:
    """Before the preview: ``INSTANCE_EXISTS``, and for an instance still to make the original
    writer's settings (``_writer_lines``: its class is a preview row). RDS: the restored instance
    is the target itself, and a RESTORE_TIME after the latest time RDS can restore the original to
    is refused before anything is made (the benchmark review of 2026-12-09, other13; batch D, D4).
    Before a restore only: a run again after it is never stopped by AWS's moving clock. AWS's text
    form (a fraction, +00:00) read as the clone's CUTOVER_AT is; a value it cannot read (None,
    empty) skips the check, and RDS's own refusal stands. No new IAM action."""
    if cfg.target.platform == "rds":
        return [
            "INSTANCE_EXISTS=$TARGET_EXISTS",
            'if [[ $TARGET_EXISTS == no ]]; then',
            "  LATEST=$(rds_get instance \"$SOURCE_INSTANCE\" 'DBInstances[0].LatestRestorableTime')",
            '  if [[ $LATEST =~ ^(.{19})(\\.[0-9]+)?(Z|\\+00:00)$ ]] && LATEST=${BASH_REMATCH[1]}Z &&'
            ' LATEST_EPOCH=$(epoch "$LATEST") && (($(epoch "$RESTORE_TIME") > LATEST_EPOCH)); then',
            '    say "" "" "RESTORE_TIME $RESTORE_TIME is after $LATEST, the latest time RDS can restore'
            ' $SOURCE_INSTANCE to" >&2; LEAD="refused: RESTORE_TIME is after the latest time RDS can restore to"',
            '    NEXT="wait a few minutes, or give an earlier RESTORE_TIME"'
            " KEEP=(\"RESTORE_TIME='$RESTORE_TIME'\"); exit 1",
            "  fi",
            "fi",
        ]
    return [
        'INSTANCE_EXISTS=yes',
        'if ! exists rds describe-db-instances --db-instance-identifier "$FALLBACK_CLUSTER-1" --region "$REGION" \\',
        "    --query 'DBInstances[0].DBInstanceIdentifier'; then",
        "  INSTANCE_EXISTS=no",
        *_writer_lines(cfg),
        "fi",
    ]


def _aurora_clone_lines(cfg: ReplicatorConfig, n: Names, names: SetupNames) -> list[str]:
    """The fallback target is a copy-on-write clone of the original cluster (runbook b), so the
    replicator never writes to the original, which stays as it was at the cut over. Safe to run
    again: after a failure, fix the cause and run the script again. The live line says the clone's
    step and its estimate (G05-clone-progress), counted from the clone's creation on a run again
    (G05-clone-run-again); a stop names what AWS goes on doing and what is left (``DONE``,
    ``TODO``: G05-clone-ctrl-c). The clone and its instance are one step each, as the preview's
    rows, each done once AWS says it is available, on a first run and on a run again alike (the
    retest of 2026-12-23: the line read ``(0 of 5 done)`` for the whole wait, then counted both at
    once). A clone there already is done from the first frame when the read before the preview
    found it available (``TARGET_STATUS``), else once its wait ends; its line is drawn only once
    its start is the clone's creation, so the first frame has the estimate the line keeps (the
    2026-12-23 retest's resumed clone, available for minutes: ``creating the clone (0 of 5
    done), 0s of about 15m``, then ``of about 12m``). The instance is asked for before the clone
    is available, so the run takes no longer."""
    mysql = cfg.target.engine == "aurora-mysql"
    policy = _iam_auth(cfg) or bool(_secret_arns(cfg))
    return [
        # begin clone, its line drawn only once its start is the clone's creation (a resumed one's:
        # G05-clone-run-again; a first run's CREATE_TIME is empty) and a clone found available is
        # counted (TARGET_STATUS): no first frames of 15m, then 12m, at (0 of 5 done). KIND stays
        # the clone's until its wait ends: a wait that runs out names it.
        'KIND=clone WHERE="at the clone" LIVE_TEXT="creating the clone" ABOUT=900 STEP_BEGAN=$SECONDS',
        '[[ $CREATE_TIME =~ ^(.{19})(\\.[0-9]+)?(Z|\\+00:00)$ ]] && MADE_EPOCH=$(epoch "${BASH_REMATCH[1]}Z") &&'
        ' STEP_BEGAN=$((SECONDS + MADE_EPOCH - $(date -u +%s))) || :',
        '[[ $TARGET_STATUS != available ]] || STEPS_DONE=$((STEPS_DONE + 1)) LIVE_TEXT="making the instance"; tick',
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
        'DONE="clone asked for; AWS goes on creating it (billed)" TODO="its instance, then set up the host"',
        # A clone the first frame counted is done in a stop's rows too, not still being created
        # next to (1 of 5 done) (the review of the 2026-12-23 retest's resumed clone).
        '[[ $TARGET_STATUS != available ]] || DONE="clone available"',
        'if [[ $INSTANCE_EXISTS == no ]]; then',
        '  aws rds create-db-instance --db-instance-identifier "$FALLBACK_CLUSTER-1" \\',
        f'    --db-cluster-identifier "$FALLBACK_CLUSTER" --engine {cfg.target.engine} "${{OPTIONS[@]}}" \\',
        '    --region "$REGION" >/dev/null',
        '  step ✓ "the clone\'s instance $FALLBACK_CLUSTER-1 asked for: $CLASS, with $WRITER\'s settings;'
        ' 10 to 20 minutes"',
        "else",
        '  step · "the clone\'s instance $FALLBACK_CLUSTER-1 is there already"',
        "fi",
        'DONE="clone and instance asked for; AWS goes on creating them (billed)"'
        ' TODO="wait until they are available, then set up the host"',
        "wait_until 45 available \"$FALLBACK_CLUSTER\" rds_get cluster \"$FALLBACK_CLUSTER\" 'DBClusters[0].Status'",
        'DONE="clone available; AWS goes on creating its instance (billed)"'
        ' TODO="wait until it is available, then set up the host"',
        # The clone's step is done: here, unless the read before the preview found it available and
        # the first frame counted it (once either way). A new label only, not doing: the clone's
        # estimate and start stay (a resumed clone's too). 19 characters, the most that keeps
        # " · safe to Ctrl-C" at 14m 59s of about 15m in a UTF-8 locale (without one, bash counts
        # the · as 2: the hint goes from 10m). KIND: a wait that runs out from here names the
        # instance, as the done row.
        '[[ $TARGET_STATUS == available ]] || STEPS_DONE=$((STEPS_DONE + 1));'
        ' LIVE_TEXT="making the instance" KIND="clone\'s instance"',
        "wait_until 45 available \"$FALLBACK_CLUSTER-1\" rds_get instance \"$FALLBACK_CLUSTER-1\" \\",
        "  'DBInstances[0].DBInstanceStatus'",
        *_ready_lines("clone and instance available", policy),
        *_made_lines(cfg, instance=False, name="$FALLBACK_CLUSTER", member="$FALLBACK_CLUSTER-1"),
        *_target_policy_lines(cfg, n, "$FALLBACK_CLUSTER", instance=False, policy=names.target_policy),
        *(['DONE+=", the host\'s target policy written" TODO="the host\'s reach and configuration"'
           ' STEPS_DONE=$((STEPS_DONE + 1))'] if policy else []),
        "WHERE=\"at the host's reach of the clone\"",
        "ENDPOINT=$(rds_get cluster \"$FALLBACK_CLUSTER\" 'DBClusters[0].Endpoint')",
    ]


def _ready_lines(done: str, policy: bool) -> list[str]:
    """Once the target is available: a stop's rows from here (``DONE``, ``TODO``), its preview
    row counted done on the live line (the clone's instance, or the restored instance; decision A
    of the 2026-12-20 retest; one there already too), and the live line of the host's steps,
    which are no kind of AWS resource (``KIND``: a wait that runs out names what it waited for)."""
    todo = "the host's target policy, reach and configuration" if policy else "the host's reach and configuration"
    return [f'DONE="{done}" TODO="{todo}" STEPS_DONE=$((STEPS_DONE + 1))', 'KIND=; doing "setting up the host"']


def _rds_restore_lines(cfg: ReplicatorConfig, n: Names, names: SetupNames) -> list[str]:
    """RDS has no copy-on-write clone: restore the original instance to a point in time instead
    (RESTORE_TIME checked before the preview: ``_instance_read_lines``)."""
    mysql = cfg.target.engine == "aurora-mysql"
    policy = _iam_auth(cfg) or bool(_secret_arns(cfg))
    return [
        'begin "restored instance" "restoring the instance"',
        'if [[ $TARGET_EXISTS == no ]]; then',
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
        'DONE="restored instance asked for; AWS goes on restoring it (billed)"'
        ' TODO="wait until it is available, then set up the host"',
        "wait_until 120 available \"$FALLBACK_INSTANCE\" rds_get instance \"$FALLBACK_INSTANCE\" \\",
        "  'DBInstances[0].DBInstanceStatus'",
        *_ready_lines("restored instance available", policy),
        *_made_lines(cfg, instance=True, name="$FALLBACK_INSTANCE", member=None),
        *_target_policy_lines(cfg, n, "$FALLBACK_INSTANCE", instance=_rds_instance(cfg), policy=names.target_policy),
        *(['DONE+=", the host\'s target policy written" TODO="the host\'s reach and configuration"'
           ' STEPS_DONE=$((STEPS_DONE + 1))'] if policy else []),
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
        # The preview's security group row done, made or not needed (decision A: counted done).
        f'  reachable) step ✓ "the replicator host reaches $ENDPOINT:{port}'
        '${VIA:+ through $DB_GROUP ($DB_GROUP_NAME)}"; ((++STEPS_DONE));;',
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
        # The host's setup is the live line's last step, done with the permission's wait after it: not
        # counted here (4 of 5 done while it waits), nor there (no live line comes after).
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


# The permission's wait: how many commands of secret_probe.LIMIT seconds each, ten minutes in all. In
# the test of 2026-12-24 AWS took nearly seven to apply the policy everywhere.
PERMISSION_TRIES = 6


def _permission_lines(cfg: ReplicatorConfig, *, start: str, kms: str = "") -> list[str]:
    """The script's last step, once everything else is set up, so that the time it took counts: wait
    until AWS has applied the host's target policy. AWS does it over minutes, and until then the same
    read of the secret is allowed and denied by turns, so ``done`` said right after put-role-policy
    sent the person to a dfr start that was refused. The host reads the secret itself
    (``target.secret_probe``, through Session Manager, by its full ARN, its value never printed), in
    ``PERMISSION_TRIES`` commands at most; a policy applied already costs one, about 30 seconds.

    It never fails the script: ``PERMISSION`` is a ``!`` row's text for the end, empty once steady. It says
    that AWS is not done, that the host is refused for another reason and who must allow it (said at
    once: no wait changes it), that the read failed (the secret is not there, no network path: the host's
    own command says what to do), or that nothing answered (an older host has no probe). Skipped when something is left to the
    operator (``need``: Session Manager offline, too), who has more to do first; nothing at all
    without a secret (an IAM token needs a login to try: its delay is not waited for).
    ``start``: what may be refused meanwhile, as the row names it; ``kms``: a bash word that adds
    ``--kms`` (the access script's, whose policy grants kms:Decrypt too)."""
    variables = [f"${variable}" for _, variable, _ in _credential_secrets(cfg)]
    if not variables:
        return []
    python = PurePosixPath(BINARY).with_name("python")
    return [
        "PERMISSION=''; if [[ $NEED_COUNT == 0 ]]; then",
        '  WHERE="at the wait for the host\'s permission"; doing "waiting for AWS to apply the permission"',
        # The secrets of the policy, as its document has them (EDITS). Each is an ARN of
        # SECRET_ARN_PATTERN's characters (the configuration's model, valid): no quote, no \.
        f'  read -r -a ARNS <<<"$(sed -e "$EDITS" <<<"{" ".join(variables)}")"',
        "  printf '{\"commands\": [\"%s\"]}\\n' \\",
        f'    "{python} -I -m dsql_fallback_replicator.target.secret_probe{kms}$(printf " \'%s\'" "${{ARNS[@]}}")"'
        " > dfr-secret.json",
        f"  for _ in {{1..{PERMISSION_TRIES}}}; do",
        '    ssm_run dfr-secret.json "dsql-fallback-replicator: read the target\'s secret" || SSM_OUT=',
        '    [[ $SSM_OUT == "not yet"* ]] || break',
        "  done",
        '  case $SSM_OUT in',
        '    steady*) step ✓ "the host reads the target\'s secret: AWS has applied its permission";;',
        '    refused:*) PERMISSION="this host may not read the target\'s secret:${SSM_OUT#refused:}";;',
        '    unknown:*) PERMISSION="the host could not read the target\'s secret (${SSM_OUT#*: });'
        f' {start} says what to do";;',
        '    *) PERMISSION="AWS has not applied the host\'s permission yet"',
        '      [[ $SSM_OUT == not* ]] || PERMISSION="the host\'s permission was not checked (Session Manager: $SSM_STATUS)"'
        ' SSM_OUT=',
        # After "not yet": what else may be why (secret_probe.KMS_TOO).
        f'      PERMISSION+="; {start} may be refused for some minutes: wait, then run it again${{SSM_OUT#not yet}}";;',
        "  esac",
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
    name from its creation (``--tags`` on the restore), which the teardown reads too. ``CREATE_TIME``:
    a target there already's creation time (a cutover_at without a pin, the live line of a run
    again: G05-clone-run-again), else empty. ``TARGET_STATUS``, Aurora only: a clone there
    already's status, in the call that reads its creation time (no new call, no new IAM action), so
    that a resumed clone AWS says is available counts from the live line's first frame (the
    retest of 2026-12-23: ``creating the clone (0 of 5 done), 0s of about 15m``, then ``12m``,
    for a clone available for minutes). Emptied with the others: one exported in the person's
    shell (dfr-run passes it on) never counts a first run's clone."""
    kind, plural, name, field = _target_kind(cfg)
    source = "$SOURCE_INSTANCE" if cfg.target.platform == "rds" else "$SOURCE_CLUSTER"
    aurora = kind == "cluster"
    # '' but for the last: an empty one followed by another is SC1007.
    init = "CREATE_TIME='' TARGET_STATUS=" if aurora else "CREATE_TIME="
    return [
        f'TARGET_EXISTS=no {init}; if exists rds describe-db-{kind}s --db-{kind}-identifier "{name}" \\',
        f"    --region \"$REGION\" --query '{plural}[0].{'DBInstanceIdentifier' if kind == 'instance' else 'DBClusterIdentifier'}'; then",
        "  TARGET_EXISTS=yes",
        f"  OWNER=$(rds_get {kind} \"{name}\" \"{plural}[0].TagList[?Key=='{FALLBACK_TAG}'].Value|[0]\")",
        f'  if [[ $OWNER != "{source}" ]]; then',
        f'    say "" "" "{name} is there already and is not dfr\'s: it is not tagged {FALLBACK_TAG}={source};'
        ' nothing of it was changed" >&2',
        # The run line keeps the variable (KEEP), with a placeholder quoted as guard's are (pasted
        # as it is, guard refuses it; unquoted, its < and > would be redirections). Line 1 says why
        # on the screen too: the line above is the log's (G05), and names it when line 1 cannot in
        # 76 cells (a long name: line 1 names the variable next: gives a new value).
        f'    LEAD="refused: {name} is there already and is not dfr\'s"; ((${{#LEAD}} < 77)) ||'
        f' LEAD="refused: {name.lstrip("$")} is there already and is not dfr\'s"',
        f'    NEXT="give {name.lstrip("$")} a new name, then run it again"'
        f' KEEP=("{name.lstrip("$")}=\'<new-name>\'"); exit 1',
        "  fi",
        # Two steps, as _made_lines' read: a failed call still stops the script (set -e).
        *([f"  MADE=$(rds_get {kind} \"{name}\" '{plural}[0].[{field},Status]')",
           '  read -r CREATE_TIME TARGET_STATUS <<< "$MADE" || true'] if aurora
          else [f"  CREATE_TIME=$(rds_get {kind} \"{name}\" '{plural}[0].{field}')"]),
        "fi",
    ]


def _cutover_lines(cfg: ReplicatorConfig, n: Names, config: Optional[str] = None) -> list[str]:
    """``CUTOVER_AT`` read before the preview (G05-clone-preview), pinned only after the yes
    (``_pin_lines``): a run again after a timeout or expired credentials used to take the clock
    again, later than the application's first writes to DSQL, and run then never read them.
    ``config``: the configuration whose run line it prints (a rehearsal's has a name of its own).
    In snapshot mode the host gets no cutover_at: nothing to pin. ``RETENTION`` and ``CREATED``:
    the Kinesis stream's retention and creation time (in UTC: the AWS CLI prints an epoch time in
    the local zone), for the age check below and the deadline the end names (``_clone_end_lines``).

    The pin's second line, ``made``, says the target was asked for. Such a pin with no target is
    a clone's that no longer exists (deleted, or a rehearsal's of the same name): it is not used
    (finding 33), and deleted after the yes (``GONE``). A pin without it is a first run's that
    stopped before the target was asked for, and the application may write to DSQL since: it is
    kept."""
    if cfg.baseline.mode == "snapshot":
        return []
    kind, plural, name, _ = _target_kind(cfg)
    share, whole = PIN_SHARE
    return [
        f'PIN="$(dirname "$0")/dfr-clone.${{{name.lstrip("$")}}}.cutover_at"',
        "pin() { printf '%s\\n' \"$CUTOVER_AT\" \"$@\" > \"$PIN\"; }",
        'GONE=; if [[ $TARGET_EXISTS == no && -s "$PIN" ]] && grep -qx made "$PIN"; then',
        '  step · "the pin $(head -n 1 "$PIN") is of a clone that is gone: not used"; GONE=1',
        "fi",
        "NOW=$(date -u +%FT%TZ)",
        f'SUMMARY=$(TZ=UTC aws kinesis describe-stream-summary --stream-name {n.stream} --region "$REGION" \\',
        "  --query 'StreamDescriptionSummary.[RetentionPeriodHours,StreamCreationTimestamp]' --output text)",
        # The deadline is the service's only (a rehearsal's next: names none).
        f'read -r RETENTION {"CREATED" if config == SERVICE_CONFIG else "_"} <<< "$SUMMARY" || true',
        'if [[ -n ${CUTOVER_AT-} ]]; then',
        '  HOW="given with CUTOVER_AT"',
        'elif [[ -s "$PIN" && -z $GONE ]]; then',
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
        "  CUTOVER_AT=$CREATE_TIME",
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
        '  LEAD="refused: cutover_at is $(dur $AGE) old, likely from another attempt"',
        '  NEXT="to keep that time, give it on the run line" KEEP=("CUTOVER_AT=$CUTOVER_AT"); exit 1',
        "fi",
    ]


def _pin_lines(cfg: ReplicatorConfig, service: bool) -> list[str]:
    """After the yes (G05-clone-progress): the pin written (``made`` when the target is there:
    its time is the one a run again keeps), a cutover_at of "now" taken again at the yes, and its
    ✓ line for the log. For the service's (``service``), on dfr-run's screen, the one line the
    person acts on (``MILESTONE``): ``! cutover_at 02:53 UTC: the application may write to DSQL
    from now on``, "since then" for a time before (given, or 15 minutes before the target's
    creation), none after the date when the time is not today's; none for a pin a first run
    made, which said it then. A rehearsal's application does not move: it has none."""
    todo = ("TODO=\"the restored instance and the host's configuration\"" if cfg.target.platform == "rds" else
            "TODO=\"the clone, its instance and the host's configuration\"")
    if cfg.baseline.mode == "snapshot":
        return [f'DONE="nothing yet" {todo}']
    return [
        '[[ -z $GONE ]] || rm -f "$PIN"',
        '[[ $HOW != now* ]] || CUTOVER_AT=$(date -u +%FT%TZ)',
        'if [[ $TARGET_EXISTS == yes ]]; then pin made; else pin; fi',
        # One line for the step (D34): the pin's file is named by the stale-pin hint, where it matters.
        # Not where replication reads from: run starts 5 minutes before it (re-test Q-38).
        'step ✓ "cutover_at $CUTOVER_AT ($HOW): the application may write to DSQL from now on"',
        *(['if [[ $SCREEN && $HOW != pinned* ]]; then',
           '  W=" since then"; [[ $HOW != now* ]] || W=" from now on"; T=$(clock "$CUTOVER_AT")',
           '  [[ $T != *-* ]] || W=; show step ! "cutover_at $T: the application may write to DSQL$W"; MILESTONE=1',
           "fi"] if service else []),
        f'DONE="cutover_at pinned; nothing created yet" {todo}',
    ]


def _time_lines(*, check: bool = True, clock: bool = False) -> list[str]:
    """``epoch TIME`` (seconds, GNU's date or a Mac's) and ``check_time TIME WHERE WHY``: TIME is a
    UTC time of ``2026-12-03T04:59:00Z``'s form, and not more than 5 minutes ahead of this shell's
    clock, else it is refused (line 1 says which; the line above it, the log's, says how) with WHERE
    and, for a time ahead, WHY (what it would do). The clone's pinned cutover_at and, before any AWS
    call, an RDS restore's RESTORE_TIME (qw18 of the benchmark review of 2026-12-09: AWS's refusal
    of a malformed time came after the clone's first steps). ``check``: without it (an Aurora
    clone of a snapshot baseline: no time to check), ``epoch`` alone. ``clock``: also ``clock
    TIME``, the time as a person reads it (``02:53 UTC``, its date in front when it is not
    today's)."""
    return [
        'epoch() { date -u -d "$1" +%s 2>/dev/null || date -u -j -f %Y-%m-%dT%H:%M:%SZ "$1" +%s 2>/dev/null; }',
        *(_check_time_lines() if check else []),
        *(['clock() { local when="${1:11:5} UTC"; [[ ${1:0:10} == "$(date -u +%F)" ]] || when="${1:0:10} $when"'
           '; echo "$when"; }']
          if clock else []),
    ]


def _check_time_lines() -> list[str]:
    """``check_time TIME WHERE WHY`` (see _time_lines). Line 1 names WHERE whole when it fits in
    76 cells, else its first word (``cutover_at``: a time derived from the target's creation has a
    long WHERE, which the line above it keeps)."""
    return [
        "check_time() {   # TIME WHERE WHY",
        "  local what=' is not a UTC time'",
        '  if [[ ! $1 =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] '
        '|| ! epoch "$1" >/dev/null; then',
        # The one example (timeinput.ISO_EXAMPLE; other11: a fixed November date before).
        f'    say "" "" "$2: \'$1\' is not a UTC time such as {timeinput.ISO_EXAMPLE}" >&2',
        '  elif (($(epoch "$1") > $(date -u +%s) + 300)); then',
        "    say \"\" \"\" \"$2: $1 is in the future: $3\" >&2; what=' is in the future'",
        "  else return 0; fi",
        '  LEAD="refused: $2$what"; ((${#LEAD} < 77)) || LEAD="refused: ${2%% *}$what"; exit 1',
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


def _clone_preview_lines(cfg: ReplicatorConfig, n: Names, names: SetupNames, path: str) -> list[str]:
    """Under dfr-run 6 (``DFR_TOOLS=6``), once the reads are done (G05-clone-preview): what this
    run makes, with its exact names, and the question, whose words hold the precondition. Its
    rows: the clone and its instance (with the writer's class) or the restored instance, when not
    there yet, the admin user secret RDS makes for it, the host's target policy and the security
    group it adds only when the host cannot reach the target. For the service's clone, ``!`` rows
    (canonical 6): the application must have stopped writing to the original, and, when yes pins
    cutover_at now, that the application moves to DSQL after it (``LOOKS``: how many). A run
    again whose clone and instance are there and whose pin says so (or whose time is given) asks
    nothing (G05-clone-run-again); one with a clone and no pin shows the cutover_at it takes
    (15 minutes before the clone was made, one way). A rehearsal's has no ``!`` rows: its
    application does not move. Without a terminal: the dry run (exit 2); with ``--yes``
    (``DFR_YES``) the preview, then the steps; else anything but yes cancels (exit 0)."""
    rds = cfg.target.platform == "rds"
    snapshot = cfg.baseline.mode == "snapshot"
    service = path == SERVICE_CONFIG
    target, source = ("$FALLBACK_INSTANCE", "$SOURCE_INSTANCE") if rds else ("$FALLBACK_CLUSTER", "$SOURCE_CLUSTER")
    account = n.account
    kept = "" if snapshot else " && ( $HOW == pinned* || $HOW == given* )"
    made = (['  [[ $TARGET_EXISTS == yes ]] || ROWS+=("instance|$FALLBACK_INSTANCE: $SOURCE_INSTANCE restored to'
             ' $RESTORE_TIME")'] if rds else
            ['  [[ $TARGET_EXISTS == yes ]] || ROWS+=("clone|$FALLBACK_CLUSTER of $SOURCE_CLUSTER")',
             '  [[ $INSTANCE_EXISTS == yes ]] || ROWS+=("instance|$FALLBACK_CLUSTER-1 ($CLASS)")'])
    extra = [*(['    [[ -z $NEW_SECRET ]] || ROWS+=("admin secret|' + target + '\'s own, managed by RDS")']
               if _secret_arns(cfg) else []),
             *([f'    ROWS+=("host policy|{names.target_policy}")'] if _iam_auth(cfg) or _secret_arns(cfg) else []),
             f'    ROWS+=("security group|dfr-fallback-db-{target} (if needed)")']
    if not service:
        looks = ["  LOOKS=0"]
    elif snapshot:
        looks = ["  LOOKS=0; [[ $TARGET_EXISTS == yes ]] || LOOKS=1"]
    else:
        looks = ["  LOOKS=0; case $HOW in now*) LOOKS=2;; 15m*|given*) LOOKS=1;; esac"]
    derived = ([] if snapshot else [
        '  [[ $HOW != 15m* ]] || ROWS=("cutover_at|$(clock "$CUTOVER_AT")'
        + (': $HOW"' if rds else f', 15m before {target} was made"') + ' ${ROWS[@]+"${ROWS[@]}"})'])
    rows = ['  preview() { local entry; for entry in ${ROWS[@]+"${ROWS[@]}"}; do row "$entry"; done'
            + ("; }" if not service else
               f'; ((LOOKS == 0)) || {{ echo; step ! "the application must have stopped writing to {source}"; }}'),
            *([] if not service else
              ['    ((LOOKS < 2)) || step ! "yes pins cutover_at: move the application to DSQL after it, not before"; }'])]
    return [
        f'if [[ ${{DFR_TOOLS-}} == 6 ]] && ! [[ $TARGET_EXISTS == yes && $INSTANCE_EXISTS == yes{kept} ]]; then',
        '  LIVE_TEXT=; live ""; ROWS=()',
        *made,
        f'  HEAD="would create in $REGION, account {account} (billed from now on):" VERB=create',
        '  if [[ ${ROWS[*]-} ]]; then',
        *extra,
        f'  else HEAD="would change in $REGION, account {account} (one way):" VERB=change; fi',
        *derived,
        *looks,
        '  THEM=them; ((${#ROWS[@]} > 1)) || THEM=it; Q="to $VERB $THEM"',
        "  ((LOOKS == 0)) || Q=\"once the migration's replication has stopped\"",
        # row KIND|TEXT: a preview row, its text at column 19, wrapped there past 76 (as the
        # preparation's, _preview_lines).
        "  row() { say \"$(printf '  %-15s  ' \"${1%%|*}\")\" \"                   \" \"${1#*|}\"; }",
        *rows,
        "  if [[ ! -t 0 && -z ${DFR_YES-} ]]; then",
        '    VERDICT=1; show lead "dry run: nothing changed (no terminal to ask in)"; show preview',
        f'    LABEL="next: [admin{_CITE_GLUE}shell] $VERB $THEM in $REGION, account {account}:"',
        f'    ((LOOKS == 0)) || LABEL="next: [admin{_CITE_GLUE}shell] $Q:"',
        '    ((${#LABEL} < 77)) || LABEL=${LABEL/ $THEM/}',
        '    AGAIN="$RUN_NAME --yes${DFR_LOCAL:+ --local}"; show echo; show say "" "" "$LABEL"; show blk "$(again)"; exit 2',
        "  fi",
        # The log has the steps before it: a blank line there, none on the screen (line 1).
        '  echo; show echo "$HEAD"; show preview; show echo',
        "  if [[ ${DFR_YES-} ]]; then",
        '    [[ -z $SCREEN ]] || echo "Type yes $Q (Enter cancels): yes (--yes)"',
        f'  elif ! ask_word yes "Type ${{ESC:+${{ESC}}1m}}yes${{ESC:+${{ESC}}m}} $Q (Enter cancels)"; then',
        '    VERDICT=1; declined "" "$(got yes)"; exit 0',
        "  fi",
        "fi",
        "ASKING=; RUN_START=$SECONDS",
    ]


def _clone_steps_lines(cfg: ReplicatorConfig) -> list[str]:
    """``STEPS``, the live line's n from the yes on (decision A of the 2026-12-20 retest): the rows
    of a first run's preview, each one step (the clone and its instance, or the restored
    instance; the admin secret when the configuration's is replaced, ``OLD_SECRETS``; the host's
    target policy; the security group, if needed), and the host's setup, which is no AWS resource.
    A run again counts the whole job: the clone, its instance and the restored instance once AWS
    says they are available (``_aurora_clone_lines``, ``_ready_lines``; a clone the read before
    the preview found available, from the first frame: ``TARGET_STATUS``), what else is there
    already once the run passes it (``_secret_swap_lines``, ``_reach_lines``, ``_host_lines``)."""
    steps = (1 if cfg.target.platform == "rds" else 2) + (1 if _iam_auth(cfg) or _secret_arns(cfg) else 0) + 2
    return [f"STEPS={steps}" + (f"; [[ -z $OLD_SECRETS ]] || STEPS={steps + 1}" if _secret_arns(cfg) else "")]


def _clone_end_lines(cfg: ReplicatorConfig, path: str) -> list[str]:
    """The clone's end (G05-clone-ready): what is left to the operator (``need``'s items: the
    clone is made, exit 1), else line 1, ``done: clone <name> is ready`` with the run's total from
    a minute on, and one next:, for the service's: start replication before the records it has
    to read can expire from Kinesis (bare dfr's deadline, ``next_cmd._deadline``: the later of the
    stream's creation and START_MARGIN before cutover_at, plus the retention, less CLOCK_MARGIN),
    none in snapshot mode (the resync loads every table); a rehearsal's names its own next step.
    After the milestone (``MILESTONE``) line 1 follows one blank line on the screen too."""
    from ..source.retention import CLOCK_MARGIN, START_MARGIN

    rds = cfg.target.platform == "rds"
    what, target = ("restored instance", "$FALLBACK_INSTANCE") if rds else ("clone", "$FALLBACK_CLUSTER")
    deadline = path == SERVICE_CONFIG and cfg.baseline.mode != "snapshot"
    label = ("start replication${DEADLINE:+ before $DEADLINE}" if deadline else
             "start replication" if path == SERVICE_CONFIG else "see what to do next for it")
    margin, clock = int(START_MARGIN.total_seconds()), int(CLOCK_MARGIN.total_seconds())
    return [
        # The verdict apart from the steps, and next: from them (R-B).
        'VERDICT=1 LIVE_TEXT=; live ""; if [[ $MILESTONE ]]; then show echo; else echo; fi',
        'if [[ $NEED_COUNT != 0 ]]; then',
        '  N="$NEED_COUNT items need"; [[ $NEED_COUNT != 1 ]] || N="1 item needs"',
        '  show echo "clone created; $N you:"; show printf %s "$NEEDS"; exit 1',
        "fi",
        'TOTAL=; ((SECONDS - RUN_START < 60)) || TOTAL=" ($(dur $((SECONDS - RUN_START))))"',
        f'show lead "done: {what} {target} is ready$TOTAL"',
        # What the permission's wait left to say (_permission_lines): nothing once AWS has applied it.
        *(['[[ -z $PERMISSION ]] || show step ! "$PERMISSION"'] if _secret_arns(cfg) else []),
        *(['DEADLINE=; if [[ $RETENTION =~ ^[0-9]+$ && $CREATED =~ ^(.{19})(\\.[0-9]+)?(Z|\\+00:00)$ ]] &&'
           ' MADE_EPOCH=$(epoch "${BASH_REMATCH[1]}Z"); then',
           f'  DEADLINE_EPOCH=$(($(epoch "$CUTOVER_AT") - {margin})); ((DEADLINE_EPOCH > MADE_EPOCH)) ||'
           ' DEADLINE_EPOCH=$MADE_EPOCH',
           f'  DEADLINE_EPOCH=$((DEADLINE_EPOCH + RETENTION * 3600 - {clock}))',
           "  DEADLINE=$(date -u -d @$DEADLINE_EPOCH '+%F %H:%M UTC' 2>/dev/null ||"
           " date -u -r $DEADLINE_EPOCH '+%F %H:%M UTC')",
           "fi"] if deadline else []),
        # dfr start says what it prepares, then asks; the ✓ line above names what was written (NS13, ADM-09).
        # A rehearsal's: dfr --config NAME alone, which names its next step (D-SAFE-4 of batch D's
        # review: dfr start drives the service, with the service's file).
        f'show echo; show say "" "" "next: [host] {label}:"',
        "show " + _cmd(_after_clone(path)),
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
    snapshot = cfg.baseline.mode == "snapshot"
    header = [
        "#!/usr/bin/env bash",
        # Line 2 is what dfr-run keeps in the log before the values (G05: the question's words say
        # when, for the service's: once the migration's replication has stopped).
        f"# dsql-fallback-replicator {__version__}: the fallback target for {_comment(config_label)}",
        f"# Printed by dfr setup clone on {_printed_at(now)}. It only reads the original. Safe to run again.",
        f"# Values below can be given on the run line ({given}); VERBOSE=yes shows",
        "# each aws call. Without its last line (dfr-end) the script was cut short, and runs nothing.",
        # dfr-run 6 shows no view of its own for a script that previews and asks itself (G05).
        ASKS_MARK,
    ]
    target = "$FALLBACK_INSTANCE" if rds else "$FALLBACK_CLUSTER"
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
        *_helper_lines(not_found=CLONE_NOT_FOUND),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("clone not ready", "clone", path),
        *_time_lines(check=rds or not snapshot, clock=not snapshot),
        "rds_get() {   # KIND NAME QUERY",
        '  aws rds "describe-db-$1s" "--db-$1-identifier" "$2" --region "$REGION" --query "$3" --output text',
        "}",
        'given() { [[ -n $1 && $1 != None ]]; }',
        *_valid_lines(),
        *_ssm_lines(),
        "",
        'FOR=$HOST_INSTANCE; [[ $FOR != "<"* ]] || FOR="(HOST_INSTANCE not set)"',
        # The engine once, with its version, in the available step (re-test Q-37). The log has the
        # values above it (dfr-run 6): a blank line between.
        '[[ -z $SCREEN ]] || echo',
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
        # Under dfr-run 6 the reads before the preview change nothing: a Ctrl-C there cancels
        # (ASKING), and the shell's AWS account is checked first (G05-clone-fetch-wait).
        f'[[ ${{DFR_TOOLS-}} != 6 ]] || ASKING=1; doing "checking ${source_var} and the host"',
        f"[[ ${{DFR_TOOLS-}} != 6 ]] || account {n.account}",
        *_online_lines(),
        *_target_exists_lines(cfg),
        *_group_lines(cfg, names, path),
        *_cutover_lines(cfg, n, path),
        *_instance_read_lines(cfg),
        *_secret_read_lines(cfg, target, instance=_rds_instance(cfg) if rds else False),
        *_clone_preview_lines(cfg, n, names, path),
        *_clone_steps_lines(cfg),
        *_pin_lines(cfg, path == SERVICE_CONFIG),
        "",
        *(_rds_restore_lines(cfg, n, names) if rds else _aurora_clone_lines(cfg, n, names)),
        # Before dfr-reach.json and dfr-host-config.json, which take it to the host (security review F3).
        *_valid("$ENDPOINT", HOST_NAME_PATTERN, 253, f"the endpoint of ${target_var}",
                f"a host name: {_NOTHING_SENT}"),
        "",
        *_reach_lines(cfg, path),
        ('DONE+=" and its reach checked"' if needs_role else 'DONE+=", the host\'s reach checked"')
        + ' TODO="the host\'s configuration"',
        "",
        "WHERE=\"at the host's configuration\"",
        *_host_lines(cfg, path),
        *([f'DONE="{"restored instance" if rds else "clone and instance"} available, the host set up"'
           ' TODO="wait until AWS has applied the host\'s permission"'] if _secret_arns(cfg) else []),
        *_permission_lines(cfg, start="dfr start" if path == SERVICE_CONFIG else "its start"),
        "",
        *_clone_end_lines(cfg, path),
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
                  "PostgreSQL 15+: lets the replicator skip FK checks and ordinary triggers"),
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
    """Without admin_credentials one account runs init, the replicator and rollback, so it needs
    both sets of privileges. The admin user has them already; a new account gets them here,
    connected as the admin user: one lead-in (CRIT-06: "Only for a new account" then "Otherwise"
    read as two)."""
    iam = cfg.target.credentials.iam_auth
    who = "the account in target.credentials.secret_arn" if cfg.target.credentials.secret_arn else user
    on = f" on database {_pg(cfg.target.database)}," if cfg.target.engine == "aurora-postgresql" else ""
    existing = cfg.target.existing
    if existing:
        # A database others use (target.existing, NC-33): its owner runs them.
        lines = _sql_head(2, f"One target account for everything (no admin_credentials): init, the replicator"
                             f" and rollback all use {who}. On {existing}, a database others use, {existing}'s"
                             f" owner runs these{on.rstrip(',')} as an account that may create users.")
    else:
        lines = _sql_head(2, f"One target account for everything (no admin_credentials): init, the replicator"
                             f" and rollback all use {who}. The admin user RDS created with the cluster (the default"
                             f" of dfr configure) has these privileges already: nothing to run. For a new account of"
                             f" its own,{on} connected as that admin user:")
    if cfg.target.engine == "aurora-postgresql":
        lines += [
            *(_sql(f"CREATE ROLE {_pg(user)} LOGIN;") + _sql(f"GRANT rds_iam TO {_pg(user)};") if iam
              else _sql(f"CREATE ROLE {_pg(user)} LOGIN;", "set its password")),
            *_sql(f"GRANT CREATE ON DATABASE {_pg(cfg.target.database)} TO {_pg(user)};",
                  f"init creates schema {META_SCHEMA}"),
            *_sql(f"GRANT SET ON PARAMETER session_replication_role TO {_pg(user)};",
                  "PostgreSQL 15+: lets the replicator skip FK checks and ordinary triggers"),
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
