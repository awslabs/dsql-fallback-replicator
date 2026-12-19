# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only views of the AWS resources the replicator depends on.

``AwsResources`` is an interface so commands can be tested without AWS.

AWS's errors as the operator reads them (the 2026-12-07 output review, STYLE rule 6; findings
E1, E3, E4, E8, E20, NS6), built once here (``aws_error``) and in the credential resolver
(``target/credentials.py``), which uses ``denial`` and ``short_name`` too:

- the what names a resource by its short name (``Kinesis stream dfr-example-cdc``, the secret's
  name), never a full ARN: a long word cut a verdict in two and left ``denied`` alone at column 0
  (E20). A ``does not exist`` gives the full ARN once, at the end of why (a long one goes on a
  line of its own);
- AccessDenied (code ``aws_denied``): AWS's denial text parsed (``denial``) into who, the action,
  the resource and the reason: ``role dfr-example-host lacks kinesis:DescribeStreamSummary: no
  policy of the role allows it``. Only a missing identity-based permission (or a denial without a
  reason) is the scripts' to grant: ``./dfr-run prepare`` (it shows what it creates, then asks;
  ``./dfr-fetch`` only fetched, E3). An explicit deny or a boundary is the AWS administrator's;
- ResourceNotFound (code ``aws_not_found``): the caller's remedy for its subject (``missing``):
  the preparation for the Kinesis stream, the stream script for a CDC stream (NS6);
- expired or invalid credentials: renew them (the clock for a bad signature); an HTTP 5xx: AWS's
  side, run it again in a minute; no credentials and no Region apart (E8);
- AWS's whole answer goes in ``detail``: ``--verbose`` and the JSON document's ``error.detail``.
  The codes let the callers match (``startup._kinesis``, ``next_cmd``) without the wording.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional, Protocol

import boto3
from botocore import exceptions as boto_errors
from botocore.config import Config
from botocore.exceptions import ClientError, NoCredentialsError, NoRegionError

from .. import calltrace
from ..errors import ReplicatorError
from ..runnable import Command, config_show, run_command

_BOTO_CONFIG = Config(connect_timeout=10, read_timeout=20, retries={"mode": "standard", "max_attempts": 5})

# AWS answers that a retry can fix, in any service (Secrets Manager, STS, DSQL): throttling,
# then server-side failures.
_THROTTLE_CODES = frozenset({"ThrottlingException", "Throttling", "TooManyRequestsException", "RequestLimitExceeded"})
_TRANSIENT_CODES = _THROTTLE_CODES | {"InternalServiceError", "InternalFailure", "ServiceUnavailable",
                                      "RequestTimeout"}
# Kinesis's own: it throttles DescribeStreamSummary and ListShards with LimitExceededException and
# reads with ProvisionedThroughputExceededException. Only for Kinesis calls: other services
# (Secrets Manager) answer LimitExceededException for a quota, which waiting does not fix.
KINESIS_THROTTLE_CODES = frozenset({"ProvisionedThroughputExceededException", "LimitExceededException",
                                    "ThrottlingException", "KMSThrottlingException"})
KINESIS_TRANSIENT_CODES = frozenset({"InternalFailure", "InternalServerError", "ServiceUnavailable",
                                     "ServiceUnavailableException", "KMSInternalException"})

# Neutral: aws_error serves init and admin commands too. run adds that systemd restarts it and
# that the exit is not counted (errors.RUN_RESTARTS). Lowercase fragments (STYLE rule 2). The
# note is next:'s label, on one line with "next: [host] " (the 2026-12-18 skeleton); what to look
# at on that path is the why's last line (--verbose and the record).
OUTAGE_ACTION = "check this host's network path to AWS, then run it again"
OUTAGE_WHY = "the path is a VPC endpoint or a NAT; check this host's instance role too"
THROTTLED_ACTION = "wait a minute and run it again: AWS is limiting the calls"
# An HTTP 5xx or a server-side code: AWS's side, not the network's or the host's (E8).
SERVER_ACTION = "this is on AWS's side: wait a minute and run it again"
_SERVER_CODES = frozenset({"InternalServiceError", "InternalFailure", "InternalServerError", "ServiceUnavailable",
                           "ServiceUnavailableException", "KMSInternalException"})
# No credentials on EC2 means the instance metadata service was out of reach, an outage; off EC2
# none are configured. next:'s label on one line; where they come from is the why's last line.
NO_CREDENTIALS_ACTION = "check this host's AWS credentials, then run it again"
NO_CREDENTIALS_WHY = ("on EC2, check that the instance role is attached and that this host reaches its instance "
                      "metadata service; off EC2, configure AWS credentials in this shell")

DENIED = "aws_denied"              # ReplicatorError.code of an AccessDenied
KINESIS_DENIED = "kinesis_denied"  # its runbook code on the Kinesis stream (ReplicatorError.runbook_code)
NOT_FOUND = "aws_not_found"        # ReplicatorError.code of a ResourceNotFound
DENIED_CODES = frozenset({"AccessDeniedException", "AccessDenied", "UnauthorizedOperation"})
# Credentials AWS refused: renewing them fixes it, on EC2 by themselves (E8). A bad signature or an
# expired request is mostly the host's clock.
_CREDENTIAL_CODES = frozenset({"ExpiredToken", "ExpiredTokenException", "UnrecognizedClientException",
                               "InvalidClientTokenId"})
_CLOCK_CODES = frozenset({"InvalidSignatureException", "SignatureDoesNotMatch", "RequestExpired"})
CREDENTIALS_REFUSED = "AWS refused this host's credentials (expired or not valid)"
_RENEW = "off EC2, renew this shell's credentials (aws sso login, or a new CloudShell tab)"
_CREDENTIALS_ACTION = f"on EC2 the instance role's credentials renew themselves: run it again; {_RENEW}"
_CLOCK_ACTION = f"check this host's clock (AWS refuses a request signed 5 minutes off), then run it again; {_RENEW}"
# One line under next: (the 2026-12-18 skeleton): no "(it shows what it creates, then asks)".
_PREPARATION_GRANTS = "run the preparation again: it writes this host's policy"


@dataclass(frozen=True)
class KinesisStreamInfo:
    arn: str
    status: str
    created_at: datetime
    retention_hours: int
    max_record_size_kib: Optional[int] = None
    open_shards: Optional[int] = None
    consumers: Optional[int] = None
    encryption: Optional[str] = None       # KMS or NONE; None when not reported


@dataclass(frozen=True)
class CdcStreamInfo:
    cluster_id: str
    stream_id: str
    status: str
    error: Optional[str] = None
    kinesis_arn: Optional[str] = None
    created_at: Optional[datetime] = None


class AwsResources(Protocol):
    def kinesis_stream(self, arn: str) -> KinesisStreamInfo: ...

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo: ...

    def cdc_streams(self, cluster_id: str) -> list[CdcStreamInfo]: ...


class Boto3Resources:
    def __init__(self, region: str, session: Optional[boto3.session.Session] = None) -> None:
        self._session = session or boto3.session.Session(region_name=region)
        self._region = region
        self._clients: dict[str, Any] = {}

    def _client(self, name: str) -> Any:
        if name not in self._clients:
            self._clients[name] = calltrace.attach(self._session.client(name, region_name=self._region,
                                                                        config=_BOTO_CONFIG))
        return self._clients[name]

    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        try:
            summary = self._client("kinesis").describe_stream_summary(StreamARN=arn)["StreamDescriptionSummary"]
        except Exception as exc:  # noqa: BLE001 - translated below
            raise kinesis_error(exc, arn) from None
        return parse_stream_summary(summary)

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo:
        try:
            resp = self._client("dsql").get_stream(clusterIdentifier=cluster_id, streamIdentifier=stream_id)
        except Exception as exc:  # noqa: BLE001
            raise aws_error(exc, f"CDC stream {stream_id}", context=f"cluster {cluster_id}",
                            missing=CDC_STREAM_MISSING) from None
        return _cdc_info(resp)

    def cdc_streams(self, cluster_id: str) -> list[CdcStreamInfo]:
        """Every CDC stream of the cluster with its target (ListStreams, then GetStream for each:
        the list has no target). A cluster has a handful."""
        client = self._client("dsql")
        found: list[CdcStreamInfo] = []
        try:
            for page in client.get_paginator("list_streams").paginate(clusterIdentifier=cluster_id):
                for summary in page.get("streams") or []:
                    found.append(_cdc_info(client.get_stream(clusterIdentifier=cluster_id,
                                                             streamIdentifier=summary["streamIdentifier"])))
        except Exception as exc:  # noqa: BLE001
            raise aws_error(exc, f"the CDC streams of DSQL cluster {cluster_id}",
                            missing=("check source.cluster_id: which file sets it",
                                     (config_show("source.cluster_id"),))) from None
        return found

    def cluster_exists(self, cluster_id: str) -> bool:
        """False when DSQL says the cluster does not exist (ListStreams answers
        ResourceNotFoundException; the host's policy allows ListStreams): ``admin state drop``
        then counts the DSQL canary as gone with it, where it stopped at a DSQL that never
        answers (the 2026-12-07 output review, finding F2). Any other failure is raised."""
        try:
            self._client("dsql").list_streams(clusterIdentifier=cluster_id, maxResults=1)
        except ClientError as exc:
            if _code(exc) == "ResourceNotFoundException":
                return False
            raise aws_error(exc, f"DSQL cluster {cluster_id}") from None
        except Exception as exc:  # noqa: BLE001
            raise aws_error(exc, f"DSQL cluster {cluster_id}") from None
        return True


def _cdc_info(resp: dict[str, Any]) -> CdcStreamInfo:
    """A GetStream response as a ``CdcStreamInfo``."""
    kinesis = (resp.get("targetDefinition") or {}).get("kinesis") or {}
    return CdcStreamInfo(
        cluster_id=resp["clusterIdentifier"],
        stream_id=resp["streamIdentifier"],
        status=resp["status"],
        error=(resp.get("statusReason") or {}).get("error"),
        kinesis_arn=kinesis.get("streamArn"),
        created_at=resp.get("creationTime"),
    )


_GONE = frozenset({"DELETING", "DELETED"})


def find_cdc_stream(aws: AwsResources, cluster_id: str, kinesis_arn: str) -> CdcStreamInfo:
    """The CDC stream of ``cluster_id`` that delivers to ``kinesis_arn``, for a configuration that
    leaves ``source.cdc_stream_id`` out (D109). The Kinesis stream is the replicator's alone, so one
    stream delivers to it; a FAILED one next to its replacement is passed over."""
    streams = aws.cdc_streams(cluster_id)
    matching = [s for s in streams if s.kinesis_arn == kinesis_arn and s.status not in _GONE]
    if len(matching) > 1:
        matching = [s for s in matching if s.status != "FAILED"] or matching
    if len(matching) == 1:
        return matching[0]
    kinesis = f"Kinesis stream {short_name(kinesis_arn)}"
    if matching:
        raise ReplicatorError(f"{len(matching)} CDC streams of cluster {cluster_id} deliver to {kinesis}",
                              why=", ".join(f"{s.stream_id} ({s.status})" for s in matching),
                              action="set source.cdc_stream_id to the one to replicate from")
    others = sorted({s.kinesis_arn or "?" for s in streams if s.status not in _GONE})
    # The stream script creates it (E3): ./dfr-fetch only fetched it, and the note said run.
    raise ReplicatorError(
        f"no CDC stream of cluster {cluster_id} delivers to {kinesis}",
        why=("the cluster's CDC streams deliver to " + ", ".join(others)) if others else "the cluster has no CDC stream",
        action="run the stream script: it creates one",
        commands=(run_command("stream"),))


def parse_stream_summary(summary: dict[str, Any]) -> KinesisStreamInfo:
    """``DescribeStreamSummary.StreamDescriptionSummary`` as a ``KinesisStreamInfo``."""
    return KinesisStreamInfo(
        arn=summary["StreamARN"],
        status=summary["StreamStatus"],
        created_at=summary["StreamCreationTimestamp"],
        retention_hours=summary["RetentionPeriodHours"],
        max_record_size_kib=summary.get("MaxRecordSizeInKiB"),
        open_shards=summary.get("OpenShardCount"),
        consumers=summary.get("ConsumerCount"),
        encryption=summary.get("EncryptionType"),
    )


def transient_aws_error(exc: BaseException, *, kinesis: bool = False) -> bool:
    """A network, throttling or server-side failure of an AWS call, or instance-profile credentials
    that could not be fetched (IMDS): retried like an unreachable target (D44), not counted as a
    crash. Access denied, a missing resource or a KMS failure are not: retrying cannot fix them.
    ``kinesis``: the call went to Kinesis, so its own throttling and server codes count too."""
    if isinstance(exc, (boto_errors.ConnectionError, boto_errors.HTTPClientError, boto_errors.NoCredentialsError,
                        boto_errors.CredentialRetrievalError, ConnectionError, TimeoutError)):
        return True
    if isinstance(exc, boto_errors.ClientError):
        code = _code(exc)
        status = (exc.response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode") or 0
        if kinesis and (code in KINESIS_THROTTLE_CODES or code in KINESIS_TRANSIENT_CODES):
            return True
        return code in _TRANSIENT_CODES or int(status) >= 500
    return False


def throttled_aws_error(exc: BaseException, *, kinesis: bool = False) -> bool:
    """AWS refused the call for its rate: waiting, not the network, fixes it."""
    if not isinstance(exc, boto_errors.ClientError):
        return False
    code = _code(exc)
    return code in _THROTTLE_CODES or (kinesis and code in KINESIS_THROTTLE_CODES)


def _code(exc: ClientError) -> str:
    return str((exc.response.get("Error", {}) or {}).get("Code") or "")


# What the preparation gives for a Kinesis stream that is not there, and the stream script for a
# CDC stream (NS6): ``aws_error``'s ``missing``.
KINESIS_MISSING: tuple[str, tuple[Command, ...]] = (
    # The key first, the preparation last: its command follows the colon (the review of
    # 2026-12-08, R3-errors-config: the command read as the way to check the key).
    "not there: if it should be there, check source.kinesis_stream_arn; else the preparation creates it "
    "(getting started, Create the AWS resources)", (run_command("prepare"),))
CDC_STREAM_MISSING: tuple[str, tuple[Command, ...]] = (
    "not there: create one (runbook, CDC stream FAILED), then put its id in source.cdc_stream_id",
    (run_command("stream"),))


def short_name(arn: str) -> str:
    """The name an ARN stands for: a secret's after ``:secret:`` (``dsql-migrator/app-original-AbCdEf``),
    else the last part of the resource (``stream/dfr-cdc`` -> ``dfr-cdc``, ``key/1234`` -> ``1234``);
    anything that is no ARN as it is."""
    if ":secret:" in arn:
        return arn.split(":secret:", 1)[1]
    parts = arn.split(":", 5)
    if not arn.startswith("arn:") or len(parts) < 6 or not parts[5]:
        return arn
    resource = parts[5]
    return resource.rsplit("/", 1)[-1] if "/" in resource else resource.rsplit(":", 1)[-1]


@dataclass(frozen=True)
class Denial:
    """AWS's denial text in parts (E1, E4): ``User: <principal> is not authorized to perform:
    <action> on resource: <resource> because no identity-based policy allows the <action>
    action`` (or ``with an explicit deny in a service control policy``, or no reason at all)."""

    who: str                      # "role dfr-example-host", "user alice", else "principal <its ARN>"
    action: str                   # "secretsmanager:GetSecretValue"
    resource: Optional[str]       # its short name; None when AWS named none
    reason: Optional[str]         # "no policy of the role allows it", "a service control policy denies it"
    ours: bool                    # a missing permission of the principal's own policies: a script grants it

    @property
    def summary(self) -> str:
        """``role dfr-example-host lacks kinesis:DescribeStreamSummary: no policy of the role allows it``."""
        return f"{self.who} lacks {self.action}" + (f": {self.reason}" if self.reason else "")


_DENIAL = re.compile(r"(?:User|Principal): (?P<principal>\S+) is not authorized to perform: "
                     r"(?P<action>[\w.-]+:[\w*-]+)(?: on resource: (?P<resource>\S+?))?"
                     r"(?: (?P<reason>(?:because|with) .*?))?\.?\s*$", re.S)


def _principal(arn: str) -> tuple[Optional[str], str]:
    """``("role", "dfr-example-host")`` from an assumed-role session or a role, ``("user", name)``
    from a user; ``(None, arn)`` otherwise."""
    for kind, pattern in (("role", r":assumed-role/([^/]+)/"), ("role", r":role/(?:.*/)?([^/]+)$"),
                          ("user", r":user/(?:.*/)?([^/]+)$")):
        found = re.search(pattern, arn)
        if found:
            return kind, found.group(1)
    return None, arn


def _reason(text: str, kind: Optional[str]) -> tuple[str, bool]:
    """The reason in a few words, and whether the principal's own policy (a script) can fix it.
    AWS's newer explicit deny names the policy (``…in a service control policy: arn:aws:
    organizations::…``): its ARN stays in the detail, not in why (the review of K1)."""
    text = re.sub(r":\s*arn:\S+$", "", " ".join(text.split()).rstrip(".")).rstrip(".")
    owner = f"the {kind}" if kind else "the principal"
    allows = re.fullmatch(r"because no (.+?) allows the \S+ action", text)
    if allows:
        what = allows.group(1)
        if what == "identity-based policy":
            return f"no policy of {owner} allows it", True
        if what == "permissions boundary":
            return f"the permissions boundary of {owner} does not allow it", False
        return f"no {what} allows it", False
    denies = re.fullmatch(r"with an explicit deny in (an? )?(.+)", text)
    if denies:
        if denies.group(2) == "identity-based policy":
            return f"a policy of {owner} denies it", False
        return f"{denies.group(1) or ''}{denies.group(2)} denies it", False
    return text, False


def denial(message: str) -> Optional[Denial]:
    """``message`` (an AccessDenied's) in parts; None when it is not in AWS's denial form (a KMS
    refusal such as ``Access to KMS is not allowed``, an encoded EC2 message): the caller then
    keeps ``<Code>: <Message>``."""
    found = _DENIAL.search(" ".join(message.split()))
    if not found:
        return None
    kind, name = _principal(found["principal"])
    # A federated user or the account's root: "the principal arn:…", never "the arn:…".
    who = f"{kind} {name}" if kind else f"principal {name}"
    resource = short_name(found["resource"]) if found["resource"] else None
    reason, ours = _reason(found["reason"], kind) if found["reason"] else (None, True)
    return Denial(who, found["action"], resource, reason, ours)


def answer(exc: BaseException) -> tuple[str, str]:
    """A ClientError's ``(Code, Message)``; ``("", str(exc))`` for any other error."""
    if isinstance(exc, ClientError):
        error = exc.response.get("Error", {}) or {}
        return str(error.get("Code") or ""), str(error.get("Message") or "")
    return "", str(exc)


def first_sentence(text: str, limit: int = 160) -> str:
    """The first sentence of AWS's message, for a why: an encoded EC2 refusal runs for a page."""
    sentence = re.split(r"(?<=[.!?]) ", text.strip(), maxsplit=1)[0]
    return sentence if len(sentence) <= limit else sentence[:limit].rsplit(" ", 1)[0] + " …"


def server_error(exc: BaseException) -> bool:
    """An HTTP 5xx or a server-side code: AWS's side (E8)."""
    if not isinstance(exc, ClientError):
        return False
    status = (exc.response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode") or 0
    return _code(exc) in _SERVER_CODES or int(status) >= 500


def credentials_refused(exc: BaseException) -> Optional[tuple[str, str]]:
    """AWS refused the credentials themselves (expired, unknown, a bad signature): the why and the
    note (E8); None otherwise."""
    code, message = answer(exc)
    if code in _CREDENTIAL_CODES:
        return f"{code}: {message}" if message else code, _CREDENTIALS_ACTION
    if code in _CLOCK_CODES:
        return f"{code}: {message}" if message else code, _CLOCK_ACTION
    return None


def kinesis_error(exc: Exception, arn: str) -> ReplicatorError:
    """``aws_error`` for a call on the Kinesis stream ``arn``: named by its short name, Kinesis's
    own outage codes, and the preparation for a stream that is not there."""
    return aws_error(exc, f"Kinesis stream {short_name(arn)}", kinesis=True, arn=arn, missing=KINESIS_MISSING)


def aws_error(exc: Exception, subject: str, *, kinesis: bool = False, arn: Optional[str] = None,
              context: Optional[str] = None,
              missing: Optional[tuple[str, tuple[Command, ...]]] = None) -> ReplicatorError:
    """``exc`` from an AWS call as an operator-facing error (the module docstring). ``kinesis``: as
    for ``transient_aws_error``. ``subject``: the resource by its short name; ``arn``: its full ARN,
    given once in a ``does not exist``'s why (``context`` there otherwise: ``cluster <id>``);
    ``missing``: the note and commands for a resource that is not there.

    An outage (``transient_aws_error``) does not count as a crash. run's start checks read the
    Kinesis stream, so otherwise a restart during a short Kinesis, VPC endpoint or instance
    metadata outage, or while Kinesis throttled, counted every restart and wrote the sentinel
    after ``policy.crash_loop_limit`` of them, and replication stayed stopped after AWS recovered."""
    error = _translate(exc, subject, arn=arn, context=context, missing=missing)
    if kinesis and error.code == DENIED:
        # The runbook's code for the JSON error document (the review of batch D, D-C1); ``code``
        # stays aws_denied, which the callers match on.
        error.runbook_code = KINESIS_DENIED
    if transient_aws_error(exc, kinesis=kinesis):
        error.counts_as_crash = False
        if throttled_aws_error(exc, kinesis=kinesis):
            error.action = THROTTLED_ACTION
        elif isinstance(exc, NoCredentialsError):
            error.action = NO_CREDENTIALS_ACTION        # its why says where they come from (_translate)
        elif server_error(exc):
            error.action = SERVER_ACTION
        else:
            error.action = OUTAGE_ACTION
            error.why = _also(error.why, OUTAGE_WHY)
        error.commands = ()
    return error


def _also(why: Optional[str], line: str) -> str:
    """``why`` with ``line`` as its last line: what the one-line next: leaves out (the full
    rendering's, --verbose and the record)."""
    return f"{why}\n{line}" if why else line


def _translate(exc: Exception, subject: str, *, arn: Optional[str] = None, context: Optional[str] = None,
               missing: Optional[tuple[str, tuple[Command, ...]]] = None) -> ReplicatorError:
    whole = str(exc) or type(exc).__name__
    if isinstance(exc, NoCredentialsError):
        return ReplicatorError("this host has no AWS credentials", why=_also(whole, NO_CREDENTIALS_WHY),
                               action=NO_CREDENTIALS_ACTION)
    if isinstance(exc, NoRegionError):
        return ReplicatorError("no AWS Region is set", why=whole,
                               action="set source.region, or check the ARNs it comes from: which file sets it",
                               commands=(config_show("source.region"),))
    if not isinstance(exc, ClientError):
        return ReplicatorError(f"cannot read {subject}", why=whole)
    code, message = answer(exc)
    said = f"{code}: {message}" if code and message else (message or code or whole)
    detail = whole if whole != said else None
    if code == "ResourceNotFoundException":
        where = arn or context
        note, commands = missing or ("check the configuration's ARNs and ids: which file sets them",
                                     (config_show("source"),))
        # The ARN last, where a long one goes on a line of its own (76 columns).
        return ReplicatorError(f"{subject} does not exist", why=f"{message or code} ({where})" if where else said,
                               action=note, commands=commands, code=NOT_FOUND, detail=whole)
    if code in DENIED_CODES:
        found = denial(message)
        # No "(access denied)": the why says what is lacking, and a stream id or a long name left
        # "denied)" alone at column 0 (E20, the review of K1).
        what = f"this host may not read {subject}"
        if found is None:
            return ReplicatorError(what, why=f"{code}: {first_sentence(message)}" if message else code,
                                   action=_PREPARATION_GRANTS, commands=(run_command("prepare"),), code=DENIED,
                                   detail=whole)
        if found.ours:
            return ReplicatorError(what, why=found.summary, action=_PREPARATION_GRANTS,
                                   commands=(run_command("prepare"),), code=DENIED, detail=whole)
        return ReplicatorError(what, why=found.summary, code=DENIED, detail=whole,
                               action=f"ask your AWS administrator to allow {found.action} for the {found.who} on "
                                      f"{subject}")
    if code == "KMSAccessDeniedException":
        # Not aws_denied: run's start still counts it (another Kinesis error). The preparation
        # grants kms:Decrypt on the stream's customer managed key.
        return ReplicatorError(f"this host may not decrypt {subject}", why=said,
                               action="run the preparation again: it grants kms:Decrypt",
                               commands=(run_command("prepare"),), detail=detail)
    refused = credentials_refused(exc)
    if refused is not None:
        return ReplicatorError(CREDENTIALS_REFUSED, why=refused[0], action=refused[1], detail=detail)
    if code == "ValidationException":
        return ReplicatorError(f"cannot read {subject}", why=said, detail=detail,
                               action="check the configuration's ARNs and ids: which file sets them",
                               commands=(config_show("source"),))
    return ReplicatorError(f"cannot read {subject}", why=said, detail=detail)
