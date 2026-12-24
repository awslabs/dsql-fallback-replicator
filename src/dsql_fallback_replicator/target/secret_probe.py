# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Whether this host may read the target's secret, steadily: the admin shell's script asks it through
Session Manager once it has written the host's target policy (``setup_cmd._permission_lines``).

AWS applies a new policy over minutes, not at once: in the test of 2026-12-24 the same GetSecretValue
was allowed and denied by turns for more than five minutes, isolated denials between seconds of
success, and dfr start was refused three times after the clone's script had said done. So one read
that passes says nothing: ``STEADY`` in a row do, one a second. Each read has a client, so a
connection, of its own: one kept open could stay with one of AWS's servers.

    /opt/dsql-fallback-replicator/bin/python -I -m dsql_fallback_replicator.target.secret_probe [--kms] ARN...

The host's own Python, since a host need not have the AWS CLI. One line on stdout, exit 0:

- ``steady``: ``STEADY`` reads of every secret in a row passed;
- ``not yet``: ``LIMIT`` seconds went by without that many, a read denied for want of a policy that
  allows it (what the script's policy grants) or still passing: worth asking again. After it,
  ``KMS_TOO`` when the last denial was the KMS key's (``--kms``): the key's own policy may be why;
- ``refused: <why>; <who must allow it>``: a denial that no wait changes (an explicit deny, a service
  control policy, a KMS key's policy), said at once. ``--kms``: the script's policy grants kms:Decrypt
  too (the access script's, on a customer managed key), so its refusal is waited for like the secret's;
- ``unknown: <why>``: no answer that says either (the secret is not there, the network).

A secret's value is never printed, returned or kept."""

from __future__ import annotations

import sys
import time
from typing import Any, Callable, Optional, Sequence

import boto3
from botocore.config import Config

from .. import calltrace
from ..source.aws import DENIED_CODES, answer, denial, transient_aws_error

STEADY = 25          # reads in a row: about 30 seconds, past the seconds between two denials seen
PAUSE = 1.0          # seconds between two reads
LIMIT = 100.0        # seconds, in all: under what the script waits for one Session Manager command
# What ends a refusal: what must be done first, by whom (the script's row says it as it is).
ADMIN = "ask your AWS administrator to allow it before replication starts"
KEY_OWNER = "its KMS key refused; its owner must allow kms:Decrypt for the host's role before replication starts"
KMS_TOO = "; if it is still refused, the KMS key's policy must let IAM policies allow kms:Decrypt (its owner changes it)"
_CLIENT = Config(connect_timeout=5, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 1})


def _refusal(exc: BaseException, kms: bool) -> tuple[Optional[str], bool]:
    """None when ``exc`` is a denial that the script's own policy lifts once AWS applies it, else why
    no wait lifts it; and whether it is the KMS key's."""
    code, message = answer(exc)
    found = denial(message) if code in DENIED_CODES else None
    if code == "DecryptionFailure" or (found.action.startswith("kms:") if found is not None else "KMS" in message):
        return None if kms else KEY_OWNER, True
    return None if found is None or found.ours else f"{found.reason or code}; {ADMIN}", False


def probe(arns: Sequence[str], *, kms: bool = False, session_factory: Callable[..., Any] = boto3.session.Session,
          sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> str:
    """The line for ``arns`` (the module docstring)."""
    secrets = list(dict.fromkeys(arns))
    sessions = {arn: session_factory(region_name=arn.split(":")[3]) for arn in secrets}
    ends = clock() + LIMIT
    passed, denied, by_key, last = 0, False, False, "no answer"
    while clock() < ends:
        try:
            for arn in secrets:
                calltrace.attach(sessions[arn].client("secretsmanager", config=_CLIENT)).get_secret_value(SecretId=arn)
        except Exception as exc:  # noqa: BLE001 - botocore raises many types; only its kind is said
            passed, code = 0, answer(exc)[0]
            if code in DENIED_CODES or code == "DecryptionFailure":
                why, by_key = _refusal(exc, kms)
                if why is not None:
                    return f"refused: {why}"
                denied = True
            else:
                last = code or type(exc).__name__
                if not transient_aws_error(exc):
                    return f"unknown: {last}"
        else:
            passed += 1
            if passed >= STEADY:
                return "steady"
        sleep(PAUSE)
    return f"not yet{KMS_TOO if by_key else ''}" if denied or passed else f"unknown: {last}"


def main(argv: Optional[Sequence[str]] = None) -> int:
    words = list(sys.argv[1:] if argv is None else argv)
    print(probe([word for word in words if word != "--kms"], kms="--kms" in words))
    return 0


if __name__ == "__main__":
    sys.exit(main())
