# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Identity of this replicator process, used as the lease owner (requirements 3-11, 3-12)."""

from __future__ import annotations

import json
import os
import re
import socket
import time
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Optional

_IMDS = "http://169.254.169.254/latest"
_INSTANCE_ID = re.compile(r"^i-[0-9a-f]{8,32}$")


@dataclass(frozen=True)
class ProcessIdentity:
    """``instance_id`` is the EC2 instance ID, or ``host:<hostname>`` off EC2."""

    instance_id: str
    pid: int
    started_at: int

    @property
    def owner_id(self) -> str:
        return f"{self.instance_id}:{self.pid}:{self.started_at}"


def readable_owner(owner_id: Optional[str]) -> str:
    """``dfr@i-0123456789abcdef0:35812:1795751922`` as ``dfr on i-0123456789abcdef0 (pid 35812)``:
    the start time only tells two processes with one pid apart, and is in --json."""
    if not owner_id:
        return "unknown"
    instance, pid = parse_owner_id(owner_id)
    user, at, host = instance.partition("@")
    where = f"{user} on {host}" if at else instance
    return f"{where} (pid {pid})" if pid is not None else where


def parse_owner_id(owner_id: str) -> tuple[str, Optional[int]]:
    """Split ``<instance-id>:<pid>:<start>`` from the right; the instance part may contain ':'."""
    parts = owner_id.rsplit(":", 2)
    if len(parts) != 3:
        return owner_id, None
    try:
        return parts[0], int(parts[1])
    except ValueError:
        return parts[0], None


def imds(path: str, environ: Optional[Mapping[str, str]] = None, timeout: float = 1.0) -> Optional[str]:
    """``path`` under the instance metadata service (IMDSv2), or None off EC2, with IMDS disabled
    (``AWS_EC2_METADATA_DISABLED``) or unreachable. Read-only and local to the instance."""
    environ = os.environ if environ is None else environ
    if environ.get("AWS_EC2_METADATA_DISABLED", "").lower() == "true":
        return None
    # S310/B310 (urlopen): the URL is the fixed link-local IMDS address and a path constant below.
    try:
        # IMDS answers only over HTTP, on the link-local address, inside the instance (IMDSv2 token).
        token_request = urllib.request.Request(  # nosemgrep: python.lang.security.audit.insecure-transport.urllib.insecure-request-object
            f"{_IMDS}/api/token", method="PUT", headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}
        )
        with urllib.request.urlopen(token_request, timeout=timeout) as response:  # noqa: S310  # nosec B310
            token = response.read().decode()
        request = urllib.request.Request(  # nosemgrep: python.lang.security.audit.insecure-transport.urllib.insecure-request-object
            f"{_IMDS}/{path}", headers={"X-aws-ec2-metadata-token": token}
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310  # nosec B310
            return str(response.read().decode()).strip()
    except (OSError, ValueError):
        return None


def detect_instance_id(environ: Optional[Mapping[str, str]] = None, timeout: float = 1.0) -> str:
    """EC2 instance ID through IMDSv2; the hostname when not on EC2 or IMDS is disabled."""
    instance_id = imds("meta-data/instance-id", environ, timeout) or ""
    return instance_id if _INSTANCE_ID.match(instance_id) else f"host:{socket.gethostname()}"


def ec2_instance_id(environ: Optional[Mapping[str, str]] = None, timeout: float = 1.0) -> Optional[str]:
    """This EC2 instance's ID, or None off EC2 (for the commands the admin shell runs on it)."""
    found = imds("meta-data/instance-id", environ, timeout) or ""
    return found if _INSTANCE_ID.match(found) else None


_SECURITY_GROUP = re.compile(r"^sg-[0-9a-f]{8,32}$")
_MAC = re.compile(r"^[0-9a-f]{2}(:[0-9a-f]{2}){5}$")


def ec2_security_group_ids(environ: Optional[Mapping[str, str]] = None,
                           timeout: float = 1.0) -> Optional[list[str]]:
    """The security groups of this instance's primary network interface, or None off EC2 (the
    clone's security group lets these in when the original's do not)."""
    mac = (imds("meta-data/mac", environ, timeout) or "").strip()
    if not _MAC.match(mac):
        return None
    found = (imds(f"meta-data/network/interfaces/macs/{mac}/security-group-ids", environ, timeout) or "").split()
    groups = [g for g in found if _SECURITY_GROUP.match(g)]
    return groups or None


_ROLE = re.compile(r"^[\w+=,.@-]{1,64}$", re.ASCII)


def instance_role(environ: Optional[Mapping[str, str]] = None, timeout: float = 1.0) -> Optional[str]:
    """The IAM role of this instance's profile (what the preparation script gives the replicator's
    permissions to), or None off EC2 or without a profile."""
    found = (imds("meta-data/iam/security-credentials/", environ, timeout) or "").splitlines()
    return found[0].strip() if found and _ROLE.match(found[0].strip()) else None


def instance_place(environ: Optional[Mapping[str, str]] = None, timeout: float = 1.0) -> Optional[tuple[str, str]]:
    """This instance's Region and AWS account, or None off EC2."""
    document = imds("dynamic/instance-identity/document", environ, timeout)
    try:
        data = json.loads(document) if document else None
    except ValueError:
        return None
    if not isinstance(data, dict) or not data.get("region") or not data.get("accountId"):
        return None
    return str(data["region"]), str(data["accountId"])


# The names Session Manager's agent runs a command under, as /proc keeps them (the first 15
# characters of each): amazon-ssm-agent, ssm-agent-worker, ssm-document-worker (Run Command),
# ssm-session-worker (a session).
SSM_AGENT = ("amazon-ssm-agen", "ssm-agent-worke", "ssm-document-wo", "ssm-session-wor")
# The most ancestors read: more than any real chain (python, sudo, the document's sh, the worker).
_ANCESTORS = 64


def via_session_manager(proc: str = "/proc", pid: Optional[int] = None) -> Optional[bool]:
    """Whether an ancestor of this process (``pid``'s, this one's by default) is Session Manager's
    agent (``SSM_AGENT``): True or False, or None when /proc cannot tell (not Linux, or hidepid
    hides root's processes). Read through the parents' pids in ``/proc/<pid>/stat``, which sudo
    keeps (its env_reset drops Run Command's AWS_SSM_* variables): python, sudo, the document's
    ``sh``, then ``ssm-document-worker``. A name may hold ``)`` or spaces: it is what lies between
    the first ``(`` and the last ``)``."""
    pid = os.getpid() if pid is None else pid
    try:
        for _ in range(_ANCESTORS):
            with open(f"{proc}/{pid}/stat", "rb") as stat_file:
                stat = stat_file.read().decode("utf-8", "replace")
            name = stat[stat.index("(") + 1:stat.rindex(")")]
            if name.startswith(SSM_AGENT):
                return True
            pid = int(stat[stat.rindex(")") + 2:].split()[1])      # the parent's pid
            if pid <= 1:
                return False
    except (OSError, ValueError, IndexError):
        return None
    return False


def current_identity() -> ProcessIdentity:
    return ProcessIdentity(instance_id=detect_instance_id(), pid=os.getpid(), started_at=int(time.time()))


def pid_alive(pid: int) -> bool:
    """Whether a process with this PID exists on this host."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by another user
    return True
